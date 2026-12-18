"""Native Route 53 and Cloud Map resolve load balancers owned by another process."""
import dns.rcode
import dns.rdatatype
import pytest
import requests

from test_cloudmap_independent import namespace, operation
from test_discovered_logs import services, until
from test_elbv2 import client as elb_client, network
from test_instances import ec2_client
from test_route53 import change, client as route53
from test_route53_dns import query, values
from test_servicediscovery import client


@pytest.fixture
def independent(services):
    _, ec2_endpoint, _ = services('ec2')
    # services reads AWS_MOCK_ELASTICLOADBALANCING_BINARY for this process.
    _, elb_endpoint, _ = services('elasticloadbalancing')
    _, dns_endpoint, _ = services('route53', '--dns-bind', '127.0.0.1:0')
    _, discovery_endpoint, _ = services('servicediscovery')
    host, port = requests.get(dns_endpoint + '/health', timeout=5).json()['dns_address'].rsplit(':', 1)
    _, subnets = network(ec2_client(ec2_endpoint))
    return client(discovery_endpoint), route53(dns_endpoint), elb_client(elb_endpoint), subnets, host, int(port)


@pytest.mark.parametrize('kind', ['application', 'network'])
@pytest.mark.parametrize('advertised', [False, True])
def test_cloudmap_remote_alias_replacement_rollback_and_deleted_target_cleanup(independent, kind, advertised):
    api, r53, elb, subnets, host, port = independent
    ns = namespace(api, 'remote.test')
    zone = ns['Properties']['DnsProperties']['HostedZoneId']
    service = api.create_service(Name='api', NamespaceId=ns['Id'], DnsConfig={
        'RoutingPolicy': 'WEIGHTED', 'DnsRecords': [{'Type': 'A', 'TTL': 35}, {'Type': 'AAAA', 'TTL': 36}]
    })['Service']
    key = dict(ServiceId=service['Id'], InstanceId='balancer')
    discovery = dict(NamespaceName=ns['Name'], ServiceName='api')
    revision = api.discover_instances_revision(**discovery)['InstancesRevision']
    balancers = []
    for index in range(2):
        name = f'{kind}-{index}'
        lb = elb.create_load_balancer(Name=name, Type=kind, Scheme='internal', Subnets=subnets)['LoadBalancers'][0]
        balancers.append(lb)
        identifier = lb['LoadBalancerArn'].rsplit('/', 1)[-1]
        suffix = 'elb.us-east-1.amazonaws.com' if kind == 'network' else 'us-east-1.elb.amazonaws.com'
        target = f'internal-{name}-{identifier}.{suffix}' if advertised else lb['DNSName']
        attrs = {'AWS_ALIAS_DNS_NAME': target, 'version': str(index)}
        operation(api, api.register_instance(**key, Attributes=attrs))
        assert api.get_instance(**key)['Instance']['Attributes'] == attrs
        assert api.get_service(Id=service['Id'])['Service']['InstanceCount'] == 1
        discovered = api.discover_instances(**discovery)
        assert len(discovered['Instances']) == 1
        assert discovered['Instances'][0]['Attributes'] == attrs
        assert discovered['InstancesRevision'] > revision
        revision = discovered['InstancesRevision']
        rows = [row for row in r53.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
                if row['Name'] == 'api.remote.test.']
        assert len(rows) == 2 and {row['Type'] for row in rows} == {'A', 'AAAA'}
        for row in rows:
            assert row['SetIdentifier'] == 'balancer' and row['Weight'] == 1
            assert 'TTL' not in row and 'ResourceRecords' not in row
            assert row['AliasTarget']['DNSName'].rstrip('.') == target
            assert row['AliasTarget']['HostedZoneId'] == lb['CanonicalHostedZoneId']
            assert row['AliasTarget']['EvaluateTargetHealth'] is True
        for tcp in [False, True]:
            until(lambda: values(query(host, port, 'api.remote.test', tcp=tcp)) == {lb['DNSName']})
            answer = query(host, port, 'api.remote.test', 'AAAA', tcp=tcp)
            assert answer.rcode() == dns.rcode.NOERROR and not answer.answer
            assert answer.authority[0].rdtype == dns.rdatatype.SOA
    records = r53.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    failed = operation(api, api.register_instance(**key, Attributes={
        'AWS_ALIAS_DNS_NAME': 'missing.us-east-1.elb.amazonaws.com'}), 'FAIL')
    assert failed['ErrorCode'] == 'InvalidInput'
    assert api.get_instance(**key)['Instance']['Attributes'] == attrs
    assert api.get_service(Id=service['Id'])['Service']['InstanceCount'] == 1
    assert api.discover_instances_revision(**discovery)['InstancesRevision'] == revision
    assert r53.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == records
    for tcp in [False, True]:
        assert values(query(host, port, 'api.remote.test', tcp=tcp)) == {lb['DNSName']}
    for lb in balancers:
        elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
    until(lambda: query(host, port, 'api.remote.test').rcode() == dns.rcode.SERVFAIL)
    operation(api, api.deregister_instance(**key))
    assert api.get_service(Id=service['Id'])['Service']['InstanceCount'] == 0
    assert api.discover_instances(**discovery)['Instances'] == []
    assert api.discover_instances_revision(**discovery)['InstancesRevision'] > revision
    assert not [row for row in r53.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
                if row['Name'] == 'api.remote.test.']
    for tcp in [False, True]:
        for record_type in ['A', 'AAAA']:
            assert query(host, port, 'api.remote.test', record_type, tcp=tcp).rcode() == dns.rcode.NXDOMAIN
    api.delete_service(Id=service['Id'])
    operation(api, api.delete_namespace(Id=ns['Id']))
    assert r53.list_hosted_zones()['HostedZones'] == []


@pytest.mark.parametrize('kind', ['application', 'network'])
def test_direct_remote_aliases_and_deleted_load_balancer_invalidation(independent, kind):
    _, r53, elb, subnets, host, port = independent
    zone = r53.create_hosted_zone(Name='balancers.test', CallerReference='remote')['HostedZone']['Id']
    lb = elb.create_load_balancer(Name=kind, Type=kind, Scheme='internal', Subnets=subnets)['LoadBalancers'][0]
    identifier = lb['LoadBalancerArn'].rsplit('/', 1)[-1]
    suffix = 'elb.us-east-1.amazonaws.com' if kind == 'network' else 'us-east-1.elb.amazonaws.com'
    advertised = f'internal-{kind}-{identifier}.{suffix}'
    rows = []
    for index, target in enumerate([lb['DNSName'], advertised, 'dualstack.' + advertised.upper() + '.']):
        for record_type in ['A', 'AAAA']:
            rows.append({'Name': f'alias-{index}.balancers.test', 'Type': record_type, 'AliasTarget': {
                'DNSName': target, 'HostedZoneId': lb['CanonicalHostedZoneId'], 'EvaluateTargetHealth': False}})
    change(r53, zone, *[('CREATE', row) for row in rows])
    for tcp in [False, True]:
        for row in rows:
            answer = query(host, port, row['Name'], row['Type'], tcp=tcp)
            assert answer.rcode() == dns.rcode.NOERROR
            if row['Type'] == 'A':
                assert values(answer) == {lb['DNSName']}
                assert answer.answer[0].name.to_text() == row['Name'] + '.'
            else:
                assert not answer.answer and answer.authority[0].rdtype == dns.rdatatype.SOA
    elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
    for tcp in [False, True]:
        for row in rows:
            until(lambda: query(host, port, row['Name'], row['Type'], tcp=tcp).rcode() == dns.rcode.SERVFAIL)
    change(r53, zone, *[('DELETE', row) for row in rows])
    r53.delete_hosted_zone(Id=zone)


def test_remote_alias_restart_scope_and_cleanup_during_outage(services):
    _, ec2_endpoint, _ = services('ec2')
    owner, lb_endpoint, _ = services('elasticloadbalancing')
    dns_process, dns_endpoint, _ = services('route53', '--dns-bind', '127.0.0.1:0')
    _, source, _ = services('servicediscovery')
    _, subnets = network(ec2_client(ec2_endpoint))
    lb = elb_client(lb_endpoint).create_load_balancer(Name='scoped', Subnets=subnets)['LoadBalancers'][0]
    attrs = {'AWS_ALIAS_DNS_NAME': lb['DNSName']}
    for account in ['111122223333', 'test']:
        api = client(source, key=account)
        ns = namespace(api, 'scoped.test')
        svc = api.create_service(Name='api', NamespaceId=ns['Id'], DnsConfig={
            'RoutingPolicy': 'WEIGHTED', 'DnsRecords': [{'Type': 'A', 'TTL': 30}]})['Service']
        result = api.register_instance(ServiceId=svc['Id'], InstanceId='one', Attributes=attrs)
        if account != 'test':
            assert operation(api, result, 'FAIL')['ErrorCode'] == 'InvalidInput'
            assert not api.list_instances(ServiceId=svc['Id'])['Instances']
        else:
            operation(api, result)
    operation(api, api.register_instance(ServiceId=svc['Id'], InstanceId='two', Attributes=attrs))
    dns_process.kill()
    dns_process.wait(timeout=15)
    _, dns_endpoint, _ = services('route53', '--dns-bind', '127.0.0.1:0', '--dns-account', '000000000000')
    host, port = requests.get(dns_endpoint + '/health', timeout=5).json()['dns_address'].rsplit(':', 1)
    until(lambda: values(query(host, int(port), 'api.scoped.test')) == {lb['DNSName']})
    owner.kill()
    owner.wait(timeout=15)
    for iid in ['one', 'two']:
        operation(api, api.deregister_instance(ServiceId=svc['Id'], InstanceId=iid))
    assert query(host, int(port), 'api.scoped.test').rcode() == dns.rcode.NXDOMAIN


def test_combined_dns_and_cloudmap_use_external_elb(emulator, services, tmp_path):
    from test_cloudmap_route53_ownership import binary

    _, ec2, _ = services('ec2')
    _, owner, _ = services('elasticloadbalancing')
    _, subnets = network(ec2_client(ec2))
    lb = elb_client(owner).create_load_balancer(Name='combined', Subnets=subnets)['LoadBalancers'][0]
    _, endpoint, _ = emulator('--dns-bind', '127.0.0.1:0', '--service-endpoints', str(tmp_path / 'endpoints.json'),
                              executable=binary('AWS_MOCK_DISCOVERY_ROUTE53_BINARY'))
    host, port = requests.get(endpoint + '/health', timeout=5).json()['dns_address'].rsplit(':', 1)
    api = client(endpoint)
    ns = namespace(api, 'combined.test')
    svc = api.create_service(Name='api', NamespaceId=ns['Id'], DnsConfig={
        'RoutingPolicy': 'WEIGHTED', 'DnsRecords': [{'Type': 'A', 'TTL': 30}]})['Service']
    key = dict(ServiceId=svc['Id'], InstanceId='one')
    operation(api, api.register_instance(**key, Attributes={'AWS_ALIAS_DNS_NAME': lb['DNSName']}))
    assert values(query(host, int(port), 'api.combined.test')) == {lb['DNSName']}
    operation(api, api.deregister_instance(**key))
    assert query(host, int(port), 'api.combined.test').rcode() == dns.rcode.NXDOMAIN
