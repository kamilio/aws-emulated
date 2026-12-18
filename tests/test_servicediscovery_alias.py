import dns.rcode
import dns.rdatatype
import pytest
from botocore.exceptions import ClientError

from test_cloudmap_independent import namespace as remote_namespace, operation as remote_operation
from test_discovered_logs import services
from test_service_discovery import publish
from test_elbv2 import client as elb_client, network
from test_instances import ec2_client
from test_route53 import client as route53
from test_route53_dns import query, values
from test_servicediscovery import client, namespace, operation, start


@pytest.mark.parametrize('kind', ['application', 'network'])
@pytest.mark.parametrize('advertised', [False, True])
def test_weighted_load_balancer_alias_registration_replacement_restart_and_deletion(emulator, name, kind, advertised):
    process, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    r53 = route53(endpoint)
    elb = elb_client(endpoint)
    _, subnets = network(ec2_client(endpoint))
    ns = namespace(api, name + '.test', 'DNS_PUBLIC')
    zone = ns['Properties']['DnsProperties']['HostedZoneId']
    service = api.create_service(Name='api', NamespaceId=ns['Id'], DnsConfig={
        'RoutingPolicy': 'WEIGHTED', 'DnsRecords': [{'Type': 'A', 'TTL': 35}, {'Type': 'AAAA', 'TTL': 36}]
    })['Service']
    key = dict(ServiceId=service['Id'], InstanceId='balancer')
    discovery = dict(NamespaceName=ns['Name'], ServiceName='api')
    fqdn = 'api.' + ns['Name']
    revision = api.discover_instances_revision(**discovery)['InstancesRevision']
    for index in range(2):
        lb_name = f'{kind}-{index}'
        lb = elb.create_load_balancer(Name=lb_name, Type=kind, Scheme='internal', Subnets=subnets)['LoadBalancers'][0]
        identifier = lb['LoadBalancerArn'].rsplit('/', 1)[-1]
        suffix = 'elb.us-east-1.amazonaws.com' if kind == 'network' else 'us-east-1.elb.amazonaws.com'
        target = f'internal-{lb_name}-{identifier}.{suffix}' if advertised else lb['DNSName']
        attributes = {'AWS_ALIAS_DNS_NAME': target, 'version': str(index)}
        operation(api, api.register_instance(**key, Attributes=attributes))
        assert api.get_service(Id=service['Id'])['Service']['InstanceCount'] == 1
        assert api.get_instance(**key)['Instance']['Attributes'] == attributes
        result = api.discover_instances(**discovery)
        assert len(result['Instances']) == 1
        assert result['Instances'][0]['InstanceId'] == 'balancer'
        assert result['Instances'][0]['Attributes'] == attributes
        assert result['InstancesRevision'] > revision
        revision = result['InstancesRevision']
        rows = [row for row in r53.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
                if row['Name'] == fqdn + '.']
        assert {row['Type'] for row in rows} == {'A', 'AAAA'}
        assert len(rows) == 2
        for row in rows:
            assert row['SetIdentifier'] == 'balancer' and row['Weight'] == 1
            assert 'TTL' not in row and 'ResourceRecords' not in row
            assert not row.get('MultiValueAnswer', False)
            assert row['AliasTarget']['DNSName'].rstrip('.').lower() == target.lower()
            assert row['AliasTarget']['HostedZoneId'] == lb['CanonicalHostedZoneId']
            assert row['AliasTarget']['EvaluateTargetHealth'] is True
        for tcp in [False, True]:
            answer = query(host, port, fqdn, tcp=tcp)
            assert answer.rcode() == dns.rcode.NOERROR
            assert values(answer) == {lb['DNSName']}
            assert answer.answer[0].name.to_text() == fqdn + '.'
            answer = query(host, port, fqdn, 'AAAA', tcp=tcp)
            assert answer.rcode() == dns.rcode.NOERROR and not answer.answer
            assert answer.authority[0].rdtype == dns.rdatatype.SOA
    process.terminate()
    assert process.wait(timeout=30) == 0
    _, _, _, host, port = start(emulator)
    assert api.get_instance(**key)['Instance']['Attributes'] == attributes
    assert api.discover_instances(**discovery)['InstancesRevision'] == revision
    assert [row for row in r53.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
            if row['Name'] == fqdn + '.'] == rows
    assert values(query(host, port, fqdn)) == {lb['DNSName']}
    answer = query(host, port, fqdn, 'AAAA')
    assert answer.rcode() == dns.rcode.NOERROR and not answer.answer
    operation(api, api.deregister_instance(**key))
    assert api.get_service(Id=service['Id'])['Service']['InstanceCount'] == 0
    assert api.discover_instances(**discovery)['Instances'] == []
    assert api.discover_instances_revision(**discovery)['InstancesRevision'] > revision
    assert not [row for row in r53.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
                if row['Name'] == fqdn + '.']
    for record_type in ['A', 'AAAA']:
        assert query(host, port, fqdn, record_type).rcode() == dns.rcode.NXDOMAIN


def test_invalid_alias_registrations_leave_instances_operations_and_dns_unchanged(emulator, name):
    _, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    r53 = route53(endpoint)
    elb = elb_client(endpoint)
    _, subnets = network(ec2_client(endpoint))
    lb = elb.create_load_balancer(Name='alias-target', Subnets=subnets)['LoadBalancers'][0]
    ns = namespace(api, name + '.test', 'DNS_PUBLIC')
    zone = ns['Properties']['DnsProperties']['HostedZoneId']
    alias = {'AWS_ALIAS_DNS_NAME': lb['DNSName']}
    for index, (policy, record_type, valid) in enumerate([
            ('MULTIVALUE', 'A', {'AWS_INSTANCE_IPV4': '192.0.2.10'}),
            ('WEIGHTED', 'CNAME', {'AWS_INSTANCE_CNAME': 'target.example.test'}),
            ('WEIGHTED', 'SRV', {'AWS_INSTANCE_IPV4': '192.0.2.10', 'AWS_INSTANCE_PORT': '80'}),
            ('WEIGHTED', 'A', alias)]):
        service = api.create_service(Name=f'api-{index}', NamespaceId=ns['Id'], DnsConfig={
            'RoutingPolicy': policy, 'DnsRecords': [{'Type': record_type, 'TTL': 35}]
        })['Service']
        key = dict(ServiceId=service['Id'], InstanceId='existing')
        discovery = dict(NamespaceName=ns['Name'], ServiceName=service['Name'])
        operation(api, api.register_instance(**key, Attributes=valid))
        rejected = [alias] if index < 3 else [
            alias | {attribute: value} for attribute, value in [
                ('AWS_INSTANCE_IPV4', '192.0.2.20'), ('AWS_INSTANCE_IPV6', '2001:db8::20'),
                ('AWS_INSTANCE_CNAME', 'target.example.test'), ('AWS_INSTANCE_PORT', '80')]] + [
                    {'AWS_ALIAS_DNS_NAME': 'missing.us-east-1.elb.amazonaws.com'}]
        before = api.get_instance(**key)['Instance']
        revision = api.discover_instances_revision(**discovery)['InstancesRevision']
        records = r53.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
        operations = api.list_operations()['Operations']
        fqdn = service['Name'] + '.' + ns['Name']
        answer = values(query(host, port, fqdn, record_type))
        for attributes in rejected:
            for instance in ['existing', 'new']:
                with pytest.raises(ClientError) as error:
                    api.register_instance(ServiceId=service['Id'], InstanceId=instance, Attributes=attributes)
                assert error.value.response['Error']['Code'] == 'InvalidInput'
                assert api.get_instance(**key)['Instance'] == before
                assert [item['Id'] for item in api.list_instances(ServiceId=service['Id'])['Instances']] == ['existing']
                assert api.get_service(Id=service['Id'])['Service']['InstanceCount'] == 1
                assert api.discover_instances_revision(**discovery)['InstancesRevision'] == revision
                assert api.list_operations()['Operations'] == operations
                assert r53.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == records
                assert values(query(host, port, fqdn, record_type)) == answer


def test_alias_replacement_rolls_back_across_processes(emulator, services, tmp_path):
    _, owner, _, host, port = start(emulator)
    _, source, _ = services('servicediscovery')
    publish(tmp_path, {'route53': owner, 'servicediscovery': source})
    _, subnets = network(ec2_client(owner))
    lb = elb_client(owner).create_load_balancer(Name='remote', Subnets=subnets)['LoadBalancers'][0]
    api = client(source)
    ns = remote_namespace(api, 'remote.test')
    service = api.create_service(Name='api', NamespaceId=ns['Id'], DnsConfig={
        'RoutingPolicy': 'WEIGHTED', 'DnsRecords': [{'Type': 'A', 'TTL': 60}]
    })['Service']
    key = dict(ServiceId=service['Id'], InstanceId='one')
    identifier = lb['LoadBalancerArn'].rsplit('/', 1)[-1]
    attrs = {'AWS_ALIAS_DNS_NAME': f'remote-{identifier}.us-east-1.elb.amazonaws.com'}
    remote_operation(api, api.register_instance(**key, Attributes=attrs))
    assert values(query(host, port, 'api.remote.test')) == {lb['DNSName']}
    result = api.register_instance(**key, Attributes={'AWS_ALIAS_DNS_NAME': 'missing.example.test'})
    assert remote_operation(api, result, 'FAIL')['ErrorCode'] == 'InvalidInput'
    assert api.get_instance(**key)['Instance']['Attributes'] == attrs
    assert values(query(host, port, 'api.remote.test', tcp=True)) == {lb['DNSName']}
    remote_operation(api, api.deregister_instance(**key))
    assert query(host, port, 'api.remote.test').rcode() == dns.rcode.NXDOMAIN


@pytest.mark.parametrize('split', [False, True])
def test_deregister_after_both_alias_targets_are_deleted(emulator, services, tmp_path, split):
    _, owner, _, host, port = start(emulator)
    if split:
        _, source, _ = services('servicediscovery')
        publish(tmp_path, {'route53': owner, 'servicediscovery': source})
    else:
        source = owner
    api = client(source)
    ns = remote_namespace(api, 'stale.test')
    service = api.create_service(Name='api', NamespaceId=ns['Id'], DnsConfig={
        'RoutingPolicy': 'WEIGHTED', 'DnsRecords': [{'Type': 'A', 'TTL': 60}]
    })['Service']
    elb = elb_client(owner)
    _, subnets = network(ec2_client(owner))
    targets = {}
    for instance in ['first', 'second']:
        lb = elb.create_load_balancer(Name=instance, Subnets=subnets)['LoadBalancers'][0]
        targets[instance] = lb['LoadBalancerArn']
        remote_operation(api, api.register_instance(ServiceId=service['Id'], InstanceId=instance,
                                                   Attributes={'AWS_ALIAS_DNS_NAME': lb['DNSName']}))
    for arn in targets.values():
        elb.delete_load_balancer(LoadBalancerArn=arn)
    for instance in targets:
        remote_operation(api, api.deregister_instance(ServiceId=service['Id'], InstanceId=instance))
    assert query(host, port, 'api.stale.test').rcode() == dns.rcode.NXDOMAIN
