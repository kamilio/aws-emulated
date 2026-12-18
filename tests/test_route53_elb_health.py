"""ELB target health selects Route 53 aliases in combined and independent servers."""
import dns.rcode
import pytest
import requests

from test_discovered_logs import services, until
from test_elbv2 import backend, client as elb_client, free_port, network
from test_instances import ec2_client
from test_route53 import change, client as route53, record
from test_route53_dns import query, values


@pytest.fixture(params=['combined', 'independent'])
def health_services(request, emulator, services):
    if request.param == 'combined':
        _, endpoint, _ = emulator('--dns-bind', '127.0.0.1:0')
        ec2_endpoint = elb_endpoint = dns_endpoint = endpoint
    else:
        _, ec2_endpoint, _ = services('ec2')
        _, elb_endpoint, _ = services('elasticloadbalancing')
        _, dns_endpoint, _ = services('route53', '--dns-bind', '127.0.0.1:0')
    host, port = requests.get(dns_endpoint + '/health', timeout=5).json()['dns_address'].rsplit(':', 1)
    vpc, subnets = network(ec2_client(ec2_endpoint))
    return route53(dns_endpoint), elb_client(elb_endpoint), vpc, subnets, host, int(port)


@pytest.mark.parametrize('kind', ['application', 'network'])
def test_failover_tracks_all_attached_target_groups(health_services, kind):
    r53, elb, vpc, subnets, host, port = health_services
    zone = r53.create_hosted_zone(Name='health.test', CallerReference='health')['HostedZone']['Id']
    lb = elb.create_load_balancer(Name='health', Type=kind, Subnets=subnets)['LoadBalancers'][0]
    name = 'app.health.test'
    backup = '192.0.2.99'
    change(r53, zone,
           ('CREATE', record('backup.health.test', values=(backup,))),
           ('CREATE', {'Name': name, 'Type': 'A', 'SetIdentifier': 'primary', 'Failover': 'PRIMARY',
                       'AliasTarget': {'DNSName': lb['DNSName'], 'HostedZoneId': lb['CanonicalHostedZoneId'],
                                       'EvaluateTargetHealth': True}}),
           ('CREATE', {'Name': name, 'Type': 'A', 'SetIdentifier': 'secondary', 'Failover': 'SECONDARY',
                       'AliasTarget': {'DNSName': 'backup.health.test', 'HostedZoneId': zone.split('/')[-1],
                                       'EvaluateTargetHealth': True}}))

    def selected(address):
        for tcp in [False, True]:
            until(lambda: values(query(host, port, name, tcp=tcp)) == {address})
            assert query(host, port, name, tcp=tcp).rcode() == dns.rcode.NOERROR
        until(lambda: r53.test_dns_answer(HostedZoneId=zone, RecordName=name, RecordType='A')['RecordData'] == [address])
        assert r53.test_dns_answer(HostedZoneId=zone, RecordName=name, RecordType='A')['ResponseCode'] == 'NOERROR'

    protocol = 'HTTP' if kind == 'application' else 'TCP'
    with backend('healthy') as (target_port, _):
        groups = [elb.create_target_group(
            Name=group_name, Protocol=protocol, Port=target_port, VpcId=vpc, TargetType='ip',
            HealthCheckProtocol='HTTP', HealthCheckPath='/health', HealthCheckIntervalSeconds=5,
            HealthCheckTimeoutSeconds=2, HealthyThresholdCount=2, UnhealthyThresholdCount=2,
        )['TargetGroups'][0]['TargetGroupArn'] for group_name in ['live', 'empty']]
        live, empty = groups
        elb.modify_target_group_attributes(TargetGroupArn=live, Attributes=[
            {'Key': 'deregistration_delay.timeout_seconds', 'Value': '0'}])
        listener = elb.create_listener(LoadBalancerArn=lb['LoadBalancerArn'], Protocol=protocol,
                                      Port=free_port(), DefaultActions=[{'Type': 'forward', 'TargetGroupArn': live}])['Listeners'][0]
        selected(backup)
        targets = [{'Id': '127.0.0.1', 'Port': target_port}]
        elb.register_targets(TargetGroupArn=live, Targets=targets)

        def healthy():
            rows = elb.describe_target_health(TargetGroupArn=live)['TargetHealthDescriptions']
            return len(rows) == 1 and rows[0]['TargetHealth']['State'] == 'healthy'

        until(healthy)
        selected(lb['DNSName'])
        # An unattached empty group has no effect; every attached group must be healthy.
        if kind == 'application':
            rule = elb.create_rule(ListenerArn=listener['ListenerArn'], Priority=10,
                                   Conditions=[{'Field': 'path-pattern', 'Values': ['/empty/*']}],
                                   Actions=[{'Type': 'forward', 'TargetGroupArn': empty}])['Rules'][0]
        else:
            extra = elb.create_listener(LoadBalancerArn=lb['LoadBalancerArn'], Protocol=protocol,
                                       Port=free_port(), DefaultActions=[{'Type': 'forward', 'TargetGroupArn': empty}])['Listeners'][0]
        selected(backup)
        assert healthy()
        if kind == 'application':
            elb.delete_rule(RuleArn=rule['RuleArn'])
        else:
            elb.delete_listener(ListenerArn=extra['ListenerArn'])
        selected(lb['DNSName'])
        elb.deregister_targets(TargetGroupArn=live, Targets=targets)
        selected(backup)
        elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
        for group in groups:
            elb.delete_target_group(TargetGroupArn=group)


def test_weighted_alias_backend_failure_recovery_and_opt_out(health_services):
    r53, elb, vpc, subnets, host, port = health_services
    zone = r53.create_hosted_zone(Name='weighted.test', CallerReference='weighted')['HostedZone']['Id']
    lb = elb.create_load_balancer(Name='weighted', Subnets=subnets)['LoadBalancers'][0]
    name = 'app.weighted.test'
    identifier = lb['LoadBalancerArn'].rsplit('/', 1)[-1]
    primary = dict(Name=name, Type='A', Weight=100, SetIdentifier='primary', AliasTarget={
        'DNSName': f'dualstack.weighted-{identifier}.us-east-1.elb.amazonaws.com',
        'HostedZoneId': lb['CanonicalHostedZoneId'], 'EvaluateTargetHealth': True})
    backup = dict(record(name, values=['192.0.2.10'], ttl=60), Weight=0, SetIdentifier='backup')

    def selected(address):
        until(lambda: values(query(host, port, name)) == {address})
        assert values(query(host, port, name, tcp=True)) == {address}

    with backend('primary') as (target_port, state):
        group = elb.create_target_group(Name='weighted', VpcId=vpc, Protocol='HTTP', Port=target_port,
                                        TargetType='ip', HealthCheckPath='/health', HealthCheckIntervalSeconds=5,
                                        HealthCheckTimeoutSeconds=2, HealthyThresholdCount=2,
                                        UnhealthyThresholdCount=2)['TargetGroups'][0]['TargetGroupArn']
        elb.create_listener(LoadBalancerArn=lb['LoadBalancerArn'], Protocol='HTTP', Port=free_port(),
                            DefaultActions=[{'Type': 'forward', 'TargetGroupArn': group}])
        elb.register_targets(TargetGroupArn=group, Targets=[{'Id': '127.0.0.1', 'Port': target_port}])
        change(r53, zone, ('CREATE', primary), ('CREATE', backup))
        selected(lb['DNSName'])
        state['healthy'] = False
        selected('192.0.2.10')
        unchecked = dict(primary, AliasTarget=dict(primary['AliasTarget'], EvaluateTargetHealth=False))
        change(r53, zone, ('UPSERT', unchecked))
        selected(lb['DNSName'])
        change(r53, zone, ('UPSERT', primary))
        selected('192.0.2.10')
        state['healthy'] = True
        selected(lb['DNSName'])


def test_cloudmap_aliases_exclude_empty_groups_and_fail_open(emulator):
    from test_servicediscovery import client, namespace, operation

    _, endpoint, _ = emulator('--dns-bind', '127.0.0.1:0')
    host, port = requests.get(endpoint + '/health', timeout=5).json()['dns_address'].rsplit(':', 1)
    api, elb = client(endpoint), elb_client(endpoint)
    vpc, subnets = network(ec2_client(endpoint))
    ns = namespace(api, 'checks.test', 'DNS_PUBLIC')
    svc = api.create_service(Name='api', NamespaceId=ns['Id'], DnsConfig={
        'RoutingPolicy': 'WEIGHTED', 'DnsRecords': [{'Type': 'A', 'TTL': 30}]})['Service']
    empty, fixed = [elb.create_load_balancer(Name=n, Subnets=subnets)['LoadBalancers'][0]
                    for n in ['empty', 'fixed']]
    group = elb.create_target_group(Name='empty', VpcId=vpc, Protocol='HTTP',
                                    Port=8080, TargetType='ip')['TargetGroups'][0]
    elb.create_listener(LoadBalancerArn=empty['LoadBalancerArn'], Protocol='HTTP', Port=free_port(),
                        DefaultActions=[{'Type': 'forward', 'TargetGroupArn': group['TargetGroupArn']}])
    elb.create_listener(LoadBalancerArn=fixed['LoadBalancerArn'], Protocol='HTTP', Port=free_port(),
                        DefaultActions=[{'Type': 'fixed-response', 'FixedResponseConfig': {'StatusCode': '200'}}])
    for lb in [empty, fixed]:
        operation(api, api.register_instance(ServiceId=svc['Id'], InstanceId=lb['LoadBalancerName'],
                                             Attributes={'AWS_ALIAS_DNS_NAME': lb['DNSName']}))
    for _ in range(20):
        assert values(query(host, int(port), 'api.checks.test')) == {fixed['DNSName']}
    operation(api, api.deregister_instance(ServiceId=svc['Id'], InstanceId='fixed'))
    assert values(query(host, int(port), 'api.checks.test')) == {empty['DNSName']}
