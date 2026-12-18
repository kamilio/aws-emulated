"""Cloud Map managed checks use the combined Route 53 health checker."""
import socket

import pytest

from test_launch_templates import error
from test_msk_lifecycle import client as aws_client
from test_route53 import client as route53
from test_route53_local_health import local_http, wait_health
from test_route53_local_https import local_https
from test_route53_dns import query, values
from test_servicediscovery import client, namespace, operation, start


@pytest.mark.parametrize('kind', ['HTTP', 'DNS_PUBLIC'])
def test_managed_checks_filter_discovery_and_follow_instance_lifecycle(emulator, name, local_http, kind):
    _, endpoint, _, host, dns_port = start(emulator)
    api, r53 = client(endpoint), route53(endpoint)
    ns = namespace(api, name + '.test', kind)
    dns = {'DnsRecords': [{'Type': 'A', 'TTL': 30}, {'Type': 'AAAA', 'TTL': 30}]}
    config = {'Type': 'HTTP', 'ResourcePath': '/ready', 'FailureThreshold': 1}
    service = api.create_service(Name='api', NamespaceId=ns['Id'], HealthCheckConfig=config,
                                 **({'DnsConfig': dns} if kind == 'DNS_PUBLIC' else {}))['Service']
    assert service['HealthCheckConfig'] == config
    with socket.socket() as closed:
        closed.bind(('127.0.0.1', 0))
        for instance, port in [('live', local_http.server_port), ('closed', closed.getsockname()[1])]:
            operation(api, api.register_instance(ServiceId=service['Id'], InstanceId=instance,
                                                 Attributes={'AWS_INSTANCE_IPV4': '127.0.0.1',
                                                             'AWS_INSTANCE_IPV6': '::1' if instance == 'live' else '2001:db8::2',
                                                             'AWS_INSTANCE_PORT': str(port)}))
        checks = r53.list_health_checks()['HealthChecks']
        assert len(checks) == 2
        identifiers = {}
        for check in checks:
            check_config = r53.get_health_check(HealthCheckId=check['Id'])['HealthCheck']['HealthCheckConfig']
            instance = 'live' if check_config['Port'] == local_http.server_port else 'closed'
            identifiers[instance] = check['Id']
            assert check_config['IPAddress'] == '127.0.0.1'
            assert check_config['Port'] == (local_http.server_port if instance == 'live' else closed.getsockname()[1])
            assert check_config['Type'] == 'HTTP'
            assert check_config['ResourcePath'] == '/ready'
            assert check_config['FailureThreshold'] == 1
            wait_health(r53, check['Id'], instance == 'live')
        assert set(identifiers) == {'live', 'closed'}
        assert '/ready' in local_http.paths
        assert api.get_instances_health_status(ServiceId=service['Id'])['Status'] == {
            'live': 'HEALTHY', 'closed': 'UNHEALTHY'}
        assert [row['InstanceId'] for row in api.discover_instances(
            NamespaceName=ns['Name'], ServiceName='api', HealthStatus='HEALTHY')['Instances']] == ['live']
        assert {row['InstanceId'] for row in api.discover_instances(
            NamespaceName=ns['Name'], ServiceName='api', HealthStatus='ALL')['Instances']} == {'live', 'closed'}
        if kind == 'DNS_PUBLIC':
            assert values(query(host, dns_port, 'api.' + ns['Name'], 'AAAA')) == {'::1'}
            zone = ns['Properties']['DnsProperties']['HostedZoneId']
            records = [row for row in r53.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
                       if row['Type'] in ('A', 'AAAA')]
            assert len(records) == 4
            for instance, identifier in identifiers.items():
                owned = [row for row in records if row['SetIdentifier'] == instance]
                assert {row['Type'] for row in owned} == {'A', 'AAAA'}
                assert {row['HealthCheckId'] for row in owned} == {identifier}
        error('HealthCheckInUse', r53.delete_health_check, HealthCheckId=identifiers['live'])
        error('InvalidInput', r53.update_health_check, HealthCheckId=identifiers['live'], Disabled=True)
        operation(api, api.deregister_instance(ServiceId=service['Id'], InstanceId='closed'))
        assert [row['Id'] for row in r53.list_health_checks()['HealthChecks']] == [identifiers['live']]
        error('NoSuchHealthCheck', r53.get_health_check, HealthCheckId=identifiers['closed'])
        operation(api, api.deregister_instance(ServiceId=service['Id'], InstanceId='live'))
        assert r53.list_health_checks()['HealthChecks'] == []


def test_managed_health_update_preserves_type_and_removes_omitted_checks(emulator, name, local_http):
    _, endpoint, _ = emulator()
    api, r53 = client(endpoint), route53(endpoint)
    ns = namespace(api, name + '.test', 'DNS_PUBLIC')
    dns = {'DnsRecords': [{'Type': 'A', 'TTL': 30}]}
    service = api.create_service(Name='api', NamespaceId=ns['Id'], DnsConfig=dns,
                                 HealthCheckConfig={'Type': 'HTTP', 'ResourcePath': '/old',
                                                    'FailureThreshold': 1})['Service']
    operation(api, api.register_instance(ServiceId=service['Id'], InstanceId='live',
                                         Attributes={'AWS_INSTANCE_IPV4': '127.0.0.1',
                                                     'AWS_INSTANCE_PORT': str(local_http.server_port)}))
    before = api.get_service(Id=service['Id'])['Service']
    checks = r53.list_health_checks()['HealthChecks']
    error('InvalidInput', api.update_service, Id=service['Id'],
          Service={'DnsConfig': dns, 'HealthCheckConfig': {'Type': 'TCP'}})
    assert api.get_service(Id=service['Id'])['Service'] == before
    assert r53.list_health_checks()['HealthChecks'] == checks
    config = {'Type': 'HTTP', 'ResourcePath': '/new', 'FailureThreshold': 1}
    operation(api, api.update_service(Id=service['Id'], Service={'DnsConfig': dns, 'HealthCheckConfig': config}))
    updated, = r53.list_health_checks()['HealthChecks']
    assert updated["Id"] == checks[0]["Id"] and updated["HealthCheckVersion"] == 2
    assert updated['HealthCheckConfig']['ResourcePath'] == '/new'
    wait_health(r53, updated['Id'], True)
    assert '/new' in local_http.paths
    operation(api, api.update_service(Id=service['Id'], Service={'DnsConfig': dns}))
    assert 'HealthCheckConfig' not in api.get_service(Id=service['Id'])['Service']
    assert r53.list_health_checks()['HealthChecks'] == []
    zone = ns['Properties']['DnsProperties']['HostedZoneId']
    records = [row for row in r53.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
               if row['Type'] == 'A']
    assert len(records) == 1 and 'HealthCheckId' not in records[0]
    assert [row['InstanceId'] for row in api.discover_instances(
        NamespaceName=ns['Name'], ServiceName='api')['Instances']] == ['live']


def test_managed_health_rejects_private_cname_and_custom_health(emulator, name):
    _, endpoint, _ = emulator()
    api, r53 = client(endpoint), route53(endpoint)
    public = namespace(api, name + '.test', 'DNS_PUBLIC')
    vpc = aws_client('ec2', endpoint).create_vpc(CidrBlock='10.84.0.0/16')['Vpc']['VpcId']
    private = namespace(api, name + '.internal', 'DNS_PRIVATE', Vpc=vpc)
    for ns, records, extra in [
        (private, [{'Type': 'A', 'TTL': 30}], {}),
        (public, [{'Type': 'CNAME', 'TTL': 30}], {}),
        (public, [{'Type': 'A', 'TTL': 30}], {'HealthCheckCustomConfig': {'FailureThreshold': 1}}),
    ]:
        error('InvalidInput', api.create_service, Name='invalid', NamespaceId=ns['Id'],
              DnsConfig={'RoutingPolicy': 'WEIGHTED', 'DnsRecords': records},
              HealthCheckConfig={'Type': 'HTTP', 'FailureThreshold': 1}, **extra)
    assert api.list_services()['Services'] == []
    assert r53.list_health_checks()['HealthChecks'] == []


def test_tcp_ipv6_registration_requires_port_and_survives_restart(emulator, name):
    process, endpoint, _ = emulator()
    api, r53 = client(endpoint), route53(endpoint)
    ns = namespace(api, name)
    service = api.create_service(Name='worker', NamespaceId=ns['Id'],
                                 HealthCheckConfig={'Type': 'TCP', 'FailureThreshold': 1})['Service']
    key = dict(ServiceId=service['Id'], InstanceId='v6')
    error('InvalidInput', api.register_instance, **key, Attributes={'AWS_INSTANCE_IPV6': '::1'})
    assert not r53.list_health_checks()['HealthChecks']
    assert not api.list_instances(ServiceId=service['Id'])['Instances']
    with socket.socket(socket.AF_INET6) as listener:
        listener.bind(('::1', 0))
        listener.listen(32)
        attrs = {'AWS_INSTANCE_IPV6': '::1', 'AWS_INSTANCE_PORT': str(listener.getsockname()[1])}
        operation(api, api.register_instance(**key, Attributes=attrs))
        check, = r53.list_health_checks()['HealthChecks']
        assert check['HealthCheckConfig']['IPAddress'] == '::1'
        assert check['LinkedService']['ServicePrincipal'] == 'servicediscovery.amazonaws.com'
        wait_health(r53, check['Id'], True)
        process.terminate()
        assert process.wait(timeout=20) == 0
        emulator()
        operation(api, api.register_instance(**key, Attributes=attrs))
        assert r53.list_health_checks()['HealthChecks'] == [check]
        assert api.get_instances_health_status(ServiceId=service['Id'])['Status'] == {'v6': 'HEALTHY'}
        operation(api, api.deregister_instance(**key))
        assert r53.list_health_checks()['HealthChecks'] == []


def test_adding_https_checks_rolls_back_all_instances_on_missing_port(emulator, name, local_https):
    _, endpoint, _ = emulator()
    api, r53 = client(endpoint), route53(endpoint)
    ns = namespace(api, name + '.test', 'DNS_PUBLIC')
    dns = {'DnsRecords': [{'Type': 'A', 'TTL': 30}]}
    service = api.create_service(Name='api', NamespaceId=ns['Id'], DnsConfig=dns)['Service']
    attrs = {'AWS_INSTANCE_IPV4': '127.0.0.1', 'AWS_INSTANCE_PORT': str(local_https.server_port)}
    for iid, attributes in [('a', attrs), ('b', {'AWS_INSTANCE_IPV4': '127.0.0.1'})]:
        operation(api, api.register_instance(ServiceId=service['Id'], InstanceId=iid, Attributes=attributes))
    update = dict(Id=service['Id'], Service={'DnsConfig': dns, 'HealthCheckConfig': {
        'Type': 'HTTPS', 'ResourcePath': '/live', 'FailureThreshold': 1}})
    error('InvalidInput', api.update_service, **update)
    assert not r53.list_health_checks()['HealthChecks']
    assert 'HealthCheckConfig' not in api.get_service(Id=service['Id'])['Service']
    assert api.get_instances_health_status(ServiceId=service['Id'])['Status'] == {'a': 'UNKNOWN', 'b': 'UNKNOWN'}
    operation(api, api.register_instance(ServiceId=service['Id'], InstanceId='b', Attributes=attrs))
    operation(api, api.update_service(**update))
    checks = r53.list_health_checks()['HealthChecks']
    assert len(checks) == 2
    for check in checks:
        wait_health(r53, check['Id'], True)
    assert {path for path, _ in local_https.requests} == {'/live'}


def test_managed_health_recovers_on_schedule_without_reregistration(emulator, name, local_http):
    _, endpoint, _ = emulator()
    api, r53 = client(endpoint), route53(endpoint)
    ns = namespace(api, name)
    service = api.create_service(Name='worker', NamespaceId=ns['Id'],
                                 HealthCheckConfig={'Type': 'HTTP', 'FailureThreshold': 1})['Service']
    local_http.status = 503
    operation(api, api.register_instance(ServiceId=service['Id'], InstanceId='one',
                                         Attributes={'AWS_INSTANCE_IPV4': '127.0.0.1',
                                                     'AWS_INSTANCE_PORT': str(local_http.server_port)}))
    check, = r53.list_health_checks()['HealthChecks']
    assert check['HealthCheckConfig']['RequestInterval'] == 30
    wait_health(r53, check['Id'], False)
    args = dict(NamespaceName=name, ServiceName='worker')
    assert not api.discover_instances(**args)['Instances']
    assert api.discover_instances(**args, HealthStatus='UNHEALTHY')['Instances'][0]['InstanceId'] == 'one'
    local_http.status = 200
    wait_health(r53, check['Id'], True, timeout=40)
    assert api.discover_instances(**args)['Instances'][0]['HealthStatus'] == 'HEALTHY'
    assert set(local_http.paths) == {'/'}


def test_managed_check_replacement_and_failed_registration_preserve_ownership(emulator, name, local_http):
    _, endpoint, _ = emulator()
    api, r53 = client(endpoint), route53(endpoint)
    ns = namespace(api, name)
    service = api.create_service(Name='worker', NamespaceId=ns['Id'],
                                 HealthCheckConfig={'Type': 'TCP', 'FailureThreshold': 1})['Service']
    key = dict(ServiceId=service['Id'], InstanceId='one')
    with socket.socket() as closed:
        closed.bind(('127.0.0.1', 0))
        attrs = {'AWS_INSTANCE_IPV4': '127.0.0.1', 'AWS_INSTANCE_PORT': str(closed.getsockname()[1])}
        operation(api, api.register_instance(**key, Attributes=attrs))
        check, = r53.list_health_checks()['HealthChecks']
        wait_health(r53, check['Id'], False)
        operation(api, api.register_instance(**key, Attributes={**attrs, 'color': 'blue'}))
        assert api.get_instances_health_status(ServiceId=service['Id'])['Status'] == {'one': 'UNHEALTHY'}
        error('InvalidInput', api.register_instance, **key, Attributes={'AWS_INSTANCE_PORT': '80'})
        assert r53.list_health_checks()['HealthChecks'] == [check]
        assert api.get_instance(**key)['Instance']['Attributes']['color'] == 'blue'
        attrs['AWS_INSTANCE_PORT'] = str(local_http.server_port)
        operation(api, api.register_instance(**key, Attributes=attrs))
        updated, = r53.list_health_checks()['HealthChecks']
        assert updated['Id'] == check['Id'] and updated['HealthCheckVersion'] == 2
        assert updated['HealthCheckConfig']['Port'] == local_http.server_port
        wait_health(r53, updated['Id'], True)
        assert api.get_instances_health_status(ServiceId=service['Id'])['Status'] == {'one': 'HEALTHY'}
