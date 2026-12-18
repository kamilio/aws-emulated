"""Managed checks cross the standalone Cloud Map and Route 53 processes."""
import socket
import sqlite3

import pytest
import requests

from test_cloudmap_independent import operation, proxy
from test_discovered_logs import services, until
from test_launch_templates import error
from test_route53 import client as route53
from test_route53_dns import query, values
from test_route53_local_health import local_http, wait_health
from test_servicediscovery import client


@pytest.mark.parametrize('kind', ['HTTP', 'DNS_PUBLIC'])
def test_remote_managed_health_lifecycle(services, local_http, kind):
    rp, re, _ = services('route53', '--dns-account', '111122223333', '--dns-bind', '127.0.0.1:0')
    cp, ce, _ = services('servicediscovery')
    api = client(ce, key='111122223333')
    r53 = route53(re, key='111122223333')
    host, port = requests.get(re + '/health', timeout=5).json()['dns_address'].rsplit(':', 1)
    create = api.create_http_namespace if kind == 'HTTP' else api.create_public_dns_namespace
    nid = operation(api, create(Name='remote-health.test'))['Targets']['NAMESPACE']
    ns = api.get_namespace(Id=nid)['Namespace']
    dns = {'DnsConfig': {'DnsRecords': [{'Type': 'A', 'TTL': 30}, {'Type': 'AAAA', 'TTL': 30}]}} if kind == 'DNS_PUBLIC' else {}
    config = {'Type': 'HTTP', 'ResourcePath': '/ready', 'FailureThreshold': 1}
    svc = api.create_service(Name='api', NamespaceId=nid, HealthCheckConfig=config, **dns)['Service']
    discovery = dict(NamespaceName=ns['Name'], ServiceName='api')
    with socket.socket() as closed:
        closed.bind(('127.0.0.1', 0))
        for iid, probe_port in [('live', local_http.server_port), ('closed', closed.getsockname()[1])]:
            operation(api, api.register_instance(ServiceId=svc['Id'], InstanceId=iid, Attributes={
                'AWS_INSTANCE_IPV4': '127.0.0.1',
                'AWS_INSTANCE_IPV6': '::1' if iid == 'live' else '2001:db8::2',
                'AWS_INSTANCE_PORT': str(probe_port)}))
        checks = r53.list_health_checks()['HealthChecks']
        assert len(checks) == 2
        identifiers = {}
        for check in checks:
            probe = check['HealthCheckConfig']
            iid = 'live' if probe['Port'] == local_http.server_port else 'closed'
            identifiers[iid] = check['Id']
            assert probe['IPAddress'] == '127.0.0.1'
            assert probe['Port'] == (local_http.server_port if iid == 'live' else closed.getsockname()[1])
            assert probe['Type'] == 'HTTP' and probe['ResourcePath'] == '/ready'
            assert probe['FailureThreshold'] == 1
            assert check['LinkedService']['ServicePrincipal'] == 'servicediscovery.amazonaws.com'
            wait_health(r53, check['Id'], iid == 'live')
        assert set(identifiers) == {'live', 'closed'}
        until(lambda: api.get_instances_health_status(ServiceId=svc['Id'])['Status'] == {
            'live': 'HEALTHY', 'closed': 'UNHEALTHY'})
        until(lambda: [row['InstanceId'] for row in api.discover_instances(**discovery)['Instances']] == ['live'])
        assert {row['InstanceId'] for row in api.discover_instances(**discovery, HealthStatus='ALL')['Instances']} == {'live', 'closed'}
        assert '/ready' in local_http.paths
        assert route53(re).list_health_checks()['HealthChecks'] == []
        assert client(ce).list_namespaces()['Namespaces'] == []
        error('NoSuchHealthCheck', route53(re).get_health_check, HealthCheckId=identifiers['live'])
        if kind == 'DNS_PUBLIC':
            zone = ns['Properties']['DnsProperties']['HostedZoneId']
            records = [row for row in r53.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] if row['Type'] in ('A', 'AAAA')]
            assert len(records) == 4
            for iid, identifier in identifiers.items():
                owned = [row for row in records if row['SetIdentifier'] == iid]
                assert {row['Type'] for row in owned} == {'A', 'AAAA'}
                assert {row['HealthCheckId'] for row in owned} == {identifier}
            until(lambda: values(query(host, int(port), 'api.' + ns['Name'], 'AAAA')) == {'::1'})

        # Queue cleanup while its owner is unavailable, then restart both services.
        rp.kill(); rp.wait(timeout=15)
        pending = api.deregister_instance(ServiceId=svc['Id'], InstanceId='closed')
        assert api.get_operation(OperationId=pending['OperationId'])['Operation']['Status'] == 'PENDING'
        cp.kill(); cp.wait(timeout=15)
        services('servicediscovery')
        services('route53', '--dns-account', '111122223333', '--dns-bind', f'{host}:{port}')
        operation(api, pending)
        assert [row['Id'] for row in r53.list_health_checks()['HealthChecks']] == [identifiers['live']]
        error('NoSuchHealthCheck', r53.get_health_check, HealthCheckId=identifiers['closed'])
        until(lambda: [row['InstanceId'] for row in api.discover_instances(**discovery)['Instances']] == ['live'])

        if kind == 'DNS_PUBLIC':
            config['ResourcePath'] = '/updated'
            operation(api, api.update_service(Id=svc['Id'], Service={**dns, 'HealthCheckConfig': config}))
            updated, = r53.list_health_checks()['HealthChecks']
            assert updated['Id'] == identifiers['live']
            assert updated['HealthCheckConfig']['ResourcePath'] == '/updated'
            wait_health(r53, updated['Id'], True)
            until(lambda: '/updated' in local_http.paths)
            operation(api, api.update_service(Id=svc['Id'], Service={**dns, 'Description': 'checks removed'}))
            assert 'HealthCheckConfig' not in api.get_service(Id=svc['Id'])['Service']
            assert r53.list_health_checks()['HealthChecks'] == []
            records = [row for row in r53.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] if row['Type'] in ('A', 'AAAA')]
            assert len(records) == 2 and all('HealthCheckId' not in row for row in records)
        operation(api, api.deregister_instance(ServiceId=svc['Id'], InstanceId='live'))
    api.delete_service(Id=svc['Id'])
    operation(api, api.delete_namespace(Id=nid))
    assert r53.list_health_checks()['HealthChecks'] == []
    assert r53.list_hosted_zones()['HostedZones'] == []


def test_remote_health_rolls_back_failed_replacement_and_recovers(services, local_http):
    _, owner, _ = services('route53')
    _, source, _ = services('servicediscovery')
    api, r53 = client(source), route53(owner)
    nid = operation(api, api.create_http_namespace(Name='scheduled'))['Targets']['NAMESPACE']
    svc = api.create_service(Name='worker', NamespaceId=nid,
                             HealthCheckConfig={'Type': 'HTTP', 'FailureThreshold': 1})['Service']
    local_http.status = 503
    key = dict(ServiceId=svc['Id'], InstanceId='one')
    attrs = {'AWS_INSTANCE_IPV4': '127.0.0.1', 'AWS_INSTANCE_PORT': str(local_http.server_port)}
    operation(api, api.register_instance(**key, Attributes=attrs))
    check, = r53.list_health_checks()['HealthChecks']
    wait_health(r53, check['Id'], False)
    args = dict(NamespaceName='scheduled', ServiceName='worker')
    until(lambda: not api.discover_instances(**args)['Instances'])
    result = api.register_instance(**key, Attributes={'AWS_INSTANCE_IPV4': '127.0.0.1'})
    assert operation(api, result, 'FAIL')['ErrorCode'] == 'InvalidInput'
    assert api.get_instance(**key)['Instance']['Attributes'] == attrs
    assert r53.list_health_checks()['HealthChecks'] == [check]
    assert api.get_instances_health_status(ServiceId=svc['Id'])['Status'] == {'one': 'UNHEALTHY'}
    local_http.status = 200
    until(lambda: api.get_instances_health_status(ServiceId=svc['Id'])['Status'] == {'one': 'HEALTHY'}, timeout=40)
    assert api.discover_instances(**args)['Instances'][0]['InstanceId'] == 'one'
    operation(api, api.deregister_instance(**key))
    assert r53.list_health_checks()['HealthChecks'] == []


def test_removing_remote_checks_restores_all_dns_answers(services, local_http):
    _, owner, _ = services('route53', '--dns-bind', '127.0.0.1:0')
    _, source, _ = services('servicediscovery')
    host, port = requests.get(owner + '/health', timeout=5).json()['dns_address'].rsplit(':', 1)
    api, r53 = client(source), route53(owner)
    nid = operation(api, api.create_public_dns_namespace(Name='restore.test'))['Targets']['NAMESPACE']
    dns = {'DnsRecords': [{'Type': 'AAAA', 'TTL': 30}]}
    svc = api.create_service(Name='api', NamespaceId=nid, DnsConfig=dns,
                             HealthCheckConfig={'Type': 'HTTP', 'FailureThreshold': 1})['Service']
    with socket.socket() as closed:
        closed.bind(('127.0.0.1', 0))
        for iid, probe_port in [('1', local_http.server_port), ('2', closed.getsockname()[1])]:
            operation(api, api.register_instance(ServiceId=svc['Id'], InstanceId=iid, Attributes={
                'AWS_INSTANCE_IPV4': '127.0.0.1', 'AWS_INSTANCE_IPV6': '2001:db8::' + iid,
                'AWS_INSTANCE_PORT': str(probe_port)}))
        until(lambda: api.get_instances_health_status(ServiceId=svc['Id'])['Status'] == {
            '1': 'HEALTHY', '2': 'UNHEALTHY'})
        assert values(query(host, int(port), 'api.restore.test', 'AAAA')) == {'2001:db8::1'}
        operation(api, api.update_service(Id=svc['Id'], Service={'DnsConfig': dns}))
        assert not r53.list_health_checks()['HealthChecks']
        assert values(query(host, int(port), 'api.restore.test', 'AAAA')) == {'2001:db8::1', '2001:db8::2'}


def test_check_receipt_replay_and_late_refresh(services, tmp_path, local_http):
    _, owner, _ = services('route53')
    _, source, database = services('servicediscovery')
    api, r53 = client(source), route53(owner)
    nid = operation(api, api.create_http_namespace(Name='replay'))['Targets']['NAMESPACE']
    svc = api.create_service(Name='worker', NamespaceId=nid,
                             HealthCheckConfig={'Type': 'TCP', 'FailureThreshold': 1})['Service']
    key = dict(ServiceId=svc['Id'], InstanceId='one')
    with socket.socket() as closed:
        closed.bind(('127.0.0.1', 0))
        attrs = {'AWS_INSTANCE_IPV4': '127.0.0.1', 'AWS_INSTANCE_PORT': str(closed.getsockname()[1])}
        with proxy(services, tmp_path, lose=True) as (_, _, calls):
            operation(api, api.register_instance(**key, Attributes=attrs))
            mutations = [call for call in calls if call.get('Action') == 'HEALTH']
            assert len(mutations) >= 2 and mutations[0] == mutations[1]
        check, = r53.list_health_checks()['HealthChecks']
        wait_health(r53, check['Id'], False)
        until(lambda: api.get_instances_health_status(ServiceId=svc['Id'])['Status'] == {'one': 'UNHEALTHY'})
        with proxy(services, tmp_path, delay=True) as (accepted, release, calls):
            assert accepted.wait(3) and set(calls[0]) == {'NamespaceArn'}
            attrs['AWS_INSTANCE_PORT'] = str(local_http.server_port)
            operation(api, api.register_instance(**key, Attributes=attrs))
            wait_health(r53, check['Id'], True)
            assert api.get_instances_health_status(ServiceId=svc['Id'])['Status'] == {'one': 'HEALTHY'}
            # Detect stale writes even if the next scheduled poll would repair them.
            with sqlite3.connect(database) as db:
                db.executescript("""
                    CREATE TABLE observed(health TEXT);
                    CREATE TRIGGER watch_health AFTER UPDATE OF health ON discovery_instances
                    BEGIN INSERT INTO observed VALUES (new.health); END;
                """)
                release.set()
                until(lambda: len([c for c in calls if set(c) == {'NamespaceArn'}]) >= 2)
                assert db.execute("SELECT * FROM observed WHERE health='UNHEALTHY'").fetchall() == []
            updated, = r53.list_health_checks()['HealthChecks']
            assert updated['Id'] == check['Id'] and updated['HealthCheckVersion'] == 2
