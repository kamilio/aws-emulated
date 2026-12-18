import datetime as dt
import time

from test_launch_templates import error
from test_route53 import change, client, record
from test_route53_dns import query, start, values
from test_route53_health import alarm, cloudwatch, create, healthy
from test_route53_weighted import weighted


def failover(name, identifier, role, address):
    return dict(record(name, values=(address,)), SetIdentifier=identifier, Failover=role)


def test_failover_metric_health_udp_tcp_test_answer_recovery_and_restart(emulator):
    process, endpoint, _, host, port = start(emulator)
    api, cw = client(endpoint), cloudwatch(endpoint)
    zone = api.create_hosted_zone(Name='failover.test', CallerReference='health')['HostedZone']['Id']
    name = 'app.failover.test'
    # The preceding hour avoids a minute boundary aging the sample out.
    timestamp = dt.datetime.fromtimestamp(int(time.time() // 3600) * 3600 - 30, dt.timezone.utc)
    for alarm_name, value in [('available', 0), ('unavailable', 10)]:
        alarm(cw, name=alarm_name, Period=3600)
        cw.put_metric_data(Namespace='HealthTests', MetricData=[
            dict(MetricName=alarm_name, Timestamp=timestamp, Value=value)])
    primary_check = create(api, reference='primary', name='available')['Id']
    secondary_check = create(api, reference='secondary', name='available')['Id']
    primary = dict(failover(name, 'z-primary', 'PRIMARY', '192.0.2.1'), HealthCheckId=primary_check)
    secondary = dict(failover(name, 'a-secondary', 'SECONDARY', '192.0.2.2'), HealthCheckId=secondary_check)
    change(api, zone, ('CREATE', secondary), ('CREATE', primary))
    stored = [dict(secondary, Name=name + '.'), dict(primary, Name=name + '.')]

    def answers(address):
        for _ in range(4):
            for tcp in [False, True]:
                assert values(query(host, port, name, tcp=tcp)) == {address}
            response = api.test_dns_answer(HostedZoneId=zone, RecordName=name, RecordType='A')
            assert response['ResponseCode'] == 'NOERROR'
            assert response['RecordData'] == [address]

    # Both unhealthy fail open to the primary, and a healthy primary always wins.
    for primary_ok, secondary_ok, address in [
            (True, True, '192.0.2.1'), (True, False, '192.0.2.1'),
            (False, False, '192.0.2.1'), (False, True, '192.0.2.2')]:
        for identifier, available in [(primary_check, primary_ok), (secondary_check, secondary_ok)]:
            api.update_health_check(HealthCheckId=identifier, AlarmIdentifier=dict(
                Name='available' if available else 'unavailable', Region='us-east-1'))
            assert healthy(api, identifier) is available
        answers(address)

    checks = [api.get_health_check(HealthCheckId=identifier)['HealthCheck']
              for identifier in [primary_check, secondary_check]]
    process.terminate()
    process.wait(timeout=10)
    _, _, _, host, port = start(emulator)
    assert [r for r in api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
            if r['Name'] == name + '.'] == stored
    assert [api.get_health_check(HealthCheckId=identifier)['HealthCheck']
            for identifier in [primary_check, secondary_check]] == checks
    assert not healthy(api, primary_check) and healthy(api, secondary_check)
    answers('192.0.2.2')

    # An unchecked secondary is available even when its former check is unhealthy.
    unchecked = {k: v for k, v in secondary.items() if k != 'HealthCheckId'}
    error('InvalidChangeBatch', lambda: change(api, zone, ('DELETE', unchecked)))
    error('InvalidChangeBatch', lambda: change(api, zone,
        ('DELETE', dict(secondary, HealthCheckId=primary_check))))
    answers('192.0.2.2')
    change(api, zone, ('UPSERT', unchecked))
    api.update_health_check(HealthCheckId=secondary_check,
                            AlarmIdentifier=dict(Name='unavailable', Region='us-east-1'))
    assert not healthy(api, secondary_check)
    answers('192.0.2.2')
    api.update_health_check(HealthCheckId=primary_check,
                            AlarmIdentifier=dict(Name='available', Region='us-east-1'))
    assert healthy(api, primary_check)
    answers('192.0.2.1')
    change(api, zone, ('UPSERT', secondary))
    answers('192.0.2.1')


def test_failover_crud_pagination_exact_delete_and_batch_rollback(emulator):
    _, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='failover.test', CallerReference='crud')['HostedZone']['Id']
    name = 'app.failover.test'
    primary = failover(name, 'z-primary', 'PRIMARY', '192.0.2.1')
    secondary = failover(name, 'a-secondary', 'SECONDARY', '192.0.2.2')
    change(api, zone, ('CREATE', primary), ('CREATE', secondary))
    pages = list(api.get_paginator('list_resource_record_sets').paginate(
        HostedZoneId=zone, PaginationConfig={'PageSize': '1'}))
    rows = [row for page in pages for row in page['ResourceRecordSets']]
    assert [r for r in rows if r['Name'] == name + '.'] == [
        dict(secondary, Name=name + '.'), dict(primary, Name=name + '.')]
    first = api.list_resource_record_sets(HostedZoneId=zone, StartRecordName=name,
                                          StartRecordType='A', MaxItems='1')
    assert first['IsTruncated']
    assert first['ResourceRecordSets'] == [dict(secondary, Name=name + '.')]
    assert first['NextRecordName'] == name + '.'
    assert first['NextRecordType'] == 'A'
    assert first['NextRecordIdentifier'] == 'z-primary'
    resumed = api.list_resource_record_sets(
        HostedZoneId=zone, StartRecordName=first['NextRecordName'],
        StartRecordType=first['NextRecordType'], StartRecordIdentifier=first['NextRecordIdentifier'], MaxItems='1')
    assert resumed['ResourceRecordSets'] == [dict(primary, Name=name + '.')]

    marker = record('marker.failover.test')
    for action, invalid in [
            ('CREATE', primary),
            ('CREATE', dict(primary, SetIdentifier='another-primary')),
            ('CREATE', dict(secondary, SetIdentifier='another-secondary')),
            ('UPSERT', dict(primary, Failover='SECONDARY')),
            ('UPSERT', record(name)),
            ('CREATE', weighted(name, 'weighted', 1, '192.0.2.3')),
            ('UPSERT', dict(primary, Weight=1)),
            ('DELETE', dict(primary, Failover='SECONDARY')),
            ('DELETE', dict(primary, TTL=primary['TTL'] + 1)),
            ('DELETE', dict(primary, ResourceRecords=[{'Value': '192.0.2.99'}]))]:
        error('InvalidChangeBatch', lambda: change(api, zone, ('CREATE', marker), (action, invalid)))
        assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == rows
        assert values(query(host, port, name)) == {'192.0.2.1'}

    updated = dict(primary, TTL=120, ResourceRecords=[{'Value': '192.0.2.9'}])
    change(api, zone, ('UPSERT', updated))
    assert values(query(host, port, name)) == {'192.0.2.9'}
    error('InvalidChangeBatch', lambda: change(api, zone, ('DELETE', primary)))
    stored = [r for r in api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
              if r['Name'] == name + '.']
    assert stored == [dict(secondary, Name=name + '.'), dict(updated, Name=name + '.')]
    change(api, zone, *[('DELETE', row) for row in stored])
    change(api, zone, *[('CREATE', row) for row in stored])
    assert values(query(host, port, name)) == {'192.0.2.9'}
    change(api, zone, ('DELETE', dict(updated, Name=name.upper() + '.')))
    assert values(query(host, port, name)) == {'192.0.2.2'}
    change(api, zone, ('DELETE', secondary))
    api.delete_hosted_zone(Id=zone)


def test_failover_wildcard_ipv6_and_cname_follow_health(emulator):
    _, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='dual.test', CallerReference='dual')['HostedZone']['Id']
    alarm(cloudwatch(endpoint))
    check = create(api, Disabled=True, Inverted=True)['Id']
    rows = []
    for role, number in [('PRIMARY', 1), ('SECONDARY', 2)]:
        target = f'node{number}.dual.test.'
        rows.append(record(target, values=[f'192.0.2.{number}']))
        for name, kind, data in [('*.pool.dual.test', 'AAAA', [f'2001:db8::{number}', f'2001:db8::{number}0']),
                                 ('app.dual.test', 'CNAME', [target])]:
            row = dict(record(name, kind, data), Failover=role, SetIdentifier=role)
            if role == 'PRIMARY':
                row['HealthCheckId'] = check
            rows.append(row)
    change(api, zone, *(('CREATE', row) for row in rows))
    for number in [2, 1]:
        if number == 1:
            api.update_health_check(HealthCheckId=check, Inverted=False)
        for tcp in [False, True]:
            assert values(query(host, port, 'node.pool.dual.test', 'AAAA', tcp=tcp)) == {
                f'2001:db8::{number}', f'2001:db8::{number}0'}
            assert values(query(host, port, 'app.dual.test', tcp=tcp)) == {
                f'node{number}.dual.test.', f'192.0.2.{number}'}


def test_nested_calculated_health_routes_live_dns_and_survives_restart(emulator):
    process, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    alarm(cloudwatch(endpoint))
    zone = api.create_hosted_zone(Name='quorum.test', CallerReference='quorum')['HostedZone']['Id']
    name = 'api.quorum.test'
    children = [create(api, reference=f'worker-{i}', InsufficientDataHealthStatus='Healthy')['Id']
                for i in range(3)]
    quorum = api.create_health_check(CallerReference='quorum', HealthCheckConfig=dict(
        Type='CALCULATED', ChildHealthChecks=children, HealthThreshold=2))['HealthCheck']['Id']
    parent = api.create_health_check(CallerReference='parent', HealthCheckConfig=dict(
        Type='CALCULATED', ChildHealthChecks=[quorum], HealthThreshold=1))['HealthCheck']['Id']
    primary = dict(failover(name, 'primary', 'PRIMARY', '192.0.2.1'), HealthCheckId=parent)
    secondary = failover(name, 'secondary', 'SECONDARY', '192.0.2.2')
    change(api, zone, ('CREATE', primary), ('CREATE', secondary))

    def answers(address):
        for tcp in (False, True):
            assert values(query(host, port, name, tcp=tcp)) == {address}
        assert api.test_dns_answer(HostedZoneId=zone, RecordName=name, RecordType='A')['RecordData'] == [address]

    answers('192.0.2.1')
    api.update_health_check(HealthCheckId=children[0], InsufficientDataHealthStatus='Unhealthy')
    answers('192.0.2.1')
    api.update_health_check(HealthCheckId=children[1], InsufficientDataHealthStatus='Unhealthy')
    answers('192.0.2.2')
    process.terminate()
    process.wait(timeout=10)
    _, _, _, host, port = start(emulator)
    answers('192.0.2.2')
    api.update_health_check(HealthCheckId=quorum, HealthThreshold=1)
    answers('192.0.2.1')
    api.update_health_check(HealthCheckId=parent, Inverted=True)
    answers('192.0.2.2')
