import datetime as dt
import time

from test_launch_templates import error
from test_route53 import change, client
from test_route53_dns import query, start, values
from test_route53_health import alarm, cloudwatch, create, healthy
from test_route53_weighted import weighted


def test_weighted_metric_health_zero_fallback_fail_open_recovery_and_restart(emulator):
    process, endpoint, _, host, port = start(emulator)
    api, cw = client(endpoint), cloudwatch(endpoint)
    zone = api.create_hosted_zone(Name='weighted-health.test', CallerReference='weighted-health')['HostedZone']['Id']
    name = 'app.weighted-health.test'
    # Use the preceding hour so a minute boundary cannot age out the metric.
    timestamp = dt.datetime.fromtimestamp(int(time.time() // 3600) * 3600 - 30, dt.timezone.utc)
    for alarm_name, value in [('available', 0), ('unavailable', 10)]:
        alarm(cw, name=alarm_name, Period=3600)
        cw.put_metric_data(Namespace='HealthTests', MetricData=[
            dict(MetricName=alarm_name, Timestamp=timestamp, Value=value)])
    positive_check = create(api, reference='positive', name='available')['Id']
    zero_check = create(api, reference='zero', name='available')['Id']
    positive = dict(weighted(name, 'positive', 10, '192.0.2.1'), HealthCheckId=positive_check)
    zero = dict(weighted(name, 'zero', 0, '192.0.2.2'), HealthCheckId=zero_check)
    change(api, zone, ('CREATE', positive), ('CREATE', zero))
    stored = [r for r in api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
              if r['Name'] == name + '.']
    assert stored == [dict(positive, Name=name + '.'), dict(zero, Name=name + '.')]

    def answers(address):
        for _ in range(8):
            for tcp in [False, True]:
                assert values(query(host, port, name, tcp=tcp)) == {address}
            answer = api.test_dns_answer(HostedZoneId=zone, RecordName=name, RecordType='A')
            assert answer['ResponseCode'] == 'NOERROR'
            assert answer['RecordData'] == [address]

    assert healthy(api, positive_check) and healthy(api, zero_check)
    answers('192.0.2.1')
    api.update_health_check(HealthCheckId=positive_check,
                            AlarmIdentifier=dict(Name='unavailable', Region='us-east-1'))
    assert not healthy(api, positive_check) and healthy(api, zero_check)
    answers('192.0.2.2')

    checks = [api.get_health_check(HealthCheckId=identifier)['HealthCheck']
              for identifier in [positive_check, zero_check]]
    process.terminate()
    process.wait(timeout=10)
    _, _, _, host, port = start(emulator)
    assert [r for r in api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
            if r['Name'] == name + '.'] == stored
    assert [api.get_health_check(HealthCheckId=identifier)['HealthCheck']
            for identifier in [positive_check, zero_check]] == checks
    assert not healthy(api, positive_check) and healthy(api, zero_check)
    answers('192.0.2.2')

    # All unhealthy fails open using the original weights: the zero stays excluded.
    api.update_health_check(HealthCheckId=zero_check,
                            AlarmIdentifier=dict(Name='unavailable', Region='us-east-1'))
    assert not healthy(api, positive_check) and not healthy(api, zero_check)
    answers('192.0.2.1')
    api.update_health_check(HealthCheckId=zero_check,
                            AlarmIdentifier=dict(Name='available', Region='us-east-1'))
    assert not healthy(api, positive_check) and healthy(api, zero_check)
    answers('192.0.2.2')
    api.update_health_check(HealthCheckId=positive_check,
                            AlarmIdentifier=dict(Name='available', Region='us-east-1'))
    assert healthy(api, positive_check) and healthy(api, zero_check)
    answers('192.0.2.1')

    # Listed records preserve health associations and can be deleted and recreated verbatim.
    change(api, zone, *[('DELETE', row) for row in stored])
    change(api, zone, *[('CREATE', row) for row in stored])
    assert [r for r in api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
            if r['Name'] == name + '.'] == stored
    answers('192.0.2.1')


def test_checked_weighted_batch_scope_exact_delete_and_orphan_cleanup(emulator):
    _, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    alarm(cloudwatch(endpoint))
    check = create(api, Disabled=True, Inverted=True)['Id']
    name = 'app.health-scope.test'
    checked = dict(weighted(name, 'primary', 5, '192.0.2.5'), HealthCheckId=check)
    backup = weighted(name, 'backup', 0, '192.0.2.6')
    for owner in [api, client(endpoint, key='222222222222')]:
        zone = owner.create_hosted_zone(Name='health-scope.test', CallerReference='scope')['HostedZone']['Id']
        invalid = dict(checked, HealthCheckId='missing') if owner is api else checked
        error('InvalidChangeBatch', lambda: change(owner, zone, ('CREATE', backup), ('CREATE', invalid)))
        assert not any(row['Name'] == name + '.' for row in
                       owner.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'])
        if owner is api:
            local = zone
    change(api, local, ('CREATE', checked), ('CREATE', backup))
    assert values(query(host, port, name)) == {'192.0.2.6'}
    error('InvalidChangeBatch', lambda: change(api, local, ('DELETE', dict(checked, HealthCheckId='wrong'))))
    error('InvalidChangeBatch', lambda: change(api, local, ('UPSERT', dict(checked, HealthCheckId='missing'))))
    assert values(query(host, port, name)) == {'192.0.2.6'}
    api.delete_health_check(HealthCheckId=check)
    # AWS leaves dangling status unspecified. Local DNS treats the missing check as healthy.
    assert values(query(host, port, name)) == {'192.0.2.5'}
    change(api, local, ('DELETE', checked))
    assert values(query(host, port, name)) == {'192.0.2.6'}


def test_all_zero_wildcard_health_and_alias_reselection(emulator):
    _, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='health-alias.test', CallerReference='alias')['HostedZone']['Id']
    alarm(cloudwatch(endpoint))
    check = create(api, Disabled=True, Inverted=True)['Id']
    wildcard = '*.pool.health-alias.test'
    first = weighted(wildcard, 'first', 0, '192.0.2.1')
    second = weighted(wildcard, 'second', 0, '192.0.2.2')
    alias = dict(Name='app.health-alias.test', Type='A', AliasTarget=dict(
        HostedZoneId=zone.split('/')[-1], DNSName='worker.pool.health-alias.test', EvaluateTargetHealth=False))
    change(api, zone, ('CREATE', dict(first, HealthCheckId=check)), ('CREATE', second), ('CREATE', alias))

    def answers(address):
        for name in [alias['Name'], alias['AliasTarget']['DNSName']]:
            for _ in range(12):
                assert values(query(host, port, name)) == {address}

    answers('192.0.2.2')
    change(api, zone, ('UPSERT', first), ('UPSERT', dict(second, HealthCheckId=check)))
    answers('192.0.2.1')
