import datetime as dt
import time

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
