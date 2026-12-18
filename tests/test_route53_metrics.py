import datetime as dt
import time

import pytest

from test_discovered_logs import services
from test_route53 import change, client
from test_route53_dns import query, start, values
from test_route53_failover import failover
from test_route53_health import cloudwatch
from test_route53_local_health import local_http, wait_health
from test_route53_local_https import local_https


def points(api, name, dimensions):
    now = dt.datetime.now(dt.timezone.utc)
    return api.get_metric_statistics(
        Namespace='AWS/Route53', MetricName=name, Dimensions=dimensions,
        StartTime=now - dt.timedelta(minutes=5), EndTime=now + dt.timedelta(minutes=1),
        Period=60, Statistics=['Minimum', 'Maximum', 'SampleCount'])['Datapoints']


def wait_points(api, name, dimensions):
    deadline = time.monotonic() + 10
    while True:
        result = points(api, name, dimensions)
        if result:
            return result
        assert time.monotonic() < deadline, (name, dimensions)
        time.sleep(0.05)


@pytest.mark.parametrize('kind,fixture,timings', [
    ('TCP', 'local_http', ['ConnectionTime']),
    ('HTTP', 'local_http', ['ConnectionTime', 'TimeToFirstByte']),
    ('HTTPS', 'local_https', ['ConnectionTime', 'TimeToFirstByte', 'SSLHandshakeTime']),
])
def test_latency_metrics_by_health_check_and_checker_region(emulator, request, kind, fixture, timings):
    server = request.getfixturevalue(fixture)
    _, endpoint, _ = emulator()
    api, cw = client(endpoint, region='eu-west-1'), cloudwatch(endpoint, 'us-east-1')
    regions = ['us-east-1', 'us-west-1', 'eu-west-1']
    identifier = api.create_health_check(CallerReference=kind, HealthCheckConfig=dict(
        Type=kind, IPAddress='127.0.0.1', Port=server.server_port,
        RequestInterval=30, FailureThreshold=1, MeasureLatency=True,
        Regions=regions))['HealthCheck']['Id']
    dimensions = [dict(Name='HealthCheckId', Value=identifier)]
    for name, expected in [('HealthCheckStatus', 1), ('HealthCheckPercentageHealthy', 100)]:
        for point in wait_points(cw, name, dimensions):
            assert point['Minimum'] == point['Maximum'] == expected
    for name in timings:
        for selected in [dimensions] + [dimensions + [dict(Name='Region', Value=region)]
                                        for region in regions]:
            for point in wait_points(cw, name, selected):
                assert 0 <= point['Minimum'] <= point['Maximum']
                assert point['Unit'] == 'Milliseconds'
                assert point['SampleCount'] == (len(regions) if selected == dimensions else 1)
        assert points(cw, name, dimensions + [dict(Name='Region', Value='sa-east-1')]) == []
    metrics = cw.list_metrics(Namespace='AWS/Route53', Dimensions=dimensions)['Metrics']
    assert {metric['MetricName'] for metric in metrics} == {
        'HealthCheckStatus', 'HealthCheckPercentageHealthy', *timings}
    assert cloudwatch(endpoint, 'eu-west-1').list_metrics(
        Namespace='AWS/Route53', Dimensions=dimensions)['Metrics'] == []


def test_latency_defaults_off_for_failed_http_check(emulator, local_http):
    local_http.status = 503
    _, endpoint, _ = emulator()
    api, cw = client(endpoint), cloudwatch(endpoint)
    identifier = api.create_health_check(CallerReference='failed', HealthCheckConfig=dict(
        Type='HTTP', IPAddress='127.0.0.1', Port=local_http.server_port,
        RequestInterval=10, FailureThreshold=1))['HealthCheck']['Id']
    dimensions = [dict(Name='HealthCheckId', Value=identifier)]
    for name in ['HealthCheckStatus', 'HealthCheckPercentageHealthy']:
        for point in wait_points(cw, name, dimensions):
            assert point['Minimum'] == point['Maximum'] == 0
    metrics = cw.list_metrics(Namespace='AWS/Route53', Dimensions=dimensions)['Metrics']
    assert {metric['MetricName'] for metric in metrics} == {
        'HealthCheckStatus', 'HealthCheckPercentageHealthy'}
    for name in ['ConnectionTime', 'TimeToFirstByte', 'SSLHandshakeTime']:
        assert points(cw, name, dimensions) == []


@pytest.mark.parametrize('successes', [1, 2])
def test_independent_checker_results_and_aggregate_health(emulator, local_http, successes):
    local_http.status = lambda: 200 if (len(local_http.paths) - 1) % 8 < successes else 503
    _, endpoint, _, host, port = start(emulator)
    api, cw = client(endpoint), cloudwatch(endpoint)
    identifier = api.create_health_check(CallerReference='mixed', HealthCheckConfig=dict(
        Type='HTTP', IPAddress='127.0.0.1', Port=local_http.server_port,
        RequestInterval=30, FailureThreshold=1))['HealthCheck']['Id']
    dimensions = [dict(Name='HealthCheckId', Value=identifier)]
    for name, expected in [('HealthCheckStatus', int(successes / 8 > 0.18)),
                           ('HealthCheckPercentageHealthy', successes / 8 * 100)]:
        for point in wait_points(cw, name, dimensions):
            assert point['Minimum'] == point['Maximum'] == expected
    observations = api.get_health_check_status(
        HealthCheckId=identifier)['HealthCheckObservations']
    assert len(observations) == 8
    assert {item['Region'] for item in observations} == set(
        api.meta.service_model.shape_for('HealthCheckRegion').enum)
    assert sum(item['StatusReport']['Status'].startswith('Success:')
               for item in observations) == successes
    failures = [item for item in observations
                if not item['StatusReport']['Status'].startswith('Success:')]
    assert all('HTTP 503' in item['StatusReport']['Status'] for item in failures)
    last_failures = api.get_health_check_last_failure_reason(
        HealthCheckId=identifier)['HealthCheckObservations']
    assert {item['Region']: item for item in last_failures} == {
        item['Region']: item for item in failures}
    assert local_http.paths == ['/'] * 8
    zone = api.create_hosted_zone(Name='mixed.test', CallerReference='mixed')['HostedZone']['Id']
    name = 'app.mixed.test'
    change(api, zone,
           ('CREATE', dict(failover(name, 'primary', 'PRIMARY', '192.0.2.1'), HealthCheckId=identifier)),
           ('CREATE', failover(name, 'secondary', 'SECONDARY', '192.0.2.2')))
    for tcp in (False, True):
        assert values(query(host, port, name, tcp=tcp)) == {'192.0.2.1' if successes == 2 else '192.0.2.2'}


def test_pending_latency_survives_restart_before_cloudwatch_starts(services, local_http):
    process, endpoint, _ = services('route53')
    api = client(endpoint)
    check = api.create_health_check(CallerReference='pending', HealthCheckConfig=dict(
        Type='HTTP', IPAddress='127.0.0.1', Port=local_http.server_port,
        RequestInterval=30, FailureThreshold=1, MeasureLatency=True))['HealthCheck']
    identifier = check['Id']
    wait_health(api, identifier, True)
    api.delete_health_check(HealthCheckId=identifier)
    process.terminate()
    assert process.wait(timeout=10) == 0
    _, destination, _ = services('cloudwatch')
    services('route53')
    cw = cloudwatch(destination)
    dimensions = [dict(Name='HealthCheckId', Value=identifier)]
    assert wait_points(cw, 'TimeToFirstByte', dimensions)[0]['Minimum'] > 0
    assert wait_points(cw, 'HealthCheckStatus', dimensions)[0]['Minimum'] == 1
    assert local_http.paths == ['/'] * 8
