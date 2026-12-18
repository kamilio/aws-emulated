import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from test_launch_templates import error
from test_route53 import change, client, record
from test_route53_dns import query, start, values
from test_route53_failover import failover


@pytest.fixture
def local_http():
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.server.paths.append(self.path)
            self.server.host = self.headers["Host"]
            if self.path == '/slow':
                self.server.started.set()
                self.server.release.wait(timeout=5)
            status = self.server.status
            self.send_response(status() if callable(status) else status)
            self.end_headers()
            self.wfile.write(self.server.body)

        def log_message(self, *args):
            pass

    class Server(HTTPServer):
        request_queue_size = 32

    server = Server(('127.0.0.1', 0), Handler)
    server.status = 200
    server.body = b'service ready'
    server.paths = []
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def create(api, server, kind):
    config = dict(Type=kind, IPAddress='127.0.0.1', Port=server.server_port,
                  RequestInterval=10, FailureThreshold=1)
    if kind != 'TCP':
        config['ResourcePath'] = '/health?probe=route53'
    if kind == 'HTTP_STR_MATCH':
        config['SearchString'] = 'ready'
    return api.create_health_check(CallerReference=kind,
                                  HealthCheckConfig=config)['HealthCheck']['Id']


def wait_health(api, identifier, expected, timeout=5):
    deadline = time.monotonic() + timeout
    while True:
        observations = api.get_health_check_status(
            HealthCheckId=identifier)['HealthCheckObservations']
        if observations:
            status = observations[0]['StatusReport']['Status']
            if status.startswith('Success:') is expected:
                return
        assert time.monotonic() < deadline, observations
        time.sleep(0.05)


def test_local_tcp_connect_failure_and_recovery(emulator, local_http):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    identifier = create(api, local_http, 'TCP')
    wait_health(api, identifier, True)
    # Reserve a port without listening so the failed connection stays local.
    with socket.socket() as closed:
        closed.bind(('127.0.0.1', 0))
        api.update_health_check(HealthCheckId=identifier, Port=closed.getsockname()[1])
        wait_health(api, identifier, False)
        report = api.get_health_check_last_failure_reason(
            HealthCheckId=identifier)['HealthCheckObservations'][0]['StatusReport']
        assert 'connection failed' in report['Status']
    api.update_health_check(HealthCheckId=identifier, Port=local_http.server_port)
    wait_health(api, identifier, True)


def test_network_regions_create_update_reset_and_restart(emulator, local_http):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    regions = api.meta.service_model.shape_for('HealthCheckRegion').enum
    assert len(regions) == 8
    local_http.status = 503
    check = api.create_health_check(CallerReference='regions', HealthCheckConfig=dict(
        Type='HTTP', IPAddress='127.0.0.1', Port=local_http.server_port,
        RequestInterval=10, FailureThreshold=1, Regions=regions[:3]))['HealthCheck']
    identifier = check['Id']
    for selected, update in [(regions[:3], None), (regions[3:6], dict(Regions=regions[3:6])),
                             (regions, dict(ResetElements=['Regions']))]:
        if update:
            check = api.update_health_check(HealthCheckId=identifier, **update)['HealthCheck']
        assert check['HealthCheckConfig'].get('Regions', regions) == selected
        wait_health(api, identifier, False)
        for restart in (False, True):
            if restart:
                process.terminate()
                process.wait(timeout=10)
                process, _, _ = emulator()
                assert api.get_health_check(HealthCheckId=identifier)['HealthCheck'] == check
            for operation in (api.get_health_check_status, api.get_health_check_last_failure_reason):
                observations = operation(HealthCheckId=identifier)['HealthCheckObservations']
                assert len(observations) == len(selected)
                assert {item['Region'] for item in observations} == set(selected)
                assert all(item['IPAddress'] == '127.0.0.1' for item in observations)
                assert all('HTTP 503' in item['StatusReport']['Status'] for item in observations)
                assert all(item['StatusReport']['CheckedTime'] for item in observations)

    local_http.status = 200
    api.update_health_check(HealthCheckId=identifier, Regions=regions[:3])
    wait_health(api, identifier, True)
    current = api.get_health_check_status(HealthCheckId=identifier)['HealthCheckObservations']
    assert {item['Region'] for item in current} == set(regions[:3])
    assert api.get_health_check_last_failure_reason(
        HealthCheckId=identifier)['HealthCheckObservations'] == observations


def test_invalid_network_regions_do_not_mutate_checks(emulator, local_http):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    regions = api.meta.service_model.shape_for('HealthCheckRegion').enum[:3]
    config = dict(Type='HTTP', IPAddress='127.0.0.1', Port=local_http.server_port,
                  RequestInterval=10, FailureThreshold=1, Regions=regions)
    check = api.create_health_check(CallerReference='regions',
                                    HealthCheckConfig=config)['HealthCheck']
    identifier = check['Id']
    wait_health(api, identifier, True)
    for invalid in (regions[:2] + ['invalid-region'], [regions[0]] * 3):
        error('InvalidInput', api.create_health_check, CallerReference='invalid-regions',
              HealthCheckConfig=dict(config, Regions=invalid))
        assert api.get_health_check_count()['HealthCheckCount'] == 1
        error('InvalidInput', api.update_health_check,
              HealthCheckId=identifier, Regions=invalid, Disabled=True)
        assert api.get_health_check(HealthCheckId=identifier)['HealthCheck'] == check
        observations = api.get_health_check_status(
            HealthCheckId=identifier)['HealthCheckObservations']
        assert len(observations) == len(regions)
        assert {item['Region'] for item in observations} == set(regions)
        assert all(item['StatusReport']['Status'].startswith('Success:')
                   for item in observations)


@pytest.mark.parametrize('kind', ['TCP', 'HTTP', 'HTTP_STR_MATCH'])
def test_public_name_only_health_follows_dns_changes(emulator, local_http, kind):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='public-health.test',
                                 CallerReference='public-health')['HostedZone']['Id']
    name = 'app.public-health.test'
    config = dict(Type=kind, FullyQualifiedDomainName=name, Port=local_http.server_port,
                  RequestInterval=10, FailureThreshold=1)
    if kind == 'HTTP_STR_MATCH':
        config['SearchString'] = 'ready'
    check = api.create_health_check(CallerReference=kind,
                                   HealthCheckConfig=config)['HealthCheck']
    assert 'IPAddress' not in check['HealthCheckConfig']
    identifier = check['Id']
    wait_health(api, identifier, False)
    observation = api.get_health_check_last_failure_reason(
        HealthCheckId=identifier)['HealthCheckObservations'][0]
    assert observation['IPAddress'] == '127.0.0.1'
    failure = observation['StatusReport']
    assert 'DNS resolution failed' in failure['Status']
    assert failure['CheckedTime']
    # DNS changes alone must affect subsequent samples, without updating the check.
    for address, expected in [('127.0.0.1', True), ('192.0.2.1', False),
                              ('127.0.0.1', True)]:
        change(api, zone, ('UPSERT', record(name, values=(address,))))
        wait_health(api, identifier, expected, timeout=15)
        report = api.get_health_check_last_failure_reason(
            HealthCheckId=identifier)['HealthCheckObservations'][0]['StatusReport']
        if expected:
            assert report == failure
        else:
            assert 'outside local checker range' in report['Status']
            assert report['CheckedTime'] > failure['CheckedTime']
            failure = report
        if expected and kind != 'TCP':
            assert local_http.host == f'{name}:{local_http.server_port}'


@pytest.mark.parametrize('kind', ['HTTP', 'HTTP_STR_MATCH'])
def test_local_http_status_body_and_recovery(emulator, local_http, kind):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    identifier = create(api, local_http, kind)
    wait_health(api, identifier, True)
    assert '/health?probe=route53' in local_http.paths
    for status, body, expected in [
            (500, b'service ready', False),
            (200, b'service unavailable', kind == 'HTTP'),
            (302, b'service ready', True),
            (404, b'service ready', False),
            (200, b'service ready', True)]:
        local_http.status, local_http.body = status, body
        api.update_health_check(HealthCheckId=identifier, Inverted=False)
        wait_health(api, identifier, expected)
        if not expected:
            report = api.get_health_check_last_failure_reason(
                HealthCheckId=identifier)['HealthCheckObservations'][0]['StatusReport']
            assert (f'HTTP {status}' if status >= 400 else 'string match failed') in report['Status']


def test_local_health_drives_real_dns_failover_and_recovery(emulator, local_http):
    _, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    identifier = create(api, local_http, 'HTTP_STR_MATCH')
    zone = api.create_hosted_zone(Name='local-health.test',
                                 CallerReference='local-health')['HostedZone']['Id']
    name = 'app.local-health.test'
    primary = dict(failover(name, 'primary', 'PRIMARY', '192.0.2.1'),
                   HealthCheckId=identifier)
    secondary = failover(name, 'secondary', 'SECONDARY', '192.0.2.2')
    change(api, zone, ('CREATE', primary), ('CREATE', secondary))
    for body, expected, address in [(b'service ready', True, '192.0.2.1'),
                                     (b'service unavailable', False, '192.0.2.2'),
                                     (b'service ready', True, '192.0.2.1')]:
        local_http.body = body
        api.update_health_check(HealthCheckId=identifier, Inverted=False)
        wait_health(api, identifier, expected)
        for tcp in (False, True):
            assert values(query(host, port, name, tcp=tcp)) == {address}
        assert api.test_dns_answer(HostedZoneId=zone, RecordName=name,
                                   RecordType='A')['RecordData'] == [address]


def test_consecutive_samples_survive_restart_and_recover_without_updates(emulator, local_http):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    assert api.get_checker_ip_ranges()['CheckerIpRanges'] == ['127.0.0.1/32']
    local_http.status = 503
    identifier = api.create_health_check(CallerReference='threshold', HealthCheckConfig=dict(
        Type='HTTP', IPAddress='127.0.0.1', Port=local_http.server_port,
        RequestInterval=10, FailureThreshold=2))['HealthCheck']['Id']
    wait_health(api, identifier, True)
    assert local_http.paths == ['/'] * 8
    failure = api.get_health_check_last_failure_reason(
        HealthCheckId=identifier)['HealthCheckObservations'][0]['StatusReport']
    assert 'HTTP 503' in failure['Status']
    process.terminate()
    process.wait(timeout=10)
    emulator()
    assert api.get_health_check_last_failure_reason(
        HealthCheckId=identifier)['HealthCheckObservations'][0]['StatusReport'] == failure
    wait_health(api, identifier, False, timeout=14)
    assert local_http.paths == ['/'] * 16
    local_http.status = 200
    wait_health(api, identifier, True, timeout=24)
    assert local_http.paths == ['/'] * 32
    assert api.get_health_check_last_failure_reason(
        HealthCheckId=identifier)['HealthCheckObservations'][0]['IPAddress'] == '127.0.0.1'


def test_http_match_window_host_reset_disabled_and_inversion(emulator, local_http):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    local_http.body = b'x' * 5115 + b'ready'
    identifier = create(api, local_http, 'HTTP_STR_MATCH')
    wait_health(api, identifier, True)
    local_http.body = b'x' + local_http.body
    api.update_health_check(HealthCheckId=identifier, FullyQualifiedDomainName='service.test')
    wait_health(api, identifier, False)
    assert local_http.host == f'service.test:{local_http.server_port}'
    local_http.body = b'READY'
    api.update_health_check(HealthCheckId=identifier, ResetElements=['FullyQualifiedDomainName'])
    wait_health(api, identifier, False)
    assert local_http.host == f'127.0.0.1:{local_http.server_port}'
    requests = len(local_http.paths)
    for inverted in (False, True):
        api.update_health_check(HealthCheckId=identifier, Disabled=True, Inverted=inverted)
        wait_health(api, identifier, not inverted)
    assert len(local_http.paths) == requests


def test_old_response_cannot_overwrite_updated_check(emulator, local_http):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    local_http.started = threading.Event()
    local_http.release = threading.Event()
    local_http.status = 503
    identifier = api.create_health_check(CallerReference='slow', HealthCheckConfig=dict(
        Type='HTTP', IPAddress='127.0.0.1', Port=local_http.server_port,
        ResourcePath='/slow', FailureThreshold=1))['HealthCheck']['Id']
    try:
        assert local_http.started.wait(timeout=3)
        api.update_health_check(HealthCheckId=identifier, Disabled=True)
        wait_health(api, identifier, True)
    finally:
        local_http.release.set()
    # The single-threaded server processes the next request after returning 503.
    local_http.body = b'ready'
    second = create(api, local_http, 'HTTP')
    wait_health(api, second, False)
    assert not api.get_health_check_last_failure_reason(
        HealthCheckId=identifier)['HealthCheckObservations']
