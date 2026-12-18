import time
import ssl
import threading
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from test_acm import certificate, material
from test_route53 import record
from test_route53_local_health import change, client, failover, query, start, values, wait_health


@pytest.fixture
def local_https(tmp_path):
    pair = material(certificate('service.test', expired=True))
    certificate_path = tmp_path / 'certificate.pem'
    key_path = tmp_path / 'key.pem'
    certificate_path.write_bytes(pair['Certificate'])
    key_path.write_bytes(pair['PrivateKey'])

    class Handler(BaseHTTPRequestHandler):
        def setup(self):
            self.request.do_handshake()
            super().setup()

        def do_GET(self):
            self.server.requests.append((self.path, self.headers['Host']))
            if self.path == '/slow-headers':
                time.sleep(2.5)
            self.send_response(self.server.status)
            self.end_headers()
            if self.path == '/slow-body':
                time.sleep(2.5)
            try:
                self.wfile.write(self.server.body)
            except (BrokenPipeError, ssl.SSLError):
                if not self.path.startswith('/slow-'):
                    raise

        def log_message(self, *args):
            pass

    class Server(ThreadingHTTPServer):
        request_queue_size = 32

    server = Server(('127.0.0.1', 0), Handler)
    server.status = 200
    server.body = b'service ready'
    server.requests = []
    server.sni = []
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(certificate_path, key_path)
    context.set_servername_callback(lambda connection, name, context: server.sni.append(name))
    server.socket = context.wrap_socket(server.socket, server_side=True,
                                        do_handshake_on_connect=False)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


@pytest.mark.parametrize('kind', ['HTTPS', 'HTTPS_STR_MATCH'])
def test_self_signed_https_status_body_and_recovery(emulator, local_https, kind):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    config = dict(Type=kind, IPAddress='127.0.0.1', Port=local_https.server_port,
                  ResourcePath='/health?probe=route53', RequestInterval=10,
                  FailureThreshold=1, EnableSNI=False)
    if kind == 'HTTPS_STR_MATCH':
        config['SearchString'] = 'ready'
    identifier = api.create_health_check(CallerReference=kind,
                                        HealthCheckConfig=config)['HealthCheck']['Id']
    wait_health(api, identifier, True)
    assert local_https.requests == [('/health?probe=route53',
                                      f'127.0.0.1:{local_https.server_port}')] * 8
    assert local_https.sni == [None] * 8
    for status, body, expected in [
            (500, b'service ready', False),
            (200, b'service unavailable', kind == 'HTTPS'),
            (302, b'service ready', True),
            (404, b'service ready', False),
            (200, b'service ready', True)]:
        local_https.status, local_https.body = status, body
        api.update_health_check(HealthCheckId=identifier, Inverted=False)
        wait_health(api, identifier, expected)


@pytest.mark.parametrize('name_only', [False, True])
def test_https_sni_and_host_after_disabling_sni(emulator, local_https, name_only):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    config = dict(Type='HTTPS', Port=local_https.server_port,
                  FullyQualifiedDomainName='service.test', EnableSNI=True,
                  RequestInterval=10, FailureThreshold=1)
    if name_only:
        zone = api.create_hosted_zone(Name='service.test', CallerReference='sni')['HostedZone']['Id']
        change(api, zone, ('CREATE', record('service.test', values=('127.0.0.1',))))
    else:
        config['IPAddress'] = '127.0.0.1'
    identifier = api.create_health_check(CallerReference='sni', HealthCheckConfig=config)['HealthCheck']['Id']
    wait_health(api, identifier, True)
    assert local_https.sni == ['service.test'] * 8
    assert local_https.requests == [('/', f'service.test:{local_https.server_port}')] * 8
    api.update_health_check(HealthCheckId=identifier, EnableSNI=False)
    wait_health(api, identifier, True)
    assert Counter(local_https.sni) == {'service.test': 8, None: 8}
    assert local_https.requests == [('/', f'service.test:{local_https.server_port}')] * 16


def test_https_certificate_name_mismatch_retries_without_sni(emulator, local_https):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    identifier = api.create_health_check(CallerReference='mismatch', HealthCheckConfig=dict(
        Type='HTTPS', IPAddress='127.0.0.1', Port=local_https.server_port,
        FullyQualifiedDomainName='other.test', EnableSNI=True,
        RequestInterval=10, FailureThreshold=1))['HealthCheck']['Id']
    wait_health(api, identifier, True)
    assert Counter(local_https.sni) == {'other.test': 8, None: 8}
    assert local_https.requests == [('/', f'other.test:{local_https.server_port}')] * 8


def test_local_https_drives_real_dns_failover_and_recovery(emulator, local_https):
    _, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    identifier = api.create_health_check(CallerReference='https-failover', HealthCheckConfig=dict(
        Type='HTTPS_STR_MATCH', IPAddress='127.0.0.1', Port=local_https.server_port,
        FullyQualifiedDomainName='service.test', EnableSNI=True, SearchString='ready',
        RequestInterval=10, FailureThreshold=1))['HealthCheck']['Id']
    zone = api.create_hosted_zone(Name='local-https.test',
                                 CallerReference='local-https')['HostedZone']['Id']
    name = 'app.local-https.test'
    primary = dict(failover(name, 'primary', 'PRIMARY', '192.0.2.1'),
                   HealthCheckId=identifier)
    secondary = failover(name, 'secondary', 'SECONDARY', '192.0.2.2')
    change(api, zone, ('CREATE', primary), ('CREATE', secondary))
    for body, expected, address in [(b'service ready', True, '192.0.2.1'),
                                     (b'service unavailable', False, '192.0.2.2'),
                                     (b'service ready', True, '192.0.2.1')]:
        local_https.body = body
        api.update_health_check(HealthCheckId=identifier, Inverted=False)
        wait_health(api, identifier, expected)
        for tcp in (False, True):
            assert values(query(host, port, name, tcp=tcp)) == {address}
        assert api.test_dns_answer(HostedZoneId=zone, RecordName=name,
                                   RecordType='A')['RecordData'] == [address]


@pytest.mark.parametrize('path', ['/slow-headers', '/slow-body'])
def test_https_response_deadlines(emulator, local_https, path):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    identifier = api.create_health_check(CallerReference='deadline', HealthCheckConfig=dict(
        Type='HTTPS_STR_MATCH', IPAddress='127.0.0.1', Port=local_https.server_port,
        ResourcePath=path, FailureThreshold=1, SearchString='ready'))['HealthCheck']['Id']
    wait_health(api, identifier, False)
    assert local_https.requests == [(path, f'127.0.0.1:{local_https.server_port}')] * 8
    report = api.get_health_check_last_failure_reason(
        HealthCheckId=identifier)['HealthCheckObservations'][0]['StatusReport']
    reason = 'response timed out' if path == '/slow-headers' else 'response body timed out'
    assert reason in report['Status']
    assert api.get_health_check_status(
        HealthCheckId=identifier)['HealthCheckObservations'][0]['StatusReport'] == report
