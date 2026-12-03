import asyncio
import base64
import json
import socket
import ssl
import sqlite3
import threading
import time
from contextlib import contextmanager

import pytest
import requests
from websockets.sync.server import serve
from websockets.sync.client import connect
from websockets.asyncio.client import connect as async_connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

from test_elbv2 import client, network, free_port
from test_instances import ec2_client
from test_autoscaling import wait_for


@contextmanager
def backend(label, ssl=None):
    state = {'healthy': True}
    def before(connection, request):
        if request.path == '/health': return connection.respond(200 if state['healthy'] else 503, 'health')
        if request.path == '/unsolicited':
            response = connection.respond(101, '')
            response.headers['Connection'] = 'Upgrade'; response.headers['Upgrade'] = 'websocket'
            return response
        if request.headers.get('Upgrade', '').lower() != 'websocket': return connection.respond(200, json.dumps({'backend': label}))
        if request.path.startswith('/reject'):
            response = connection.respond(403, 'upgrade refused')
            response.headers['Set-Cookie'] = 'a=one'; response.headers['Set-Cookie'] = 'b=two'
            response.headers['X-Multi'] = 'one'; response.headers['X-Multi'] = 'two'
            response.headers['Connection'] = 'x-private'; response.headers['X-Private'] = 'hidden'
            response.headers['Keep-Alive'] = 'timeout=5'
            return response
        if request.path == '/broken':
            response = connection.respond(503, 'partial')
            del response.headers['Content-Length']; response.headers['Content-Length'] = '100'
            return response
    def after(connection, request, response):
        if response.status_code == 101:
            response.headers['Set-Cookie'] = 'a=one'; response.headers['Set-Cookie'] = 'b=two'
            response.headers['X-Multi'] = 'one'; response.headers['X-Multi'] = 'two'
            if request.path == '/bad-accept':
                del response.headers['Sec-WebSocket-Accept']; response.headers['Sec-WebSocket-Accept'] = 'invalid'
            if request.path == '/hop-accept': response.headers['Connection'] = 'Sec-WebSocket-Accept'
            if request.path == '/duplicate-upgrade': response.headers['Upgrade'] = 'websocket'
            if request.path == '/bad-protocol':
                del response.headers['Sec-WebSocket-Protocol']; response.headers['Sec-WebSocket-Protocol'] = 'not-offered'
        return response
    def handler(connection):
        try:
            connection.send(json.dumps({'backend': label, 'path': connection.request.path, 'headers': dict(connection.request.headers)}))
            for message in connection:
                if message == 'close': connection.close(1001, 'backend close'); break
                if message == 'push':
                    for _ in range(6): connection.send('tick'); time.sleep(.3)
                else: connection.send(message)
        except ConnectionClosed: pass
    server = serve(handler, '127.0.0.1', 0, ssl=ssl, process_request=before, process_response=after, subprotocols=['echo'], select_subprotocol=lambda connection, protocols: 'echo' if 'echo' in protocols else None, ping_interval=None, close_timeout=1, max_size=None)
    thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
    try: yield server.socket.getsockname()[1], state
    finally: server.shutdown(); thread.join(timeout=5)


def ws(url, path='/socket?EIO=4&transport=websocket', **kwargs):
    return connect(url.replace('http', 'ws', 1) + path, proxy=None, open_timeout=5, close_timeout=1, ping_interval=None, max_size=None, subprotocols=['echo'], **kwargs)


@pytest.fixture
def balanced(emulator):
    process, endpoint, database = emulator(); api = client(endpoint); ec2 = ec2_client(endpoint)
    vpc, subnets = network(ec2); lb = api.create_load_balancer(Name='websocket', Subnets=subnets)['LoadBalancers'][0]
    group = api.create_target_group(Name='websocket', Protocol='HTTP', Port=8080, VpcId=vpc, TargetType='ip', HealthCheckPath='/health', HealthCheckIntervalSeconds=5, HealthCheckTimeoutSeconds=2, HealthyThresholdCount=2, UnhealthyThresholdCount=2)['TargetGroups'][0]['TargetGroupArn']
    port = free_port(); listener = api.create_listener(LoadBalancerArn=lb['LoadBalancerArn'], Protocol='HTTP', Port=port, DefaultActions=[{'Type': 'forward', 'TargetGroupArn': group}])['Listeners'][0]
    with backend('blue') as (blue, blue_state), backend('green') as (green, green_state):
        targets = [{'Id': '127.0.0.1', 'Port': target} for target in [blue, green]]
        api.register_targets(TargetGroupArn=group, Targets=targets)
        wait_for(lambda: api.describe_target_health(TargetGroupArn=group)['TargetHealthDescriptions'], lambda rows: len(rows) == 2 and all(r['TargetHealth']['State'] == 'healthy' for r in rows))
        yield dict(process=process, endpoint=endpoint, database=database, api=api, ec2=ec2, vpc=vpc, subnets=subnets, lb=lb, group=group, listener=listener, port=port, url=f'http://{lb["DNSName"]}:{port}', targets=targets, blue=blue_state, green=green_state)


def attributes(w, **values):
    w['api'].modify_target_group_attributes(TargetGroupArn=w['group'], Attributes=[{'Key': key, 'Value': str(value)} for key, value in values.items()])


def http(w):
    with requests.Session() as session:
        session.trust_env = False
        return session.get(w['url'], timeout=5)


def test_websocket_text_binary_fragmentation_compression_close_and_plain_http(balanced):
    w = balanced
    with ws(w['url'], additional_headers=[('X-Request', 'preserved')]) as connection:
        initial = json.loads(connection.recv(timeout=5)); assert initial['path'] == '/socket?EIO=4&transport=websocket'
        assert initial['headers']['x-request'] == 'preserved' and initial['headers']['x-forwarded-proto'] == 'http'
        assert initial['headers']['x-forwarded-port'] == str(w['port']) and initial['headers']['x-forwarded-for'] == '127.0.0.1'
        assert connection.subprotocol == 'echo'
        assert connection.response.headers.get_all('Set-Cookie') == ['a=one', 'b=two']
        assert connection.response.headers.get_all('X-Multi') == ['one', 'two']
        assert 'permessage-deflate' in connection.response.headers['Sec-WebSocket-Extensions']
        for message in ['hello', 'again', b'\x00\xffbinary', b'x' * (2 * 1024 * 1024)]:
            connection.send(message); assert connection.recv(timeout=5) == message
        connection.send(['fragmented', ' message']); assert connection.recv(timeout=5) == 'fragmented message'
        assert connection.ping(b'ping').wait(2)
        connection.send('close')
        with pytest.raises(ConnectionClosed) as closed: connection.recv(timeout=5)
        assert closed.value.rcvd.code == 1001 and closed.value.rcvd.reason == 'backend close'
    assert http(w).status_code == 200


def test_websocket_refusals_malformed_handshakes_and_recovery(balanced):
    w = balanced
    for _ in range(110):
        with pytest.raises(InvalidStatus) as rejected: ws(w['url'], '/reject')
        response = rejected.value.response
        assert response.status_code == 403 and bytes(response.body) == b'upgrade refused'
        assert response.headers.get_all('Set-Cookie') == ['a=one', 'b=two']
        assert response.headers.get_all('X-Multi') == ['one', 'two']
        assert 'Keep-Alive' not in response.headers and 'X-Private' not in response.headers
    for path in ['/broken', '/bad-accept', '/bad-protocol', '/hop-accept', '/duplicate-upgrade']:
        with pytest.raises(InvalidStatus) as rejected: ws(w['url'], path)
        assert rejected.value.response.status_code == 502
    with requests.Session() as session:
        session.trust_env = False
        assert session.get(w['url'] + '/unsolicited', timeout=5).status_code == 502
        for headers in [{'Upgrade': 'websocket', 'Connection': 'Upgrade'}, {'Upgrade': 'h2c', 'Connection': 'Upgrade'}]:
            assert session.get(w['url'], headers=headers, timeout=5).status_code == 400
    with ws(w['url']) as connection:
        connection.recv(timeout=5); connection.send('recovered'); assert connection.recv(timeout=5) == 'recovered'


def test_websocket_outstanding_counts_draining_health_and_listener_deletion(balanced):
    w = balanced; api = w['api']; attributes(w, **{'load_balancing.algorithm.type': 'least_outstanding_requests', 'deregistration_delay.timeout_seconds': '1'})
    with ws(w['url']) as connection:
        selected = json.loads(connection.recv(timeout=5))['backend']; other = 'green' if selected == 'blue' else 'blue'
        assert {http(w).json()['backend'] for _ in range(4)} == {other}
        w[selected]['healthy'] = False
        wait_for(lambda: api.describe_target_health(TargetGroupArn=w['group'])['TargetHealthDescriptions'], lambda rows: any(r['TargetHealth']['State'] == 'unhealthy' for r in rows), timeout=25)
        connection.send('still connected'); assert connection.recv(timeout=5) == 'still connected'
        api.deregister_targets(TargetGroupArn=w['group'], Targets=[w['targets'][0 if selected == 'blue' else 1]])
        with pytest.raises(ConnectionClosed): connection.recv(timeout=4)
    with ws(w['url']) as connection:
        assert json.loads(connection.recv(timeout=5))['backend'] == other
        api.delete_listener(ListenerArn=w['listener']['ListenerArn'])
        with pytest.raises(ConnectionClosed): connection.recv(timeout=4)
    api.create_listener(LoadBalancerArn=w['lb']['LoadBalancerArn'], Protocol='HTTP', Port=w['port'], DefaultActions=[{'Type': 'forward', 'TargetGroupArn': w['group']}])
    assert http(w).json()['backend'] == other


def test_websocket_idle_resets_on_client_and_server_traffic(balanced):
    w = balanced
    w['api'].modify_load_balancer_attributes(LoadBalancerArn=w['lb']['LoadBalancerArn'], Attributes=[{'Key': 'idle_timeout.timeout_seconds', 'Value': '1'}])
    with ws(w['url']) as connection:
        connection.recv(timeout=5)
        for _ in range(6):
            time.sleep(.3); assert connection.ping().wait(1)
        connection.send('push')
        assert [connection.recv(timeout=2) for _ in range(6)] == ['tick'] * 6
        with pytest.raises(ConnectionClosed): connection.recv(timeout=3)
    assert http(w).status_code == 200


def test_websocket_tls_frontend_and_backend_restart(balanced, emulator, tmp_path):
    from test_elbv2_tls import certificate, material, acm_client, POLICY
    from cryptography.hazmat.primitives import serialization
    w = balanced; api = w['api']
    root = certificate('WebSocket root', ca=True); pair = certificate(issuer=root)
    pem = material(pair, [root]); cert = tmp_path / 'cert.pem'; key = tmp_path / 'key.pem'
    cert.write_bytes(pem['Certificate'] + pem['CertificateChain']); key.write_bytes(pem['PrivateKey'])
    target_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); target_tls.load_cert_chain(cert, key)
    trusted = ssl.create_default_context(cadata=root[0].public_bytes(serialization.Encoding.PEM).decode())
    arn = acm_client(w['endpoint']).import_certificate(**pem)['CertificateArn']
    with backend('secure', ssl=target_tls) as (port, _):
        group = api.create_target_group(Name='secure-websocket', Protocol='HTTPS', Port=port, VpcId=w['vpc'], TargetType='ip', HealthCheckPath='/health')['TargetGroups'][0]['TargetGroupArn']
        api.register_targets(TargetGroupArn=group, Targets=[{'Id': '127.0.0.1'}])
        api.modify_listener(ListenerArn=w['listener']['ListenerArn'], Protocol='HTTPS', SslPolicy=POLICY, Certificates=[{'CertificateArn': arn}], DefaultActions=[{'Type': 'forward', 'TargetGroupArn': group}])
        url = w['url'].replace('http:', 'wss:') + '/socket?EIO=4&transport=websocket'
        # The synchronous client can stall in its TLS reader thread during the handshake.
        def encrypted():
            return async_connect(url, ssl=trusted, server_hostname='app.local', proxy=None,
                                 open_timeout=5, close_timeout=1, ping_interval=None, subprotocols=['echo'])
        async def exercise():
            for restart in [False, True]:
                if restart:
                    w['process'].kill(); w['process'].wait(timeout=10); emulator()
                async with encrypted() as connection:
                    metadata = json.loads(await asyncio.wait_for(connection.recv(), 5))
                    assert metadata['backend'] == 'secure' and metadata['headers']['x-forwarded-proto'] == 'https'
                    await connection.send(b'tls binary')
                    assert await asyncio.wait_for(connection.recv(), 5) == b'tls binary'
            async with encrypted() as connection:
                await asyncio.wait_for(connection.recv(), 5)
                api.modify_listener(ListenerArn=w['listener']['ListenerArn'], Protocol='HTTP')
                await connection.send('existing TLS')
                assert await asyncio.wait_for(connection.recv(), 5) == 'existing TLS'
                replacement_port = free_port()
                api.modify_listener(ListenerArn=w['listener']['ListenerArn'], Port=replacement_port)
                with pytest.raises(ConnectionClosed): await asyncio.wait_for(connection.recv(), 4)
            return replacement_port
        replacement_port = asyncio.run(exercise())
        with ws(f'http://{w["lb"]["DNSName"]}:{replacement_port}') as connection:
            assert json.loads(connection.recv(timeout=5))['backend'] == 'secure'


def test_websocket_sticky_reconnect_updates_and_cookie_failure(balanced, emulator):
    w = balanced; api = w['api']
    attributes(w, **{'stickiness.enabled': 'true', 'stickiness.type': 'lb_cookie', 'load_balancing.algorithm.type': 'least_outstanding_requests'})
    with ws(w['url']) as held:
        label = json.loads(held.recv(timeout=5))['backend']
        cookie = next(c.split(';')[0] for c in held.response.headers.get_all('Set-Cookie') if c.startswith('AWSALB='))
        for _ in range(3):
            with ws(w['url'], additional_headers={'Cookie': cookie}) as other:
                assert json.loads(other.recv(timeout=5))['backend'] == label
        # Changing routing affects new requests without interrupting an upgraded connection.
        api.modify_listener(ListenerArn=w['listener']['ListenerArn'], DefaultActions=[{'Type': 'fixed-response', 'FixedResponseConfig': {'StatusCode': '503', 'MessageBody': 'maintenance'}}])
        held.send('alive'); assert held.recv(timeout=5) == 'alive'
        with pytest.raises(InvalidStatus) as rejected: ws(w['url'])
        assert rejected.value.response.status_code == 503
        api.modify_listener(ListenerArn=w['listener']['ListenerArn'], DefaultActions=[{'Type': 'forward', 'TargetGroupArn': w['group']}])
    w['process'].kill(); w['process'].wait(timeout=10); emulator()
    with ws(w['url'], additional_headers={'Cookie': cookie}) as connection:
        assert json.loads(connection.recv(timeout=5))['backend'] == label
    # An upgrade must not leave a tunnel or outstanding count when cookie storage fails.
    with sqlite3.connect(w['database']) as db:
        db.execute("CREATE TRIGGER fail_ws_cookie BEFORE INSERT ON elbv2_target_cookies BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    try:
        with pytest.raises(InvalidStatus) as rejected: ws(w['url'])
        assert rejected.value.response.status_code == 500
    finally:
        with sqlite3.connect(w['database']) as db: db.execute('DROP TRIGGER fail_ws_cookie')
    assert {http(w).json()['backend'] for _ in range(6)} == {'blue', 'green'}


def test_websocket_raw_handshake_validation_and_early_frame(balanced):
    from websockets.frames import Frame, Opcode
    w = balanced
    key = base64.b64encode(b'0123456789abcdef').decode()
    headers = ['Upgrade: websocket', 'Connection: Upgrade', 'Sec-WebSocket-Version: 13', 'Sec-WebSocket-Key: ' + key]
    def raw(lines, method='GET', body=b'', early=b''):
        stream = socket.create_connection((w['lb']['DNSName'], w['port']), timeout=5)
        stream.sendall((f'{method} /socket HTTP/1.1\r\nHost: local\r\n' + '\r\n'.join(lines) + '\r\n\r\n').encode() + body + early)
        response = b''
        while b'\r\n\r\n' not in response:
            chunk = stream.recv(65536); assert chunk, response; response += chunk
        return stream, response
    malformed = [headers + [headers[-1]], headers + [headers[0]], headers[:-1] + ['Sec-WebSocket-Key: invalid'], [h.replace('Version: 13', 'Version: 12') for h in headers], [h for h in headers if not h.startswith('Connection:')]]
    for lines in malformed:
        stream, response = raw(lines)
        with stream: assert response.startswith(b'HTTP/1.1 400'), response
    stream, response = raw(headers, method='POST')
    with stream: assert response.startswith(b'HTTP/1.1 400')
    stream, response = raw(headers + ['Content-Length: 1'], body=b'x')
    with stream: assert response.startswith(b'HTTP/1.1 400')
    # Both upstream's immediate first frame and a client frame coalesced with the
    # request must survive Hyper's upgrade read buffers.
    message = b'early-frame-unique'
    stream, response = raw(headers, early=Frame(Opcode.TEXT, message).serialize(mask=True))
    with stream:
        assert response.startswith(b'HTTP/1.1 101')
        while message not in response:
            chunk = stream.recv(65536); assert chunk, response; response += chunk
        assert b'backend' in response
    assert {http(w).json()['backend'] for _ in range(6)} == {'blue', 'green'}


def test_websocket_module_removal_restores_routes_and_cookies(balanced, emulator):
    import os
    from test_launch_templates import error
    ec2 = os.environ.get('AWS_MOCK_EC2_ONLY_BINARY'); elb = os.environ.get('AWS_MOCK_ELBV2_ONLY_BINARY')
    if not ec2 or not elb: pytest.skip('Set standalone EC2 and ELBv2 binaries')
    w = balanced; api = w['api']; attributes(w, **{'stickiness.enabled': 'true', 'stickiness.type': 'lb_cookie'})
    with ws(w['url']) as held:
        label = json.loads(held.recv(timeout=5))['backend']
        cookie = next(c.split(';')[0] for c in held.response.headers.get_all('Set-Cookie') if c.startswith('AWSALB='))
        w['process'].kill(); w['process'].wait(timeout=10)
        with pytest.raises(ConnectionClosed): held.recv(timeout=4)
    process, _, _ = emulator(executable=ec2)
    error('NotImplemented', api.describe_load_balancers)
    error('DependencyViolation', w['ec2'].delete_subnet, SubnetId=w['subnets'][0])
    process.kill(); process.wait(timeout=10); emulator(executable=elb)
    with ws(w['url'], additional_headers={'Cookie': cookie}) as connection:
        assert json.loads(connection.recv(timeout=5))['backend'] == label
        connection.send('restored module'); assert connection.recv(timeout=5) == 'restored module'
