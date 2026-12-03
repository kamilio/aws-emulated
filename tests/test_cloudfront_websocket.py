"""CloudFront HTTP/1.1 upgrades use ordinary routing, forwarding and verified TLS."""
import asyncio
import base64
import copy
import json
import socket
import ssl
import sqlite3

from cryptography import x509
from cryptography.hazmat.primitives import serialization
from urllib.parse import urlparse

import pytest
import requests
from websockets.exceptions import ConnectionClosed, InvalidStatus
from websockets.frames import Frame, Opcode
from websockets.asyncio.client import connect

from test_acm import certificate, material
from test_cloudfront import client, config
from test_cloudfront_certificates import update
from test_cloudfront_https import details
from test_discovered_logs import services
from test_elbv2_websocket import backend, ws
from test_sns import client as aws


def create(endpoint, port):
    api = client(endpoint)
    created = api.create_distribution(DistributionConfig=config(port=port))
    identifier = created['Distribution']['Id']
    return api, identifier, endpoint + '/_cloudfront/' + identifier


def test_frames_headers_reconnect_and_live_routing(services):
    process, endpoint, _ = services('cloudfront')
    with backend('first') as (port, _), backend('second') as (other, _):
        api, identifier, url = create(endpoint, port)
        with ws(url, additional_headers={'X-Application': 'forwarded', 'Cookie': 'session=local'}) as connection:
            initial = json.loads(connection.recv(timeout=5))
            assert initial['path'] == '/socket?EIO=4&transport=websocket'
            assert initial['headers']['x-application'] == 'forwarded'
            assert initial['headers']['cookie'] == 'session=local'
            assert initial['headers']['x-forwarded-for'] == '127.0.0.1'
            assert initial['headers']['host'] == '127.0.0.1:' + str(port)
            assert connection.subprotocol == 'echo'
            assert 'permessage-deflate' in connection.response.headers['Sec-WebSocket-Extensions']
            assert connection.response.headers.get_all('Set-Cookie') == ['a=one', 'b=two']
            assert connection.response.headers.get_all('X-Multi') == ['one', 'two']
            for message in ['hello 🦀', b'\x00\xff', b'x' * (2 * 1024 * 1024)]:
                connection.send(message); assert connection.recv(timeout=5) == message
            connection.send(['fragmented ', 'text']); assert connection.recv(timeout=5) == 'fragmented text'
            assert connection.ping(b'ping').wait(2)
            cfg = config(port=other); cfg['Origins']['Items'][0]['OriginPath'] = '/prefix'
            update(api, identifier, Origins=cfg['Origins'])
            # An established tunnel keeps its origin; the next connection uses the new configuration.
            connection.send('retained'); assert connection.recv(timeout=5) == 'retained'
            with ws(url, '/new?repeat=1&repeat=2') as new:
                seen = json.loads(new.recv(timeout=5))
                assert seen['backend'] == 'second' and seen['path'] == '/prefix/new?repeat=1&repeat=2'
            connection.send('close')
            with pytest.raises(ConnectionClosed) as closed: connection.recv(timeout=5)
            assert closed.value.rcvd.code == 1001 and closed.value.rcvd.reason == 'backend close'
        process.kill(); process.wait(timeout=10); services('cloudfront')
        with ws(url, '/restart') as connection:
            assert json.loads(connection.recv(timeout=5))['backend'] == 'second'
        update(api, identifier, Enabled=False)
        with pytest.raises(InvalidStatus) as denied: ws(url)
        assert denied.value.response.status_code == 403


def test_origin_refusals_invalid_upgrades_and_recovery(services):
    _, endpoint, _ = services('cloudfront')
    with backend('origin') as (port, _):
        _, _, url = create(endpoint, port)
        for path in ['/bad-accept', '/hop-accept', '/duplicate-upgrade', '/bad-protocol', '/unsolicited']:
            with pytest.raises(InvalidStatus) as refused: ws(url, path)
            assert refused.value.response.status_code == 502, path
        with pytest.raises(InvalidStatus) as refused: ws(url, '/reject')
        response = refused.value.response
        assert response.status_code == 403 and response.body == b'upgrade refused'
        assert response.headers.get_all('Set-Cookie') == ['a=one', 'b=two']
        assert response.headers.get_all('X-Multi') == ['one', 'two']
        assert 'X-Private' not in response.headers and 'Keep-Alive' not in response.headers
        assert requests.get(url + '/unsolicited', timeout=5).status_code == 502
        assert requests.get(url + '/normal', timeout=5).json() == {'backend': 'origin'}
        with ws(url) as connection:
            assert json.loads(connection.recv(timeout=5))['backend'] == 'origin'


def test_forwarding_policy_controls_handshake_and_behavior(services):
    _, endpoint, _ = services('cloudfront')
    with backend('policy') as (port, _):
        api, identifier, url = create(endpoint, port)
        cfg = config(port=port)
        behavior = cfg['DefaultCacheBehavior']
        behavior.pop('ForwardedValues')
        behavior['CachePolicyId'] = '4135ea2d-6df8-44a3-9df3-4b5a84be39ad'  # CachingDisabled
        update(api, identifier, DefaultCacheBehavior=behavior)
        with pytest.raises(InvalidStatus) as refused: ws(url)
        assert refused.value.response.status_code == 400  # Required Sec-WebSocket headers were not forwarded.
        policy = api.create_origin_request_policy(OriginRequestPolicyConfig={
            'Name': 'websocket', 'HeadersConfig': {'HeaderBehavior': 'whitelist', 'Headers': {'Quantity': 4, 'Items': [
                'Sec-WebSocket-Key', 'Sec-WebSocket-Version', 'Sec-WebSocket-Protocol', 'Sec-WebSocket-Extensions']}},
            'CookiesConfig': {'CookieBehavior': 'none'}, 'QueryStringsConfig': {'QueryStringBehavior': 'none'}})['OriginRequestPolicy']['Id']
        behavior['OriginRequestPolicyId'] = policy
        update(api, identifier, DefaultCacheBehavior=behavior)
        with ws(url, '/socket?secret=omitted', additional_headers={'Cookie': 'private=omitted', 'X-Application': 'omitted'}) as connection:
            seen = json.loads(connection.recv(timeout=5))
            assert seen['path'] == '/socket'
            assert 'cookie' not in seen['headers'] and 'x-application' not in seen['headers']
        alternate = copy.deepcopy(behavior); alternate['PathPattern'] = '/secure/*'
        alternate['ViewerProtocolPolicy'] = 'https-only'
        update(api, identifier, CacheBehaviors={'Quantity': 1, 'Items': [alternate]})
        with pytest.raises(InvalidStatus) as refused: ws(url, '/secure/socket')
        assert refused.value.response.status_code == 403
        with ws(url, '/public') as connection: connection.recv(timeout=5)


def test_raw_handshakes_and_buffered_frames(services):
    _, endpoint, _ = services('cloudfront')
    with backend('raw') as (port, _):
        _, identifier, _ = create(endpoint, port)
        key = base64.b64encode(b'0123456789abcdef').decode()
        headers = ['Upgrade: websocket', 'Connection: Upgrade', 'Sec-WebSocket-Version: 13', 'Sec-WebSocket-Key: ' + key]
        def raw(lines, method='GET', body=b'', early=b''):
            stream = socket.create_connection(('127.0.0.1', urlparse(endpoint).port), timeout=5)
            stream.sendall((f'{method} /_cloudfront/{identifier}/socket HTTP/1.1\r\nHost: local\r\n' + '\r\n'.join(lines) + '\r\n\r\n').encode() + body + early)
            response = b''
            while b'\r\n\r\n' not in response:
                chunk = stream.recv(65536); assert chunk, response; response += chunk
            return stream, response
        malformed = [headers + [headers[-1]], headers + [headers[0]], headers[:-1] + ['Sec-WebSocket-Key: invalid'],
                     [h.replace('Version: 13', 'Version: 12') for h in headers], [h for h in headers if not h.startswith('Connection:')]]
        for lines in malformed:
            stream, response = raw(lines)
            with stream: assert response.startswith(b'HTTP/1.1 400'), response
        for method, lines, body in [('POST', headers, b''), ('GET', headers + ['Content-Length: 1'], b'x')]:
            stream, response = raw(lines, method, body)
            with stream: assert response.startswith(b'HTTP/1.1 400'), response
        message = b'early-frame-unique'
        stream, response = raw(headers, early=Frame(Opcode.TEXT, message).serialize(mask=True))
        with stream:
            assert response.startswith(b'HTTP/1.1 101'), response
            while message not in response:
                chunk = stream.recv(65536); assert chunk, response; response += chunk
            assert b'backend' in response


def test_wss_verified_origin_independent_acm_outage_and_restart(services, tmp_path):
    owner, acm_endpoint, database = services('acm'); acm = aws(acm_endpoint, 'acm')
    acm.request_certificate(DomainName='origin.example.test', ValidationMethod='DNS')
    with sqlite3.connect(database) as db:
        authority = json.loads(db.execute('SELECT material FROM acm_authority WHERE id=1').fetchone()[0])
    root = (x509.load_pem_x509_certificate(authority['Certificate'].encode()),
            serialization.load_pem_private_key(authority['PrivateKey'].encode(), password=None))
    pair = certificate('localhost', issuer=root)
    pem = material(pair, [root]); cert = tmp_path / 'origin.pem'; key = tmp_path / 'origin.key'
    cert.write_bytes(pem['Certificate'] + pem['CertificateChain']); key.write_bytes(pem['PrivateKey'])
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER); context.load_cert_chain(cert, key)
    process, endpoint, _ = services('cloudfront')
    with backend('secure', ssl=context) as (port, _):
        api = client(endpoint); cfg = config(domain='localhost')
        cfg['Origins']['Items'][0]['CustomOriginConfig'].update(HTTPSPort=port, OriginProtocolPolicy='https-only')
        cfg['DefaultCacheBehavior']['ViewerProtocolPolicy'] = 'https-only'
        doc = api.create_distribution(DistributionConfig=cfg)['Distribution']; identifier = doc['Id']
        viewer_port, ca = details(endpoint); name = identifier.lower() + '.cloudfront.localhost'
        def secure(version=None):
            ctx = ssl.create_default_context(cadata=ca)
            if version: ctx.minimum_version = ctx.maximum_version = version
            return connect(f'wss://{name}:{viewer_port}/socket', host='127.0.0.1', ssl=ctx,
                           server_hostname=name, proxy=None, open_timeout=5, close_timeout=1, ping_interval=None)
        async def exercise():
            async with secure() as connection:
                assert json.loads(await asyncio.wait_for(connection.recv(), 5))['backend'] == 'secure'
                owner.kill(); owner.wait(timeout=10)
                await connection.send('existing'); assert await asyncio.wait_for(connection.recv(), 5) == 'existing'
                with pytest.raises(InvalidStatus) as refused: await secure()
                assert refused.value.response.status_code == 502
            services('acm')
            async def traffic(version):
                async with secure(version) as connection:
                    await asyncio.wait_for(connection.recv(), 5)
                    for message in ['concurrent', b'\x00\xff']:
                        await connection.send(message)
                        assert await asyncio.wait_for(connection.recv(), 5) == message
            await asyncio.gather(traffic(ssl.TLSVersion.TLSv1_2), traffic(ssl.TLSVersion.TLSv1_3))
            process.kill(); process.wait(timeout=10); services('cloudfront')
            assert details(endpoint) == (viewer_port, ca)
            async with secure() as connection:
                await asyncio.wait_for(connection.recv(), 5)
                await connection.send(b'\x00\xff'); assert await asyncio.wait_for(connection.recv(), 5) == b'\x00\xff'
        asyncio.run(exercise())
