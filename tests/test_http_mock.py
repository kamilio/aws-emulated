"""Local dependency fixtures must never forward an unmatched request."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import socket
import subprocess
import time
from urllib.parse import urlsplit

import pytest
import requests


def binary():
    return str(Path(os.environ.get('AWS_MOCK_BINARY', 'target/debug/aws-mock')).resolve())


def test_json_graphql_sse_concurrency_and_shutdown(tmp_path):
    fixture = tmp_path / 'fixtures.json'
    fixture.write_text(json.dumps([
        {'method': 'POST', 'path': '/null', 'json': None, 'response': {'status': 200, 'json': None}},
        {'method': 'POST', 'path': '/graphql', 'body_contains': 'mutation Example',
         'json': {'variables': {'input': {'enabled': True}}},
         'response': {'status': 200, 'json': {'data': {'example': {'ok': True}}}}},
        {'method': 'POST', 'path': '/stream', 'json': {'stream': True},
         'response': {'status': 200, 'headers': {'content-type': 'text/event-stream'},
                      'body': 'event: delta\ndata: {"text":"local"}\n\ndata: [DONE]\n\n'}},
    ]))
    announcement = tmp_path / 'endpoint.json'
    process = subprocess.Popen([binary(), 'mock', '--bind', '127.0.0.1:0',
                                '--fixtures', str(fixture), '--endpoint-file', str(announcement)],
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        deadline = time.monotonic() + 10
        while not announcement.exists():
            assert process.poll() is None, process.communicate()
            assert time.monotonic() < deadline
            time.sleep(.02)
        document = json.loads(announcement.read_text())
        assert document['pid'] == process.pid
        endpoint = document['services']['http']
        assert requests.get(endpoint + '/health', timeout=2).json() == {'status': 'running'}
        response = requests.post(endpoint + '/null', data='null', timeout=5)
        assert response.content == b'null' and response.json() is None
        assert requests.post(endpoint + '/null', json={}, timeout=5).status_code == 501
        def invoke(_):
            response = requests.post(endpoint + '/graphql', json={
                'query': 'mutation Example($input: Input!) { example(input: $input) { ok } }',
                'variables': {'input': {'enabled': True, 'extra': 'retained'}},
            }, timeout=5)
            assert response.status_code == 200
            assert response.json() == {'data': {'example': {'ok': True}}}
        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(invoke, range(64)))
        response = requests.post(endpoint + '/stream', json={'stream': True}, timeout=5)
        assert response.headers['content-type'] == 'text/event-stream'
        assert list(response.iter_lines()) == [b'event: delta', b'data: {"text":"local"}', b'', b'data: [DONE]', b'']
        assert requests.post(endpoint + '/graphql', data='not-json mutation Example', timeout=5).status_code == 400
        for method, path, payload in [('POST', '/graphql', {'variables': {}}),
                                      ('GET', '/graphql', {}), ('POST', '/unconfigured', {})]:
            response = requests.request(method, endpoint + path, json=payload, timeout=5)
            assert response.status_code == 501
            assert response.json()['error'] == 'unmatched_mock'
        # A client that does not finish uploading must not keep shutdown alive.
        address = urlsplit(endpoint)
        with socket.create_connection((address.hostname, address.port), timeout=2) as slow:
            slow.sendall(b'POST /graphql HTTP/1.1\r\nHost: localhost\r\nContent-Length: 100\r\n\r\n{')
            process.terminate()
            process.wait(timeout=8)
        assert process.returncode == 0
        assert not announcement.exists()
        with pytest.raises(requests.ConnectionError):
            requests.get(endpoint + '/health', timeout=1)
    finally:
        if process.poll() is None:
            process.kill(); process.wait(timeout=5)


@pytest.mark.parametrize('change, expected', [
    ({'body_contains': ''}, 'body_contains'),
    ({'path': '/foo?query'}, 'Mock paths'),
    ({'response': {'status': 200, 'json': {}, 'body': 'ambiguous'}}, 'either'),
    ({'response': {'status': 101}}, 'final HTTP status'),
    ({'response': {'status': 200, 'headers': {'Content-Length': '1'}}}, 'framing headers'),
    ({'unexpected': True}, 'unknown field'),
])
def test_invalid_fixtures_do_not_publish(tmp_path, change, expected):
    fixture = tmp_path / 'fixtures.json'
    fixture.write_text(json.dumps([{'method': 'GET', 'path': '/ok', 'response': {'status': 200}, **change}]))
    announcement = tmp_path / 'endpoint.json'
    result = subprocess.run([binary(), 'mock', '--bind', '127.0.0.1:0', '--fixtures', str(fixture),
                             '--endpoint-file', str(announcement)], capture_output=True, text=True, timeout=5)
    assert result.returncode != 0
    assert expected in result.stderr
    assert not announcement.exists()


def test_mocks_cannot_bind_publicly(tmp_path):
    fixture = tmp_path / 'fixtures.json'; fixture.write_text('[]')
    announcement = tmp_path / 'endpoint.json'
    result = subprocess.run([binary(), 'mock', '--bind', '0.0.0.0:0', '--fixtures', str(fixture),
                             '--endpoint-file', str(announcement)], capture_output=True, text=True, timeout=5)
    assert result.returncode != 0 and 'loopback' in result.stderr
    assert not announcement.exists()
