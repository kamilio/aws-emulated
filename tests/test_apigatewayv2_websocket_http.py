import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from queue import Queue

import pytest
from websockets.exceptions import InvalidStatus
from websockets.sync.client import connect

from test_apigatewayv2_models import websocket
from test_sns import client


@pytest.fixture
def http_backend():
    calls = Queue()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            body = self.rfile.read(int(self.headers.get('Content-Length', '0')))
            calls.put((self.command, self.path, body))
            payload = b'backend:' + body
            self.send_response(403 if self.path == '/reject' else 201)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f'http://127.0.0.1:{server.server_port}', calls
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_http_post_request_and_selected_response_templates(emulator, http_backend):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    aid = websocket(api)
    backend, calls = http_backend
    iid = api.create_integration(
        ApiId=aid, IntegrationType='HTTP', IntegrationMethod='POST',
        IntegrationUri=backend + '/message',
        RequestTemplates={'application/json': '$input.body'},
        IntegrationResponseSelectionExpression='$integration.response.statuscode',
    )['IntegrationId']
    rid = api.create_route(
        ApiId=aid, RouteKey='message', Target=f'integrations/{iid}',
        RouteResponseSelectionExpression='$default',
    )['RouteId']
    api.create_route_response(ApiId=aid, RouteId=rid, RouteResponseKey='$default')
    api.create_integration_response(
        ApiId=aid, IntegrationId=iid, IntegrationResponseKey='$default',
        ResponseTemplates={'application/json': 'wrong response'},
    )
    api.create_integration_response(
        ApiId=aid, IntegrationId=iid, IntegrationResponseKey='/201/',
        ResponseTemplates={'application/json': 'selected:$input.body'},
    )
    api.create_stage(ApiId=aid, StageName='live', AutoDeploy=True)
    url = endpoint.replace('http://', 'ws://') + f'/_aws/apigateway/{aid}/live'
    message = '{"action":"message","text":"hello HTTP"}'
    with connect(url, proxy=None, open_timeout=5, close_timeout=2) as connection:
        connection.send(message)
        assert connection.recv(timeout=5) == 'selected:backend:' + message
    assert calls.get(timeout=5) == ('POST', '/message', message.encode())


def test_http_proxy_route_response(emulator, http_backend):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    aid = websocket(api)
    backend, calls = http_backend
    iid = api.create_integration(
        ApiId=aid, IntegrationType='HTTP_PROXY', IntegrationMethod='POST',
        IntegrationUri=backend + '/proxy',
    )['IntegrationId']
    rid = api.create_route(
        ApiId=aid, RouteKey='$default', Target=f'integrations/{iid}',
        RouteResponseSelectionExpression='$default',
    )['RouteId']
    api.create_route_response(ApiId=aid, RouteId=rid, RouteResponseKey='$default')
    api.create_stage(ApiId=aid, StageName='live', AutoDeploy=True)
    url = endpoint.replace('http://', 'ws://') + f'/_aws/apigateway/{aid}/live'
    message = '{"action":"unmatched","text":"hello proxy"}'
    with connect(url, proxy=None, open_timeout=5, close_timeout=2) as connection:
        connection.send(message)
        assert connection.recv(timeout=5) == 'backend:' + message
    assert calls.get(timeout=5) == ('POST', '/proxy', message.encode())


def test_http_connect_disconnect_and_rejected_connection(emulator, http_backend):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    aid = websocket(api)
    backend, calls = http_backend
    integrations = {}
    for route in ('$connect', '$disconnect'):
        iid = api.create_integration(
            ApiId=aid, IntegrationType='HTTP', IntegrationMethod='POST',
            IntegrationUri=backend + '/' + route[1:],
            RequestTemplates={'application/json': route},
        )['IntegrationId']
        integrations[route] = iid
        api.create_route(ApiId=aid, RouteKey=route, Target=f'integrations/{iid}')
    api.create_stage(ApiId=aid, StageName='live', AutoDeploy=True)
    url = endpoint.replace('http://', 'ws://') + f'/_aws/apigateway/{aid}/live'
    with connect(url, proxy=None, open_timeout=5, close_timeout=2):
        assert calls.get(timeout=5) == ('POST', '/connect', b'$connect')
    assert calls.get(timeout=5) == ('POST', '/disconnect', b'$disconnect')

    api.update_integration(
        ApiId=aid, IntegrationId=integrations['$connect'],
        IntegrationUri=backend + '/reject',
    )
    with pytest.raises(InvalidStatus) as rejected:
        with connect(url, proxy=None, open_timeout=5, close_timeout=2):
            pytest.fail('A rejected connect integration completed the handshake')
    assert rejected.value.response.status_code == 403
    assert calls.get(timeout=5) == ('POST', '/reject', b'$connect')
