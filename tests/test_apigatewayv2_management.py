import time
from datetime import datetime, timezone

import pytest
from botocore.exceptions import ClientError
from websockets.exceptions import ConnectionClosed
from websockets.sync.client import connect

from test_apigatewayv2_models import websocket
from test_apigatewayv2_websocket import mock_route
from test_sns import client


@pytest.fixture
def management(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    aid = websocket(api)
    mock_route(api, aid, '$default', '$context.connectionId')
    for stage in ['live', 'other']:
        api.create_stage(ApiId=aid, StageName=stage, AutoDeploy=True)
    base = f'{endpoint}/_aws/apigateway/{aid}'
    return base, client(f'{base}/live', 'apigatewaymanagementapi')


def assert_gone(management, connection_id):
    for operation, arguments in [
        (management.get_connection, {}),
        (management.post_to_connection, {'Data': b'stale'}),
        (management.delete_connection, {}),
    ]:
        with pytest.raises(ClientError) as error:
            operation(ConnectionId=connection_id, **arguments)
        assert error.value.response['ResponseMetadata']['HTTPStatusCode'] == 410
        assert error.value.response['Error']['Code'] == 'GoneException'


def test_connection_metadata_and_activity(management):
    base, api = management
    before = datetime.now(timezone.utc).replace(microsecond=0)
    with connect(f'{base}/live'.replace('http://', 'ws://'), proxy=None,
                 user_agent_header='management-test', open_timeout=5, close_timeout=5) as socket:
        socket.send('identify')
        connection_id = socket.recv(timeout=5)
        assert connection_id
        first = api.get_connection(ConnectionId=connection_id)
        assert first['ResponseMetadata']['HTTPStatusCode'] == 200
        assert isinstance(first['ConnectedAt'], datetime)
        assert isinstance(first['LastActiveAt'], datetime)
        assert before <= first['ConnectedAt'] <= first['LastActiveAt'] <= datetime.now(timezone.utc)
        assert first['Identity'] == {'SourceIp': '127.0.0.1', 'UserAgent': 'management-test'}
        time.sleep(1.1)
        socket.send('active again')
        assert socket.recv(timeout=5) == connection_id
        updated = api.get_connection(ConnectionId=connection_id)
        assert updated['ConnectedAt'] == first['ConnectedAt']
        assert first['LastActiveAt'] < updated['LastActiveAt'] <= datetime.now(timezone.utc)
        assert updated['Identity'] == first['Identity']


def test_push_order_and_two_connections(management):
    base, api = management
    url = f'{base}/live'.replace('http://', 'ws://')
    with connect(url, proxy=None, open_timeout=5, close_timeout=5) as first, \
            connect(url, proxy=None, open_timeout=5, close_timeout=5) as second:
        first.send('identify')
        second.send('identify')
        first_id = first.recv(timeout=5)
        second_id = second.recv(timeout=5)
        assert first_id != second_id
        for payload in ['first', 'second', 'hello 🌍']:
            response = api.post_to_connection(ConnectionId=first_id, Data=payload.encode())
            assert response['ResponseMetadata']['HTTPStatusCode'] == 200
        api.post_to_connection(ConnectionId=second_id, Data=b'only second')
        assert [first.recv(timeout=5) for _ in range(3)] == ['first', 'second', 'hello 🌍']
        assert second.recv(timeout=5) == 'only second'
        for socket in [first, second]:
            with pytest.raises(TimeoutError):
                socket.recv(timeout=0.25)
        api.delete_connection(ConnectionId=first_id)
        with pytest.raises(ConnectionClosed):
            first.recv(timeout=5)
        assert_gone(api, first_id)
        api.post_to_connection(ConnectionId=second_id, Data=b'still here')
        assert second.recv(timeout=5) == 'still here'


def test_stage_isolation(management):
    base, api = management
    other = client(f'{base}/other', 'apigatewaymanagementapi')
    with connect(f'{base}/live'.replace('http://', 'ws://'), proxy=None,
                 open_timeout=5, close_timeout=5) as live, \
            connect(f'{base}/other'.replace('http://', 'ws://'), proxy=None,
                    open_timeout=5, close_timeout=5) as alternate:
        live.send('identify')
        alternate.send('identify')
        live_id = live.recv(timeout=5)
        alternate_id = alternate.recv(timeout=5)
        assert_gone(other, live_id)
        assert_gone(api, alternate_id)
        api.post_to_connection(ConnectionId=live_id, Data=b'live')
        other.post_to_connection(ConnectionId=alternate_id, Data=b'other')
        assert live.recv(timeout=5) == 'live'
        assert alternate.recv(timeout=5) == 'other'


def test_peer_close_removes_connection(management):
    base, api = management
    with connect(f'{base}/live'.replace('http://', 'ws://'), proxy=None,
                 open_timeout=5, close_timeout=5) as socket:
        socket.send('identify')
        connection_id = socket.recv(timeout=5)
        api.get_connection(ConnectionId=connection_id)
    deadline = time.monotonic() + 5
    while True:
        try:
            api.get_connection(ConnectionId=connection_id)
        except ClientError as error:
            assert error.response['ResponseMetadata']['HTTPStatusCode'] == 410
            break
        assert time.monotonic() < deadline, 'Closed connection remains registered'
        time.sleep(0.05)
    assert_gone(api, connection_id)


def test_backend_can_push_before_integration_finishes(emulator):
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    _, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    aid = websocket(api)
    base = f'{endpoint}/_aws/apigateway/{aid}/live'
    management = client(base, 'apigatewaymanagementapi')
    received = threading.Event()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            connection_id = self.rfile.read(int(self.headers['Content-Length'])).decode()
            management.post_to_connection(ConnectionId=connection_id, Data=b'callback')
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'complete' if received.wait(5) else b'timed out')

    with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            iid = api.create_integration(
                ApiId=aid, IntegrationType='HTTP', IntegrationMethod='POST',
                IntegrationUri=f'http://127.0.0.1:{server.server_port}/callback',
                RequestTemplates={'$default': '$context.connectionId'})['IntegrationId']
            api.create_integration_response(ApiId=aid, IntegrationId=iid, IntegrationResponseKey='$default')
            rid = api.create_route(ApiId=aid, RouteKey='$default', Target=f'integrations/{iid}',
                                   RouteResponseSelectionExpression='$default')['RouteId']
            api.create_route_response(ApiId=aid, RouteId=rid, RouteResponseKey='$default')
            api.create_stage(ApiId=aid, StageName='live', AutoDeploy=True)
            with connect(base.replace('http://', 'ws://'), proxy=None, close_timeout=2) as socket:
                socket.send('start')
                assert socket.recv(timeout=4) == 'callback'
                received.set()
                assert socket.recv(timeout=4) == 'complete'
        finally:
            received.set()
            server.shutdown()
            thread.join(timeout=5)


def test_payload_limit(management):
    import requests

    base, api = management
    with connect(f'{base}/live'.replace('http://', 'ws://'), proxy=None, close_timeout=2) as socket:
        socket.send('identify')
        cid = socket.recv(timeout=5)
        response = requests.post(f'{base}/live/@connections/{cid}', data=b'x' * 131073, timeout=5)
        assert response.status_code == 413
        assert response.headers['x-amzn-errortype'] == 'PayloadTooLargeException'
        api.post_to_connection(ConnectionId=cid, Data=b'y' * 131072)
        assert socket.recv(timeout=5) == 'y' * 131072


def test_restart_preserves_deployment_but_invalidates_connection(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    aid = websocket(api)
    mock_route(api, aid, '$default', '$context.connectionId')
    api.create_stage(ApiId=aid, StageName='live', AutoDeploy=True)
    base = f'{endpoint}/_aws/apigateway/{aid}/live'
    management = client(base, 'apigatewaymanagementapi')
    url = base.replace('http://', 'ws://')
    with connect(url, proxy=None, close_timeout=2) as socket:
        socket.send('identify')
        cid = socket.recv(timeout=5)
        process.kill()
        process.wait(timeout=10)
    emulator()
    assert_gone(management, cid)
    with connect(url, proxy=None, close_timeout=2) as socket:
        socket.send('identify')
        new = socket.recv(timeout=5)
        assert new != cid
        management.post_to_connection(ConnectionId=new, Data=b'after restart')
        assert socket.recv(timeout=5) == 'after restart'


def test_parallel_pushes_are_isolated_by_api_and_connection(emulator):
    from concurrent.futures import ThreadPoolExecutor
    from contextlib import ExitStack

    _, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    targets = []
    with ExitStack() as stack:
        for _ in range(2):
            aid = websocket(api)
            mock_route(api, aid, '$default', '$context.connectionId')
            api.create_stage(ApiId=aid, StageName='live', AutoDeploy=True)
            base = f'{endpoint}/_aws/apigateway/{aid}/live'
            management = client(base, 'apigatewaymanagementapi')
            for _ in range(4):
                socket = stack.enter_context(connect(base.replace('http://', 'ws://'), proxy=None, close_timeout=2))
                socket.send('identify')
                targets.append((management, socket, socket.recv(timeout=5)))
        assert_gone(targets[0][0], targets[-1][2])
        assert_gone(targets[-1][0], targets[0][2])

        def push(target):
            management, socket, cid = target
            expected = [f'{cid}/{i}' for i in range(24)]
            for message in expected:
                management.post_to_connection(ConnectionId=cid, Data=message.encode())
            assert [socket.recv(timeout=5) for _ in expected] == expected

        with ThreadPoolExecutor(max_workers=len(targets)) as pool:
            list(pool.map(push, targets))


def test_management_alias_and_custom_domain_share_the_same_connection(emulator):
    import requests
    from test_apigatewayv2_domains import CONFIG, DOMAIN

    _, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    aid = websocket(api)
    mock_route(api, aid, '$default', '$context.connectionId')
    api.create_stage(ApiId=aid, StageName='live', AutoDeploy=True)
    api.create_domain_name(DomainName=DOMAIN, DomainNameConfigurations=CONFIG)
    api.create_api_mapping(DomainName=DOMAIN, ApiId=aid, Stage='live', ApiMappingKey='chat')
    base = f'{endpoint}/execute-api/{aid}/live'
    management = client(base, 'apigatewaymanagementapi')
    with connect(base.replace('http://', 'ws://'), proxy=None, close_timeout=2) as socket:
        socket.send('identify')
        cid = socket.recv(timeout=5)
        management.post_to_connection(ConnectionId=cid, Data=b'alias')
        assert socket.recv(timeout=5) == 'alias'
        url = f'{endpoint}/chat/@connections/{cid}'
        response = requests.post(url, headers={'Host': DOMAIN}, data=b'custom', timeout=5)
        assert response.status_code == 200
        assert socket.recv(timeout=5) == 'custom'
        assert requests.delete(url, headers={'Host': DOMAIN}, timeout=5).status_code == 204
        assert_gone(management, cid)
