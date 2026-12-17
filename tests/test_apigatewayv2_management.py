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
