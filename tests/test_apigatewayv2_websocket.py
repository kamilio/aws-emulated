import pytest
from websockets.exceptions import ConnectionClosed
from websockets.sync.client import connect

from test_apigatewayv2_models import websocket
from test_sns import client


def mock_route(api, aid, key, reply, response_key='$default', route_response=True):
    iid = api.create_integration(
        ApiId=aid, IntegrationType='MOCK',
        RequestTemplates={'$default': '{"statusCode":200}'},
        TemplateSelectionExpression='$default')['IntegrationId']
    response = api.create_integration_response(
        ApiId=aid, IntegrationId=iid, IntegrationResponseKey=response_key,
        ResponseTemplates={'$default': reply}, TemplateSelectionExpression='$default')
    rid = api.create_route(
        ApiId=aid, RouteKey=key, Target=f'integrations/{iid}',
        RouteResponseSelectionExpression='$default')['RouteId']
    if route_response:
        api.create_route_response(ApiId=aid, RouteId=rid, RouteResponseKey='$default')
    return iid, response['IntegrationResponseId']


@pytest.mark.parametrize('response_key', ['/200/', '$default'])
def test_mock_routes_and_default_fallback(emulator, response_key):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    aid = websocket(api)
    mock_route(api, aid, 'hello', 'hello reply', response_key)
    mock_route(api, aid, '$default', 'fallback reply', response_key)
    deployment = api.create_deployment(ApiId=aid)['DeploymentId']
    api.create_stage(ApiId=aid, StageName='live', DeploymentId=deployment)
    url = endpoint.replace('http://', 'ws://') + f'/_aws/apigateway/{aid}/live'
    with connect(url, open_timeout=5, close_timeout=5, proxy=None) as socket:
        for payload, expected in [
            ('{"action":"hello"}', 'hello reply'),
            ('{"action":"unknown"}', 'fallback reply'),
            ('{}', 'fallback reply'),
            ('plain text', 'fallback reply'),
            ('{"action":', 'fallback reply'),
            ('{"action":"hello"}', 'hello reply'),
        ]:
            socket.send(payload)
            assert socket.recv(timeout=5) == expected


def test_one_way_route_and_binary_close(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    aid = websocket(api)
    mock_route(api, aid, 'silent', 'must not be returned', route_response=False)
    mock_route(api, aid, 'hello', 'still connected')
    api.create_stage(ApiId=aid, StageName='live', AutoDeploy=True)
    url = endpoint.replace('http://', 'ws://') + f'/_aws/apigateway/{aid}/live'
    with connect(url, open_timeout=5, close_timeout=5, proxy=None) as socket:
        socket.send('{"action":"silent"}')
        with pytest.raises(TimeoutError):
            socket.recv(timeout=0.25)
        socket.send('{"action":"hello"}')
        assert socket.recv(timeout=5) == 'still connected'
        socket.send(b'{"action":"hello"}')
        with pytest.raises(ConnectionClosed) as closed:
            socket.recv(timeout=5)
        assert closed.value.rcvd.code == 1003


def test_pinned_and_automatic_stages_across_reconnect_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    aid = websocket(api)
    iid, response_id = mock_route(api, aid, 'hello', 'original')
    stage = api.create_stage(ApiId=aid, StageName='automatic', AutoDeploy=True)
    api.create_stage(ApiId=aid, StageName='pinned', DeploymentId=stage['DeploymentId'])
    url = endpoint.replace('http://', 'ws://') + f'/_aws/apigateway/{aid}'
    for name in ['automatic', 'pinned']:
        with connect(f'{url}/{name}', open_timeout=5, close_timeout=5, proxy=None) as socket:
            socket.send('{"action":"hello"}')
            assert socket.recv(timeout=5) == 'original'
    api.update_integration_response(
        ApiId=aid, IntegrationId=iid, IntegrationResponseId=response_id,
        ResponseTemplates={'$default': 'updated'})
    assert api.get_stage(ApiId=aid, StageName='automatic')['DeploymentId'] != stage['DeploymentId']
    assert api.get_stage(ApiId=aid, StageName='pinned')['DeploymentId'] == stage['DeploymentId']
    for restart in [False, True]:
        if restart:
            process.kill()
            process.wait(timeout=10)
            emulator()
        for name, expected in [('automatic', 'updated'), ('pinned', 'original')]:
            with connect(f'{url}/{name}', open_timeout=5, close_timeout=5, proxy=None) as socket:
                socket.send('{"action":"hello"}')
                assert socket.recv(timeout=5) == expected


def test_fragmented_message_limits_and_connection_context(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    aid = websocket(api)
    mock_route(api, aid, '$default', '$context.stage:$context.routeKey:$context.connectionId')
    api.create_stage(ApiId=aid, StageName='live', AutoDeploy=True)
    url = endpoint.replace('http://', 'ws://') + f'/_aws/apigateway/{aid}/live'
    ids = set()
    for oversized in ['x' * 32769, ['x' * 32768] * 4 + ['x']]:
        with connect(url, proxy=None, close_timeout=2) as socket:
            socket.send(['x' * 32768] * 4)
            response = socket.recv(timeout=5)
            assert response.startswith('live:$default:')
            ids.add(response)
            socket.send('again')
            assert socket.recv(timeout=5) == response
            socket.send(oversized)
            with pytest.raises(ConnectionClosed) as closed:
                socket.recv(timeout=5)
            assert closed.value.rcvd.code == 1009
    assert len(ids) == 2


def test_composite_route_and_json_mapping_recover_from_unmatched_messages(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    aid = api.create_api(Name='composite', ProtocolType='WEBSOCKET',
                         RouteSelectionExpression='${request.body.op}/${request.body.scope.name}')['ApiId']
    iid = api.create_integration(
        ApiId=aid, IntegrationType='MOCK', TemplateSelectionExpression='$request.body.op',
        RequestTemplates={'read': '''{"statusCode":201,"result":$input.json('$.value')}'''}
    )['IntegrationId']
    api.create_integration_response(
        ApiId=aid, IntegrationId=iid, IntegrationResponseKey='/2[0-9][0-9]/',
        TemplateSelectionExpression='$integration.response.statuscode',
        ResponseTemplates={'201': """$context.routeKey:$input.path('$.result')"""})
    rid = api.create_route(ApiId=aid, RouteKey='read/item', Target=f'integrations/{iid}',
                           RouteResponseSelectionExpression='$default')['RouteId']
    api.create_route_response(ApiId=aid, RouteId=rid, RouteResponseKey='$default')
    api.create_stage(ApiId=aid, StageName='live', AutoDeploy=True)
    url = endpoint.replace('http://', 'ws://') + f'/_aws/apigateway/{aid}/live'
    with connect(url, proxy=None, close_timeout=2) as socket:
        socket.send('unmatched')
        assert 'Not Found' in socket.recv(timeout=5)
        socket.send('{"op":"read","scope":{"name":"item"},"value":"hello"}')
        assert socket.recv(timeout=5) == 'read/item:hello'
