import json

import pytest
from websockets.sync.client import connect

from test_apigatewayv2_models import websocket
from test_apigatewayv2_websocket_http import http_backend
from test_lambda_native import native, native_create
from test_sns import client
from test_discovered_logs import services


SOURCE = '''import json, os, urllib.request

def handler(event, context):
    request = urllib.request.Request(os.environ['CAPTURE'],
        data=json.dumps(event).encode(), headers={'Content-Type': 'application/json'})
    with urllib.request.urlopen(request, timeout=2) as response:
        response.read()
    if event['payload']['action'] == 'fail':
        raise ValueError('mapped failure')
    return {'result': event}
'''

REQUEST = '''#set($payload = $input.json('$'))
{"payload": $payload, "connection": "$context.connectionId",
 "tenant": "$stageVariables.tenant", "revision": "original"}'''

RESPONSE = '''#set($result = $input.json('$.result'))
{"result": $result, "connection": "$context.connectionId",
 "tenant": "$stageVariables.tenant", "mapping": "original"}'''


@pytest.fixture
def custom_socket(native, name, http_backend):
    _, functions, _ = native
    endpoint = functions.meta.endpoint_url
    backend, calls = http_backend
    function = native_create(functions, name, SOURCE, runtime='python3.12',
                             Environment={'Variables': {'CAPTURE': backend + '/event'}})
    api = client(endpoint, 'apigatewayv2')
    aid = websocket(api)
    iid = api.create_integration(
        ApiId=aid, IntegrationType='AWS', IntegrationMethod='POST',
        IntegrationUri=(f'arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/'
                        f'{function["FunctionArn"]}/invocations'),
        RequestTemplates={'application/json': REQUEST},
    )['IntegrationId']
    routes = {}
    for key in ('echo', 'fail', 'silent', '$default'):
        rid = api.create_route(
            ApiId=aid, RouteKey=key, Target=f'integrations/{iid}',
            RouteResponseSelectionExpression='$default',
        )['RouteId']
        routes[key] = rid
        if key != 'silent':
            api.create_route_response(ApiId=aid, RouteId=rid, RouteResponseKey='$default')
    response = api.create_integration_response(
        ApiId=aid, IntegrationId=iid, IntegrationResponseKey='$default',
        ResponseTemplates={'application/json': RESPONSE},
    )['IntegrationResponseId']
    api.create_integration_response(
        ApiId=aid, IntegrationId=iid, IntegrationResponseKey='/^mapped failure$/',
        ResponseTemplates={'application/json': '''#set($error = $input.json('$.errorMessage'))
{"error": $error, "connection": "$context.connectionId"}'''},
    )
    deployment = api.create_deployment(ApiId=aid)['DeploymentId']
    api.create_stage(ApiId=aid, StageName='live', DeploymentId=deployment,
                     StageVariables={'tenant': 'local'})
    url = endpoint.replace('http://', 'ws://') + f'/_aws/apigateway/{aid}/live'
    return api, aid, iid, response, routes, url, calls


def test_custom_lambda_request_response_and_error_recovery(custom_socket):
    _, _, _, _, _, url, calls = custom_socket
    with connect(url, proxy=None, open_timeout=5, close_timeout=2) as socket:
        connection = None
        for action in ('echo', 'unmatched', 'fail', 'echo'):
            payload = {'action': action, 'text': 'hello λ "quoted"', 'items': [1, True]}
            socket.send(json.dumps(payload))
            reply = json.loads(socket.recv(timeout=5))
            method, path, body = calls.get(timeout=5)
            event = json.loads(body)
            assert (method, path) == ('POST', '/event')
            assert event['connection']
            if connection is None:
                connection = event['connection']
            assert event == {'payload': payload, 'connection': connection,
                             'tenant': 'local', 'revision': 'original'}
            if action == 'fail':
                assert reply == {'error': 'mapped failure', 'connection': connection}
            else:
                assert reply == {'result': event, 'connection': connection,
                                 'tenant': 'local', 'mapping': 'original'}


def test_custom_lambda_one_way_requires_route_response(custom_socket):
    _, _, _, _, _, url, calls = custom_socket
    with connect(url, proxy=None, open_timeout=5, close_timeout=2) as socket:
        socket.send('{"action":"silent"}')
        event = json.loads(calls.get(timeout=5)[2])
        assert event['payload'] == {'action': 'silent'}
        with pytest.raises(TimeoutError):
            socket.recv(timeout=0.25)
        socket.send('{"action":"echo"}')
        reply = json.loads(socket.recv(timeout=5))
        assert reply['result']['payload'] == {'action': 'echo'}
        assert reply['connection'] == event['connection']


def test_custom_lambda_changes_require_deployment(custom_socket):
    api, aid, iid, response, routes, url, calls = custom_socket
    api.update_integration(ApiId=aid, IntegrationId=iid,
                           RequestTemplates={'application/json': REQUEST.replace('original', 'updated')})
    api.update_integration_response(
        ApiId=aid, IntegrationId=iid, IntegrationResponseId=response,
        ResponseTemplates={'application/json': RESPONSE.replace('original', 'updated')},
    )
    api.create_route_response(ApiId=aid, RouteId=routes['silent'], RouteResponseKey='$default')
    for revision in ('original', 'updated'):
        if revision == 'updated':
            api.create_deployment(ApiId=aid, StageName='live')
        with connect(url, proxy=None, open_timeout=5, close_timeout=2) as socket:
            socket.send('{"action":"echo"}')
            reply = json.loads(socket.recv(timeout=5))
            event = json.loads(calls.get(timeout=5)[2])
            assert event['revision'] == revision
            assert reply['result'] == event
            assert reply['mapping'] == revision
            socket.send('{"action":"silent"}')
            event = json.loads(calls.get(timeout=5)[2])
            assert event['payload'] == {'action': 'silent'}
            if revision == 'original':
                with pytest.raises(TimeoutError):
                    socket.recv(timeout=0.25)
            else:
                reply = json.loads(socket.recv(timeout=5))
                assert reply['result'] == event
                assert reply['mapping'] == 'updated'


def test_separate_custom_lambda_json_passthrough_and_error_selection(services, monkeypatch):
    monkeypatch.setenv('AWS_MOCK_LAMBDA_DOCKER', 'false')
    _, endpoint, _ = services('apigatewayv2')
    _, owner, _ = services('lambda', '--docker', '/nonexistent/docker')
    api = client(endpoint, 'apigatewayv2')
    functions = client(owner, 'lambda')
    source = '''def handler(event, context):
    if event.get('fail'):
        raise ValueError('invalid item')
    return event
'''
    arn = native_create(functions, 'passthrough', source)['FunctionArn']
    aid = websocket(api)
    iid = api.create_integration(
        ApiId=aid, IntegrationType='AWS', IntegrationMethod='POST',
        IntegrationUri=arn, PassthroughBehavior='WHEN_NO_TEMPLATES',
    )['IntegrationId']
    rid = api.create_route(ApiId=aid, RouteKey='$default', Target=f'integrations/{iid}',
                           RouteResponseSelectionExpression='$default')['RouteId']
    api.create_route_response(ApiId=aid, RouteId=rid, RouteResponseKey='$default')
    api.create_integration_response(ApiId=aid, IntegrationId=iid, IntegrationResponseKey='$default')
    api.create_integration_response(ApiId=aid, IntegrationId=iid, IntegrationResponseKey='/invalid .*/',
                                    ResponseTemplates={'$default': 'rejected'})
    api.create_stage(ApiId=aid, StageName='live', AutoDeploy=True)
    url = endpoint.replace('http://', 'ws://') + f'/_aws/apigateway/{aid}/live'
    with connect(url, proxy=None, open_timeout=5, close_timeout=2) as socket:
        event = {'errorMessage': 'invalid item', 'items': [1, 'text', None]}
        socket.send(json.dumps(event))
        assert json.loads(socket.recv(timeout=5)) == event
        socket.send('{"fail":true}')
        assert socket.recv(timeout=5) == 'rejected'
        socket.send('{"ok":true}')
        assert json.loads(socket.recv(timeout=5)) == {'ok': True}


@pytest.mark.parametrize('behavior', ['NEVER', 'WHEN_NO_TEMPLATES'])
def test_unmatched_template_does_not_invoke_lambda(custom_socket, behavior):
    api, aid, iid, _, _, url, calls = custom_socket
    api.update_integration(ApiId=aid, IntegrationId=iid,
                           TemplateSelectionExpression='$request.body.action',
                           RequestTemplates={'echo': REQUEST}, PassthroughBehavior=behavior)
    deployment = api.create_deployment(ApiId=aid)['DeploymentId']
    api.update_stage(ApiId=aid, StageName='live', DeploymentId=deployment)
    with connect(url, proxy=None, open_timeout=5, close_timeout=2) as socket:
        socket.send('{"action":"unmatched"}')
        assert json.loads(socket.recv(timeout=5))['message'] == 'Internal server error'
        socket.send('{"action":"echo"}')
        received = json.loads(calls.get(timeout=5)[2])
        assert received['payload'] == {'action': 'echo'}
        assert json.loads(socket.recv(timeout=5))['result'] == received
