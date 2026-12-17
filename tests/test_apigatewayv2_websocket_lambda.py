import json
from queue import Empty

import pytest
from websockets.exceptions import InvalidStatus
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
    if event['requestContext']['routeKey'] == '$connect':
        return {'statusCode': 403 if (event.get('queryStringParameters') or {}).get('deny') else 200,
                'body': 'connect body must not be sent'}
    body = event.get('body', '')
    if body == '{"action":"fail"}':
        raise ValueError('private Lambda failure')
    if body == '{"action":"malformed"}':
        return {'statusCode': 200, 'body': {'invalid': 'object'}}
    return {'statusCode': 200, 'body': 'lambda:' + body}
'''


@pytest.fixture
def lambda_socket(native, name, http_backend):
    _, functions, _ = native
    endpoint = functions.meta.endpoint_url
    backend, calls = http_backend
    function = native_create(functions, name, SOURCE, runtime='python3.12',
                             Environment={'Variables': {'CAPTURE': backend + '/event'}})
    api = client(endpoint, 'apigatewayv2')
    aid = websocket(api)
    iid = api.create_integration(
        ApiId=aid, IntegrationType='AWS_PROXY', IntegrationMethod='POST',
        IntegrationUri=(f'arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/'
                        f'{function["FunctionArn"]}/invocations'),
    )['IntegrationId']
    for key in ('$connect', '$disconnect', 'echo', 'silent', 'fail', 'malformed', '$default'):
        rid = api.create_route(
            ApiId=aid, RouteKey=key, Target=f'integrations/{iid}',
            RouteResponseSelectionExpression='$default',
        )['RouteId']
        if key not in ('$connect', '$disconnect', 'silent'):
            api.create_route_response(ApiId=aid, RouteId=rid, RouteResponseKey='$default')
    api.create_stage(ApiId=aid, StageName='live', AutoDeploy=True)
    url = endpoint.replace('http://', 'ws://') + f'/_aws/apigateway/{aid}/live'
    return url, aid, calls


def test_lambda_proxy_lifecycle_and_event_format(lambda_socket):
    url, aid, calls = lambda_socket
    with connect(url + '?tag=hello%20world&tag=again', proxy=None, open_timeout=5,
                 close_timeout=2, additional_headers={'X-Example': 'header-value'}) as socket:
        method, path, payload = calls.get(timeout=5)
        assert (method, path) == ('POST', '/event')
        opened = json.loads(payload)
        context = opened['requestContext']
        assert context['routeKey'] == '$connect'
        assert context['eventType'] == 'CONNECT'
        assert context['apiId'] == aid
        assert context['stage'] == 'live'
        assert context['connectionId']
        assert context['requestId']
        assert context['connectedAt'] > 0
        assert context['requestTimeEpoch'] >= context['connectedAt']
        assert context['identity']['sourceIp'] == '127.0.0.1'
        assert {key.lower(): value for key, value in opened['headers'].items()}['x-example'] == 'header-value'
        assert opened['multiValueQueryStringParameters']['tag'] == ['hello world', 'again']
        with pytest.raises(TimeoutError):
            socket.recv(timeout=0.25)
        for message, key in [('{"action":"echo","text":"hello λ"}', 'echo'),
                             ('plain text', '$default')]:
            socket.send(message)
            assert socket.recv(timeout=5) == 'lambda:' + message
            event = json.loads(calls.get(timeout=5)[2])
            assert event['body'] == message
            assert event['isBase64Encoded'] is False
            assert event['requestContext']['eventType'] == 'MESSAGE'
            assert event['requestContext']['routeKey'] == key
            assert event['requestContext']['connectionId'] == context['connectionId']
            assert event['requestContext']['connectedAt'] == context['connectedAt']
            assert event['requestContext']['requestId'] != context['requestId']
    closed = json.loads(calls.get(timeout=5)[2])
    assert closed['requestContext']['routeKey'] == '$disconnect'
    assert closed['requestContext']['eventType'] == 'DISCONNECT'
    assert closed['requestContext']['connectionId'] == context['connectionId']
    assert closed['requestContext']['disconnectStatusCode'] == 1000


def test_lambda_proxy_rejected_connect(lambda_socket):
    url, _, calls = lambda_socket
    with pytest.raises(InvalidStatus) as rejected:
        with connect(url + '?deny=true', proxy=None, open_timeout=5, close_timeout=2):
            pytest.fail('Rejected Lambda connect completed the handshake')
    assert rejected.value.response.status_code == 403
    event = json.loads(calls.get(timeout=5)[2])
    assert event['requestContext']['routeKey'] == '$connect'
    assert event['queryStringParameters']['deny'] == 'true'
    with pytest.raises(Empty):
        calls.get(timeout=0.25)


def test_lambda_proxy_one_way_requires_route_response(lambda_socket):
    url, _, calls = lambda_socket
    with connect(url, proxy=None, open_timeout=5, close_timeout=2) as socket:
        calls.get(timeout=5)
        socket.send('{"action":"silent"}')
        event = json.loads(calls.get(timeout=5)[2])
        assert event['requestContext']['routeKey'] == 'silent'
        assert event['body'] == '{"action":"silent"}'
        with pytest.raises(TimeoutError):
            socket.recv(timeout=0.25)
        socket.send('{"action":"echo"}')
        assert socket.recv(timeout=5) == 'lambda:{"action":"echo"}'


@pytest.mark.parametrize('action', ['fail', 'malformed'])
def test_lambda_proxy_errors_leave_connection_usable(lambda_socket, action):
    url, _, calls = lambda_socket
    with connect(url, proxy=None, open_timeout=5, close_timeout=2) as socket:
        opened = json.loads(calls.get(timeout=5)[2])
        socket.send('{"action":"' + action + '"}')
        error = json.loads(socket.recv(timeout=5))
        assert error['message'] == 'Internal server error'
        assert error['connectionId'] == opened['requestContext']['connectionId']
        assert error['requestId']
        socket.send('{"action":"echo"}')
        assert socket.recv(timeout=5) == 'lambda:{"action":"echo"}'


def test_separate_lambda_alias_posts_to_open_socket(services, monkeypatch):
    monkeypatch.setenv('AWS_MOCK_LAMBDA_DOCKER', 'false')
    _, endpoint, _ = services('apigatewayv2')
    _, owner, _ = services('lambda', '--docker', '/nonexistent/docker')
    api = client(endpoint, 'apigatewayv2')
    functions = client(owner, 'lambda')
    aid = websocket(api)
    base = f'{endpoint}/_aws/apigateway/{aid}/live'
    source = '''import json, os, urllib.request

def handler(event, context):
    ctx = event['requestContext']
    payload = {'body': event['body'], 'messageId': ctx['messageId'],
               'version': context.function_version, 'tenant': event['stageVariables']['tenant']}
    url = os.environ['CALLBACK'] + '/@connections/' + ctx['connectionId']
    with urllib.request.urlopen(url, data=json.dumps(payload).encode(), timeout=2) as response:
        response.read()
    return {'statusCode': 200, 'body': 'not sent'}
'''
    native_create(functions, 'callback', source, Publish=True,
                  Environment={'Variables': {'CALLBACK': base}})
    arn = functions.create_alias(FunctionName='callback', Name='published', FunctionVersion='1')['AliasArn']
    iid = api.create_integration(ApiId=aid, IntegrationType='AWS_PROXY', IntegrationMethod='POST',
                                 IntegrationUri=arn)['IntegrationId']
    api.create_route(ApiId=aid, RouteKey='$default', Target=f'integrations/{iid}')
    api.create_stage(ApiId=aid, StageName='live', AutoDeploy=True, StageVariables={'tenant': 'local'})
    with connect(base.replace('http://', 'ws://'), proxy=None, close_timeout=2) as socket:
        ids = set()
        for message in ['first', 'second']:
            socket.send(message)
            payload = json.loads(socket.recv(timeout=5))
            ids.add(payload.pop('messageId'))
            assert payload == {'body': message, 'tenant': 'local', 'version': '1'}
        assert len(ids) == 2
