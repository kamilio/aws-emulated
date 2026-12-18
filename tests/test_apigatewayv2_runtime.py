import base64
import http.client
import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

import pytest
import requests
from test_sns import client
from test_apigatewayv2 import setup
from test_lambda_runtime import create


@pytest.fixture
def backend():
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args): pass
        def do_GET(self):
            if self.path.startswith('/slow'): time.sleep(0.25)
            payload = json.dumps({'path': self.path, 'method': self.command, 'headers': {key.lower(): self.headers.get_all(key) for key in self.headers}, 'body': base64.b64encode(self.rfile.read(int(self.headers.get('content-length', '0')))).decode()}).encode()
            if self.path.startswith('/redirect'):
                self.send_response(307); self.send_header('Location', '/redirected')
            else: self.send_response(201)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Set-Cookie', 'one=1'); self.send_header('Set-Cookie', 'two=2')
            self.send_header('Connection', 'x-hop'); self.send_header('X-Hop', 'must disappear')
            self.send_header('Content-Length', str(len(payload)))
            self.end_headers()
            try: self.wfile.write(payload)
            except BrokenPipeError: pass
        do_POST = do_GET
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
    yield f'http://127.0.0.1:{server.server_port}'
    server.shutdown(); server.server_close(); thread.join(timeout=5)


def send(url, method='GET', headers=(), body=b''):
    target = urlsplit(url)
    conn = http.client.HTTPConnection(target.hostname, target.port, timeout=10)
    conn.putrequest(method, target.path + ('?' + target.query if target.query else ''))
    for key, value in headers: conn.putheader(key, value)
    conn.putheader('Content-Length', str(len(body))); conn.endheaders(body)
    response = conn.getresponse(); payload = response.read(); fields = response.getheaders()
    conn.close()
    return response.status, fields, payload


def test_http_proxy_stage_snapshots_routing_cors_and_restart(emulator, backend):
    process, endpoint, _ = emulator(); api = client(endpoint, 'apigatewayv2')
    created, integration, route = setup(api, backend + '/original')
    aid, url, iid = created['ApiId'], created['ApiEndpoint'], integration['IntegrationId']
    deployment = api.create_deployment(ApiId=aid)['DeploymentId']
    api.create_stage(ApiId=aid, StageName='prod', DeploymentId=deployment)
    api.create_stage(ApiId=aid, StageName='$default', AutoDeploy=True)
    assert requests.get(url + '/anything', timeout=5).json()['path'] == '/original'
    api.update_integration(ApiId=aid, IntegrationId=iid, IntegrationUri=backend + '/updated')
    assert requests.get(url + '/anything', timeout=5).json()['path'] == '/updated'
    assert requests.get(url + '/prod/anything', timeout=5).json()['path'] == '/original'
    fixed = api.create_integration(ApiId=aid, IntegrationType='HTTP_PROXY', IntegrationMethod='POST', IntegrationUri=backend + '/exact/{id}')['IntegrationId']
    api.create_route(ApiId=aid, RouteKey='GET /orders/{id}', Target='integrations/' + fixed)
    status, headers, payload = send(url + '/orders/a%20b?dup=one&dup=two&space=a+b', headers=[('X-Duplicate', 'one'), ('X-Duplicate', 'two'), ('Connection', 'x-private'), ('X-Private', 'must disappear'), ('X-Forwarded-For', 'spoofed')], body=b'\x00\xff')
    value = json.loads(payload)
    assert status == 201 and value['method'] == 'POST'
    assert value['path'] == '/exact/a%20b?dup=one&dup=two&space=a+b'
    assert value['headers']['x-duplicate'] == ['one', 'two']
    assert value['headers']['x-forwarded-for'] == ['127.0.0.1']
    assert 'x-private' not in value['headers']
    assert base64.b64decode(value['body']) == b'\x00\xff'
    assert [v for k, v in headers if k.lower() == 'set-cookie'] == ['one=1', 'two=2']
    assert not any(k.lower() == 'x-hop' for k, _ in headers)
    assert requests.get(url + '/orders/a%2Fb', timeout=5).json()['path'] == '/exact/a%2Fb'
    literal = api.create_integration(ApiId=aid, IntegrationType='HTTP_PROXY', IntegrationMethod='ANY', IntegrationUri=backend + '/literal')['IntegrationId']
    api.create_route(ApiId=aid, RouteKey='ANY /orders/latest', Target='integrations/' + literal)
    assert requests.get(url + '/orders/latest', timeout=5).json()['path'] == '/literal'
    api.update_api(ApiId=aid, CorsConfiguration={'AllowOrigins': ['https://app.example'], 'AllowMethods': ['GET', 'POST'], 'AllowHeaders': ['x-test'], 'AllowCredentials': True, 'ExposeHeaders': ['x-reply'], 'MaxAge': 60})
    preflight = requests.options(url + '/not-a-route', headers={'Origin': 'https://app.example', 'Access-Control-Request-Method': 'GET'}, timeout=5)
    assert preflight.status_code == 204 and preflight.headers['Access-Control-Allow-Origin'] == 'https://app.example'
    assert preflight.headers['Access-Control-Max-Age'] == '60'
    assert requests.get(url + '/orders/latest', headers={'Origin': 'https://app.example'}, timeout=5).headers['Access-Control-Expose-Headers'] == 'x-reply'
    process.kill(); process.wait(timeout=10); emulator()
    assert requests.get(url + '/orders/latest', timeout=5).json()['path'] == '/literal'
    assert requests.get(url + '/prod/orders/latest', timeout=5).json()['path'] == '/original'
    deployment = api.create_deployment(ApiId=aid, StageName='prod')['DeploymentId']
    assert api.get_stage(ApiId=aid, StageName='prod')['DeploymentId'] == deployment
    assert requests.get(url + '/prod/orders/latest', timeout=5).json()['path'] == '/literal'
    api.update_api(ApiId=aid, DisableExecuteApiEndpoint=True)
    assert requests.get(url + '/orders/latest', timeout=5).status_code == 403


def test_proxy_redirect_timeout_and_undeployed_route(emulator, backend):
    _, endpoint, _ = emulator(); api = client(endpoint, 'apigatewayv2')
    created, integration, route = setup(api, backend + '/redirect')
    aid, url = created['ApiId'], created['ApiEndpoint']
    api.create_stage(ApiId=aid, StageName='$default')
    assert requests.get(url + '/anything', timeout=5).status_code == 404
    api.create_deployment(ApiId=aid, StageName='$default')
    response = requests.get(url + '/anything', allow_redirects=False, timeout=5)
    assert response.status_code == 307 and response.headers['Location'] == '/redirected'
    api.update_stage(ApiId=aid, StageName='$default', AutoDeploy=True)
    api.update_integration(ApiId=aid, IntegrationId=integration['IntegrationId'], IntegrationUri=backend + '/slow', TimeoutInMillis=50)
    assert requests.get(url + '/anything', timeout=5).status_code == 504
    assert requests.get(url, timeout=5).status_code == 404
    fallback = api.create_integration(ApiId=aid, IntegrationType='HTTP_PROXY', IntegrationUri=backend + '/fallback')['IntegrationId']
    api.create_route(ApiId=aid, RouteKey='$default', Target='integrations/' + fallback)
    assert requests.get(url, timeout=5).json()['path'] == '/fallback'


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires official Lambda runtime and Docker')
def test_real_lambda_payload_formats_binary_responses_errors_and_aliases(emulator):
    process, endpoint, _ = emulator(); api, functions = client(endpoint, 'apigatewayv2'), client(endpoint, 'lambda')
    source = '''import json, time
 def handler(event,context):
  mode=(event.get('queryStringParameters') or {}).get('mode','echo')
  if mode=='sleep': time.sleep(4)
  if mode=='error': raise ValueError('requested failure')
  if mode=='invalid': return {'statusCode':200, 'body': {'invalid':'object'}}
  if mode=='binary': return {'statusCode':206,'body':'AP8=','isBase64Encoded':True,'headers':{'X-Reply':'yes'},'cookies':['a=1','b=2']}
  if mode=='multi': return {'statusCode':202,'body':'accepted','headers':{'X-Multi':'ignored'},'multiValueHeaders':{'X-Multi':['one','two'],'Set-Cookie':['c=3','d=4']}}
  if event['version']=='1.0': return {'statusCode':200,'body':json.dumps(event)}
  return {'event':event,'version':context.function_version,'arn':context.invoked_function_arn}
'''.replace('\n ', '\n')
    function = create(functions, 'gateway', source, Publish=True)
    alias = functions.create_alias(FunctionName='gateway', Name='live', FunctionVersion='1')['AliasArn']
    created = api.create_api(Name='lambda-api', ProtocolType='HTTP')
    aid, url = created['ApiId'], created['ApiEndpoint']
    integration = api.create_integration(ApiId=aid, IntegrationType='AWS_PROXY', IntegrationMethod='POST', IntegrationUri=alias, PayloadFormatVersion='2.0')['IntegrationId']
    api.create_route(ApiId=aid, RouteKey='ANY /orders/{id}', Target='integrations/' + integration)
    api.create_stage(ApiId=aid, StageName='prod', AutoDeploy=True, StageVariables={'Environment':'production'})
    status, _, body = send(url + '/prod/orders/a%2Fb?dup=one&dup=two&space=a+b', method='POST', headers=[('Content-Type', 'application/octet-stream'), ('X-Duplicate','one'), ('X-Duplicate','two'), ('Cookie','one=1; two=2'), ('X-Forwarded-For','spoofed')], body=b'\x00\xff')
    result = json.loads(body); event = result['event']
    assert status == 200 and result['version'] == '1' and result['arn'] == alias
    assert event['version'] == '2.0' and event['rawPath'] == '/prod/orders/a%2Fb'
    assert event['pathParameters'] == {'id':'a/b'}
    assert event['headers']['x-duplicate'] == 'one,two' and 'cookie' not in event['headers']
    assert event['cookies'] == ['one=1','two=2']
    assert event['queryStringParameters'] == {'dup':'one,two','space':'a b'}
    assert event['rawQueryString'] == 'dup=one&dup=two&space=a+b'
    assert event['requestContext']['http']['sourceIp'] == '127.0.0.1'
    assert event['stageVariables'] == {'Environment':'production'}
    assert event['isBase64Encoded'] and base64.b64decode(event['body']) == b'\x00\xff'
    response = requests.get(url + '/prod/orders/1?mode=binary', timeout=10)
    assert response.status_code == 206 and response.content == b'\x00\xff'
    assert response.raw.headers.getlist('Set-Cookie') == ['a=1','b=2']
    for mode in ['error','invalid']:
        assert requests.get(url + '/prod/orders/1?mode=' + mode, timeout=10).status_code == 502
    api.update_integration(ApiId=aid, IntegrationId=integration, TimeoutInMillis=500)
    assert requests.get(url + '/prod/orders/slow?mode=sleep', timeout=10).status_code == 504
    api.update_integration(ApiId=aid, IntegrationId=integration, TimeoutInMillis=30000)
    recovered = requests.get(url + '/prod/orders/after-timeout', timeout=15)
    assert recovered.status_code == 200 and recovered.json()['event']['pathParameters']['id'] == 'after-timeout'
    api.update_integration(ApiId=aid, IntegrationId=integration, PayloadFormatVersion='1.0')
    status, _, body = send(url + '/prod/orders/3?dup=one&dup=two', headers=[('X-Duplicate','one'),('X-Duplicate','two'),('Content-Type','text/plain')], body=b'hello')
    event = json.loads(body)
    assert event['version'] == '1.0' and event['body'] == 'hello' and event['isBase64Encoded'] is False
    assert event['multiValueQueryStringParameters'] == {'dup':['one','two']}
    assert event['queryStringParameters'] == {'dup':'two'}
    assert event['multiValueHeaders']['x-duplicate'] == ['one','two']
    assert event['path'] == '/prod/orders/3'
    response = requests.get(url + '/prod/orders/1?mode=multi', timeout=10)
    assert response.status_code == 202 and response.text == 'accepted'
    assert response.raw.headers.getlist('X-Multi') == ['one','two']
    process.kill(); process.wait(timeout=10); emulator()
    assert requests.get(url + '/prod/orders/3', timeout=10).json()['version'] == '1.0'


@pytest.mark.skipif(not os.environ.get('AWS_MOCK_TEST_APIGATEWAY_ONLY_BINARY'), reason='Requires an API Gateway-only build')
def test_standalone_http_proxy_and_disabled_lambda_persistence(emulator, backend):
    import sqlite3
    binary = os.environ['AWS_MOCK_TEST_APIGATEWAY_ONLY_BINARY']
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint, 'apigatewayv2')
    created = api.create_api(Name='standalone', ProtocolType='HTTP', Target=backend + '/standalone')
    assert requests.get(created['ApiEndpoint'] + '/request', timeout=5).json()['path'] == '/standalone'
    functions = api.create_api(Name='disabled-lambda', ProtocolType='HTTP', Target='arn:aws:lambda:us-east-1:000000000000:function:example')
    assert requests.get(functions['ApiEndpoint'], timeout=5).status_code == 501
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert requests.get(functions['ApiEndpoint'], timeout=5).status_code == 501
    assert requests.get(created['ApiEndpoint'], timeout=5).json()['path'] == '/standalone'
    with sqlite3.connect(database) as db:
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert tables == {'apigateway_apis', 'apigateway_domains', 'apigateway_routing_rules', 'apigateway_api_mappings', 'apigateway_portal_resources', 'apigateway_resources', 'apigateway_jwks', 'apigateway_authorizer_generations', 'apigateway_authorizer_cache', 'apigateway_throttle', 'apigateway_vpc_links', 'apigateway_networks', 'apigateway_remote_listeners', 'apigateway_remote_cloudmap', 'apigateway_lambda_backends', 'apigateway_cognito_backends', 'discovered_credentials'}


def test_last_route_deletion_releases_empty_snapshot_and_preserves_manual_stage(emulator, backend):
    process, endpoint, _ = emulator(); api = client(endpoint, 'apigatewayv2')
    created, integration, route = setup(api, backend + '/snapshot')
    aid, url = created['ApiId'], created['ApiEndpoint']
    api.create_stage(ApiId=aid, StageName='$default', AutoDeploy=True)
    api.create_stage(ApiId=aid, StageName='automatic', AutoDeploy=True)
    old = api.get_stage(ApiId=aid, StageName='$default')['DeploymentId']
    assert api.get_stage(ApiId=aid, StageName='automatic')['DeploymentId'] == old
    api.create_stage(ApiId=aid, StageName='manual', DeploymentId=old)
    from test_apigatewayv2 import error
    error('ConflictException', api.delete_integration, ApiId=aid, IntegrationId=integration['IntegrationId'])
    assert requests.get(url + '/request', timeout=5).json()['path'] == '/snapshot'
    api.delete_route(ApiId=aid, RouteId=route['RouteId'])
    current = api.get_stage(ApiId=aid, StageName='$default')['DeploymentId']
    assert current != old
    assert api.get_stage(ApiId=aid, StageName='automatic')['DeploymentId'] == current
    assert api.get_stage(ApiId=aid, StageName='manual')['DeploymentId'] == old
    api.delete_integration(ApiId=aid, IntegrationId=integration['IntegrationId'])
    process.kill(); process.wait(timeout=10); emulator()
    for stage in ['', '/automatic']:
        assert requests.get(url + stage + '/request', timeout=5).status_code == 404
    assert requests.get(url + '/manual/request', timeout=5).json()['path'] == '/snapshot'
    count = len(api.get_deployments(ApiId=aid)['Items'])
    error('BadRequestException', api.create_deployment, ApiId=aid, StageName='manual')
    assert len(api.get_deployments(ApiId=aid)['Items']) == count
    assert api.get_stage(ApiId=aid, StageName='manual')['DeploymentId'] == old


def test_quick_create_target_and_route_updates_preserve_snapshots_and_rollback(emulator, backend):
    from test_apigatewayv2 import error
    process, endpoint, _ = emulator(); api = client(endpoint, 'apigatewayv2')
    created = api.create_api(Name='quick', ProtocolType='HTTP', Target=backend + '/old', RouteKey='GET /old')
    aid, url = created['ApiId'], created['ApiEndpoint']
    original_integration = api.get_integrations(ApiId=aid)['Items'][0]
    original_route = api.get_routes(ApiId=aid)['Items'][0]
    assert original_integration['PayloadFormatVersion'] == '1.0' and original_integration['ApiGatewayManaged'] is True
    old = api.get_stage(ApiId=aid, StageName='$default')['DeploymentId']
    api.create_stage(ApiId=aid, StageName='manual', DeploymentId=old)
    api.update_api(ApiId=aid, Target=backend + '/new', RouteKey='POST /new', Name='updated')
    assert api.get_routes(ApiId=aid)['Items'][0]['RouteId'] == original_route['RouteId']
    assert api.get_integrations(ApiId=aid)['Items'][0]['IntegrationId'] == original_integration['IntegrationId']
    assert requests.get(url + '/old', timeout=5).status_code == 404
    assert requests.post(url + '/new', timeout=5).json()['path'] == '/new'
    assert requests.get(url + '/manual/old', timeout=5).json()['path'] == '/old'
    current = api.get_stage(ApiId=aid, StageName='$default')['DeploymentId']
    error('BadRequestException', api.update_api, ApiId=aid, Target='ftp://invalid', Name='must rollback')
    api.create_route(ApiId=aid, RouteKey='POST /conflict', Target='integrations/' + original_integration['IntegrationId'])
    current = api.get_stage(ApiId=aid, StageName='$default')['DeploymentId']
    error('ConflictException', api.update_api, ApiId=aid, Target=backend + '/must-rollback', RouteKey='POST /conflict')
    assert api.get_api(ApiId=aid)['Name'] == 'updated'
    assert api.get_integrations(ApiId=aid)['Items'][0]['IntegrationUri'] == backend + '/new'
    assert api.get_stage(ApiId=aid, StageName='$default')['DeploymentId'] == current
    process.kill(); process.wait(timeout=10); emulator()
    assert requests.post(url + '/new', timeout=5).json()['path'] == '/new'
    assert requests.get(url + '/manual/old', timeout=5).json()['path'] == '/old'
    api.update_api(ApiId=aid, Target='arn:aws:lambda:us-east-1:000000000000:function:missing')
    integration = api.get_integrations(ApiId=aid)['Items'][0]
    assert integration['IntegrationType'] == 'AWS_PROXY' and integration['PayloadFormatVersion'] == '2.0' and integration['IntegrationMethod'] == 'POST'
    api.update_api(ApiId=aid, Target=backend + '/restored')
    assert requests.post(url + '/new', timeout=5).json()['path'] == '/restored'


def test_delete_cors_configuration_preserves_manual_deployment(emulator, backend):
    from test_apigatewayv2 import error
    process, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    created, _, route = setup(api, backend + '/cors')
    aid, url = created['ApiId'], created['ApiEndpoint']
    api.update_route(ApiId=aid, RouteId=route['RouteId'], RouteKey='GET /resource')
    api.update_api(ApiId=aid, CorsConfiguration={'AllowOrigins': ['https://app.example'], 'AllowMethods': ['GET']})
    automatic = api.create_stage(ApiId=aid, StageName='$default', AutoDeploy=True)
    old = automatic['DeploymentId']
    api.create_stage(ApiId=aid, StageName='manual', DeploymentId=old)
    headers = {'Origin': 'https://app.example'}
    preflight = {**headers, 'Access-Control-Request-Method': 'GET'}
    assert requests.options(url + '/resource', headers=preflight, timeout=5).status_code == 204
    response = api.delete_cors_configuration(ApiId=aid)
    assert response['ResponseMetadata']['HTTPStatusCode'] == 204
    assert 'CorsConfiguration' not in api.get_api(ApiId=aid)
    assert api.get_stage(ApiId=aid, StageName='$default')['DeploymentId'] != old
    assert api.get_stage(ApiId=aid, StageName='manual')['DeploymentId'] == old
    process.kill(); process.wait(timeout=10); emulator()
    assert 'Access-Control-Allow-Origin' not in requests.get(url + '/resource', headers=headers, timeout=5).headers
    assert requests.options(url + '/resource', headers=preflight, timeout=5).status_code == 404
    assert requests.options(url + '/manual/resource', headers=preflight, timeout=5).status_code == 204
    assert requests.get(url + '/manual/resource', headers=headers, timeout=5).headers['Access-Control-Allow-Origin'] == headers['Origin']
    api.create_deployment(ApiId=aid, StageName='manual')
    assert requests.options(url + '/manual/resource', headers=preflight, timeout=5).status_code == 404
    error('NotFoundException', api.delete_cors_configuration, ApiId='missing')
    other = client(endpoint, 'apigatewayv2', region='eu-west-1')
    error('NotFoundException', other.delete_cors_configuration, ApiId=aid)


def test_delete_route_settings_restores_default_throttle_without_redeployment(emulator, backend):
    from test_apigatewayv2 import error
    process, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    created, integration, _ = setup(api, backend + '/throttled')
    aid, url = created['ApiId'], created['ApiEndpoint']
    key = 'GET /orders/{id}'
    api.create_route(ApiId=aid, RouteKey=key, Target='integrations/' + integration['IntegrationId'])
    defaults = {'ThrottlingBurstLimit': 1, 'ThrottlingRateLimit': 0.0}
    settings = {key: {'ThrottlingBurstLimit': 0}, 'ANY /{proxy+}': {'ThrottlingBurstLimit': 0}}
    stage = api.create_stage(ApiId=aid, StageName='$default', AutoDeploy=True, DefaultRouteSettings=defaults, RouteSettings=settings)
    api.create_stage(ApiId=aid, StageName='manual', DeploymentId=stage['DeploymentId'], DefaultRouteSettings=defaults, RouteSettings=settings)
    count = len(api.get_deployments(ApiId=aid)['Items'])
    assert requests.get(url + '/orders/1', timeout=5).status_code == 429
    response = api.delete_route_settings(ApiId=aid, StageName='$default', RouteKey=key)
    assert response['ResponseMetadata']['HTTPStatusCode'] == 204
    updated = api.get_stage(ApiId=aid, StageName='$default')
    assert updated['RouteSettings'] == {'ANY /{proxy+}': settings['ANY /{proxy+}']}
    assert updated['DefaultRouteSettings'] == defaults
    assert updated['DeploymentId'] == stage['DeploymentId']
    assert updated['LastUpdatedDate'] >= stage['LastUpdatedDate']
    assert len(api.get_deployments(ApiId=aid)['Items']) == count
    assert requests.get(url + '/orders/1', timeout=5).status_code == 201
    assert requests.get(url + '/orders/2', timeout=5).status_code == 429
    assert requests.get(url + '/other', timeout=5).status_code == 429
    assert requests.get(url + '/manual/orders/1', timeout=5).status_code == 429
    process.kill(); process.wait(timeout=10); emulator()
    assert key not in api.get_stage(ApiId=aid, StageName='$default')['RouteSettings']
    assert requests.get(url + '/orders/3', timeout=5).status_code == 429
    api.update_stage(ApiId=aid, StageName='$default', DefaultRouteSettings={'ThrottlingBurstLimit': 1, 'ThrottlingRateLimit': 10.0})
    assert requests.get(url + '/orders/1', timeout=5).status_code == 201
    time.sleep(0.15)
    assert requests.get(url + '/orders/2', timeout=5).status_code == 201
    error('NotFoundException', api.delete_route_settings, ApiId=aid, StageName='missing', RouteKey=key)
    error('NotFoundException', api.delete_route_settings, ApiId='missing', StageName='$default', RouteKey=key)
    other = client(endpoint, 'apigatewayv2', account='111222333444')
    error('NotFoundException', other.delete_route_settings, ApiId=aid, StageName='$default', RouteKey=key)
    error('BadRequestException', api.update_stage, ApiId=aid, StageName='$default', DefaultRouteSettings={'ThrottlingRateLimit': -1.0})


def test_route_bursts_are_shared_by_concurrent_path_parameters(emulator, backend):
    from concurrent.futures import ThreadPoolExecutor

    _, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    created, integration, _ = setup(api, backend + '/burst')
    aid, url = created['ApiId'], created['ApiEndpoint']
    for name in ('orders', 'jobs'):
        api.create_route(ApiId=aid, RouteKey='GET /' + name + '/{id}',
                         Target='integrations/' + integration['IntegrationId'])
    api.create_stage(ApiId=aid, StageName='$default', AutoDeploy=True,
                     DefaultRouteSettings={'ThrottlingBurstLimit': 3, 'ThrottlingRateLimit': 0.0})

    def invoke(i):
        return requests.get(f'{url}/orders/{i}', timeout=5).status_code

    with ThreadPoolExecutor(max_workers=8) as pool:
        assert sorted(pool.map(invoke, range(16))) == [201] * 3 + [429] * 13
    assert requests.get(url + '/jobs/1', timeout=5).status_code == 201
    assert invoke(42) == 429
