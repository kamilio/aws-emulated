import copy
import json
import os
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
import requests
from botocore.exceptions import ClientError
from test_sns import client
from test_apigatewayv2 import error, setup
from test_apigatewayv2_runtime import backend, send
from test_lambda_runtime import create

RUNTIME = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires official Lambda runtime and Docker')
AUTHORIZER = '''import json, time
def handler(event, context):
 mode = event['headers'].get('x-mode', 'allow')
 if mode == 'unauthorized': raise Exception('Unauthorized')
 if mode == 'error': raise Exception('unexpected error')
 if mode == 'invalid': return {'isAuthorized':'yes'}
 if mode == 'sleep': time.sleep(1)
 if mode == 'timeout':
  time.sleep(11)
  print('authorizer-finished-after-deadline', flush=True)
 data = {'event':json.dumps(event), 'invocation':context.aws_request_id}
 if mode.startswith('policy'):
  arn = event.get('routeArn', event.get('methodArn'))
  resource = arn if mode == 'policy-exact' else arn.rsplit('/', 2)[0] + '/*/*'
  statements = [{'Action':['execute-api:Invoke'], 'Effect':'Allow', 'Resource':resource}]
  if mode == 'policy-deny': statements.append({'Action':'*', 'Effect':'Deny', 'Resource':arn})
  if mode == 'policy-condition': statements[0]['Condition'] = {'Bool':{'aws:SecureTransport':'true'}}
  return {'principalId':'developer', 'policyDocument':{'Version':'2012-10-17','Statement':statements}, 'context':data}
 data['nested'] = {'roles':['developer'], 'number':7, 'boolean':True}
 data['claims'] = {'sub':'developer'}
 return {'isAuthorized':mode != 'deny', 'context':data}
'''
ECHO = 'import json\ndef handler(event,context):\n return {"statusCode":200,"body":json.dumps(event)}\n'


def configure(api, aid, arn, **options):
    config = dict(ApiId=aid, Name='request-auth', AuthorizerType='REQUEST', AuthorizerUri=arn,
                  AuthorizerPayloadFormatVersion='2.0', EnableSimpleResponses=True,
                  AuthorizerResultTtlInSeconds=300, IdentitySource=['$request.header.Authorization'])
    config.update(options)
    return api.create_authorizer(**config)['AuthorizerId']


def protected(endpoint, **options):
    api, functions = client(endpoint, 'apigatewayv2'), client(endpoint, 'lambda')
    auth = create(functions, 'request-authorizer', AUTHORIZER)['FunctionArn']
    echo = create(functions, 'request-echo', ECHO)['FunctionArn']
    created = api.create_api(Name='request-protected', ProtocolType='HTTP', Target=echo)
    aid = created['ApiId']
    auth = configure(api, aid, auth, **options)
    route = api.get_routes(ApiId=aid)['Items'][0]['RouteId']
    api.update_route(ApiId=aid, RouteId=route, AuthorizationType='CUSTOM', AuthorizerId=auth)
    return api, created, auth


def call(url, mode='allow', token='secret-token', **kwargs):
    return requests.get(url, headers={'Authorization':token, 'X-Mode':mode}, timeout=40, **kwargs)


def context(response):
    assert response.status_code == 200, response.text
    return response.json()['requestContext']['authorizer']['lambda']


def test_request_authorizer_validation_openapi_and_atomic_reimport(emulator, backend):
    _, endpoint, _ = emulator(); api = client(endpoint, 'apigatewayv2')
    created, _, route = setup(api, backend)
    aid = created['ApiId']; arn = 'arn:aws:lambda:us-east-1:000000000000:function:auth:live'
    auth = configure(api, aid, arn, IdentitySource=['$request.header.Authorization', '$context.routeKey', '$stageVariables.tenant'])
    api.update_route(ApiId=aid, RouteId=route['RouteId'], AuthorizationType='CUSTOM', AuthorizerId=auth)
    for patch in [dict(AuthorizerResultTtlInSeconds=3601), dict(AuthorizerPayloadFormatVersion='3.0'), dict(AuthorizerPayloadFormatVersion='1.0'), dict(IdentitySource=['$context.unsupported']), dict(JwtConfiguration={'Issuer':'http://localhost','Audience':['a']})]:
        error('BadRequestException', api.update_authorizer, ApiId=aid, AuthorizerId=auth, **patch)
    error('BadRequestException', api.update_route, ApiId=aid, RouteId=route['RouteId'], AuthorizationType='JWT')
    error('BadRequestException', api.update_route, ApiId=aid, RouteId=route['RouteId'], AuthorizationScopes=['read'])
    invalid = requests.patch(f'{endpoint}/v2/apis/{aid}/authorizers/{auth}', json={'authorizerResultTtlInSeconds':-1}, timeout=5)
    assert invalid.status_code == 400
    api.create_stage(ApiId=aid, StageName='$default', AutoDeploy=True)
    exported = api.export_api(ApiId=aid, OutputType='JSON', Specification='OAS30', IncludeExtensions=True)['body'].read()
    document = json.loads(exported)
    scheme = document['components']['securitySchemes'][auth]
    extension = scheme['x-amazon-apigateway-authorizer']
    assert extension['type'] == 'request' and extension['authorizerUri'] == arn
    assert extension['identitySource'] == '$request.header.Authorization,$context.routeKey,$stageVariables.tenant'
    cloned = api.import_api(Body=exported.decode())['ApiId']
    imported = api.get_authorizers(ApiId=cloned)['Items'][0]
    assert imported['AuthorizerUri'] == arn and imported['EnableSimpleResponses'] is True
    assert api.get_routes(ApiId=cloned)['Items'][0]['AuthorizationType'] == 'CUSTOM'
    malformed = copy.deepcopy(document); malformed['components']['securitySchemes'][auth]['x-amazon-apigateway-authorizer']['enableSimpleResponses'] = 'true'
    error('BadRequestException', api.reimport_api, ApiId=aid, Body=json.dumps(malformed))
    assert api.get_routes(ApiId=aid)['Items'][0]['AuthorizerId'] == auth
    plain = api.export_api(ApiId=aid, OutputType='JSON', Specification='OAS30', IncludeExtensions=False)['body'].read()
    assert json.loads(plain)['paths']['/{proxy+}']['x-amazon-apigateway-any-method']['security'] == [{auth:[]}]
    with pytest.raises(ClientError): api.import_api(Body=plain.decode())
    assert api.reset_authorizers_cache(ApiId=aid, StageName='$default')['ResponseMetadata']['HTTPStatusCode'] == 204
    error('NotFoundException', api.reset_authorizers_cache, ApiId=aid, StageName='missing')
    error('ConflictException', api.delete_authorizer, ApiId=aid, AuthorizerId=auth)


@RUNTIME
def test_request_simple_responses_context_cache_restart_and_reset(emulator):
    process, endpoint, database = emulator(); api, created, auth = protected(endpoint)
    aid, url = created['ApiId'], created['ApiEndpoint']
    api.update_api(ApiId=aid, CorsConfiguration={'AllowOrigins':['https://app.example']})
    denied = requests.get(url + '/orders', headers={'Origin':'https://app.example'}, timeout=5)
    assert denied.status_code == 401 and denied.headers['Access-Control-Allow-Origin'] == 'https://app.example'
    first = context(call(url + '/orders?one=1&one=2'))
    event = json.loads(first['event'])
    assert event['type'] == 'REQUEST' and event['identitySource'] == ['secret-token']
    assert event['routeArn'] == f'arn:aws:execute-api:us-east-1:000000000000:{aid}/$default/GET/orders'
    assert event['queryStringParameters']['one'] == '1,2'
    assert 'body' not in event and 'isBase64Encoded' not in event
    assert first['nested'] == {'roles':['developer'],'number':7,'boolean':True}
    assert first['claims'] == {'sub':'developer'}
    assert send(url + '/orders', headers=[('Authorization','one'),('Authorization','two')])[0] == 401
    assert context(call(url + '/other')) == first  # Default cache key is shared across routes.
    with sqlite3.connect(database) as db:
        keys = db.execute('SELECT key FROM apigateway_authorizer_cache').fetchall()
    assert len(keys) == 1 and 'secret-token' not in keys[0][0] and len(keys[0][0]) == 64
    process.kill(); process.wait(timeout=10); emulator()
    assert context(call(url + '/other')) == first
    api.reset_authorizers_cache(ApiId=aid, StageName='$default')
    assert context(call(url + '/other'))['invocation'] != first['invocation']
    api.update_authorizer(ApiId=aid, AuthorizerId=auth, AuthorizerResultTtlInSeconds=0)
    assert context(call(url + '/other'))['invocation'] != context(call(url + '/other'))['invocation']
    for mode, status in [('deny',403),('unauthorized',401),('error',500),('invalid',500)]:
        response = call(url + '/orders', mode=mode)
        assert response.status_code == status, response.text
    api.update_authorizer(ApiId=aid, AuthorizerId=auth, AuthorizerResultTtlInSeconds=300)
    assert call(url + '/orders', mode='deny', token='denied-token').status_code == 403
    assert call(url + '/orders', token='denied-token').status_code == 403
    api.reset_authorizers_cache(ApiId=aid, StageName='$default')
    assert call(url + '/orders', token='denied-token').status_code == 200
    api.update_authorizer(ApiId=aid, AuthorizerId=auth, IdentitySource=[])
    assert requests.get(url + '/orders', timeout=40).status_code == 200
    assert context(call(url + '/orders'))['invocation'] != context(call(url + '/orders'))['invocation']


@RUNTIME
def test_request_policy_rechecks_route_arn_and_payload_one(emulator):
    _, endpoint, _ = emulator(); api, created, auth = protected(endpoint, EnableSimpleResponses=False)
    aid, url = created['ApiId'], created['ApiEndpoint']
    first = context(call(url + '/allowed', mode='policy-exact'))
    assert 'principalId' not in first
    assert call(url + '/different', mode='policy-exact').status_code == 403
    api.reset_authorizers_cache(ApiId=aid, StageName='$default')
    broad = context(call(url + '/allowed', mode='policy-wildcard'))
    assert context(call(url + '/different', mode='policy-wildcard')) == broad
    for mode, status in [('policy-deny',403),('policy-condition',500),('allow',500)]:
        assert call(url + '/allowed', mode=mode, token=mode).status_code == status
    api.update_authorizer(ApiId=aid, AuthorizerId=auth, AuthorizerPayloadFormatVersion='1.0', IdentitySource=['$request.header.Authorization','$request.querystring.tenant','$context.routeKey','$stageVariables.environment'])
    integration = api.get_integrations(ApiId=aid)['Items'][0]['IntegrationId']
    api.update_integration(ApiId=aid, IntegrationId=integration, PayloadFormatVersion='1.0')
    api.create_stage(ApiId=aid, StageName='prod', AutoDeploy=True, StageVariables={'environment':'production'})
    response = call(url + '/prod/allowed?tenant=example', mode='policy-exact')
    assert response.status_code == 200, response.text
    data = response.json()['requestContext']['authorizer']
    event = json.loads(data['event'])
    assert event['identitySource'] == event['authorizationToken'] == 'secret-token,example,$default,production'
    assert event['methodArn'] == f'arn:aws:execute-api:us-east-1:000000000000:{aid}/prod/GET/allowed'
    assert 'body' not in event and 'isBase64Encoded' not in event and 'routeArn' not in event
    assert data['principalId'] == 'developer'
    assert call(url + '/prod/allowed', mode='policy-exact').status_code == 401
    assert call(url + '/prod/allowed?tenant=a&tenant=b', mode='policy-exact').status_code == 401


@RUNTIME
def test_request_cache_expiry_route_identity_deployments_and_delete(emulator):
    _, endpoint, database = emulator(); api, created, auth = protected(endpoint, IdentitySource=['$request.header.Authorization','$context.routeKey'])
    aid, url = created['ApiId'], created['ApiEndpoint']
    integration = api.get_integrations(ApiId=aid)['Items'][0]['IntegrationId']
    api.create_route(ApiId=aid, RouteKey='GET /separate', Target='integrations/'+integration, AuthorizationType='CUSTOM', AuthorizerId=auth)
    first = context(call(url + '/original'))
    assert context(call(url + '/separate'))['invocation'] != first['invocation']
    deployment = api.create_deployment(ApiId=aid)['DeploymentId']
    api.create_stage(ApiId=aid, StageName='manual', DeploymentId=deployment)
    assert context(call(url + '/manual/original'))['invocation'] != first['invocation']
    with sqlite3.connect(database) as db: db.execute('UPDATE apigateway_authorizer_cache SET expires=0')
    assert context(call(url + '/original'))['invocation'] != first['invocation']
    api.update_authorizer(ApiId=aid, AuthorizerId=auth, IdentitySource=['$request.header.Changed'])
    assert call(url + '/original').status_code == 401
    assert call(url + '/manual/original').status_code == 200  # Deployed configuration stays protected with its old sources.
    api.delete_stage(ApiId=aid, StageName='manual')
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT COUNT(*) FROM apigateway_authorizer_cache WHERE stage='manual'").fetchone()[0] == 0
    api.delete_api(ApiId=aid)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM apigateway_authorizer_cache').fetchone()[0] == 0
        assert db.execute('SELECT COUNT(*) FROM apigateway_authorizer_generations').fetchone()[0] == 0


@RUNTIME
def test_request_reset_during_invocation_cannot_restore_cached_result(emulator):
    _, endpoint, database = emulator(); api, created, auth = protected(endpoint)
    aid, url = created['ApiId'], created['ApiEndpoint']
    with ThreadPoolExecutor() as pool:
        pending = pool.submit(call, url + '/request', mode='sleep')
        for _ in range(200):
            with sqlite3.connect(database) as db:
                started = db.execute('SELECT COUNT(*) FROM apigateway_authorizer_generations').fetchone()[0]
            if started: break
            time.sleep(.01)
        assert started
        api.reset_authorizers_cache(ApiId=aid, StageName='$default')
        assert pending.result(timeout=40).status_code == 200
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM apigateway_authorizer_cache').fetchone()[0] == 0
    assert call(url + '/request').status_code == 200
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM apigateway_authorizer_cache').fetchone()[0] == 1


@RUNTIME
def test_request_authorizer_deadline_keeps_lambda_completion_active(emulator):
    _, endpoint, database = emulator(); api, created, auth = protected(endpoint)
    client(endpoint, 'lambda').update_function_configuration(FunctionName='request-authorizer', Timeout=15)
    url = created['ApiEndpoint'] + '/orders'
    context(call(url, token='warm'))
    started = time.monotonic()
    response = call(url, mode='timeout', token='deadline')
    assert response.status_code == 500 and 9 <= time.monotonic() - started < 13
    logs = client(endpoint, 'logs'); messages = []
    for _ in range(40):
        streams = logs.describe_log_streams(logGroupName='/aws/lambda/request-authorizer')['logStreams']
        messages = [e['message'] for s in streams for e in logs.get_log_events(logGroupName='/aws/lambda/request-authorizer', logStreamName=s['logStreamName'])['events']]
        if any('authorizer-finished-after-deadline' in message for message in messages): break
        time.sleep(.1)
    assert any('authorizer-finished-after-deadline' in message for message in messages)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM apigateway_authorizer_cache').fetchone()[0] == 1  # Only the warm-up call.


@pytest.mark.skipif(not os.environ.get('AWS_MOCK_TEST_APIGATEWAY_ONLY_BINARY'), reason='Requires standalone API Gateway build')
def test_request_authorizer_without_lambda_stays_protected(emulator, backend):
    process, endpoint, _ = emulator(executable=os.environ['AWS_MOCK_TEST_APIGATEWAY_ONLY_BINARY'])
    api = client(endpoint,'apigatewayv2'); created, _, route = setup(api, backend)
    aid = created['ApiId']; auth = configure(api,aid,'arn:aws:lambda:us-east-1:000000000000:function:auth')
    api.update_route(ApiId=aid, RouteId=route['RouteId'], AuthorizationType='CUSTOM', AuthorizerId=auth)
    api.create_stage(ApiId=aid, StageName='$default', AutoDeploy=True)
    assert call(created['ApiEndpoint']+'/orders').status_code == 501
    process.kill(); process.wait(timeout=10); emulator(executable=os.environ['AWS_MOCK_TEST_APIGATEWAY_ONLY_BINARY'])
    assert call(created['ApiEndpoint']+'/orders').status_code == 501
