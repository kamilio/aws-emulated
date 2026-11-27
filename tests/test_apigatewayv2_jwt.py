import base64
import copy
import json
import os
import sqlite3
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

import pytest
import requests
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from test_sns import client
from test_apigatewayv2 import error, setup
from test_apigatewayv2_runtime import backend, send


def encoded(value):
    if not isinstance(value, bytes): value = json.dumps(value, separators=(',', ':')).encode()
    return base64.urlsafe_b64encode(value).decode().rstrip('=')


def public_key(key, kid='first'):
    numbers = key.public_key().public_numbers()
    integer = lambda n: encoded(n.to_bytes((n.bit_length() + 7) // 8, 'big'))
    return {'kty':'RSA', 'kid':kid, 'use':'sig', 'n':integer(numbers.n), 'e':integer(numbers.e)}


@pytest.fixture
def issuer():
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    state = SimpleNamespace(key=key, keys=[public_key(key)], available=True, requests=[], discovery_issuer=None, delay=0)
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args): pass
        def do_GET(self):
            state.requests.append(self.path)
            if not state.available: self.send_response(503); self.end_headers(); return
            if self.path == '/issuer/.well-known/openid-configuration':
                value = {'issuer':state.discovery_issuer or state.url, 'jwks_uri':state.origin + '/jwks'}
            elif self.path == '/jwks':
                time.sleep(state.delay)
                value = {'keys':state.keys}
            else: self.send_response(404); self.end_headers(); return
            body = json.dumps(value).encode()
            self.send_response(200); self.send_header('Content-Type', 'application/json'); self.send_header('Content-Length', str(len(body))); self.end_headers(); self.wfile.write(body)
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    state.origin = f'http://127.0.0.1:{server.server_port}'; state.url = state.origin + '/issuer'
    thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
    def token(changes=None, *, signing_key=None, header=None):
        claims = {'iss':state.url, 'aud':'application', 'sub':'developer', 'exp':int(time.time()) + 600, 'iat':int(time.time()), 'scope':'orders.read profile'}
        claims.update(changes or {})
        claims = {key:value for key,value in claims.items() if value is not None}
        jose = {'alg':'RS256','kid':'first','typ':'JWT'}; jose.update(header or {})
        raw = encoded(jose) + '.' + encoded(claims)
        algorithm = {'RS256':hashes.SHA256, 'RS384':hashes.SHA384, 'RS512':hashes.SHA512}.get(jose['alg'], hashes.SHA256)()
        signature = (signing_key or state.key).sign(raw.encode(), padding.PKCS1v15(), algorithm)
        return raw + '.' + encoded(signature)
    state.token = token
    yield state
    server.shutdown(); server.server_close(); thread.join(timeout=5)


def protected(api, backend, issuer):
    created, integration, route = setup(api, backend + '/protected')
    aid = created['ApiId']
    authorizer = api.create_authorizer(ApiId=aid, Name='identity', AuthorizerType='JWT', IdentitySource=['$request.header.Authorization'], JwtConfiguration={'Issuer':issuer.url, 'Audience':['application']})
    api.update_route(ApiId=aid, RouteId=route['RouteId'], AuthorizationType='JWT', AuthorizerId=authorizer['AuthorizerId'], AuthorizationScopes=['orders.read','orders.admin'])
    api.create_stage(ApiId=aid, StageName='$default', AutoDeploy=True)
    return created, integration, route, authorizer


def test_jwt_signature_audience_time_and_scope_enforcement(emulator, backend, issuer):
    _, endpoint, _ = emulator(); api = client(endpoint, 'apigatewayv2')
    created, _, route, authorizer = protected(api, backend, issuer)
    url, aid = created['ApiEndpoint'] + '/orders/1', created['ApiId']
    assert requests.get(url, timeout=5).status_code == 401
    assert requests.get(url, headers={'Authorization':'Bearer ' + issuer.token()}, timeout=5).json()['path'] == '/protected'
    assert issuer.requests == ['/issuer/.well-known/openid-configuration','/jwks']
    for algorithm in ['RS256','RS384','RS512']:
        assert requests.get(url, headers={'Authorization':issuer.token(header={'alg':algorithm})}, timeout=5).status_code == 201
    wrong = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    rejected = [
        issuer.token(signing_key=wrong), issuer.token({'iss':issuer.url + '/wrong'}), issuer.token({'aud':'wrong'}),
        issuer.token({'aud':'wrong','client_id':'application'}), issuer.token({'aud':['wrong']}),
        issuer.token({'exp':int(time.time()) - 1}), issuer.token({'exp':None}), issuer.token({'nbf':int(time.time()) + 300}),
        issuer.token({'iat':int(time.time()) + 300}), issuer.token({'nbf':'invalid'}), issuer.token(header={'alg':'none'}),
        issuer.token(header={'alg':'HS256'}), issuer.token(header={'b64':False}), issuer.token(header={'kid':'unknown'}), issuer.token(header={'crit':['unknown']}),
        'invalid.token', issuer.token() + '.extra',
    ]
    for token in rejected:
        response = requests.get(url, headers={'Authorization':'Bearer ' + token}, timeout=5)
        assert response.status_code == 401, response.text
    for changes in [{'aud':['other','application']}, {'aud':None,'client_id':'application'}, {'scope':None,'scp':['orders.read']}, {'scope':'orders.admin'}]:
        assert requests.get(url, headers={'Authorization':'bearer ' + issuer.token(changes)}, timeout=5).status_code == 201
    for changes in [{'scope':'other'}, {'scope':None}, {'scope':'orders.read-more'}]:
        assert requests.get(url, headers={'Authorization':issuer.token(changes)}, timeout=5).status_code == 403
    assert len(issuer.requests) == 2
    status, _, _ = send(url, headers=[('Authorization',issuer.token()),('Authorization',issuer.token())])
    assert status == 401
    error('ConflictException', api.delete_authorizer, ApiId=aid, AuthorizerId=authorizer['AuthorizerId'])
    error('BadRequestException', api.create_authorizer, ApiId=aid, Name='invalid', AuthorizerType='JWT', IdentitySource=['$request.header.Authorization'], JwtConfiguration={'Issuer':issuer.url,'Audience':[]})
    assert len(api.get_authorizers(ApiId=aid)['Items']) == 1
    for other in [client(endpoint,'apigatewayv2',account='111222333444'),client(endpoint,'apigatewayv2',region='eu-west-1')]:
        error('NotFoundException', other.get_authorizer, ApiId=aid, AuthorizerId=authorizer['AuthorizerId'])


def test_authorizer_updates_snapshots_query_identity_and_key_cache_restart(emulator, backend, issuer):
    process, endpoint, database = emulator(); api = client(endpoint, 'apigatewayv2')
    created, _, route, authorizer = protected(api, backend, issuer)
    aid, url, auth = created['ApiId'], created['ApiEndpoint'], authorizer['AuthorizerId']
    old = api.get_stage(ApiId=aid, StageName='$default')['DeploymentId']
    api.create_stage(ApiId=aid, StageName='release', DeploymentId=old)
    token = issuer.token()
    assert requests.get(url + '/request', headers={'Authorization':token}, timeout=5).status_code == 201
    api.update_authorizer(ApiId=aid, AuthorizerId=auth, JwtConfiguration={'Audience':['updated']}, IdentitySource=['$request.querystring.token'])
    config = api.get_authorizer(ApiId=aid, AuthorizerId=auth)
    assert config['JwtConfiguration'] == {'Issuer':issuer.url,'Audience':['updated']}
    updated = issuer.token({'aud':'updated'})
    assert requests.get(url + '/request', params={'token':updated}, timeout=5).status_code == 201
    assert requests.get(url + '/request', headers={'Authorization':updated}, timeout=5).status_code == 401
    assert requests.get(url + '/request', params=[('token',updated),('token',updated)], timeout=5).status_code == 401
    assert requests.get(url + '/release/request', headers={'Authorization':token}, timeout=5).status_code == 201
    issuer.available = False
    process.kill(); process.wait(timeout=10); emulator()
    assert requests.get(url + '/request', params={'token':updated}, timeout=5).status_code == 201
    assert requests.get(url + '/release/request', headers={'Authorization':token}, timeout=5).status_code == 201
    with sqlite3.connect(database) as db: db.execute('UPDATE apigateway_jwks SET expires=0')
    assert requests.get(url + '/request', params={'token':updated}, timeout=5).status_code == 401
    issuer.available = True
    replacement = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    issuer.keys = [public_key(replacement, 'rotated')]
    rotated = issuer.token({'aud':'updated'}, signing_key=replacement, header={'kid':'rotated'})
    assert requests.get(url + '/request', params={'token':rotated}, timeout=5).status_code == 201
    assert requests.get(url + '/request', params={'token':updated}, timeout=5).status_code == 401
    api.update_route(ApiId=aid, RouteId=route['RouteId'], AuthorizationType='NONE', AuthorizerId='', AuthorizationScopes=[])
    api.delete_authorizer(ApiId=aid, AuthorizerId=auth)
    assert requests.get(url + '/request', timeout=5).status_code == 201
    assert requests.get(url + '/release/request', timeout=5).status_code == 401
    assert requests.get(url + '/release/request', headers={'Authorization':issuer.token(signing_key=replacement,header={'kid':'rotated'})}, timeout=5).status_code == 201


def test_openapi_jwt_import_export_and_public_override(emulator, backend, issuer):
    from test_apigatewayv2_openapi import definition
    _, endpoint, _ = emulator(); api = client(endpoint, 'apigatewayv2')
    doc = definition(backend)
    doc['components'] = {'securitySchemes':{'identity':{'type':'oauth2','flows':{},'x-amazon-apigateway-authorizer':{'type':'jwt','identitySource':'$request.header.Authorization','jwtConfiguration':{'issuer':issuer.url,'audience':['application']}}}}}
    doc['security'] = [{'identity':['orders.read']}]
    doc['paths']['/public/{id}'] = copy.deepcopy(doc['paths']['/orders/{id}'])
    doc['paths']['/public/{id}']['get']['security'] = []
    created = api.import_api(Body=json.dumps(doc)); aid = created['ApiId']
    api.create_stage(ApiId=aid, StageName='$default', AutoDeploy=True)
    url = created['ApiEndpoint']
    assert requests.get(url + '/orders/1', timeout=5).status_code == 401
    assert requests.get(url + '/orders/1', headers={'Authorization':issuer.token()}, timeout=5).status_code == 201
    assert requests.get(url + '/public/1', timeout=5).status_code == 201
    for output_type in ['JSON','YAML']:
        exported = api.export_api(ApiId=aid, Specification='OAS30', OutputType=output_type)['body'].read().decode()
        clone = api.import_api(Body=exported)
        api.create_stage(ApiId=clone['ApiId'], StageName='$default', AutoDeploy=True)
        assert requests.get(clone['ApiEndpoint'] + '/orders/1', timeout=5).status_code == 401
        assert requests.get(clone['ApiEndpoint'] + '/orders/1', headers={'Authorization':issuer.token()}, timeout=5).status_code == 201
    plain = api.export_api(ApiId=aid, Specification='OAS30', OutputType='JSON', IncludeExtensions=False)['body'].read().decode()
    assert json.loads(plain)['paths']['/orders/{id}']['get']['security']
    error('NotImplemented', api.import_api, Body=plain)
    before = api.get_stage(ApiId=aid, StageName='$default')['DeploymentId']
    broken = copy.deepcopy(doc); broken['components']['securitySchemes']['identity']['x-amazon-apigateway-authorizer']['jwtConfiguration']['issuer'] = 'invalid'
    error('BadRequestException', api.reimport_api, ApiId=aid, Body=json.dumps(broken))
    assert api.get_stage(ApiId=aid, StageName='$default')['DeploymentId'] == before
    assert requests.get(url + '/orders/1', timeout=5).status_code == 401


def test_discovery_failures_do_not_cache_untrusted_issuer_metadata(emulator, backend, issuer):
    _, endpoint, database = emulator(); api = client(endpoint, 'apigatewayv2')
    created, _, _, _ = protected(api, backend, issuer)
    url = created['ApiEndpoint'] + '/request'; token = issuer.token()
    issuer.discovery_issuer = issuer.url + '/untrusted'
    assert requests.get(url, headers={'Authorization':token}, timeout=5).status_code == 401
    with sqlite3.connect(database) as db: assert db.execute('SELECT COUNT(*) FROM apigateway_jwks').fetchone()[0] == 0
    issuer.discovery_issuer = None
    issuer.keys = []
    assert requests.get(url, headers={'Authorization':token}, timeout=5).status_code == 401
    with sqlite3.connect(database) as db: assert db.execute('SELECT COUNT(*) FROM apigateway_jwks').fetchone()[0] == 0
    issuer.keys = [public_key(issuer.key)]
    assert requests.get(url, headers={'Authorization':token}, timeout=5).status_code == 201


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires official Lambda runtime and Docker')
def test_verified_claims_reach_lambda_in_both_payload_formats(emulator, issuer):
    from test_lambda_runtime import create
    _, endpoint, _ = emulator(); api, functions = client(endpoint,'apigatewayv2'), client(endpoint,'lambda')
    function = create(functions, 'jwt-function', 'import json\ndef handler(event,context):\n return {"statusCode":200,"body":json.dumps(event)}\n')
    created = api.create_api(Name='jwt-lambda', ProtocolType='HTTP', Target=function['FunctionArn'])
    aid, url = created['ApiId'], created['ApiEndpoint']
    integration = api.get_integrations(ApiId=aid)['Items'][0]['IntegrationId']
    route = api.get_routes(ApiId=aid)['Items'][0]['RouteId']
    auth = api.create_authorizer(ApiId=aid, Name='jwt', AuthorizerType='JWT', IdentitySource=['$request.header.Authorization'], JwtConfiguration={'Issuer':issuer.url,'Audience':['application']})['AuthorizerId']
    api.update_route(ApiId=aid, RouteId=route, AuthorizationType='JWT', AuthorizerId=auth, AuthorizationScopes=['orders.read'])
    api.update_api(ApiId=aid, CorsConfiguration={'AllowOrigins':['https://jwt.example'],'AllowMethods':['GET']})
    token = issuer.token({'custom':{'team':'development'}, 'scp':['extra']})
    response = requests.get(url + '/request', headers={'Authorization':token}, timeout=30)
    assert response.status_code == 200, response.text
    context = response.json()['requestContext']['authorizer']['jwt']
    assert context['claims']['sub'] == 'developer'
    assert context['claims']['custom'] == '{"team":"development"}'
    assert context['claims']['iat'].isdigit()
    assert set(context['scopes']) == {'orders.read','profile','extra'}
    denied = requests.get(url + '/request', headers={'Origin':'https://jwt.example'}, timeout=5)
    assert denied.status_code == 401 and denied.headers['Access-Control-Allow-Origin'] == 'https://jwt.example'
    api.update_integration(ApiId=aid, IntegrationId=integration, PayloadFormatVersion='1.0')
    response = requests.get(url + '/request', headers={'Authorization':token}, timeout=30)
    assert response.status_code == 200
    assert response.json()['requestContext']['authorizer'] == context



def test_jwt_expiring_during_key_fetch_is_rejected(emulator,backend,issuer):
    _,endpoint,_=emulator();api=client(endpoint,'apigatewayv2')
    created,_,_,_=protected(api,backend,issuer)
    issuer.delay=2
    token=issuer.token({'exp':time.time()+1})
    response=requests.get(created['ApiEndpoint']+'/request',headers={'Authorization':token},timeout=10)
    assert issuer.requests==['/issuer/.well-known/openid-configuration','/jwks']
    assert response.status_code==401
    assert requests.get(created['ApiEndpoint']+'/request',headers={'Authorization':issuer.token()},timeout=5).status_code==201
