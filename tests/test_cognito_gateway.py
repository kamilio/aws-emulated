import json
import os
import sqlite3

import pytest
import requests

from test_apigatewayv2 import setup as gateway_setup
from test_apigatewayv2_runtime import backend
from test_cognito import client
from test_cognito_auth import setup, create, login
from test_sns import client as aws_client


def protect(api, backend, issuer, audience):
    gateway, _, route = gateway_setup(api, backend + '/protected')
    identifier = gateway['ApiId']
    auth = api.create_authorizer(ApiId=identifier, Name='cognito', AuthorizerType='JWT',
        IdentitySource=['$request.header.Authorization'], JwtConfiguration={'Issuer': issuer, 'Audience': [audience]})
    api.update_route(ApiId=identifier, RouteId=route['RouteId'], AuthorizationType='JWT', AuthorizerId=auth['AuthorizerId'],
                     AuthorizationScopes=['aws.cognito.signin.user.admin'])
    api.create_stage(ApiId=identifier, StageName='$default', AutoDeploy=True)
    return gateway['ApiEndpoint'] + '/request'


def test_native_cognito_issuer_jwt_gateway_restart_and_deleted_pool(emulator, backend):
    binary = os.environ.get('AWS_MOCK_COGNITO_GATEWAY_BINARY')
    process, endpoint, database = emulator(executable=binary)
    cognito, api = client(endpoint), aws_client(endpoint, 'apigatewayv2')
    pool, app = setup(cognito, secret=False)
    create(cognito, pool)
    issuer = f'https://cognito-idp.us-east-1.amazonaws.com/{pool}'
    url = protect(api, backend, issuer, app['ClientId'])
    tokens = login(cognito, app)['AuthenticationResult']
    assert requests.get(url, timeout=5).status_code == 401
    assert requests.get(url, headers={'Authorization': 'Bearer ' + tokens['AccessToken']}, timeout=5).json()['path'] == '/protected'
    assert requests.get(url, headers={'Authorization': tokens['IdToken']}, timeout=5).status_code == 403
    other_pool, other_app = setup(cognito, secret=False)
    create(cognito, other_pool)
    other_token = login(cognito, other_app)['AuthenticationResult']['AccessToken']
    assert requests.get(url, headers={'Authorization': other_token}, timeout=5).status_code == 401
    # Native lookup never populates the external discovery/JWKS cache.
    with sqlite3.connect(database) as db: assert db.execute('SELECT COUNT(*) FROM apigateway_jwks').fetchone()[0] == 0
    process.kill(); process.wait(timeout=15); process, _, _ = emulator(executable=binary)
    assert requests.get(url, headers={'Authorization': tokens['AccessToken']}, timeout=5).status_code == 201
    # API Gateway validates signatures and claims, as AWS does, rather than Cognito session revocation.
    cognito.revoke_token(ClientId=app['ClientId'], Token=tokens['RefreshToken'])
    assert requests.get(url, headers={'Authorization': tokens['AccessToken']}, timeout=5).status_code == 201
    cognito.delete_user_pool(UserPoolId=pool)
    assert requests.get(url, headers={'Authorization': tokens['AccessToken']}, timeout=5).status_code == 401
    with sqlite3.connect(database) as db:
        assert json.loads(db.execute('SELECT jwks FROM cognito_issuers WHERE issuer=?', (issuer,)).fetchone()[0]) == {'keys': []}
        assert db.execute('SELECT COUNT(*) FROM apigateway_jwks').fetchone()[0] == 0


@pytest.mark.skipif(not os.environ.get('AWS_MOCK_GATEWAY_ONLY_BINARY'), reason='Requires API Gateway-only build')
def test_local_issuer_keys_survive_cognito_module_removal(emulator, backend):
    process, endpoint, _ = emulator()
    cognito, api = client(endpoint), aws_client(endpoint, 'apigatewayv2')
    pool, app = setup(cognito, secret=False)
    create(cognito, pool)
    token = login(cognito, app)['AuthenticationResult']['AccessToken']
    url = protect(api, backend, f'https://cognito-idp.us-east-1.amazonaws.com/{pool}', app['ClientId'])
    process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ['AWS_MOCK_GATEWAY_ONLY_BINARY'])
    services = requests.get(endpoint + '/health', timeout=5).json()['services']
    assert 'cognito' not in services and 'apigatewayv2' in services
    assert requests.get(url, headers={'Authorization': token}, timeout=5).status_code == 201
