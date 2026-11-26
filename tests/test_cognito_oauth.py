import os
import sqlite3

import requests
import pytest

from test_cognito import client, failure
from test_cognito_auth import verify


def resource(api, pool, identifier='orders', scopes=('read', 'write')):
    return api.create_resource_server(UserPoolId=pool, Identifier=identifier, Name='Order service',
        Scopes=[{'ScopeName': name, 'ScopeDescription': name + ' orders'} for name in scopes])['ResourceServer']


def machine(api, pool, scopes=('orders/read', 'orders/write')):
    return api.create_user_pool_client(UserPoolId=pool, ClientName='worker', GenerateSecret=True,
        AllowedOAuthFlowsUserPoolClient=True, AllowedOAuthFlows=['client_credentials'], AllowedOAuthScopes=list(scopes),
        AccessTokenValidity=5, TokenValidityUnits={'AccessToken': 'minutes'})['UserPoolClient']


def grant(endpoint, app, scope=None, *, path='/oauth2/token', basic=True):
    data = {'grant_type': 'client_credentials'}
    if scope is not None: data['scope'] = scope
    options = {'auth': (app['ClientId'], app['ClientSecret'])} if basic else {}
    if not basic: data.update(client_id=app['ClientId'], client_secret=app['ClientSecret'])
    return requests.post(endpoint + path, data=data, timeout=30, **options)


def test_resource_server_scope_validation_pagination_scope_and_restart(emulator):
    binary = os.environ.get('AWS_MOCK_COGNITO_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    pool = api.create_user_pool(PoolName='scopes')['UserPool']['Id']
    first = resource(api, pool)
    second = resource(api, pool, 'https://example.com/inventory')
    page = api.list_resource_servers(UserPoolId=pool, MaxResults=1)
    remaining = api.list_resource_servers(UserPoolId=pool, MaxResults=1, NextToken=page['NextToken'])
    assert {page['ResourceServers'][0]['Identifier'], remaining['ResourceServers'][0]['Identifier']} == {first['Identifier'], second['Identifier']}
    for other in [client(endpoint, account='999999999999'), client(endpoint, region='eu-west-1')]:
        failure('ResourceNotFoundException', other.describe_resource_server, UserPoolId=pool, Identifier='orders')
    failure('ResourceConflictException', api.create_resource_server, UserPoolId=pool, Identifier='orders', Name='duplicate')
    for scopes in [[{'ScopeName': 'invalid/scope', 'ScopeDescription': 'bad'}], [first['Scopes'][0], first['Scopes'][0]], [{'ScopeName': 'read', 'ScopeDescription': ''}]]:
        failure('InvalidParameterException', api.update_resource_server, UserPoolId=pool, Identifier='orders', Name='must not save', Scopes=scopes)
    assert api.describe_resource_server(UserPoolId=pool, Identifier='orders')['ResourceServer'] == first
    failure('InvalidParameterException', api.list_resource_servers, UserPoolId=pool, MaxResults=51)
    app = machine(api, pool)
    for config, code in [
        ({'AllowedOAuthScopes': ['orders/absent']}, 'ScopeDoesNotExistException'),
        ({'AllowedOAuthScopes': ['openid']}, 'InvalidParameterException'),
        ({'AllowedOAuthFlows': ['code', 'client_credentials']}, 'InvalidOAuthFlowException'),
        ({'GenerateSecret': False}, 'InvalidOAuthFlowException'),
    ]:
        settings = dict(UserPoolId=pool, ClientName='invalid', GenerateSecret=True, AllowedOAuthFlowsUserPoolClient=True,
                        AllowedOAuthFlows=['client_credentials'], AllowedOAuthScopes=['orders/read'])
        settings.update(config)
        failure(code, api.create_user_pool_client, **settings)
    assert len(api.list_user_pool_clients(UserPoolId=pool)['UserPoolClients']) == 1
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    assert api.describe_resource_server(UserPoolId=pool, Identifier='orders')['ResourceServer'] == first
    api.update_resource_server(UserPoolId=pool, Identifier='orders', Name='Updated orders', Scopes=[first['Scopes'][0]])
    assert grant(endpoint, app, 'orders/read').status_code == 200
    assert grant(endpoint, app, 'orders/write').json()['error'] == 'invalid_scope'
    api.delete_resource_server(UserPoolId=pool, Identifier='orders')
    assert grant(endpoint, app, 'orders/read').json()['error'] == 'invalid_scope'
    failure('ResourceNotFoundException', api.describe_resource_server, UserPoolId=pool, Identifier='orders')
    api.delete_user_pool(UserPoolId=pool)


def test_client_credentials_http_jwt_scope_errors_and_restart(emulator):
    binary = os.environ.get('AWS_MOCK_COGNITO_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint, account='111222333444', region='eu-west-1')
    pool = api.create_user_pool(PoolName='machine')['UserPool']['Id']
    resource(api, pool)
    app = machine(api, pool)
    response = grant(endpoint, app, 'orders/read orders/read')
    assert response.status_code == 200, response.text
    assert response.headers['cache-control'] == 'no-store' and response.headers['pragma'] == 'no-cache'
    token = response.json()
    assert set(token) == {'access_token', 'token_type', 'expires_in'}
    assert token['token_type'] == 'Bearer' and token['expires_in'] == 300
    jwks_url = endpoint + '/_aws/cognito/' + pool + '/.well-known/jwks.json'
    jwks = requests.get(jwks_url, timeout=30).json()
    claims, kid = verify(token['access_token'], jwks)
    assert claims['iss'] == f'https://cognito-idp.eu-west-1.amazonaws.com/{pool}'
    assert claims['sub'] == claims['client_id'] == app['ClientId']
    assert claims['token_use'] == 'access' and claims['scope'] == 'orders/read'
    assert claims['exp'] - claims['iat'] == 300
    assert not {'username', 'cognito:groups', 'aud', 'origin_jti'} & claims.keys()
    failure('NotAuthorizedException', api.get_user, AccessToken=token['access_token'])
    failure('UnsupportedTokenTypeException', api.revoke_token, ClientId=app['ClientId'], ClientSecret=app['ClientSecret'], Token=token['access_token'])
    for path in ['/oauth2/token', '/cognito-idp/oauth2/token', '/_aws/cognito/' + pool + '/oauth2/token']:
        result = grant(endpoint, app, path=path, basic=False)
        assert result.status_code == 200, result.text
        assert verify(result.json()['access_token'], jwks)[0]['scope'] == 'orders/read orders/write'
    assert grant(endpoint, app, path='/_aws/cognito/us-east-1_absent/oauth2/token').json()['error'] == 'invalid_client'
    wrong = dict(app, ClientSecret='wrong')
    rejected = grant(endpoint, wrong)
    assert rejected.status_code == 401 and rejected.json()['error'] == 'invalid_client'
    assert rejected.headers['www-authenticate'].startswith('Basic')
    assert grant(endpoint, app, 'orders/missing').json()['error'] == 'invalid_scope'
    url = endpoint + '/oauth2/token'
    for data in [[('grant_type', 'client_credentials'), ('grant_type', 'client_credentials')],
                 {'grant_type': 'client_credentials', 'client_secret': app['ClientSecret']},
                 {'grant_type': 'client_credentials', 'client_id': 'different'}]:
        result = requests.post(url, data=data, auth=(app['ClientId'], app['ClientSecret']), timeout=5)
        assert result.status_code == 400 and result.json()['error'] == 'invalid_request'
    result = requests.post(url, data={'grant_type': 'password'}, timeout=5)
    assert result.json()['error'] == 'unsupported_grant_type'
    assert requests.post(url, json={'grant_type': 'client_credentials'}, timeout=5).json()['error'] == 'invalid_request'
    assert requests.get(endpoint + '/_aws/cognito/' + pool + '/oauth2/token', timeout=5).status_code == 405
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    assert requests.get(jwks_url, timeout=5).json() == jwks
    assert verify(grant(endpoint, app).json()['access_token'], jwks)[1] == kid
    api.update_user_pool_client(UserPoolId=pool, ClientId=app['ClientId'], AllowedOAuthFlowsUserPoolClient=False)
    assert grant(endpoint, wrong).json()['error'] == 'invalid_client'
    assert grant(endpoint, app).json()['error'] == 'unauthorized_client'
    api.delete_user_pool_client(UserPoolId=pool, ClientId=app['ClientId'])
    assert grant(endpoint, app).json()['error'] == 'invalid_client'
    with sqlite3.connect(database) as db: assert db.execute('SELECT COUNT(*) FROM cognito_sessions').fetchone()[0] == 0


def test_failed_token_key_write_rolls_back_issuer_and_retries(emulator):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    api = client(endpoint)
    pool = api.create_user_pool(PoolName='rollback')['UserPool']['Id']
    resource(api, pool)
    app = machine(api, pool)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_issuer BEFORE UPDATE ON cognito_issuers BEGIN SELECT RAISE(ABORT,'test failure'); END")
    response = grant(endpoint, app)
    assert response.status_code == 500 and response.json()['error'] == 'server_error'
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT internal FROM cognito_resources WHERE kind='pool'").fetchone()[0] == '{}'
        db.execute('DROP TRIGGER reject_issuer')
    assert grant(endpoint, app).status_code == 200


def test_oauth_routes_preserve_signed_and_public_s3_object_paths(emulator):
    from test_sns import client as aws_client
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    if 's3' not in requests.get(endpoint + '/health', timeout=5).json()['services']:
        pytest.skip('Requires S3 for the shared-path regression')
    s3 = aws_client(endpoint, 's3')
    for bucket, key in [('oauth2', 'token'), ('cognito-idp', 'oauth2/token')]:
        s3.create_bucket(Bucket=bucket)
        s3.put_object(Bucket=bucket, Key=key, Body=b'object content')
        assert s3.get_object(Bucket=bucket, Key=key)['Body'].read() == b'object content'
        response = requests.get(endpoint + '/' + bucket + '/' + key, timeout=5)
        assert response.status_code == 200 and response.content == b'object content'
        presigned = s3.generate_presigned_url('get_object', Params={'Bucket': bucket, 'Key': key})
        assert requests.get(presigned, timeout=5).content == b'object content'
