import base64
import hashlib
import hmac
import json
import os
import sqlite3

import requests
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding, rsa

from test_cognito import client, failure

PASSWORD = 'Local-Password-123!'
TEMPORARY = 'Temporary-Password-123!'


def secret_hash(app, username):
    if 'ClientSecret' not in app:
        return {}
    proof = hmac.new(app['ClientSecret'].encode(), (username + app['ClientId']).encode(), hashlib.sha256).digest()
    return {'SECRET_HASH': base64.b64encode(proof).decode()}


def setup(api, *, secret=True, **pool_options):
    pool = api.create_user_pool(PoolName='authentication', **pool_options)['UserPool']['Id']
    app = api.create_user_pool_client(UserPoolId=pool, ClientName='application', GenerateSecret=secret,
        ExplicitAuthFlows=['ALLOW_USER_PASSWORD_AUTH', 'ALLOW_ADMIN_USER_PASSWORD_AUTH', 'ALLOW_REFRESH_TOKEN_AUTH'],
        PreventUserExistenceErrors='ENABLED', EnableTokenRevocation=True)['UserPoolClient']
    return pool, app


def create(api, pool, username='developer', *, permanent=True, **kwargs):
    user = api.admin_create_user(UserPoolId=pool, Username=username, TemporaryPassword=TEMPORARY,
                                MessageAction='SUPPRESS', **kwargs)['User']
    if permanent:
        api.admin_set_user_password(UserPoolId=pool, Username=username, Password=PASSWORD, Permanent=True)
    return user


def login(api, app, username='developer', password=PASSWORD):
    return api.initiate_auth(ClientId=app['ClientId'], AuthFlow='USER_PASSWORD_AUTH',
                            AuthParameters={'USERNAME': username, 'PASSWORD': password, **secret_hash(app, username)})


def refresh(api, app, token, username='developer'):
    return api.initiate_auth(ClientId=app['ClientId'], AuthFlow='REFRESH_TOKEN_AUTH',
                            AuthParameters={'REFRESH_TOKEN': token, **secret_hash(app, username)})['AuthenticationResult']


def decode(value):
    return base64.urlsafe_b64decode(value + '=' * (-len(value) % 4))


def verify(token, jwks):
    header, claims, signature = token.split('.')
    jose = json.loads(decode(header))
    assert jose['alg'] == 'RS256'
    key = next(key for key in jwks['keys'] if key['kid'] == jose['kid'])
    public = rsa.RSAPublicNumbers(int.from_bytes(decode(key['e']), 'big'), int.from_bytes(decode(key['n']), 'big')).public_key()
    public.verify(decode(signature), (header + '.' + claims).encode(), padding.PKCS1v15(), hashes.SHA256())
    return json.loads(decode(claims)), jose['kid']


def test_password_challenge_jwks_refresh_restart_and_secret_storage(emulator):
    binary = os.environ.get('AWS_MOCK_COGNITO_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint, region='eu-west-1', account='111222333444')
    pool, app = setup(api, Schema=[{'Name': 'email', 'AttributeDataType': 'String', 'Required': True, 'Mutable': True}])
    create(api, pool, permanent=False)
    failure('ResourceNotFoundException', client(endpoint).admin_get_user, UserPoolId=pool, Username='developer')
    challenge = login(api, app, password=TEMPORARY)
    assert challenge['ChallengeName'] == 'NEW_PASSWORD_REQUIRED'
    assert json.loads(challenge['ChallengeParameters']['requiredAttributes']) == ['email']
    params = dict(ClientId=app['ClientId'], ChallengeName='NEW_PASSWORD_REQUIRED', Session=challenge['Session'],
                  ChallengeResponses={'USERNAME': 'developer', 'NEW_PASSWORD': PASSWORD, **secret_hash(app, 'developer')})
    failure('InvalidParameterException', api.respond_to_auth_challenge, **params)
    process.kill(); process.wait(timeout=15); process, _, _ = emulator(executable=binary)
    params['ChallengeResponses']['userAttributes.email'] = 'developer@example.com'
    tokens = api.respond_to_auth_challenge(**params)['AuthenticationResult']
    failure('NotAuthorizedException', api.respond_to_auth_challenge, **params)
    assert api.admin_get_user(UserPoolId=pool, Username='developer')['UserStatus'] == 'CONFIRMED'
    assert api.describe_user_pool(UserPoolId=pool)['UserPool']['EstimatedNumberOfUsers'] == 1
    url = endpoint + '/_aws/cognito/' + pool + '/.well-known/jwks.json'
    response = requests.get(url, timeout=30)
    assert response.status_code == 200 and 'max-age=' in response.headers['cache-control']
    jwks = response.json()
    assert len(jwks['keys']) == 2 and all(set(key) == {'kty', 'use', 'alg', 'kid', 'n', 'e'} for key in jwks['keys'])
    access, access_kid = verify(tokens['AccessToken'], jwks)
    identity, id_kid = verify(tokens['IdToken'], jwks)
    assert access_kid != id_kid
    assert access['iss'] == identity['iss'] == f'https://cognito-idp.eu-west-1.amazonaws.com/{pool}'
    assert access['client_id'] == identity['aud'] == app['ClientId']
    assert access['sub'] == identity['sub'] and access['token_use'] == 'access' and identity['token_use'] == 'id'
    assert access['scope'] == 'aws.cognito.signin.user.admin' and identity['email'] == 'developer@example.com'
    assert access['exp'] - access['iat'] == tokens['ExpiresIn'] == 3600
    assert access['origin_jti'] == identity['origin_jti']
    assert api.get_user(AccessToken=tokens['AccessToken'])['Username'] == 'developer'
    failure('NotAuthorizedException', api.get_user, AccessToken=tokens['IdToken'])
    for bad in ['invalid', tokens['AccessToken'] + '.extra', tokens['AccessToken'][:-10] + 'AAAAAAAAAA']:
        failure('NotAuthorizedException', api.get_user, AccessToken=bad)
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    assert requests.get(url, timeout=5).json() == jwks
    new = refresh(api, app, tokens['RefreshToken'])
    assert 'RefreshToken' not in new
    claims, kid = verify(new['AccessToken'], jwks)
    assert claims['auth_time'] == access['auth_time'] and kid == access_kid
    assert claims['jti'] != access['jti'] and claims['origin_jti'] == access['origin_jti']
    with sqlite3.connect(database) as db:
        dump = '\n'.join(db.iterdump())
    for secret in [PASSWORD, TEMPORARY, tokens['RefreshToken'], challenge['Session'], tokens['AccessToken']]:
        assert secret not in dump
    assert requests.post(url, timeout=5).status_code == 405
    assert requests.get(endpoint + '/_aws/cognito/us-east-1_absent/.well-known/jwks.json', timeout=5).status_code == 404


def test_authentication_errors_revocation_and_user_lifecycle(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    api = client(endpoint)
    pool, app = setup(api)
    create(api, pool)
    params = dict(ClientId=app['ClientId'], AuthFlow='USER_PASSWORD_AUTH', AuthParameters={'USERNAME': 'developer', 'PASSWORD': PASSWORD})
    failure('NotAuthorizedException', api.initiate_auth, **params)
    params['AuthParameters']['SECRET_HASH'] = 'invalid'
    failure('NotAuthorizedException', api.initiate_auth, **params)
    for username, password in [('developer', 'Wrong-Password-123!'), ('unknown', PASSWORD)]:
        failure('NotAuthorizedException', api.initiate_auth, ClientId=app['ClientId'], AuthFlow='USER_PASSWORD_AUTH',
                AuthParameters={'USERNAME': username, 'PASSWORD': password, **secret_hash(app, username)})
    first = login(api, app)['AuthenticationResult']
    second = login(api, app)['AuthenticationResult']
    updated = refresh(api, app, first['RefreshToken'])
    for extra in [{}, {'ClientSecret': 'wrong'}]:
        failure('UnauthorizedException', api.revoke_token, ClientId=app['ClientId'], Token=first['RefreshToken'], **extra)
    api.revoke_token(ClientId=app['ClientId'], ClientSecret=app['ClientSecret'], Token=first['RefreshToken'])
    api.revoke_token(ClientId=app['ClientId'], ClientSecret=app['ClientSecret'], Token=first['RefreshToken'])
    for token in [first['AccessToken'], updated['AccessToken']]:
        failure('NotAuthorizedException', api.get_user, AccessToken=token)
    failure('NotAuthorizedException', refresh, api=api, app=app, token=first['RefreshToken'])
    assert api.get_user(AccessToken=second['AccessToken'])['Username'] == 'developer'
    api.change_password(AccessToken=second['AccessToken'], PreviousPassword=PASSWORD, ProposedPassword=TEMPORARY)
    failure('NotAuthorizedException', login, api=api, app=app)
    third = login(api, app, password=TEMPORARY)['AuthenticationResult']
    api.global_sign_out(AccessToken=third['AccessToken'])
    for token in [second['AccessToken'], third['AccessToken']]:
        failure('NotAuthorizedException', api.get_user, AccessToken=token)
    fresh = login(api, app, password=TEMPORARY)['AuthenticationResult']
    api.admin_disable_user(UserPoolId=pool, Username='developer')
    failure('NotAuthorizedException', login, api=api, app=app, password=TEMPORARY)
    failure('NotAuthorizedException', refresh, api=api, app=app, token=fresh['RefreshToken'])
    api.admin_enable_user(UserPoolId=pool, Username='developer')
    fresh = login(api, app, password=TEMPORARY)['AuthenticationResult']
    api.delete_user(AccessToken=fresh['AccessToken'])
    failure('UserNotFoundException', api.admin_get_user, UserPoolId=pool, Username='developer')
    assert api.describe_user_pool(UserPoolId=pool)['UserPool']['EstimatedNumberOfUsers'] == 0
    assert api.list_users(UserPoolId=pool)['Users'] == []
    failure('NotAuthorizedException', api.get_user, AccessToken=fresh['AccessToken'])


def test_challenge_replacement_expiration_and_failed_write_rollback(emulator):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    api = client(endpoint)
    pool, app = setup(api, secret=False)
    create(api, pool, permanent=False)
    first = login(api, app, password=TEMPORARY)
    api.admin_set_user_password(UserPoolId=pool, Username='developer', Password=TEMPORARY, Permanent=False)
    params = dict(ClientId=app['ClientId'], ChallengeName='NEW_PASSWORD_REQUIRED', Session=first['Session'],
                  ChallengeResponses={'USERNAME': 'developer', 'NEW_PASSWORD': PASSWORD})
    failure('NotAuthorizedException', api.respond_to_auth_challenge, **params)
    challenge = login(api, app, password=TEMPORARY)
    params['Session'] = challenge['Session']
    # Force a late token-write failure after the password and session would have changed.
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_access BEFORE INSERT ON cognito_sessions WHEN NEW.kind='access' BEGIN SELECT RAISE(ABORT,'test failure'); END")
    failure('InternalError', api.respond_to_auth_challenge, **params)
    assert api.admin_get_user(UserPoolId=pool, Username='developer')['UserStatus'] == 'FORCE_CHANGE_PASSWORD'
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT COUNT(*) FROM cognito_resources WHERE kind='pool' AND internal<>'{}'").fetchone()[0] == 0
        db.execute('DROP TRIGGER reject_access')
    tokens = api.respond_to_auth_challenge(**params)['AuthenticationResult']
    assert api.get_user(AccessToken=tokens['AccessToken'])['Username'] == 'developer'
    api.admin_set_user_password(UserPoolId=pool, Username='developer', Password=TEMPORARY, Permanent=False)
    expired = login(api, app, password=TEMPORARY)
    with sqlite3.connect(database) as db: db.execute("UPDATE cognito_sessions SET expires=0 WHERE kind='challenge'")
    params['Session'] = expired['Session']
    failure('NotAuthorizedException', api.respond_to_auth_challenge, **params)


def test_email_username_secret_hash_attributes_and_client_deletion(emulator):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    api = client(endpoint)
    pool, app = setup(api, UsernameAttributes=['email'], UsernameConfiguration={'CaseSensitive': False})
    user = create(api, pool, 'Developer@example.com', UserAttributes=[{'Name': 'email_verified', 'Value': 'true'}])
    subject = next(a['Value'] for a in user['Attributes'] if a['Name'] == 'sub')
    assert user['Username'] == subject
    failure('UsernameExistsException', api.admin_create_user, UserPoolId=pool, Username='developer@EXAMPLE.com',
            MessageAction='SUPPRESS', TemporaryPassword=TEMPORARY)
    tokens = login(api, app, 'developer@EXAMPLE.com')['AuthenticationResult']
    fresh = refresh(api, app, tokens['RefreshToken'], subject)
    assert api.get_user(AccessToken=fresh['AccessToken'])['Username'] == subject
    api.admin_update_user_attributes(UserPoolId=pool, Username=subject, UserAttributes=[{'Name': 'name', 'Value': 'Developer'}])
    assert {'Name': 'name', 'Value': 'Developer'} in api.admin_get_user(UserPoolId=pool, Username=subject)['UserAttributes']
    api.admin_delete_user_attributes(UserPoolId=pool, Username=subject, UserAttributeNames=['name'])
    api.delete_user_pool_client(UserPoolId=pool, ClientId=app['ClientId'])
    failure('NotAuthorizedException', api.get_user, AccessToken=fresh['AccessToken'])
    failure('ResourceNotFoundException', refresh, api=api, app=app, token=tokens['RefreshToken'], username=subject)
    with sqlite3.connect(database) as db: assert db.execute('SELECT COUNT(*) FROM cognito_sessions').fetchone()[0] == 0
    api.delete_user_pool(UserPoolId=pool)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM cognito_resources').fetchone()[0] == 0
        assert json.loads(db.execute('SELECT jwks FROM cognito_issuers').fetchone()[0]) == {'keys': []}


def test_admin_auth_legacy_refresh_and_client_revocation_configuration(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    api = client(endpoint)
    pool, app = setup(api)
    create(api, pool)
    params = {'USERNAME': 'developer', 'PASSWORD': PASSWORD, **secret_hash(app, 'developer')}
    tokens = api.admin_initiate_auth(UserPoolId=pool, ClientId=app['ClientId'],
        AuthFlow='ADMIN_USER_PASSWORD_AUTH', AuthParameters=params)['AuthenticationResult']
    other = api.create_user_pool(PoolName='other')['UserPool']['Id']
    failure('ResourceNotFoundException', api.admin_initiate_auth, UserPoolId=other, ClientId=app['ClientId'],
            AuthFlow='ADMIN_USER_PASSWORD_AUTH', AuthParameters=params)
    failure('ResourceNotFoundException', client(endpoint, account='999999999999').admin_initiate_auth,
            UserPoolId=pool, ClientId=app['ClientId'], AuthFlow='ADMIN_USER_PASSWORD_AUTH', AuthParameters=params)
    api.update_user_pool_client(UserPoolId=pool, ClientId=app['ClientId'],
                                ExplicitAuthFlows=['USER_PASSWORD_AUTH', 'ADMIN_NO_SRP_AUTH'], EnableTokenRevocation=False)
    assert refresh(api, app, tokens['RefreshToken'])['AccessToken']
    current = login(api, app)['AuthenticationResult']
    assert 'origin_jti' not in json.loads(decode(current['AccessToken'].split('.')[1]))
    response = requests.post(endpoint, headers={'X-Amz-Target': 'AWSCognitoIdentityProviderService.RevokeToken',
        'Content-Type': 'application/x-amz-json-1.1'}, json={'ClientId': app['ClientId'], 'Token': tokens['RefreshToken']}, timeout=5)
    assert response.status_code == 403 and response.json()['__type'] == 'UnauthorizedException'
    failure('UnsupportedOperationException', api.revoke_token, ClientId=app['ClientId'],
            ClientSecret=app['ClientSecret'], Token=tokens['RefreshToken'])
    api.admin_user_global_sign_out(UserPoolId=pool, Username='developer')
    failure('NotAuthorizedException', api.get_user, AccessToken=current['AccessToken'])


def test_id_token_standard_claim_types_and_client_read_permissions(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    api = client(endpoint)
    pool, app = setup(api, secret=False)
    create(api, pool, UserAttributes=[{'Name': 'email', 'Value': 'developer@example.com'},
        {'Name': 'email_verified', 'Value': 'true'}, {'Name': 'updated_at', 'Value': '1760000000'},
        {'Name': 'name', 'Value': 'Developer'}])
    tokens = login(api, app)['AuthenticationResult']
    claims = json.loads(decode(tokens['IdToken'].split('.')[1]))
    assert claims['email_verified'] is True
    assert claims['updated_at'] == 1760000000
    flows = ['ALLOW_USER_PASSWORD_AUTH', 'ALLOW_REFRESH_TOKEN_AUTH']
    api.update_user_pool_client(UserPoolId=pool, ClientId=app['ClientId'], ExplicitAuthFlows=flows, ReadAttributes=['email'])
    tokens = refresh(api, app, tokens['RefreshToken'])
    claims = json.loads(decode(tokens['IdToken'].split('.')[1]))
    assert claims['email'] == 'developer@example.com' and claims['email_verified'] is True
    assert 'name' not in claims and 'updated_at' not in claims
    assert {a['Name'] for a in api.get_user(AccessToken=tokens['AccessToken'])['UserAttributes']} == {'sub', 'email', 'email_verified'}
    api.update_user_pool_client(UserPoolId=pool, ClientId=app['ClientId'], ExplicitAuthFlows=flows, ReadAttributes=[])
    tokens = login(api, app)['AuthenticationResult']
    claims = json.loads(decode(tokens['IdToken'].split('.')[1]))
    assert claims['name'] == 'Developer' and claims['updated_at'] == 1760000000


def test_revocation_rejects_issued_access_and_identity_tokens(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    api = client(endpoint)
    pool, app = setup(api, secret=False)
    create(api, pool)
    tokens = login(api, app)['AuthenticationResult']
    for kind in ['AccessToken', 'IdToken']:
        failure('UnsupportedTokenTypeException', api.revoke_token, ClientId=app['ClientId'], Token=tokens[kind])
    api.revoke_token(ClientId=app['ClientId'], Token='unknown-refresh-token')
    assert api.get_user(AccessToken=tokens['AccessToken'])['Username'] == 'developer'
    api.revoke_token(ClientId=app['ClientId'], Token=tokens['RefreshToken'])
    failure('NotAuthorizedException', api.get_user, AccessToken=tokens['AccessToken'])
