import base64
import hashlib
import os
import sqlite3
from html.parser import HTMLParser
from urllib.parse import parse_qs, urlsplit

import pytest
import requests

from test_cognito import client, failure
from test_cognito_auth import PASSWORD, TEMPORARY, create, verify
from test_cognito_oauth import resource

CALLBACK = 'http://localhost:9843/callback?existing=value'
VERIFIER = 'local-verifier-' + 'a' * 43
CHALLENGE = base64.urlsafe_b64encode(hashlib.sha256(VERIFIER.encode()).digest()).decode().rstrip('=')


class Form(HTMLParser):
    def __init__(self, html):
        super().__init__()
        self.fields = {}
        self.action = None
        self.feed(html)

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == 'form': self.action = attrs['action']
        if tag == 'input' and attrs.get('type') == 'hidden':
            self.fields[attrs['name']] = attrs.get('value', '')


def application(api, pool, *, secret=False, scopes=('openid', 'email', 'orders/read'), **options):
    return api.create_user_pool_client(UserPoolId=pool, ClientName='Browser <application>', GenerateSecret=secret,
        AllowedOAuthFlowsUserPoolClient=True, AllowedOAuthFlows=['code'], AllowedOAuthScopes=list(scopes),
        CallbackURLs=[CALLBACK], ExplicitAuthFlows=['ALLOW_REFRESH_TOKEN_AUTH'], EnableTokenRevocation=True,
        ReadAttributes=['email'], **options)['UserPoolClient']


def setup(endpoint, *, secret=False):
    api = client(endpoint, region='eu-west-1', account='111222333444')
    pool = api.create_user_pool(PoolName='browser')['UserPool']['Id']
    resource(api, pool)
    app = application(api, pool, secret=secret)
    create(api, pool, UserAttributes=[{'Name': 'email', 'Value': 'developer@example.com'},
        {'Name': 'email_verified', 'Value': 'true'}, {'Name': 'name', 'Value': 'Hidden Name'}])
    return api, pool, app


def authorize(endpoint, pool, app, *, browser=None, **options):
    browser = browser or requests.Session()
    params = dict(client_id=app['ClientId'], redirect_uri=CALLBACK, response_type='code', scope='openid email orders/read',
                  state='state + & / ?', nonce='unique nonce', code_challenge=CHALLENGE, code_challenge_method='S256')
    params.update(options)
    response = browser.get(endpoint + f'/_aws/cognito/{pool}/oauth2/authorize', params=params, timeout=30, allow_redirects=False)
    return browser, response, Form(response.text)


def submit(browser, endpoint, form, *, username='developer', password=PASSWORD, **options):
    return browser.post(endpoint + form.action, data=dict(form.fields, username=username, password=password),
                        timeout=30, allow_redirects=False, **options)


def code(endpoint, pool, app, **options):
    browser, response, form = authorize(endpoint, pool, app, **options)
    assert response.status_code == 200, response.text
    result = submit(browser, endpoint, form)
    assert result.status_code == 302, result.text
    values = parse_qs(urlsplit(result.headers['location']).query)
    assert values['existing'] == ['value'] and values['state'] == ['state + & / ?']
    return values['code'][0]


def exchange(endpoint, pool, app, code, **options):
    data = dict(grant_type='authorization_code', client_id=app['ClientId'], code=code,
                redirect_uri=CALLBACK, code_verifier=VERIFIER)
    data.update(options)
    auth = {'auth': (app['ClientId'], app['ClientSecret'])} if 'ClientSecret' in app else {}
    return requests.post(endpoint + f'/_aws/cognito/{pool}/oauth2/token', data=data, timeout=30, **auth)


def refresh(endpoint, pool, app, token, **options):
    data = dict(grant_type='refresh_token', client_id=app['ClientId'], refresh_token=token)
    data.update(options)
    auth = {'auth': (app['ClientId'], app['ClientSecret'])} if 'ClientSecret' in app else {}
    return requests.post(endpoint + f'/_aws/cognito/{pool}/oauth2/token', data=data, timeout=30, **auth)


@pytest.mark.parametrize('secret', [False, True])
def test_authorization_pkce_discovery_restart_and_refresh(emulator, secret):
    binary = os.environ.get('AWS_MOCK_COGNITO_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api, pool, app = setup(endpoint, secret=secret)
    base = endpoint + f'/_aws/cognito/{pool}'
    discovery = requests.get(base + '/.well-known/openid-configuration', timeout=5).json()
    assert discovery['issuer'] == f'https://cognito-idp.eu-west-1.amazonaws.com/{pool}'
    assert discovery['authorization_endpoint'] == base + '/oauth2/authorize'
    assert discovery['token_endpoint'] == base + '/oauth2/token'
    assert discovery['userinfo_endpoint'] == base + '/oauth2/userInfo'
    assert discovery['jwks_uri'] == base + '/.well-known/jwks.json'
    assert discovery['code_challenge_methods_supported'] == ['S256']
    browser, response, form = authorize(endpoint, pool, app)
    assert response.status_code == 200 and response.headers['cache-control'] == 'no-store'
    assert 'Browser &lt;application&gt;' in response.text
    assert 'HttpOnly' in response.headers['set-cookie'] and 'SameSite=Lax' in response.headers['set-cookie']
    assert "frame-ancestors 'none'" in response.headers['content-security-policy']
    process.kill(); process.wait(timeout=15); process, _, _ = emulator(executable=binary)
    result = submit(browser, endpoint, form)
    assert result.status_code == 302, result.text
    grant = parse_qs(urlsplit(result.headers['location']).query)['code'][0]
    assert submit(browser, endpoint, form).json()['error'] == 'invalid_request'
    process.kill(); process.wait(timeout=15); process, _, _ = emulator(executable=binary)
    response = exchange(endpoint, pool, app, grant)
    assert response.status_code == 200, response.text
    tokens = response.json()
    assert set(tokens) == {'access_token', 'id_token', 'refresh_token', 'token_type', 'expires_in'}
    jwks = requests.get(discovery['jwks_uri'], timeout=5).json()
    access, kid = verify(tokens['access_token'], jwks)
    identity, id_kid = verify(tokens['id_token'], jwks)
    assert kid != id_kid and access['iss'] == identity['iss'] == discovery['issuer']
    assert access['client_id'] == identity['aud'] == app['ClientId']
    assert access['scope'] == 'openid email orders/read' and identity['nonce'] == 'unique nonce'
    assert identity['email'] == 'developer@example.com' and identity['email_verified'] is True and 'name' not in identity
    assert access['sub'] == identity['sub'] and access['auth_time'] == identity['auth_time']
    failure('NotAuthorizedException', api.get_user, AccessToken=tokens['access_token'])
    userinfo = requests.get(discovery['userinfo_endpoint'], headers={'Authorization': 'Bearer ' + tokens['access_token']}, timeout=5)
    assert userinfo.status_code == 200, userinfo.text
    assert userinfo.json() == dict(sub=access['sub'], username='developer', email='developer@example.com', email_verified=True)
    assert exchange(endpoint, pool, app, grant).json()['error'] == 'invalid_grant'
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    renewed = refresh(endpoint, pool, app, tokens['refresh_token'], scope='aws.cognito.signin.user.admin').json()
    assert 'refresh_token' not in renewed
    new_access, new_kid = verify(renewed['access_token'], jwks)
    new_identity, _ = verify(renewed['id_token'], jwks)
    assert new_kid == kid and new_access['auth_time'] == access['auth_time'] and new_access['scope'] == access['scope']
    assert 'nonce' not in new_identity
    with sqlite3.connect(database) as db: dump = '\n'.join(db.iterdump())
    for value in [PASSWORD, TEMPORARY, grant, tokens['refresh_token'], form.fields['session'], browser.cookies['aws_mock_login_csrf']]:
        assert value not in dump
    api.update_user_pool_client(UserPoolId=pool, ClientId=app['ClientId'], AllowedOAuthFlowsUserPoolClient=True,
        AllowedOAuthFlows=['code'], CallbackURLs=[CALLBACK], AllowedOAuthScopes=['openid'])
    assert refresh(endpoint, pool, app, tokens['refresh_token']).json()['error'] == 'invalid_grant'


def test_callback_pkce_client_binding_and_untrusted_parameters(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    api, pool, app = setup(endpoint, secret=True)
    for options in [dict(redirect_uri='https://attacker.example/callback'), dict(redirect_uri=CALLBACK + 'x'),
                    dict(code_challenge_method='plain'), dict(code_challenge='short'), dict(code_challenge=None),
                    dict(identity_provider='External'), dict(idp_identifier='External'), dict(prompt='consent')]:
        _, response, _ = authorize(endpoint, pool, app, **options)
        assert response.status_code == 400 and 'location' not in response.headers, response.text
    _, response, _ = authorize(endpoint, pool, app, prompt='none')
    assert response.status_code == 302
    assert parse_qs(urlsplit(response.headers['location']).query)['error'] == ['login_required']
    for callback in ['javascript:alert(1)', 'data:text/html,test', 'file:///etc/passwd', 'https://example.com/cb#fragment', 'http://evil.example/cb']:
        failure('InvalidParameterException', api.create_user_pool_client, UserPoolId=pool, ClientName='invalid', CallbackURLs=[callback])
    grant = code(endpoint, pool, app)
    for options in [dict(code_verifier='x' * 43), dict(code_verifier=None), dict(code_verifier='bad'),
                    dict(redirect_uri=CALLBACK + '&more=1'), dict(redirect_uri=None)]:
        assert exchange(endpoint, pool, app, grant, **options).json()['error'] == 'invalid_grant'
    assert exchange(endpoint, pool, dict(app, ClientSecret='wrong'), grant).json()['error'] == 'invalid_client'
    other = application(api, pool, secret=True)
    assert exchange(endpoint, pool, other, grant).json()['error'] == 'invalid_grant'
    other_pool = api.create_user_pool(PoolName='other')['UserPool']['Id']
    assert exchange(endpoint, other_pool, app, grant).json()['error'] == 'invalid_client'
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=2) as workers:
        results = list(workers.map(lambda _: exchange(endpoint, pool, app, grant), range(2)))
    assert sorted(response.status_code for response in results) == [200, 400]
    assert next(response for response in results if response.status_code == 400).json()['error'] == 'invalid_grant'
    grant = code(endpoint, pool, app)
    api.update_user_pool_client(UserPoolId=pool, ClientId=app['ClientId'], AllowedOAuthFlowsUserPoolClient=True,
        AllowedOAuthFlows=['code'], CallbackURLs=['https://example.com/replaced'], AllowedOAuthScopes=['openid'])
    assert exchange(endpoint, pool, app, grant).json()['error'] == 'invalid_grant'
    api.update_user_pool_client(UserPoolId=pool, ClientId=app['ClientId'], AllowedOAuthFlowsUserPoolClient=True,
        AllowedOAuthFlows=['code'], CallbackURLs=[CALLBACK], AllowedOAuthScopes=['openid'], SupportedIdentityProviders=[])
    _, response, _ = authorize(endpoint, pool, app)
    assert response.json()['error'] == 'unauthorized_client'
    response = requests.get(endpoint + f'/_aws/cognito/{pool}/oauth2/authorize',
        params=[('client_id', app['ClientId']), ('client_id', app['ClientId'])], timeout=5)
    assert response.json()['error'] == 'invalid_request'


def test_login_csrf_retry_temporary_users_and_session_expiry(emulator):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    api, pool, app = setup(endpoint)
    browser, _, form = authorize(endpoint, pool, app)
    assert submit(requests.Session(), endpoint, form).status_code == 403
    other, _, _ = authorize(endpoint, pool, app)
    assert submit(other, endpoint, form).status_code == 403
    assert submit(browser, endpoint, form, headers={'Origin': 'https://evil.example'}).status_code == 403
    for username, password in [('unknown', PASSWORD), ('developer', 'wrong')]:
        result = submit(browser, endpoint, form, username=username, password=password)
        assert result.status_code == 200 and 'Incorrect username or password.' in result.text
    create(api, pool, username='temporary', permanent=False)
    result = submit(browser, endpoint, form, username='temporary', password=TEMPORARY)
    assert result.status_code == 200 and 'requires a password change' in result.text
    result = submit(browser, endpoint, form, headers={'Origin': endpoint})
    assert result.status_code == 302, result.text
    grant = parse_qs(urlsplit(result.headers['location']).query)['code'][0]
    with sqlite3.connect(database) as db: db.execute("UPDATE cognito_sessions SET expires=0 WHERE kind='oauth-code'")
    assert exchange(endpoint, pool, app, grant).json()['error'] == 'invalid_grant'
    browser, _, form = authorize(endpoint, pool, app)
    with sqlite3.connect(database) as db: db.execute("UPDATE cognito_sessions SET expires=0 WHERE kind='oauth-request'")
    assert submit(browser, endpoint, form).json()['error'] == 'invalid_request'


def test_scope_selection_userinfo_and_pending_code_invalidation(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    api, pool, app = setup(endpoint)
    app = application(api, pool, scopes=('openid', 'orders/read', 'aws.cognito.signin.user.admin'))
    grant = code(endpoint, pool, app, scope='orders/read not-allowed')
    tokens = exchange(endpoint, pool, app, grant).json()
    assert 'id_token' not in tokens and 'refresh_token' in tokens
    jwks = requests.get(endpoint + f'/_aws/cognito/{pool}/.well-known/jwks.json', timeout=5).json()
    assert verify(tokens['access_token'], jwks)[0]['scope'] == 'orders/read'
    userinfo = endpoint + f'/_aws/cognito/{pool}/oauth2/userInfo'
    assert requests.get(userinfo, headers={'Authorization': 'Bearer ' + tokens['access_token']}, timeout=5).status_code == 401
    grant = code(endpoint, pool, app, scope='openid aws.cognito.signin.user.admin')
    tokens = exchange(endpoint, pool, app, grant).json()
    assert api.get_user(AccessToken=tokens['access_token'])['Username'] == 'developer'
    assert requests.post(userinfo, headers={'Authorization': 'Bearer ' + tokens['access_token']}, timeout=5).status_code == 200
    from test_apigatewayv2_runtime import send
    assert send(userinfo, headers=[('Authorization', 'Bearer ' + tokens['access_token']), ('Authorization', 'Bearer wrong')])[0] == 401
    for mutate in [
        lambda: api.admin_user_global_sign_out(UserPoolId=pool, Username='developer'),
        lambda: api.admin_disable_user(UserPoolId=pool, Username='developer'),
        lambda: api.admin_delete_user(UserPoolId=pool, Username='developer'),
    ]:
        grant = code(endpoint, pool, app)
        mutate()
        assert exchange(endpoint, pool, app, grant).json()['error'] == 'invalid_grant'
        try: api.admin_enable_user(UserPoolId=pool, Username='developer')
        except api.exceptions.UserNotFoundException: create(api, pool)
    grant = code(endpoint, pool, app)
    api.delete_user_pool_client(UserPoolId=pool, ClientId=app['ClientId'])
    assert exchange(endpoint, pool, app, grant).json()['error'] == 'invalid_client'


def test_failed_code_or_token_write_rolls_back_login_and_code_consumption(emulator):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    _, pool, app = setup(endpoint)
    browser, _, form = authorize(endpoint, pool, app)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_code BEFORE INSERT ON cognito_sessions WHEN NEW.kind='oauth-code' BEGIN SELECT RAISE(ABORT,'test failure'); END")
    response = submit(browser, endpoint, form)
    assert response.status_code == 500, response.text
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT COUNT(*) FROM cognito_sessions WHERE kind='oauth-request'").fetchone()[0] == 1
        db.execute('DROP TRIGGER reject_code')
    response = submit(browser, endpoint, form)
    assert response.status_code == 302, response.text
    grant = parse_qs(urlsplit(response.headers['location']).query)['code'][0]
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_token BEFORE INSERT ON cognito_sessions WHEN NEW.kind='refresh' BEGIN SELECT RAISE(ABORT,'test failure'); END")
    response = exchange(endpoint, pool, app, grant)
    assert response.status_code == 500 and response.json()['error'] == 'server_error'
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT COUNT(*) FROM cognito_sessions WHERE kind='oauth-code'").fetchone()[0] == 1
        assert db.execute("SELECT COUNT(*) FROM cognito_sessions WHERE kind='access'").fetchone()[0] == 0
        assert db.execute("SELECT internal FROM cognito_resources WHERE kind='pool'").fetchone()[0] == '{}'
        db.execute('DROP TRIGGER reject_token')
    assert exchange(endpoint, pool, app, grant).status_code == 200


def test_oidc_scopes_filter_attributes_and_browser_cors(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    api, pool, app = setup(endpoint)
    api.admin_update_user_attributes(UserPoolId=pool, Username='developer', UserAttributes=[
        {'Name': 'phone_number', 'Value': '+12025550123'}, {'Name': 'phone_number_verified', 'Value': 'true'},
        {'Name': 'updated_at', 'Value': '1700000000'}])
    api.update_user_pool_client(UserPoolId=pool, ClientId=app['ClientId'], AllowedOAuthFlowsUserPoolClient=True,
        AllowedOAuthFlows=['code'], CallbackURLs=[CALLBACK], ReadAttributes=['email', 'name', 'phone_number', 'updated_at'],
        AllowedOAuthScopes=['openid', 'email', 'phone', 'profile', 'orders/read'])
    base = endpoint + f'/_aws/cognito/{pool}'
    jwks = requests.get(base + '/.well-known/jwks.json', timeout=30).json()
    common = {'sub', 'username'}
    for scope, expected in [
        ('openid email', common | {'email', 'email_verified'}),
        ('openid phone', common | {'phone_number', 'phone_number_verified'}),
        ('openid profile', common | {'name', 'updated_at'}),
        ('openid email profile', common | {'name', 'updated_at', 'email', 'email_verified'}),
        ('openid orders/read', common | {'name', 'updated_at', 'email', 'email_verified', 'phone_number', 'phone_number_verified'}),
    ]:
        grant = code(endpoint, pool, app, scope=scope)
        response = exchange(endpoint, pool, app, grant)
        assert response.headers['access-control-allow-origin'] == '*'
        tokens = response.json()
        claims, _ = verify(tokens['id_token'], jwks)
        info = requests.get(base + '/oauth2/userInfo', headers={'Authorization': 'Bearer ' + tokens['access_token'],
                            'Origin': 'http://localhost:9843'}, timeout=5)
        assert info.status_code == 200 and info.headers['access-control-allow-origin'] == '*'
        assert set(info.json()) == expected
        for attr in ['name', 'updated_at', 'email', 'email_verified', 'phone_number', 'phone_number_verified']:
            assert (attr in claims) == (attr in expected)
        if 'updated_at' in expected: assert claims['updated_at'] == info.json()['updated_at'] == 1700000000
    for path in ['/oauth2/token', '/oauth2/userInfo']:
        response = requests.options(base + path, headers={'Origin': 'http://localhost:9843',
            'Access-Control-Request-Method': 'POST', 'Access-Control-Request-Headers': 'authorization,content-type'}, timeout=5)
        assert response.status_code == 204 and response.headers['access-control-allow-origin'] == '*'
        assert 'POST' in response.headers['access-control-allow-methods']
        assert 'authorization' in response.headers['access-control-allow-headers'].lower()
    for path in ['/.well-known/openid-configuration', '/.well-known/jwks.json']:
        assert requests.get(base + path, timeout=5).headers['access-control-allow-origin'] == '*'
    _, response, _ = authorize(endpoint, pool, app, scope='email')
    assert response.json()['error'] == 'invalid_scope'
    grant = code(endpoint, pool, app, scope='unknown')
    tokens = exchange(endpoint, pool, app, grant).json()
    assert 'id_token' not in tokens and 'scope' not in verify(tokens['access_token'], jwks)[0]
