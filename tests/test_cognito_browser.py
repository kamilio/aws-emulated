import os
from urllib.parse import urlencode, urlsplit, parse_qs

import pytest

from test_apigatewayv2_runtime import backend
from test_cognito_auth import PASSWORD
from test_cognito_hosted import setup, CHALLENGE, VERIFIER


@pytest.mark.skipif(os.environ.get('AWS_MOCK_BROWSER_TESTS') != '1', reason='Set AWS_MOCK_BROWSER_TESTS=1 with Playwright Chromium installed')
def test_chromium_login_callback_pkce_and_cross_origin_userinfo(emulator, backend, tmp_path):
    playwright = pytest.importorskip('playwright.sync_api')
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    api, pool, app = setup(endpoint)
    callback = backend + '/callback'
    api.update_user_pool_client(UserPoolId=pool, ClientId=app['ClientId'], AllowedOAuthFlowsUserPoolClient=True,
        AllowedOAuthFlows=['code'], AllowedOAuthScopes=['openid', 'email', 'orders/read'], CallbackURLs=[callback])
    base = endpoint + f'/_aws/cognito/{pool}'
    params = dict(client_id=app['ClientId'], redirect_uri=callback, response_type='code', scope='openid email orders/read',
                  state='browser state', nonce='browser nonce', code_challenge=CHALLENGE, code_challenge_method='S256')
    with playwright.sync_playwright() as runtime:
        browser = runtime.chromium.launch(headless=True, args=['--no-sandbox'])
        page = browser.new_page(viewport={'width': 720, 'height': 900})
        errors = []
        page.on('pageerror', lambda error: errors.append(str(error)))
        page.goto(base + '/oauth2/authorize?' + urlencode(params))
        assert page.get_by_role('heading', name='Sign in').is_visible()
        assert page.get_by_label('Username or email').is_visible()
        page.get_by_label('Username or email').fill('developer')
        page.get_by_label('Password', exact=True).fill('wrong')
        with page.expect_response(lambda response: response.url.endswith('/login')) as login_response:
            page.get_by_role('button', name='Sign in').click()
        assert login_response.value.status == 200, login_response.value.text()
        assert page.get_by_role('alert').inner_text() == 'Incorrect username or password.'
        assert page.get_by_label('Username or email').input_value() == 'developer'
        assert page.get_by_label('Password', exact=True).input_value() == ''
        page.screenshot(path=str(tmp_path / 'login.png'))
        page.get_by_label('Password', exact=True).fill(PASSWORD)
        with page.expect_navigation(timeout=30000):
            page.get_by_role('button', name='Sign in').click()
        assert page.url.startswith(callback + '?'), page.url
        query = parse_qs(urlsplit(page.url).query)
        assert query['state'] == ['browser state']
        tokens = page.evaluate('''async ({url, data}) => {
            const response = await fetch(url, {method:'POST', headers:{'Content-Type':'application/x-www-form-urlencoded'}, body:new URLSearchParams(data)});
            if (!response.ok) throw new Error(await response.text());
            return await response.json();
        }''', {'url': base + '/oauth2/token', 'data': dict(grant_type='authorization_code', client_id=app['ClientId'],
                redirect_uri=callback, code=query['code'][0], code_verifier=VERIFIER)})
        info = page.evaluate('''async ({url, token}) => {
            const response = await fetch(url, {headers:{Authorization:'Bearer ' + token}});
            if (!response.ok) throw new Error(await response.text());
            return await response.json();
        }''', {'url': base + '/oauth2/userInfo', 'token': tokens['access_token']})
        assert info['email'] == 'developer@example.com' and info['email_verified'] is True
        assert errors == []
        browser.close()


def test_public_json_preflight_errors_and_administrative_isolation(emulator):
    import requests
    from test_cognito import client
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    api = client(endpoint, account='test')
    origin = 'http://localhost:3000'
    headers = {'Origin':origin, 'Access-Control-Request-Method':'POST',
               'Access-Control-Request-Headers':'Content-Type,X-Amz-Target,X-Amz-User-Agent,amz-sdk-invocation-id,amz-sdk-request'}
    preflight = requests.options(endpoint,headers=headers,timeout=5)
    assert preflight.status_code == 204 and preflight.headers['access-control-allow-origin'] == '*'
    for replacement in [{'Access-Control-Request-Method':'DELETE'}, {'Access-Control-Request-Headers':'x-amz-target,authorization'}]:
        assert requests.options(endpoint,headers=dict(headers,**replacement),timeout=5).status_code == 403
    target = 'AWSCognitoIdentityProviderService.'
    headers = {'Origin':origin,'X-Amz-Target':target+'SignUp','Content-Type':'application/x-amz-json-1.1'}
    for body in ['{bad', '{}']:
        result = requests.post(endpoint,headers=headers,data=body,timeout=5)
        assert result.status_code == 400 and result.headers['access-control-allow-origin'] == '*'
        assert 'x-amzn-ErrorType' in result.headers['access-control-expose-headers']
    result = requests.post(endpoint,headers=dict(headers,**{'X-Amz-Target':target+'CreateUserPool'}),json={'PoolName':'browser-created'},timeout=5)
    assert result.status_code == 400 and result.json()['__type'] == 'MissingAuthenticationTokenException'
    assert 'access-control-allow-origin' not in result.headers
    assert api.list_user_pools(MaxResults=60)['UserPools'] == []


@pytest.mark.skipif(os.environ.get('AWS_MOCK_BROWSER_TESTS') != '1', reason='Set AWS_MOCK_BROWSER_TESTS=1 with Playwright Chromium installed')
def test_chromium_cross_origin_signup_confirmation_login_and_recovery(emulator, backend):
    playwright = pytest.importorskip('playwright.sync_api')
    from test_cognito import client
    from test_cognito_auth import setup as setup_identity, TEMPORARY
    from test_cognito_verification import code
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_COGNITO_BINARY'))
    api = client(endpoint, account='test')
    _, app = setup_identity(api, secret=False, AutoVerifiedAttributes=['email'])
    with playwright.sync_playwright() as runtime:
        browser = runtime.chromium.launch(headless=True,args=['--no-sandbox'])
        page = browser.new_page()
        page.goto(backend)
        errors = []
        page.on('pageerror',lambda error: errors.append(str(error)))
        def call(action, payload):
            return page.evaluate('''async ({endpoint, action, payload}) => {
                const response = await fetch(endpoint, {method:'POST', headers:{
                    'Content-Type':'application/x-amz-json-1.1',
                    'X-Amz-Target':'AWSCognitoIdentityProviderService.'+action,
                    'X-Amz-User-Agent':'local-browser-test',
                    'amz-sdk-request':'attempt=1; max=1'
                }, body:JSON.stringify(payload)});
                return {status:response.status, body:await response.json()};
            }''', dict(endpoint=endpoint,action=action,payload=payload))
        params = dict(ClientId=app['ClientId'],Username='browser-user')
        response = call('SignUp',dict(params,Password=PASSWORD,UserAttributes=[{'Name':'email','Value':'browser@example.test'}]))
        assert response['status'] == 200 and not response['body']['UserConfirmed']
        auth = dict(ClientId=app['ClientId'],AuthFlow='USER_PASSWORD_AUTH',AuthParameters={'USERNAME':'browser-user','PASSWORD':PASSWORD})
        assert call('InitiateAuth',auth)['body']['__type'] == 'UserNotConfirmedException'
        assert call('ConfirmSignUp',dict(params,ConfirmationCode=code(endpoint)))['status'] == 200
        response = call('InitiateAuth',auth)
        assert response['status'] == 200
        token = response['body']['AuthenticationResult']['AccessToken']
        assert call('GetUser',dict(AccessToken=token))['body']['Username'] == 'browser-user'
        assert call('ForgotPassword',params)['status'] == 200
        assert call('ConfirmForgotPassword',dict(params,ConfirmationCode=code(endpoint),Password=TEMPORARY))['status'] == 200
        assert call('GetUser',dict(AccessToken=token))['body']['__type'] == 'NotAuthorizedException'
        auth['AuthParameters']['PASSWORD'] = TEMPORARY
        assert call('InitiateAuth',auth)['status'] == 200
        assert errors == []
        browser.close()
