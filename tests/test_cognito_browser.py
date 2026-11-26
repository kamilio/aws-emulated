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
