import json
import os
import re
import shutil
import subprocess
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import requests

from test_apigatewayv2_runtime import backend
from test_cognito_auth import verify
from test_cognito_hosted import authorize, submit, exchange, refresh


def test_terraform_browser_code_pkce_gateway_import_update_restart_destroy(emulator, tmp_path, backend):
    binary = os.environ.get('AWS_MOCK_COGNITO_GATEWAY_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    for fixture in ['cognito-hosted', 'apigatewayv2-jwt']:
        shutil.copytree(Path('tests/terraform') / fixture, tmp_path / fixture,
                        ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    work = tmp_path / 'cognito-hosted'
    terraform = str(Path('.tools/terraform').resolve())
    callback = backend + '/callback'
    variables = ['-var=endpoint=' + endpoint, '-var=backend=' + backend + '/protected', '-var=callback=' + callback]
    def run(*args, variables=variables, expected=0):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *variables, *args[1:]],
            cwd=work, text=True, capture_output=True, timeout=240, env=dict(os.environ, AWS_ENDPOINT_URL=endpoint))
        assert result.returncode == expected, result.stdout + result.stderr
        return result.stdout
    def output():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly', variables=[])
    run('apply', '-auto-approve')
    resources = output()
    app, pool = {'ClientId': resources['client']}, resources['pool']
    assert 'No changes' in run('plan', '-detailed-exitcode')
    def sign_in():
        browser, response, form = authorize(endpoint, pool, app, redirect_uri=callback)
        assert response.status_code == 200, response.text
        redirect = submit(browser, endpoint, form)
        assert redirect.status_code == 302, redirect.text
        received = requests.get(redirect.headers['location'], timeout=5)
        assert received.status_code == 201
        params = parse_qs(urlsplit(received.json()['path']).query)
        assert params['state'] == ['state + & / ?']
        token = exchange(endpoint, pool, app, params['code'][0], redirect_uri=callback)
        assert token.status_code == 200, token.text
        return token.json()
    tokens = sign_in()
    jwks_url = endpoint + f'/_aws/cognito/{pool}/.well-known/jwks.json'
    jwks = requests.get(jwks_url, timeout=5).json()
    claims, kid = verify(tokens['access_token'], jwks)
    assert set(claims['scope'].split()) == {'openid', 'email', 'orders/read'}
    url = resources['endpoint'] + '/orders'
    assert requests.get(url, headers={'Authorization': tokens['access_token']}, timeout=5).json()['path'] == '/protected'
    assert requests.get(url, headers={'Authorization': tokens['id_token']}, timeout=5).status_code == 403
    address = 'aws_cognito_user_pool_client.app'
    subprocess.run([terraform, 'state', 'rm', address], cwd=work, check=True, capture_output=True)
    run('import', address, pool + '/' + app['ClientId'])
    # The provider does not restore the creation-only flag, including explicit false.
    planned = run('plan', '-detailed-exitcode', expected=2)
    assert 'generate_secret' in planned and 'forces replacement' in planned
    config = work / 'main.tf'
    config.write_text(re.sub(r'^\s*generate_secret\s*=\s*false\n', '', config.read_text(), flags=re.MULTILINE))
    assert 'No changes' in run('plan', '-detailed-exitcode')
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    assert requests.get(jwks_url, timeout=5).json() == jwks
    renewed = refresh(endpoint, pool, app, tokens['refresh_token']).json()
    assert verify(renewed['access_token'], jwks)[1] == kid
    assert requests.get(url, headers={'Authorization': renewed['access_token']}, timeout=5).status_code == 201
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert output() == resources
    run('apply', '-auto-approve', '-var=read_scope=false')
    assert refresh(endpoint, pool, app, tokens['refresh_token']).json()['error'] == 'invalid_grant'
    narrowed = sign_in()
    assert verify(narrowed['access_token'], jwks)[0]['scope'] == 'openid email'
    assert requests.get(url, headers={'Authorization': narrowed['access_token']}, timeout=5).status_code == 403
    assert 'No changes' in run('plan', '-detailed-exitcode', '-var=read_scope=false')
    run('destroy', '-auto-approve', '-var=read_scope=false')
    assert refresh(endpoint, pool, app, narrowed['refresh_token']).json()['error'] == 'invalid_client'
    assert requests.get(url, headers={'Authorization': renewed['access_token']}, timeout=5).status_code == 404
