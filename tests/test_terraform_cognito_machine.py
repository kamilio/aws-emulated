import json
import os
import shutil
import subprocess
from pathlib import Path

import requests

from test_apigatewayv2_runtime import backend
from test_cognito_auth import verify
from test_cognito_oauth import grant


def test_terraform_machine_scopes_tokens_gateway_import_update_restart_destroy(emulator, tmp_path, backend):
    binary = os.environ.get('AWS_MOCK_COGNITO_GATEWAY_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    for fixture in ['cognito-machine', 'apigatewayv2-jwt']:
        shutil.copytree(Path('tests/terraform') / fixture, tmp_path / fixture,
                        ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    work = tmp_path / 'cognito-machine'
    terraform = str(Path('.tools/terraform').resolve())
    variables = ['-var=endpoint=' + endpoint, '-var=backend=' + backend + '/machine']
    def run(*args, variables=variables, expected=0):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *variables, *args[1:]],
            cwd=work, text=True, capture_output=True, timeout=240, env=dict(os.environ, AWS_ENDPOINT_URL=endpoint))
        assert result.returncode == expected, result.stdout + result.stderr
        return result.stdout + result.stderr
    def output():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly', variables=[])
    run('apply', '-auto-approve')
    resources = output()
    app = {'ClientId': resources['client'], 'ClientSecret': resources['secret']}
    assert 'No changes' in run('plan', '-detailed-exitcode')
    response = grant(endpoint, app)
    assert response.status_code == 200, response.text
    first = response.json()
    jwks_url = endpoint + '/_aws/cognito/' + resources['pool'] + '/.well-known/jwks.json'
    jwks = requests.get(jwks_url, timeout=30).json()
    claims, kid = verify(first['access_token'], jwks)
    assert claims['scope'] == 'https://orders.local/read' and first['expires_in'] == 300
    url = resources['endpoint'] + '/orders'
    assert requests.get(url, headers={'Authorization': first['access_token']}, timeout=5).json()['path'] == '/machine'
    assert grant(endpoint, app, 'https://orders.local/write').json()['error'] == 'invalid_scope'
    address = 'aws_cognito_resource_server.orders'
    subprocess.run([terraform, 'state', 'rm', address], cwd=work, check=True, capture_output=True)
    run('import', address, resources['resource'])
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables.extend(['-var=include_write=true', '-var=token_minutes=10'])
    # Provider 6.70 does not invalidate computed scope_identifiers when scope blocks change.
    # Its first plan retains the old set; applying the new server scopes then invalidates that plan.
    failed = run('apply', '-auto-approve', expected=1)
    assert 'Provider produced inconsistent final plan' in failed and '.allowed_oauth_scopes' in failed
    assert grant(endpoint, app, 'https://orders.local/write').json()['error'] == 'invalid_scope'
    assert grant(endpoint, app).json()['expires_in'] == 300
    run('apply', '-auto-approve')
    write = grant(endpoint, app, 'https://orders.local/write').json()
    assert write['expires_in'] == 600
    assert requests.get(url, headers={'Authorization': write['access_token']}, timeout=5).status_code == 403
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    renewed = grant(endpoint, app).json()
    claims, renewed_kid = verify(renewed['access_token'], jwks)
    assert renewed_kid == kid and set(claims['scope'].split()) == {'https://orders.local/read', 'https://orders.local/write'}
    assert requests.get(url, headers={'Authorization': renewed['access_token']}, timeout=5).status_code == 201
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert output() == resources
    # Deriving scopes from configured blocks avoids that provider planning defect.
    config = work / 'main.tf'
    config.write_text(config.read_text().replace(
        'aws_cognito_resource_server.orders.scope_identifiers',
        '[for scope in aws_cognito_resource_server.orders.scope : "${aws_cognito_resource_server.orders.identifier}/${scope.scope_name}"]'))
    variables.remove('-var=include_write=true')
    variables.append('-var=include_write=false')
    run('apply', '-auto-approve')
    assert grant(endpoint, app, 'https://orders.local/write').json()['error'] == 'invalid_scope'
    narrowed = grant(endpoint, app).json()['access_token']
    assert verify(narrowed, jwks)[0]['scope'] == 'https://orders.local/read'
    assert requests.get(url, headers={'Authorization': narrowed}, timeout=5).status_code == 201
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert grant(endpoint, app).json()['error'] == 'invalid_client'
    assert requests.get(url, headers={'Authorization': renewed['access_token']}, timeout=5).status_code == 404
