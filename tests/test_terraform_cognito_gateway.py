import json
import os
import shutil
import sqlite3
import subprocess
from pathlib import Path

import requests
import pytest

from test_discovered_logs import services

from test_apigatewayv2_runtime import backend
from test_cognito import client
from test_cognito_auth import login, refresh, decode


@pytest.mark.parametrize('provider_version',['6.70.0','6.74.0','5.100.0'])
@pytest.mark.parametrize('independent_gateway',[False,True])
def test_terraform_cognito_gateway_authentication_import_update_restart_destroy(emulator, services, tmp_path, backend, provider_version, independent_gateway):
    binary = os.environ.get('AWS_MOCK_COGNITO_GATEWAY_BINARY')
    if independent_gateway:
        owners={name:services(name) for name in ['cognito-idp','sts','apigatewayv2']}
        _,endpoint,database=owners['apigatewayv2'];_,identity_endpoint,identity_database=owners['cognito-idp']
        def restart():
            for name,(child,_,_) in owners.items():
                child.kill();child.wait(timeout=15);owners[name]=services(name)
    else:
        process,endpoint,database=emulator(executable=binary);identity_endpoint=endpoint;identity_database=database
        def restart():process.kill();process.wait(timeout=15);emulator(executable=binary)
    for fixture in ['cognito', 'apigatewayv2-jwt', 'cognito-gateway']:
        shutil.copytree(Path('tests/terraform') / fixture, tmp_path / fixture,
                        ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
        if provider_version!='6.70.0':
            configuration=tmp_path/fixture/'main.tf'
            configuration.write_text(configuration.read_text().replace('= 6.70.0','= '+provider_version))
            (tmp_path/fixture/'.terraform.lock.hcl').unlink(missing_ok=True)
    work = tmp_path / 'cognito-gateway'
    terraform = str(Path('.tools/terraform').resolve())
    variables = ['-var=endpoint=' + endpoint, '-var=backend=' + backend + '/authenticated']
    if independent_gateway:variables+=['-var=service_endpoints='+json.dumps(services.endpoints)]
    def run(*args, variables=variables):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *variables, *args[1:]],
                                cwd=work, text=True, capture_output=True, timeout=240,
                                env=dict(os.environ, AWS_ENDPOINT_URL=endpoint))
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout
    def output():
        return {key: value['value'] for key, value in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', *(['-lockfile=readonly'] if provider_version=='6.70.0' else []), variables=[])
    run('apply', '-auto-approve')
    resources = output()
    assert 'No changes' in run('plan', '-detailed-exitcode')
    identity = resources['identity']
    assert identity['issuer'] == 'https://cognito-idp.us-east-1.amazonaws.com/' + identity['pool']
    api = client(identity_endpoint)
    app = {'ClientId': identity['client'], 'ClientSecret': identity['secret']}
    tokens = login(api, app)['AuthenticationResult']
    assert json.loads(decode(tokens['IdToken'].split('.')[1]))['cognito:groups'] == ['developers']
    url = resources['endpoint'] + '/orders'
    assert requests.get(url, timeout=5).status_code == 401
    response = requests.get(url, headers={'Authorization': 'Bearer ' + tokens['AccessToken']}, timeout=5)
    assert response.status_code == 201 and response.json()['path'] == '/authenticated'
    assert requests.get(url, headers={'Authorization': tokens['IdToken']}, timeout=5).status_code == 403
    address = 'module.gateway.aws_apigatewayv2_authorizer.jwt'
    subprocess.run([terraform, 'state', 'rm', address], cwd=work, check=True, capture_output=True)
    run('import', address, resources['api'] + '/' + resources['authorizer'])
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('apply', '-auto-approve', '-var=scope=orders.read')
    assert requests.get(url, headers={'Authorization': tokens['AccessToken']}, timeout=5).status_code == 403
    run('apply', '-auto-approve')
    if independent_gateway:
        child=owners['cognito-idp'][0];child.kill();child.wait(timeout=15)
        assert requests.get(url,headers={'Authorization':tokens['AccessToken']},timeout=5).status_code==401
        owners['cognito-idp']=services('cognito-idp')
    restart()
    renewed = refresh(api, app, tokens['RefreshToken'])
    assert requests.get(url, headers={'Authorization': renewed['AccessToken']}, timeout=5).status_code == 201
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert output() == resources
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM apigateway_jwks').fetchone()[0] == 0
        if independent_gateway:
            assert db.execute('SELECT remote FROM apigateway_cognito_backends').fetchall()==[(1,)]
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name IN ('cognito_resources','cognito_issuers')").fetchone()
    run('destroy', '-auto-approve')
    assert requests.get(url, headers={'Authorization': renewed['AccessToken']}, timeout=5).status_code == 404
    with sqlite3.connect(database) as db:assert db.execute('SELECT COUNT(*) FROM apigateway_resources').fetchone()[0]==0
    with sqlite3.connect(identity_database) as db:
        for table in ['cognito_resources', 'cognito_sessions', 'cognito_group_users']:
            assert db.execute('SELECT COUNT(*) FROM ' + table).fetchone()[0] == 0
