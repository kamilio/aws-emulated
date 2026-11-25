import json
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_apigatewayv2_runtime import backend
from test_apigatewayv2_jwt import issuer
from test_sns import client


def test_terraform_jwt_authorizer_import_update_restart_and_destroy(emulator, tmp_path, backend, issuer):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    process, endpoint, _ = emulator()
    work = tmp_path / 'terraform'; shutil.copytree('tests/terraform/apigatewayv2-jwt', work)
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, text=True, capture_output=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    run('init', '-lockfile=readonly'); variables = ['-var=endpoint=' + endpoint, '-var=backend=' + backend, '-var=issuer=' + issuer.url]
    run('apply', '-auto-approve', *variables)
    output = {key: value['value'] for key,value in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    url = output['endpoint'] + '/orders'
    assert requests.get(url, timeout=5).status_code == 401
    assert requests.get(url, headers={'Authorization':issuer.token()}, timeout=5).status_code == 201
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    subprocess.run([terraform,'state','rm','aws_apigatewayv2_authorizer.jwt'],cwd=work,capture_output=True,check=True,timeout=30)
    imported = subprocess.run([terraform,'import','-input=false','-no-color',*variables,'aws_apigatewayv2_authorizer.jwt',output['api']+'/'+output['authorizer']],cwd=work,capture_output=True,text=True,timeout=120)
    assert imported.returncode == 0, imported.stdout + imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables += ['-var=audience=staging']
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert requests.get(url, headers={'Authorization':issuer.token()}, timeout=5).status_code == 401
    process.kill(); process.wait(timeout=10); emulator()
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert requests.get(url, headers={'Authorization':issuer.token({'aud':'staging'})}, timeout=5).status_code == 201
    run('destroy','-auto-approve',*variables)
    assert client(endpoint,'apigatewayv2').get_apis()['Items'] == []
