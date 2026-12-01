import json
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_apigatewayv2_runtime import backend
from test_sns import client


def test_terraform_http_api_import_update_restart_destroy(emulator, tmp_path, backend):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    process, endpoint, _ = emulator()
    work = tmp_path / 'terraform'; shutil.copytree('tests/terraform/apigatewayv2', work)
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, text=True, capture_output=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    def outputs(): return {key: value['value'] for key, value in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly'); variables = ['-var=endpoint=' + endpoint, '-var=backend=' + backend]
    run('apply', '-auto-approve', *variables)
    first = outputs()
    assert requests.get(first['definition_endpoint'] + '/spec/one', timeout=5).json()['path'] == '/definition/development/one'
    assert requests.get(first['quick_endpoint'] + '/development', timeout=5).json()['path'] == '/quick/development'
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    for stage in ['', '/release']:
        assert requests.get(first['endpoint'] + stage + '/orders/one', timeout=5).json()['path'] == '/development/one'
    alias=endpoint+'/execute-api/'+first['api']
    for stage in ['$default','release']:
        assert requests.get(alias+'/'+stage+'/orders/one',timeout=5).json()['path']=='/development/one'
    for resource, identifier in [('aws_apigatewayv2_api.application', first['api']), ('aws_apigatewayv2_integration.backend', first['api'] + '/' + first['integration']), ('aws_apigatewayv2_route.order', first['api'] + '/' + first['route']), ('aws_apigatewayv2_stage.automatic', first['api'] + '/$default'), ('aws_apigatewayv2_stage.release', first['api'] + '/release')]:
        subprocess.run([terraform, 'state', 'rm', resource], cwd=work, capture_output=True, check=True, timeout=30)
        imported = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, resource, identifier], cwd=work, capture_output=True, text=True, timeout=120)
        assert imported.returncode == 0, imported.stdout + imported.stderr
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables += ['-var=environment=staging']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    second = outputs(); assert second['deployment'] != first['deployment']
    assert requests.get(second['quick_endpoint'] + '/development', timeout=5).status_code == 404
    assert requests.get(second['quick_endpoint'] + '/staging', timeout=5).json()['path'] == '/quick/staging'
    process.kill(); process.wait(timeout=10); emulator()
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    imported = requests.get(second['definition_endpoint'] + '/spec/two', headers={'Origin':'https://definition.example'}, timeout=5)
    assert imported.json()['path'] == '/definition/staging/two'
    assert imported.headers['Access-Control-Allow-Origin'] == 'https://definition.example'
    for stage in ['', '/release']:
        assert requests.get(second['endpoint'] + stage + '/orders/two', timeout=5).json()['path'] == '/staging/two'
    for stage in ['$default','release']:
        assert requests.get(alias+'/'+stage+'/orders/two',timeout=5).json()['path']=='/staging/two'
    run('destroy', '-auto-approve', *variables)
    assert client(endpoint, 'apigatewayv2').get_apis()['Items'] == []
    assert requests.get(second['endpoint'] + '/orders/two', timeout=5).status_code == 404
