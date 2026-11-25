import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_lambda_runtime import deployment
from test_sns import client

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires official Lambda runtime and Docker')


def test_terraform_gateway_lambda_alias_update_and_restart(emulator, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    process, endpoint, _ = emulator()
    work = tmp_path / 'terraform'; shutil.copytree('tests/terraform/apigatewayv2-lambda', work)
    (work / 'function.zip').write_bytes(deployment('import os\ndef handler(event,context):\n return {"event":event,"version":context.function_version,"arn":context.invoked_function_arn,"environment":os.environ["ENVIRONMENT"]}\n'))
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, text=True, capture_output=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    def outputs(): return {key: value['value'] for key, value in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly'); variables = ['-var=endpoint=' + endpoint]
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    first = outputs()
    response = requests.post(first['endpoint'] + '/orders/123', json={'amount':12}, timeout=30)
    assert response.status_code == 200, response.text
    result = response.json()
    assert result['version'] == first['version'] and result['arn'] == first['alias'] and result['environment'] == 'development'
    assert result['event']['pathParameters'] == {'id':'123'}
    assert json.loads(result['event']['body']) == {'amount':12}
    assert result['event']['stageVariables'] == {'Environment':'development'}
    variables += ['-var=environment=staging']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    second = outputs(); assert second['version'] != first['version']
    process.kill(); process.wait(timeout=10); emulator()
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    response = requests.post(second['endpoint'] + '/orders/456', json={'amount':15}, timeout=30)
    assert response.status_code == 200, response.text
    result = response.json()
    assert result['version'] == second['version'] and result['environment'] == 'staging'
    assert result['event']['stageVariables'] == {'Environment':'staging'}
    assert requests.get(second['endpoint'] + '/orders/456', timeout=5).status_code == 404
    run('destroy', '-auto-approve', *variables)
    assert client(endpoint, 'apigatewayv2').get_apis()['Items'] == []
    assert client(endpoint, 'lambda').list_functions()['Functions'] == []
