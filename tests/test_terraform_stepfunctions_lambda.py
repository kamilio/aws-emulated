import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_stepfunctions import client, start, finished
from test_lambda_runtime import deployment

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires official Lambda runtime and Docker')


def test_terraform_lambda_workflow_alias_updates_and_restart(emulator, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    process, endpoint, _ = emulator(); api = client(endpoint)
    work = tmp_path / 'terraform'; shutil.copytree('tests/terraform/stepfunctions-lambda', work)
    (work / 'function.zip').write_bytes(deployment('import os\ndef handler(event,context):\n return {"received":event,"version":context.function_version,"arn":context.invoked_function_arn,"environment":os.environ["GREETING"]}\n'))
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, text=True, capture_output=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    def outputs(): return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly'); variables = ['-var=endpoint=' + endpoint]
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    first = outputs()
    result = json.loads(finished(api, start(api, first['workflow_arn'], {'order': 1}), timeout=30)['output'])
    assert result == {'received': {'order': 1}, 'version': first['version'], 'arn': first['alias_arn'], 'environment': 'development'}
    variables += ['-var=value=staging']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    second = outputs(); assert second['version'] != first['version']
    process.kill(); process.wait(timeout=10); emulator()
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    result = json.loads(finished(api, start(api, second['workflow_arn'], {'order': 2}), timeout=30)['output'])
    assert result == {'received': {'order': 2}, 'version': second['version'], 'arn': second['alias_arn'], 'environment': 'staging'}
    run('destroy', '-auto-approve', *variables)
    assert api.list_state_machines()['stateMachines'] == []
