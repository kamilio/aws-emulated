import json
import shutil
import subprocess
from pathlib import Path

import pytest

from test_lambda_runtime import client, deployment


def test_terraform_lambda_async_configuration_lifecycle(emulator, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():
        pytest.skip('Terraform is required')
    process, endpoint, _ = emulator()
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/lambda-async', work)
    (work / 'function.zip').write_bytes(deployment())
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, capture_output=True, text=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    run('init', '-lockfile=readonly')
    variables = ['-var=endpoint=' + endpoint]
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    outputs = json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work))
    name, version = outputs['function_name']['value'], outputs['version']['value']
    api = client(endpoint)
    config = api.get_function_event_invoke_config(FunctionName=name, Qualifier=version)
    assert config['MaximumEventAgeInSeconds'] == 60
    assert config['MaximumRetryAttempts'] == 1
    assert config['DestinationConfig']['OnSuccess']['Destination'].endswith(':rust-terraform-lambda-result')
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables += ['-var=max_age=120', '-var=retries=2']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    config = api.get_function_event_invoke_config(FunctionName=name, Qualifier=version)
    assert config['MaximumEventAgeInSeconds'] == 120
    assert config['MaximumRetryAttempts'] == 2
    run('destroy', '-auto-approve', *variables)
    assert api.list_functions()['Functions'] == []
