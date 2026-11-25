import json
import shutil
import subprocess
import zipfile
from pathlib import Path

import boto3
import pytest


def test_terraform_lambda_lifecycle_and_restart(emulator, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():
        pytest.skip('Terraform is required')
    process, endpoint, _ = emulator()
    client = boto3.client('lambda', endpoint_url=endpoint, aws_access_key_id='test', aws_secret_access_key='test', region_name='us-east-1')
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/lambda', work)
    def code(value):
        with zipfile.ZipFile(work / 'function.zip', 'w') as archive:
            archive.writestr('app.py', f'def handler(event, context):\n return {value!r}\n')
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, text=True, capture_output=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    code('initial')
    run('init', '-lockfile=readonly')
    variables = ['-var=endpoint=' + endpoint]
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    outputs = json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work))
    name = outputs['function_name']['value']
    first_version = outputs['version']['value']
    assert client.get_function_configuration(FunctionName=name, Qualifier=first_version)['Environment']['Variables'] == {'GREETING':'development'}
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables.append('-var=value=staging')
    code('changed')
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    config = client.get_function(FunctionName=name)
    assert config['Tags'] == {'Environment':'local', 'Team':'staging'}
    assert config['Configuration']['Environment']['Variables'] == {'GREETING':'staging'}
    assert client.get_function_configuration(FunctionName=name, Qualifier=first_version)['Environment']['Variables'] == {'GREETING':'development'}
    run('destroy', '-auto-approve', *variables)
    assert client.list_functions()['Functions'] == []
