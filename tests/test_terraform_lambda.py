import json
import os
import shutil
import subprocess
import zipfile
from pathlib import Path

import boto3
import pytest


@pytest.mark.parametrize('native', [False, True])
def test_terraform_lambda_lifecycle_and_restart(emulator, tmp_path, monkeypatch, native):
    if native and not shutil.which('python3.12'):
        pytest.skip('Native invocation needs Python 3.12')
    if native:monkeypatch.setenv('AWS_MOCK_LAMBDA_DOCKER','false')
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():
        pytest.skip('Terraform is required')
    process, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_NATIVE_LAMBDA_BINARY') if native else None)
    client = boto3.client('lambda', endpoint_url=endpoint, aws_access_key_id='test', aws_secret_access_key='test', region_name='us-east-1')
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/lambda', work)
    if native:
        config=work/'main.tf'
        config.write_text(config.read_text().replace('python3.11','python3.12'))
    def code(value):
        with zipfile.ZipFile(work / 'function.zip', 'w') as archive:
            archive.writestr('app.py', f'def handler(event, context):\n return {value!r}\n')
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *args[1:]], cwd=work, text=True, capture_output=True, timeout=120)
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
    def invoke(qualifier,expected):
        response=client.invoke(FunctionName=name,Qualifier=qualifier,Payload=b'{}')
        assert 'FunctionError' not in response
        assert json.loads(response['Payload'].read())==expected
    if native:
        invoke(first_version,'initial')
        invoke('$LATEST','initial')
        subprocess.run([terraform,'state','rm','aws_lambda_function.app'],cwd=work,check=True,capture_output=True)
        run('import',*variables,'aws_lambda_function.app',name)
        imported=run('plan',*variables)
        assert '0 to add, 1 to change, 0 to destroy' in imported
        assert 'filename' in imported and 'source_code_hash' in imported and 'publish' in imported
        run('apply','-auto-approve',*variables)
        assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert client.get_function_configuration(FunctionName=name, Qualifier=first_version)['Environment']['Variables'] == {'GREETING':'development'}
    process.kill()
    process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_NATIVE_LAMBDA_BINARY') if native else None)
    if native:invoke(first_version,'initial')
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables.append('-var=value=staging')
    code('changed')
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    config = client.get_function(FunctionName=name)
    assert config['Tags'] == {'Environment':'local', 'Team':'staging'}
    assert config['Configuration']['Environment']['Variables'] == {'GREETING':'staging'}
    assert client.get_function_configuration(FunctionName=name, Qualifier=first_version)['Environment']['Variables'] == {'GREETING':'development'}
    if native:
        invoke('$LATEST','changed')
        invoke(first_version,'initial')
    run('destroy', '-auto-approve', *variables)
    assert client.list_functions()['Functions'] == []
