import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from test_lambda import deployment
from test_lambda_s3 import client, downloaded


def test_terraform_encrypted_s3_lambda_deployment_and_restart(emulator, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():
        pytest.skip('Terraform is required')
    process, endpoint, _ = emulator()
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/lambda-s3', work)
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, text=True, capture_output=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    def outputs():
        return {key:value['value'] for key,value in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    first = deployment('def handler(event, context):\n return "first"\n')
    (work / 'function.zip').write_bytes(first)
    run('init', '-lockfile=readonly')
    variables = ['-var=endpoint=' + endpoint]
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    initial = outputs()
    api, s3 = client(endpoint, 'lambda'), client(endpoint, 's3')
    name = initial['function_name']
    assert downloaded(api, name) == first
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    second = deployment('def handler(event, context):\n return "second"\n')
    (work / 'function.zip').write_bytes(second)
    variables.append('-var=value=staging')
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    updated = outputs()
    assert updated['object_version'] != initial['object_version']
    assert updated['version'] != initial['version']
    assert downloaded(api, name) == second
    assert downloaded(api, name, Qualifier=initial['version']) == first
    assert s3.get_object(Bucket=initial['bucket'], Key='releases/function.zip', VersionId=initial['object_version'])['Body'].read() == first
    if os.environ.get('AWS_MOCK_TEST_LAMBDA') == '1':
        response = api.invoke(FunctionName=name, Payload=b'{}')
        assert 'FunctionError' not in response
        assert json.loads(response['Payload'].read()) == 'second'
    run('destroy', '-auto-approve', *variables)
    assert api.list_functions()['Functions'] == []
    assert s3.list_buckets()['Buckets'] == []
