import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_ecr import client, manifest
from test_ecr_lifecycle import image, wait


def test_terraform_repository_import_update_restart_and_destroy(emulator, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    binary = os.environ.get('AWS_MOCK_ECR_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint)
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/ecr', work)
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    run('init', '-lockfile=readonly')
    variables = ['-var=endpoint='+endpoint]
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    text = manifest(api, 'app/backend')
    api.put_image(repositoryName='app/backend', imageManifest=text, imageTag='release')
    for resource in ['aws_ecr_repository.app', 'aws_ecr_repository_policy.app', 'aws_ecr_lifecycle_policy.app']:
        subprocess.run([terraform, 'state', 'rm', resource], cwd=work, check=True, capture_output=True)
        result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, resource, 'app/backend'], cwd=work, capture_output=True, text=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
    # force_delete is a provider-local preference and is absent from import.
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables += ['-var=environment=staging', '-var=mutability=IMMUTABLE', '-var=keep_images=1']
    run('apply', '-auto-approve', *variables)
    kept, _ = image(api, database, 'app/backend', 2, ['newer'], 0)
    wait(api, 'app/backend', [kept])
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    repo = api.describe_repositories(repositoryNames=['app/backend'])['repositories'][0]
    assert repo['imageTagMutability'] == 'IMMUTABLE'
    assert {t['Key']:t['Value'] for t in api.list_tags_for_resource(resourceArn=repo['repositoryArn'])['tags']} == {'ManagedBy':'Terraform', 'Environment':'staging'}
    assert api.batch_get_image(repositoryName='app/backend', imageIds=[{'imageTag':'newer'}])['images'][0]['imageId']['imageDigest'] == kept
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    run('destroy', '-auto-approve', *variables)
    assert api.describe_repositories()['repositories'] == []
