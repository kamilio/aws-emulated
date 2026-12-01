import base64
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from cryptography.hazmat.primitives import serialization
from test_kms_mldsa import ALGORITHM, representative
from test_kms_mac import client


def test_terraform_mldsa_import_signatures_updates_replacement_restart_and_destroy(emulator, tmp_path):
    terraform = str(Path('.tools/terraform').resolve())
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/kms-mldsa', work)
    shutil.copyfile(Path('tests/terraform/provider-compatibility/6.74.0.lock.hcl'), work / '.terraform.lock.hcl')
    variables = ['-var=endpoint=' + endpoint]
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color',
            *(variables if args[0] != 'init' else []), *args[1:]], cwd=work,
            capture_output=True, text=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout
    def outputs():
        return {key: value['value'] for key, value in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    def signed(output):
        assert output['algorithms'] == [ALGORITHM]
        public = serialization.load_der_public_key(base64.b64decode(output['public_key']))
        message = b'Terraform post-quantum signature'
        response = api.sign(KeyId='alias/terraform-mldsa', Message=representative(public, message), MessageType='EXTERNAL_MU', SigningAlgorithm=ALGORITHM)
        public.verify(response['Signature'], message)
        assert response['KeyId'] == output['key_arn']
        return response['Signature']
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve')
    first = outputs(); assert len(signed(first)) == 2420
    assert 'No changes' in run('plan', '-detailed-exitcode')
    for resource, identifier in [('aws_kms_key.mldsa', first['key_id']), ('aws_kms_alias.mldsa', 'alias/terraform-mldsa')]:
        subprocess.run([terraform, 'state', 'rm', resource], cwd=work, check=True, capture_output=True)
        run('import', resource, identifier)
    run('apply', '-auto-approve')
    assert outputs() == first and 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=label=updated']; run('apply', '-auto-approve')
    assert outputs() == first
    assert api.describe_key(KeyId=first['key_id'])['KeyMetadata']['Description'] == 'Local mldsa updated'
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    signed(first)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=key_spec=ML_DSA_87']; run('apply', '-auto-approve')
    second = outputs(); assert len(signed(second)) == 4627
    assert second['key_id'] != first['key_id']
    assert api.describe_key(KeyId=first['key_id'])['KeyMetadata']['KeyState'] == 'PendingDeletion'
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert all(alias['AliasName'].startswith('alias/aws/') for alias in api.list_aliases()['Aliases'])
    assert api.describe_key(KeyId=second['key_id'])['KeyMetadata']['KeyState'] == 'PendingDeletion'
