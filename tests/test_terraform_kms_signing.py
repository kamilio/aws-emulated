import base64
import json
from pathlib import Path
import shutil
import subprocess

import pytest
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, padding
from test_kms_signing import client


@pytest.mark.parametrize('version', ['5.100.0', '6.70.0'])
def test_terraform_signing_key_public_key_import_updates_replacement_restart_and_destroy(emulator, tmp_path, version):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    process, endpoint, _ = emulator()
    api = client(endpoint)
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/kms-signing', work)
    if version != '6.70.0':
        main = work / 'main.tf'; main.write_text(main.read_text().replace('6.70.0', version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl'), work / '.terraform.lock.hcl')
    variables = ['-var=endpoint=' + endpoint]
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color', *(variables if args[0] != 'init' else [])], cwd=work, capture_output=True, text=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    def outputs():
        return {key: value['value'] for key, value in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    def signed(output, rsa=False):
        algorithm = 'RSASSA_PSS_SHA_256' if rsa else 'ECDSA_SHA_256'
        assert algorithm in output['algorithms']
        signature = api.sign(KeyId='alias/terraform-signing', Message=b'Terraform signing', SigningAlgorithm=algorithm)['Signature']
        public = serialization.load_der_public_key(base64.b64decode(output['public_key']))
        if rsa:
            public.verify(signature, b'Terraform signing', padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=32), hashes.SHA256())
        else:
            public.verify(signature, b'Terraform signing', ec.ECDSA(hashes.SHA256()))
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve')
    first = outputs(); signed(first)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    for resource, identifier in [('aws_kms_key.signing', first['key_id']), ('aws_kms_alias.signing', 'alias/terraform-signing')]:
        subprocess.run([terraform, 'state', 'rm', resource], cwd=work, check=True, capture_output=True)
        result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, resource, identifier], cwd=work, capture_output=True, text=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
    # KMS does not return these Terraform-only options during import.
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=label=updated']; run('apply', '-auto-approve')
    assert outputs() == first
    assert api.describe_key(KeyId=first['key_id'])['KeyMetadata']['Description'] == 'Local signing updated'
    assert {tag['TagKey']: tag['TagValue'] for tag in api.list_resource_tags(KeyId=first['key_id'])['Tags']} == {'Environment': 'local', 'Stage': 'updated'}
    process.kill(); process.wait(timeout=15); emulator()
    assert 'No changes' in run('plan', '-detailed-exitcode'); signed(first)
    variables += ['-var=key_spec=RSA_2048']; run('apply', '-auto-approve')
    second = outputs(); assert second['key_id'] != first['key_id']; signed(second, rsa=True)
    assert api.describe_key(KeyId=first['key_id'])['KeyMetadata']['KeyState'] == 'PendingDeletion'
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert all(alias['AliasName'].startswith('alias/aws/') for alias in api.list_aliases()['Aliases'])
    assert api.describe_key(KeyId=second['key_id'])['KeyMetadata']['KeyState'] == 'PendingDeletion'
