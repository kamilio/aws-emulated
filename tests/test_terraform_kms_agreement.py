import base64
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec
from test_kms_agreement import der
from test_kms_mac import client


@pytest.mark.parametrize('version', ['5.100.0', '6.74.0'])
def test_terraform_agreement_import_exchange_updates_replacement_restart_and_destroy(emulator, tmp_path, version):
    terraform = str(Path('.tools/terraform').resolve())
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/kms-agreement', work)
    main = work / 'main.tf'; main.write_text(main.read_text().replace('= 6.74.0', '= ' + version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl'), work / '.terraform.lock.hcl')
    variables = ['-var=endpoint=' + endpoint]
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color',
            *(variables if args[0] != 'init' else []), *args[1:]], cwd=work,
            capture_output=True, text=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout
    def outputs():
        return {key: value['value'] for key, value in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    def exchange(output, curve):
        assert output['key_usage'] == 'KEY_AGREEMENT'
        public = serialization.load_der_public_key(base64.b64decode(output['public_key']))
        assert public.curve.name == curve().name
        peer = ec.generate_private_key(curve())
        result = api.derive_shared_secret(KeyId='alias/terraform-agreement', KeyAgreementAlgorithm='ECDH', PublicKey=der(peer.public_key()))
        assert result['SharedSecret'] == peer.exchange(ec.ECDH(), public)
        assert result['KeyId'] == output['key_arn']
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve')
    first = outputs(); exchange(first, ec.SECP256R1)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    for resource, identifier in [('aws_kms_key.agreement', first['key_id']), ('aws_kms_alias.agreement', 'alias/terraform-agreement')]:
        subprocess.run([terraform, 'state', 'rm', resource], cwd=work, check=True, capture_output=True)
        run('import', resource, identifier)
    run('apply', '-auto-approve')
    assert outputs() == first and 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=label=updated']; run('apply', '-auto-approve')
    assert outputs() == first
    assert api.describe_key(KeyId=first['key_id'])['KeyMetadata']['Description'] == 'Local agreement updated'
    assert {tag['TagKey']: tag['TagValue'] for tag in api.list_resource_tags(KeyId=first['key_id'])['Tags']} == {'Environment': 'local', 'Stage': 'updated'}
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    exchange(first, ec.SECP256R1)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=key_spec=ECC_NIST_P521']; run('apply', '-auto-approve')
    second = outputs(); exchange(second, ec.SECP521R1)
    assert second['key_id'] != first['key_id']
    assert api.describe_key(KeyId=first['key_id'])['KeyMetadata']['KeyState'] == 'PendingDeletion'
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert all(alias['AliasName'].startswith('alias/aws/') for alias in api.list_aliases()['Aliases'])
    assert api.describe_key(KeyId=second['key_id'])['KeyMetadata']['KeyState'] == 'PendingDeletion'
