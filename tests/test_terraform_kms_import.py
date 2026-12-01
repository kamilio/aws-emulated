import base64
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from test_kms_mac import client


@pytest.mark.parametrize('version', ['5.100.0', '6.74.0'])
def test_terraform_external_key_import_expiration_updates_replacement_restart_and_destroy(emulator, tmp_path, version):
    terraform = str(Path('.tools/terraform').resolve())
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/kms-import', work)
    main = work / 'main.tf'; main.write_text(main.read_text().replace('= 6.74.0', '= ' + version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl'), work / '.terraform.lock.hcl')
    material = os.urandom(32)
    env = dict(os.environ, TF_VAR_material=base64.b64encode(material).decode())
    variables = ['-var=endpoint=' + endpoint]
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color',
            *(variables if args[0] != 'init' else []), *args[1:]], cwd=work, env=env,
            capture_output=True, text=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout
    def outputs():
        return {key: value['value'] for key, value in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    def encrypt():
        ciphertext = api.encrypt(KeyId='alias/terraform-import', Plaintext=b'Terraform imported material')['CiphertextBlob']
        assert AESGCM(material).decrypt(ciphertext[52:64], ciphertext[64:], ciphertext[:52] + b'{}') == b'Terraform imported material'
        return ciphertext
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve')
    first = outputs(); ciphertext = encrypt()
    assert first['expiration'] == 'KEY_MATERIAL_DOES_NOT_EXPIRE' and first['pending_state'] == 'PendingImport'
    assert 'No changes' in run('plan', '-detailed-exitcode')
    for resource, identifier in [('aws_kms_external_key.imported', first['key_id']), ('aws_kms_external_key.pending', first['pending_id']), ('aws_kms_alias.imported', 'alias/terraform-import')]:
        subprocess.run([terraform, 'state', 'rm', resource], cwd=work, check=True, capture_output=True)
        run('import', resource, identifier)
    # The material cannot be read back through the API. Terraform treats supplying it
    # after resource import as replacement, so omit it for this import validation.
    saved = main.read_text(); main.write_text(saved.replace('  key_material_base64     = var.material\n', ''))
    run('apply', '-auto-approve')
    assert outputs() == first and 'No changes' in run('plan', '-detailed-exitcode')
    main.write_text(saved)
    run('apply', '-auto-approve')
    first = outputs(); ciphertext = encrypt()
    variables += ['-var=label=updated', '-var=enabled=false']; run('apply', '-auto-approve')
    assert api.describe_key(KeyId=first['key_id'])['KeyMetadata']['KeyState'] == 'Disabled'
    variables[-1] = '-var=enabled=true'
    expiry = (datetime.now(timezone.utc) + timedelta(days=7)).replace(microsecond=0).isoformat().replace('+00:00', 'Z')
    variables += ['-var=valid_to=' + expiry]; run('apply', '-auto-approve')
    metadata = api.describe_key(KeyId=first['key_id'])['KeyMetadata']
    assert metadata['Description'] == 'Imported material updated' and metadata['KeyState'] == 'Enabled'
    assert metadata['ExpirationModel'] == 'KEY_MATERIAL_EXPIRES'
    assert metadata['ValidTo'].isoformat().replace('+00:00', 'Z') == expiry
    assert api.decrypt(CiphertextBlob=ciphertext)['Plaintext'] == b'Terraform imported material'
    assert {tag['TagKey']: tag['TagValue'] for tag in api.list_resource_tags(KeyId=first['key_id'])['Tags']} == {'Environment': 'local', 'Stage': 'updated'}
    # Both provider versions retain the old computed expiration output in the
    # apply plan; refresh-only persists the value returned by DescribeKey.
    run('apply', '-refresh-only', '-auto-approve')
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    encrypt(); assert 'No changes' in run('plan', '-detailed-exitcode')
    variables.pop(); run('apply', '-auto-approve')
    assert 'ValidTo' not in api.describe_key(KeyId=first['key_id'])['KeyMetadata']
    run('apply', '-refresh-only', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    material = os.urandom(32); env['TF_VAR_material'] = base64.b64encode(material).decode()
    run('apply', '-auto-approve'); second = outputs(); encrypt()
    assert second['key_id'] != first['key_id']
    assert api.describe_key(KeyId=first['key_id'])['KeyMetadata']['KeyState'] == 'PendingDeletion'
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert all(alias['AliasName'].startswith('alias/aws/') for alias in api.list_aliases()['Aliases'])
    for key in [second['key_id'], second['pending_id']]:
        assert api.describe_key(KeyId=key)['KeyMetadata']['KeyState'] == 'PendingDeletion'
