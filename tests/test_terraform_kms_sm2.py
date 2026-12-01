import base64
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from test_kms_mac import client
from test_kms_sm2 import G, IDENTITY, openssl


@pytest.mark.parametrize(('version', 'region'), [('5.100.0', 'cn-north-1'), ('6.74.0', 'cn-northwest-1')])
def test_terraform_sm2_usages_import_crypto_restart_replacement_and_destroy(emulator, tmp_path, version, region):
    terraform = str(Path('.tools/terraform').resolve())
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint, region=region)
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/kms-sm2', work)
    main = work / 'main.tf'; main.write_text(main.read_text().replace('= 6.74.0', '= ' + version))
    shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl'), work / '.terraform.lock.hcl')
    variables = ['-var=endpoint=' + endpoint, '-var=region=' + region]
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color',
            *(variables if args[0] != 'init' else []), *args[1:]], cwd=work,
            capture_output=True, text=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout
    def outputs():
        return json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work))['keys']['value']
    def exercise(keys, sm2=True):
        for usage, key in keys.items():
            assert key['key_usage'] == usage and key['arn'].startswith('arn:aws-cn:kms:' + region + ':')
        signing = keys['SIGN_VERIFY']; public = tmp_path / 'public.pem'
        public.write_bytes(openssl('pkey', '-pubin', '-inform', 'DER', data=base64.b64decode(signing['public_key'])))
        signature = api.sign(KeyId='alias/terraform-sm2-SIGN_VERIFY', Message=b'Terraform SM2', SigningAlgorithm='SM2DSA' if sm2 else 'ECDSA_SHA_256')['Signature']
        signature_path = tmp_path / 'signature.der'; signature_path.write_bytes(signature)
        args = ['dgst', '-sm3' if sm2 else '-sha256', '-verify', public, '-signature', signature_path]
        if sm2: args += ['-sigopt', 'distid:' + IDENTITY.decode()]
        assert b'Verified OK' in openssl(*args, data=b'Terraform SM2')
        encryption = keys['ENCRYPT_DECRYPT']
        public.write_bytes(openssl('pkey', '-pubin', '-inform', 'DER', data=base64.b64decode(encryption['public_key'])))
        ciphertext = openssl('pkeyutl', '-encrypt', '-pubin', '-inkey', public, data=b'external encryption')
        assert api.decrypt(KeyId=encryption['arn'], CiphertextBlob=ciphertext, EncryptionAlgorithm='SM2PKE')['Plaintext'] == b'external encryption'
        agreement = keys['KEY_AGREEMENT']; encoded = base64.b64decode(agreement['public_key'])
        peer = encoded[:-64] + b''.join(n.to_bytes(32, 'big') for n in G)
        assert api.derive_shared_secret(KeyId=agreement['arn'], PublicKey=peer, KeyAgreementAlgorithm='ECDH')['SharedSecret'] == encoded[-64:-32]
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve')
    first = outputs(); exercise(first)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    for usage, key in first.items():
        address = 'aws_kms_key.sm2[' + json.dumps(usage) + ']'
        subprocess.run([terraform, 'state', 'rm', address], cwd=work, check=True, capture_output=True)
        run('import', address, key['id'])
    run('apply', '-auto-approve')
    assert outputs() == first and 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=label=updated']; run('apply', '-auto-approve')
    assert outputs() == first
    for usage, key in first.items():
        assert api.describe_key(KeyId=key['id'])['KeyMetadata']['Description'] == 'Local SM2 ' + usage + ' updated'
        assert api.list_resource_tags(KeyId=key['id'])['Tags'] == [{'TagKey': 'Stage', 'TagValue': 'updated'}]
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    exercise(first)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=signing_spec=ECC_NIST_P256']; run('apply', '-auto-approve')
    second = outputs(); exercise(second, sm2=False)
    assert second['SIGN_VERIFY']['id'] != first['SIGN_VERIFY']['id']
    assert second['ENCRYPT_DECRYPT'] == first['ENCRYPT_DECRYPT'] and second['KEY_AGREEMENT'] == first['KEY_AGREEMENT']
    assert api.describe_key(KeyId=first['SIGN_VERIFY']['id'])['KeyMetadata']['KeyState'] == 'PendingDeletion'
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert all(alias['AliasName'].startswith('alias/aws/') for alias in api.list_aliases()['Aliases'])
    for key in second.values():
        assert api.describe_key(KeyId=key['id'])['KeyMetadata']['KeyState'] == 'PendingDeletion'
