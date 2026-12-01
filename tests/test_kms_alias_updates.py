import os

import pytest
from botocore.exceptions import ClientError
from test_kms_mac import client


def test_alias_rejects_incompatible_usage_and_family_without_changing_target(emulator):
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    keys = {}
    for spec, usage in [('SYMMETRIC_DEFAULT', 'ENCRYPT_DECRYPT'), ('RSA_2048', 'ENCRYPT_DECRYPT'), ('ECC_NIST_P256', 'SIGN_VERIFY'), ('HMAC_256', 'GENERATE_VERIFY_MAC')]:
        keys[spec] = api.create_key(KeySpec=spec, KeyUsage=usage)['KeyMetadata']
    for spec, original in keys.items():
        alias = 'alias/' + spec
        api.create_alias(AliasName=alias, TargetKeyId=original['KeyId'])
        for target in keys.values():
            if target == original: continue
            before = api.list_aliases(KeyId=original['KeyId'])['Aliases']
            with pytest.raises(ClientError, match='ValidationException'):
                api.update_alias(AliasName=alias, TargetKeyId=target['Arn'])
            assert api.describe_key(KeyId=alias)['KeyMetadata']['KeyId'] == original['KeyId']
            assert api.list_aliases(KeyId=original['KeyId'])['Aliases'] == before
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    for spec, original in keys.items():
        assert api.describe_key(KeyId='alias/' + spec)['KeyMetadata']['KeyId'] == original['KeyId']


@pytest.mark.parametrize(('source_spec', 'target_spec', 'usage'), [
    ('SYMMETRIC_DEFAULT', 'SYMMETRIC_DEFAULT', 'ENCRYPT_DECRYPT'),
    ('RSA_2048', 'RSA_3072', 'ENCRYPT_DECRYPT'),
    ('ECC_NIST_P256', 'RSA_2048', 'SIGN_VERIFY'),
    ('HMAC_256', 'HMAC_512', 'GENERATE_VERIFY_MAC'),
])
def test_alias_allows_same_family_and_usage_with_different_specs_and_key_states(emulator, source_spec, target_spec, usage):
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    source, target = [api.create_key(KeySpec=spec, KeyUsage=usage)['KeyMetadata'] for spec in [source_spec, target_spec]]
    alias = 'alias/replacement'
    api.create_alias(AliasName=alias, TargetKeyId=source['KeyId'])
    api.schedule_key_deletion(KeyId=target['KeyId'], PendingWindowInDays=7)
    with pytest.raises(ClientError, match='KMSInvalidStateException'):
        api.update_alias(AliasName=alias, TargetKeyId=target['KeyId'])
    assert api.describe_key(KeyId=alias)['KeyMetadata']['KeyId'] == source['KeyId']
    api.cancel_key_deletion(KeyId=target['KeyId'])
    # Disabled replacement keys and an original key pending deletion are permitted.
    api.schedule_key_deletion(KeyId=source['KeyId'], PendingWindowInDays=7)
    api.update_alias(AliasName=alias, TargetKeyId=target['Arn'])
    assert api.describe_key(KeyId=alias)['KeyMetadata']['KeyId'] == target['KeyId']
    assert api.describe_key(KeyId=alias)['KeyMetadata']['KeyState'] == 'Disabled'
    api.update_alias(AliasName=alias, TargetKeyId=target['KeyId'])
    api.enable_key(KeyId=target['KeyId'])
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert api.describe_key(KeyId=alias)['KeyMetadata']['KeyId'] == target['KeyId']
    if usage == 'ENCRYPT_DECRYPT':
        args = {} if target_spec == 'SYMMETRIC_DEFAULT' else {'EncryptionAlgorithm': 'RSAES_OAEP_SHA_256'}
        encrypted = api.encrypt(KeyId=alias, Plaintext=b'new target', **args)
        assert api.decrypt(KeyId=target['KeyId'], CiphertextBlob=encrypted['CiphertextBlob'], **args)['Plaintext'] == b'new target'
    elif usage == 'SIGN_VERIFY':
        signature = api.sign(KeyId=alias, Message=b'new target', SigningAlgorithm='RSASSA_PSS_SHA_256')['Signature']
        assert api.verify(KeyId=target['KeyId'], Message=b'new target', SigningAlgorithm='RSASSA_PSS_SHA_256', Signature=signature)['SignatureValid']
    else:
        args = dict(Message=b'new target', MacAlgorithm='HMAC_SHA_512')
        mac = api.generate_mac(KeyId=alias, **args)['Mac']
        assert api.verify_mac(KeyId=target['KeyId'], Mac=mac, **args)['MacValid']
