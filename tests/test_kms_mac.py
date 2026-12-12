import hashlib
import hmac
import os
import sqlite3

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError


def client(endpoint, account='test', region='us-east-1'):
    return boto3.client('kms', endpoint_url=endpoint, region_name=region,
        aws_access_key_id=account, aws_secret_access_key='test',
        config=Config(retries={'max_attempts': 0}, parameter_validation=False))


@pytest.mark.parametrize('bits', [224, 256, 384, 512])
def test_hmac_independent_crypto_aliases_scope_restart_and_states(emulator, bits):
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint)
    spec, algorithm = f'HMAC_{bits}', f'HMAC_SHA_{bits}'
    # Terraform still sends the deprecated CustomerMasterKeySpec field.
    metadata = api.create_key(CustomerMasterKeySpec=spec, KeyUsage='GENERATE_VERIFY_MAC')['KeyMetadata']
    key, arn = metadata['KeyId'], metadata['Arn']
    assert metadata['KeySpec'] == metadata['CustomerMasterKeySpec'] == spec
    assert metadata['KeyUsage'] == 'GENERATE_VERIFY_MAC'
    assert metadata['MacAlgorithms'] == [algorithm]
    assert 'EncryptionAlgorithms' not in metadata and 'SigningAlgorithms' not in metadata
    api.create_alias(AliasName='alias/mac', TargetKeyId=arn)
    alias_arn = api.list_aliases(KeyId=arn)['Aliases'][0]['AliasArn']
    assert api.describe_key(KeyId=alias_arn)['KeyMetadata'] == metadata
    with sqlite3.connect(database) as db:
        material = db.execute('SELECT material FROM kms_keys WHERE id=?', (key,)).fetchone()[0]
    assert len(material) == bits // 8
    for message in [b'\x00', 'local MAC: λ\x00'.encode(), bytes(range(256)) * 16]:
        expected = hmac.digest(material, message, f'sha{bits}')
        result = api.generate_mac(KeyId='alias/mac', Message=message, MacAlgorithm=algorithm)
        assert result['Mac'] == expected
        assert result['KeyId'] == arn and result['MacAlgorithm'] == algorithm
        for identifier in [key, arn, 'alias/mac', alias_arn]:
            verified = api.verify_mac(KeyId=identifier, Message=message, MacAlgorithm=algorithm, Mac=expected)
            assert verified['MacValid'] is True and verified['KeyId'] == arn
            assert verified['MacAlgorithm'] == algorithm
    message = b'raw data, including message digests'
    mac = api.generate_mac(KeyId=key, Message=message, MacAlgorithm=algorithm)['Mac']
    digest = hashlib.sha256(message).digest()
    assert api.generate_mac(KeyId=key, Message=digest, MacAlgorithm=algorithm)['Mac'] == hmac.digest(material, digest, f'sha{bits}')
    other_key = api.create_key(KeySpec=spec, KeyUsage='GENERATE_VERIFY_MAC')['KeyMetadata']['KeyId']
    for identifier, body, invalid in [
        (key, b'changed', mac), (other_key, message, mac),
        (key, message, bytes([mac[0] ^ 1]) + mac[1:]),
        (key, message, mac[:-1]), (key, message, mac + b'\x00'),
        (key, message, b'x' * 6144),
    ]:
        with pytest.raises(ClientError, match='KMSInvalidMacException') as error:
            api.verify_mac(KeyId=identifier, Message=body, MacAlgorithm=algorithm, Mac=invalid)
        assert error.value.response['ResponseMetadata']['HTTPStatusCode'] == 400
    for other, foreign in [(client(endpoint, account='999999999999'), True), (client(endpoint, region='eu-west-1'), False)]:
        for identifier in [key, arn, 'alias/mac', alias_arn]:
            # Existing foreign ARNs reach key authorization; local names and absent regions do not.
            code = 'AccessDeniedException' if foreign and identifier.startswith('arn:') else 'NotFoundException'
            with pytest.raises(ClientError, match=code):
                other.generate_mac(KeyId=identifier, Message=message, MacAlgorithm=algorithm)
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert api.generate_mac(KeyId=alias_arn, Message=message, MacAlgorithm=algorithm)['Mac'] == mac
    operations = [
        lambda: api.generate_mac(KeyId=key, Message=message, MacAlgorithm=algorithm),
        lambda: api.verify_mac(KeyId=key, Message=message, MacAlgorithm=algorithm, Mac=mac),
    ]
    api.disable_key(KeyId=key)
    for operation in operations:
        with pytest.raises(ClientError, match='DisabledException'): operation()
    api.enable_key(KeyId=key)
    api.schedule_key_deletion(KeyId=key, PendingWindowInDays=7)
    for operation in operations:
        with pytest.raises(ClientError, match='KMSInvalidStateException'): operation()
    api.cancel_key_deletion(KeyId=key); api.enable_key(KeyId=key)
    assert operations[1]()['MacValid'] is True


def test_hmac_validation_incompatible_operations_and_atomic_creation(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api = client(endpoint)
    key = api.create_key(KeySpec='HMAC_256', KeyUsage='GENERATE_VERIFY_MAC')['KeyMetadata']['KeyId']
    symmetric = api.create_key()['KeyMetadata']['KeyId']
    signing = api.create_key(KeySpec='ECC_NIST_P256', KeyUsage='SIGN_VERIFY')['KeyMetadata']['KeyId']
    args = dict(KeyId=key, Message=b'data', MacAlgorithm='HMAC_SHA_256')
    mac = api.generate_mac(**args)['Mac']
    for operation in [api.generate_mac, lambda **kwargs: api.verify_mac(**kwargs, Mac=mac)]:
        for message in [b'', b'x' * 4097]:
            with pytest.raises(ClientError, match='ValidationException'):
                operation(**{**args, 'Message': message})
        for algorithm in ['', 'HMAC_SHA_999']:
            with pytest.raises(ClientError, match='ValidationException'):
                operation(**{**args, 'MacAlgorithm': algorithm})
        for field in ['Message', 'MacAlgorithm']:
            with pytest.raises(ClientError, match='ValidationException'):
                operation(**{name: value for name, value in args.items() if name != field})
        for algorithm in ['HMAC_SHA_224', 'HMAC_SHA_384', 'HMAC_SHA_512']:
            with pytest.raises(ClientError, match='InvalidKeyUsageException'):
                operation(**{**args, 'MacAlgorithm': algorithm})
        for identifier in [symmetric, signing]:
            with pytest.raises(ClientError, match='InvalidKeyUsageException'):
                operation(**{**args, 'KeyId': identifier})
    for invalid in [b'', b'x' * 6145]:
        with pytest.raises(ClientError, match='ValidationException'):
            api.verify_mac(**args, Mac=invalid)
    for operation, values in [('GenerateMac', {'Message': '%%%'}), ('VerifyMac', {'Message': 'ZA==', 'Mac': '%%%'}), ('VerifyMac', {'Message': 'ZA=='})]:
        response = requests.post(endpoint, headers={'X-Amz-Target': 'TrentService.' + operation},
            json={'KeyId': key, 'MacAlgorithm': 'HMAC_SHA_256', **values}, timeout=10)
        assert response.status_code == 400 and response.json()['__type'] == 'ValidationException'
    ciphertext = api.encrypt(KeyId=symmetric, Plaintext=b'data')['CiphertextBlob']
    for operation in [
        lambda: api.encrypt(KeyId=key, Plaintext=b'data'),
        lambda: api.generate_data_key(KeyId=key, KeySpec='AES_256'),
        lambda: api.generate_data_key_without_plaintext(KeyId=key, KeySpec='AES_256'),
        lambda: api.re_encrypt(CiphertextBlob=ciphertext, DestinationKeyId=key),
        lambda: api.get_public_key(KeyId=key),
        lambda: api.sign(KeyId=key, Message=b'data', SigningAlgorithm='ECDSA_SHA_256'),
        lambda: api.verify(KeyId=key, Message=b'data', SigningAlgorithm='ECDSA_SHA_256', Signature=b'x'),
    ]:
        with pytest.raises(ClientError, match='InvalidKeyUsageException'): operation()
    status = api.get_key_rotation_status(KeyId=key)
    assert status['KeyRotationEnabled'] is False and 'RotationPeriodInDays' not in status
    for operation in [api.enable_key_rotation, api.disable_key_rotation]:
        with pytest.raises(ClientError, match='UnsupportedOperationException'): operation(KeyId=key)
    before = api.list_keys()['Keys']
    for usage in ['ENCRYPT_DECRYPT', 'SIGN_VERIFY', 'KEY_AGREEMENT']:
        with pytest.raises(ClientError, match='ValidationException'):
            api.create_key(KeySpec='HMAC_256', KeyUsage=usage)
    assert api.list_keys()['Keys'] == before
    assert api.decrypt(CiphertextBlob=ciphertext)['Plaintext'] == b'data'
