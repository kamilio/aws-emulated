import os
import sqlite3

import pytest
from botocore.exceptions import ClientError
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding
from test_kms_mac import client


@pytest.mark.parametrize('bits', [2048, 3072, 4096])
def test_rsa_oaep_independent_encryption_decryption_limits_and_restart(emulator, bits):
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint)
    spec = f'RSA_{bits}'
    metadata = api.create_key(KeySpec=spec, KeyUsage='ENCRYPT_DECRYPT')['KeyMetadata']
    key, arn = metadata['KeyId'], metadata['Arn']
    algorithms = ['RSAES_OAEP_SHA_1', 'RSAES_OAEP_SHA_256']
    assert metadata['KeySpec'] == metadata['CustomerMasterKeySpec'] == spec
    assert metadata['EncryptionAlgorithms'] == algorithms
    assert 'SigningAlgorithms' not in metadata and 'MacAlgorithms' not in metadata
    api.create_alias(AliasName='alias/rsa-encryption', TargetKeyId=arn)
    alias_arn = api.list_aliases(KeyId=key)['Aliases'][0]['AliasArn']
    exported = api.get_public_key(KeyId=alias_arn)
    assert exported['KeyId'] == arn and exported['KeyUsage'] == 'ENCRYPT_DECRYPT'
    assert exported['EncryptionAlgorithms'] == algorithms and 'SigningAlgorithms' not in exported
    public = serialization.load_der_public_key(exported['PublicKey'])
    with sqlite3.connect(database) as db:
        material = db.execute('SELECT material FROM kms_keys WHERE id=?', (key,)).fetchone()[0]
    private = serialization.load_der_private_key(material, password=None)
    for algorithm, digest in zip(algorithms, [hashes.SHA1(), hashes.SHA256()]):
        oaep = padding.OAEP(mgf=padding.MGF1(digest), algorithm=digest, label=None)
        limit = bits // 8 - 2 * digest.digest_size - 2
        for message in [b'\x00', 'RSA encryption: λ\x00'.encode(), b'm' * limit]:
            response = api.encrypt(KeyId='alias/rsa-encryption', Plaintext=message, EncryptionAlgorithm=algorithm)
            blob = response['CiphertextBlob']
            assert len(blob) == bits // 8
            assert response['KeyId'] == arn and response['EncryptionAlgorithm'] == algorithm
            assert private.decrypt(blob, oaep) == message
            external = public.encrypt(message, oaep)
            assert blob != external
            for ciphertext in [blob, external]:
                result = api.decrypt(KeyId=alias_arn, CiphertextBlob=ciphertext, EncryptionAlgorithm=algorithm)
                assert result['Plaintext'] == message
                assert result['KeyId'] == arn and result['EncryptionAlgorithm'] == algorithm
        with pytest.raises(ClientError, match='ValidationException'):
            api.encrypt(KeyId=key, Plaintext=b'x' * (limit + 1), EncryptionAlgorithm=algorithm)
        for invalid in [blob[:-1], b'x' * (bits // 8), bytes([blob[0] ^ 1]) + blob[1:]]:
            with pytest.raises(ClientError, match='InvalidCiphertextException'):
                api.decrypt(KeyId=key, CiphertextBlob=invalid, EncryptionAlgorithm=algorithm)
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert api.get_public_key(KeyId=arn)['PublicKey'] == exported['PublicKey']
    assert api.decrypt(KeyId='alias/rsa-encryption', CiphertextBlob=external, EncryptionAlgorithm=algorithm)['Plaintext'] == message
    for other in [client(endpoint, account='999999999999'), client(endpoint, region='eu-west-1')]:
        with pytest.raises(ClientError, match='AccessDeniedException' if other.meta.region_name=='us-east-1' else 'NotFoundException'):
            other.decrypt(KeyId=arn, CiphertextBlob=external, EncryptionAlgorithm=algorithm)
    operations = [
        lambda: api.encrypt(KeyId=key, Plaintext=message, EncryptionAlgorithm=algorithm),
        lambda: api.decrypt(KeyId=key, CiphertextBlob=external, EncryptionAlgorithm=algorithm),
        lambda: api.get_public_key(KeyId=key),
    ]
    api.disable_key(KeyId=key)
    for operation in operations:
        with pytest.raises(ClientError, match='DisabledException'): operation()
    api.enable_key(KeyId=key); api.schedule_key_deletion(KeyId=key, PendingWindowInDays=7)
    for operation in operations:
        with pytest.raises(ClientError, match='KMSInvalidStateException'): operation()
    api.cancel_key_deletion(KeyId=key); api.enable_key(KeyId=key)
    assert operations[1]()['Plaintext'] == message


def test_rsa_reencrypt_between_algorithms_and_symmetric_keys(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api = client(endpoint)
    rsa = api.create_key(KeySpec='RSA_2048')['KeyMetadata']
    symmetric = api.create_key()['KeyMetadata']
    message = b'Envelope encryption across key types'
    blob = api.encrypt(KeyId=symmetric['Arn'], Plaintext=message, EncryptionContext={'source': 'app'})['CiphertextBlob']
    moved = api.re_encrypt(CiphertextBlob=blob, SourceEncryptionContext={'source': 'app'}, DestinationKeyId=rsa['Arn'], DestinationEncryptionAlgorithm='RSAES_OAEP_SHA_256')
    assert moved['SourceKeyId'] == symmetric['Arn'] and moved['KeyId'] == rsa['Arn']
    assert moved['SourceEncryptionAlgorithm'] == 'SYMMETRIC_DEFAULT' and moved['DestinationEncryptionAlgorithm'] == 'RSAES_OAEP_SHA_256'
    changed = api.re_encrypt(CiphertextBlob=moved['CiphertextBlob'], SourceKeyId=rsa['KeyId'], SourceEncryptionAlgorithm='RSAES_OAEP_SHA_256', DestinationKeyId=rsa['KeyId'], DestinationEncryptionAlgorithm='RSAES_OAEP_SHA_1')
    assert changed['SourceEncryptionAlgorithm'] == 'RSAES_OAEP_SHA_256' and changed['DestinationEncryptionAlgorithm'] == 'RSAES_OAEP_SHA_1'
    final = api.re_encrypt(CiphertextBlob=changed['CiphertextBlob'], SourceKeyId=rsa['Arn'], SourceEncryptionAlgorithm='RSAES_OAEP_SHA_1', DestinationKeyId=symmetric['Arn'], DestinationEncryptionContext={'destination': 'app'})
    assert final['SourceKeyId'] == rsa['Arn'] and final['KeyId'] == symmetric['Arn']
    assert final['SourceEncryptionAlgorithm'] == 'RSAES_OAEP_SHA_1' and final['DestinationEncryptionAlgorithm'] == 'SYMMETRIC_DEFAULT'
    assert api.decrypt(CiphertextBlob=final['CiphertextBlob'], EncryptionContext={'destination': 'app'})['Plaintext'] == message
    assert api.decrypt(CiphertextBlob=blob, EncryptionContext={'source': 'app'})['Plaintext'] == message
    oversized = api.encrypt(KeyId=symmetric['Arn'], Plaintext=b'x' * 215)['CiphertextBlob']
    with pytest.raises(ClientError, match='ValidationException'):
        api.re_encrypt(CiphertextBlob=oversized, DestinationKeyId=rsa['Arn'], DestinationEncryptionAlgorithm='RSAES_OAEP_SHA_1')
    assert api.decrypt(CiphertextBlob=oversized)['Plaintext'] == b'x' * 215


def test_rsa_encryption_rejects_incompatible_usage_context_algorithms_and_missing_key(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api = client(endpoint)
    key = api.create_key(KeySpec='RSA_2048')['KeyMetadata']['KeyId']
    other = api.create_key(KeySpec='RSA_2048')['KeyMetadata']['KeyId']
    signing = api.create_key(KeySpec='RSA_2048', KeyUsage='SIGN_VERIFY')['KeyMetadata']['KeyId']
    symmetric = api.create_key()['KeyMetadata']['KeyId']
    algorithm = 'RSAES_OAEP_SHA_256'
    blob = api.encrypt(KeyId=key, Plaintext=b'data', EncryptionAlgorithm=algorithm, EncryptionContext={})['CiphertextBlob']
    for identifier in [signing, symmetric]:
        for operation in [
            lambda: api.encrypt(KeyId=identifier, Plaintext=b'data', EncryptionAlgorithm=algorithm),
            lambda: api.decrypt(KeyId=identifier, CiphertextBlob=blob, EncryptionAlgorithm=algorithm),
        ]:
            with pytest.raises(ClientError, match='InvalidKeyUsageException'): operation()
    for args in [dict(KeyId=other, EncryptionAlgorithm=algorithm), dict(KeyId=key, EncryptionAlgorithm='RSAES_OAEP_SHA_1'), dict(KeyId=key), {}]:
        with pytest.raises(ClientError, match='InvalidCiphertextException'):
            api.decrypt(CiphertextBlob=blob, **args)
    for operation in [
        lambda: api.decrypt(CiphertextBlob=blob, EncryptionAlgorithm=algorithm),
        lambda: api.re_encrypt(CiphertextBlob=blob, SourceEncryptionAlgorithm=algorithm, DestinationKeyId=symmetric),
        lambda: api.encrypt(KeyId=key, Plaintext=b'data', EncryptionAlgorithm=algorithm, EncryptionContext={'key': 'value'}),
        lambda: api.decrypt(KeyId=key, CiphertextBlob=blob, EncryptionAlgorithm=algorithm, EncryptionContext={'key': 'value'}),
    ]:
        with pytest.raises(ClientError, match='ValidationException'): operation()
    for operation in [
        lambda: api.encrypt(KeyId=key, Plaintext=b'data'),
        lambda: api.generate_data_key(KeyId=key, KeySpec='AES_256'),
        lambda: api.generate_data_key_without_plaintext(KeyId=key, KeySpec='AES_128'),
        lambda: api.sign(KeyId=key, Message=b'data', SigningAlgorithm='RSASSA_PSS_SHA_256'),
        lambda: api.verify(KeyId=key, Message=b'data', SigningAlgorithm='RSASSA_PSS_SHA_256', Signature=b'x'),
    ]:
        with pytest.raises(ClientError, match='InvalidKeyUsageException'): operation()
    for invalid in ['', 'RSAES_PKCS1_V1_5', 'invalid']:
        with pytest.raises(ClientError, match='ValidationException'):
            api.encrypt(KeyId=key, Plaintext=b'data', EncryptionAlgorithm=invalid)
    for invalid in [b'', b'x' * 6145]:
        with pytest.raises(ClientError, match='ValidationException'):
            api.decrypt(KeyId=key, CiphertextBlob=invalid, EncryptionAlgorithm=algorithm)
    assert api.decrypt(KeyId=key, CiphertextBlob=blob, EncryptionAlgorithm=algorithm, EncryptionContext={})['Plaintext'] == b'data'
