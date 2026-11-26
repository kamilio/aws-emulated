import hashlib
import os

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, padding, utils
from nacl.bindings import crypto_sign_ed25519ph_state, crypto_sign_ed25519ph_update, crypto_sign_ed25519ph_final_verify


def client(endpoint, region='us-east-1'):
    return boto3.client('kms', endpoint_url=endpoint, region_name=region, aws_access_key_id='test',
        aws_secret_access_key='test', config=Config(retries={'max_attempts': 0}, parameter_validation=False))


@pytest.mark.parametrize(('spec', 'algorithm', 'hash_type'), [
    ('RSA_2048', 'RSASSA_PSS_SHA_256', hashes.SHA256),
    ('RSA_3072', 'RSASSA_PSS_SHA_384', hashes.SHA384),
    ('RSA_4096', 'RSASSA_PKCS1_V1_5_SHA_512', hashes.SHA512),
    ('ECC_NIST_P256', 'ECDSA_SHA_256', hashes.SHA256),
    ('ECC_NIST_P384', 'ECDSA_SHA_384', hashes.SHA384),
    ('ECC_NIST_P521', 'ECDSA_SHA_512', hashes.SHA512),
    ('ECC_SECG_P256K1', 'ECDSA_SHA_256', hashes.SHA256),
])
def test_signing_raw_digest_external_verification_aliases_restart_and_key_states(emulator, spec, algorithm, hash_type):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    metadata = api.create_key(KeySpec=spec, KeyUsage='SIGN_VERIFY')['KeyMetadata']
    arn = metadata['Arn']
    api.create_alias(AliasName='alias/signing', TargetKeyId=arn)
    public_response = api.get_public_key(KeyId='alias/signing')
    assert public_response['KeyId'] == arn
    assert public_response['KeySpec'] == spec and public_response['KeyUsage'] == 'SIGN_VERIFY'
    assert algorithm in public_response['SigningAlgorithms'] == metadata['SigningAlgorithms']
    assert 'EncryptionAlgorithms' not in metadata
    public = serialization.load_der_public_key(public_response['PublicKey'])
    body = 'Local signing: λ\x00'.encode()
    hasher = hashes.Hash(hash_type()); hasher.update(body); digest = hasher.finalize()
    for kind, message in [('RAW', body), ('DIGEST', digest)]:
        response = api.sign(KeyId='alias/signing', Message=message, MessageType=kind, SigningAlgorithm=algorithm)
        assert response['KeyId'] == arn and response['SigningAlgorithm'] == algorithm
        signature = response['Signature']
        hashed = hash_type() if kind == 'RAW' else utils.Prehashed(hash_type())
        if algorithm.startswith('ECDSA'):
            public.verify(signature, message, ec.ECDSA(hashed))
        else:
            scheme = padding.PSS(mgf=padding.MGF1(hash_type()), salt_length=hash_type().digest_size) if 'PSS' in algorithm else padding.PKCS1v15()
            public.verify(signature, message, scheme, hashed)
        assert api.verify(KeyId=arn, Message=body, Signature=signature, SigningAlgorithm=algorithm)['SignatureValid']
        assert api.verify(KeyId=arn, Message=digest, MessageType='DIGEST', Signature=signature, SigningAlgorithm=algorithm)['SignatureValid']
        for invalid in [signature[:-1] + bytes([signature[-1] ^ 1]), b'invalid encoding']:
            with pytest.raises(ClientError, match='KMSInvalidSignatureException'):
                api.verify(KeyId=arn, Message=body, Signature=invalid, SigningAlgorithm=algorithm)
    for message in [b'', digest[:-1], digest + b'x']:
        with pytest.raises(ClientError, match='ValidationException'):
            api.sign(KeyId=arn, Message=message, MessageType='DIGEST', SigningAlgorithm=algorithm)
    with pytest.raises(ClientError, match='ValidationException'):
        api.sign(KeyId=arn, Message=b'x' * 4097, SigningAlgorithm=algorithm)
    with pytest.raises(ClientError, match='KMSInvalidSignatureException'):
        api.verify(KeyId=arn, Message=b'changed', Signature=signature, SigningAlgorithm=algorithm)
    process.kill(); process.wait(timeout=10); emulator()
    assert api.get_public_key(KeyId='alias/signing')['PublicKey'] == public_response['PublicKey']
    assert api.verify(KeyId=arn, Message=body, Signature=signature, SigningAlgorithm=algorithm)['SignatureValid']
    with pytest.raises(ClientError, match='NotFoundException'):
        client(endpoint, 'eu-west-1').get_public_key(KeyId=arn)
    api.disable_key(KeyId=arn)
    for operation in [
        lambda: api.sign(KeyId=arn, Message=body, SigningAlgorithm=algorithm),
        lambda: api.verify(KeyId=arn, Message=body, Signature=signature, SigningAlgorithm=algorithm),
        lambda: api.get_public_key(KeyId=arn),
    ]:
        with pytest.raises(ClientError, match='DisabledException'): operation()
    api.enable_key(KeyId=arn)
    api.schedule_key_deletion(KeyId=arn, PendingWindowInDays=7)
    with pytest.raises(ClientError, match='KMSInvalidStateException'):
        api.sign(KeyId=arn, Message=body, SigningAlgorithm=algorithm)
    api.cancel_key_deletion(KeyId=arn); api.enable_key(KeyId=arn)
    assert api.verify(KeyId=arn, Message=body, Signature=signature, SigningAlgorithm=algorithm)['SignatureValid']


def test_ed25519_and_prehash_match_independent_libraries_and_persist(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    arn = api.create_key(KeySpec='ECC_NIST_EDWARDS25519', KeyUsage='SIGN_VERIFY')['KeyMetadata']['Arn']
    public_der = api.get_public_key(KeyId=arn)['PublicKey']
    public = serialization.load_der_public_key(public_der)
    assert len(public_der) == 44
    message = b'Ed25519 message'
    digest = hashlib.sha512(message).digest()
    for algorithm, kind, data in [('ED25519_SHA_512', 'RAW', message), ('ED25519_PH_SHA_512', 'DIGEST', digest)]:
        signature = api.sign(KeyId=arn, Message=data, MessageType=kind, SigningAlgorithm=algorithm)['Signature']
        if kind == 'RAW':
            public.verify(signature, data)
        else:
            # AWS performs the Ed25519ph SHA-512 step on the supplied digest.
            state = crypto_sign_ed25519ph_state(); crypto_sign_ed25519ph_update(state, digest)
            assert crypto_sign_ed25519ph_final_verify(state, signature, public.public_bytes_raw())
        assert api.verify(KeyId=arn, Message=data, MessageType=kind, Signature=signature, SigningAlgorithm=algorithm)['SignatureValid']
        with pytest.raises(ClientError, match='KMSInvalidSignatureException'):
            api.verify(KeyId=arn, Message=data, MessageType=kind, Signature=signature[:-1] + bytes([signature[-1] ^ 1]), SigningAlgorithm=algorithm)
        with pytest.raises(ClientError, match='ValidationException'):
            api.sign(KeyId=arn, Message=data, MessageType='DIGEST' if kind == 'RAW' else 'RAW', SigningAlgorithm=algorithm)
    for operation in [api.sign, lambda **kwargs: api.verify(**kwargs, Signature=signature)]:
        with pytest.raises(ClientError, match='Digest is invalid length'):
            operation(KeyId=arn, Message=b'short', MessageType='DIGEST', SigningAlgorithm='ED25519_PH_SHA_512')
    process.kill(); process.wait(timeout=10); emulator()
    assert api.get_public_key(KeyId=arn)['PublicKey'] == public_der
    assert api.verify(KeyId=arn, Message=digest, MessageType='DIGEST', Signature=signature, SigningAlgorithm='ED25519_PH_SHA_512')['SignatureValid']


def test_signing_encryption_and_rotation_reject_incompatible_keys(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    signing = api.create_key(KeySpec='ECC_NIST_P256', KeyUsage='SIGN_VERIFY')['KeyMetadata']['Arn']
    symmetric = api.create_key()['KeyMetadata']['Arn']
    ciphertext = api.encrypt(KeyId=symmetric, Plaintext=b'data')['CiphertextBlob']
    for operation in [
        lambda: api.encrypt(KeyId=signing, Plaintext=b'data'),
        lambda: api.generate_data_key(KeyId=signing, KeySpec='AES_256'),
        lambda: api.re_encrypt(CiphertextBlob=ciphertext, DestinationKeyId=signing),
        lambda: api.get_public_key(KeyId=symmetric),
        lambda: api.sign(KeyId=symmetric, Message=b'data', SigningAlgorithm='ECDSA_SHA_256'),
        lambda: api.sign(KeyId=signing, Message=b'data', SigningAlgorithm='RSASSA_PSS_SHA_256'),
    ]:
        with pytest.raises(ClientError, match='InvalidKeyUsageException'): operation()
    status = api.get_key_rotation_status(KeyId=signing)
    assert status['KeyRotationEnabled'] is False and 'RotationPeriodInDays' not in status
    for operation in [api.enable_key_rotation, api.disable_key_rotation]:
        with pytest.raises(ClientError, match='UnsupportedOperationException'): operation(KeyId=signing)
    assert api.decrypt(CiphertextBlob=ciphertext)['Plaintext'] == b'data'


def test_signing_material_survives_switching_through_s3_only(emulator):
    binary = os.environ.get('AWS_MOCK_S3_BINARY')
    if not binary: pytest.skip('Requires an S3-only binary')
    process, endpoint, _ = emulator()
    api = client(endpoint)
    arn = api.create_key(KeySpec='ECC_NIST_P256', KeyUsage='SIGN_VERIFY')['KeyMetadata']['Arn']
    public = api.get_public_key(KeyId=arn)['PublicKey']
    process.terminate(); process.wait(timeout=15)
    process, _, _ = emulator(executable=binary)
    s3 = boto3.client('s3', endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='test', aws_secret_access_key='test')
    s3.create_bucket(Bucket='signing-state'); s3.put_object(Bucket='signing-state', Key='data', Body=b'preserved')
    process.terminate(); process.wait(timeout=15); emulator()
    assert api.get_public_key(KeyId=arn)['PublicKey'] == public
    signature = api.sign(KeyId=arn, Message=b'after service switch', SigningAlgorithm='ECDSA_SHA_256')['Signature']
    serialization.load_der_public_key(public).verify(signature, b'after service switch', ec.ECDSA(hashes.SHA256()))


def test_secp256k1_verifies_both_valid_s_encodings(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    arn = api.create_key(KeySpec='ECC_SECG_P256K1', KeyUsage='SIGN_VERIFY')['KeyMetadata']['Arn']
    public = serialization.load_der_public_key(api.get_public_key(KeyId=arn)['PublicKey'])
    message = b'Equivalent ECDSA signatures'
    original = api.sign(KeyId=arn, Message=message, SigningAlgorithm='ECDSA_SHA_256')['Signature']
    r, s = utils.decode_dss_signature(original)
    order = 0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141
    for signature in [original, utils.encode_dss_signature(r, order - s)]:
        public.verify(signature, message, ec.ECDSA(hashes.SHA256()))
        assert api.verify(KeyId=arn, Message=message, Signature=signature, SigningAlgorithm='ECDSA_SHA_256')['SignatureValid']


def test_rotation_status_preserves_setting_across_disable_and_pending_deletion(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    key = api.create_key()['KeyMetadata']['KeyId']
    api.enable_key_rotation(KeyId=key, RotationPeriodInDays=120)
    api.disable_key(KeyId=key)
    assert api.get_key_rotation_status(KeyId=key)['KeyRotationEnabled'] is True
    api.schedule_key_deletion(KeyId=key, PendingWindowInDays=7)
    assert api.get_key_rotation_status(KeyId=key)['KeyRotationEnabled'] is False
    api.cancel_key_deletion(KeyId=key)
    status = api.get_key_rotation_status(KeyId=key)
    assert status['KeyRotationEnabled'] is True and status['RotationPeriodInDays'] == 120
