import hashlib
import os
import sqlite3

import pytest
from botocore.exceptions import ClientError
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import mldsa
from test_kms_mac import client


PARAMETERS = [('ML_DSA_44', mldsa.MLDSA44PublicKey, 2420), ('ML_DSA_65', mldsa.MLDSA65PublicKey, 3309), ('ML_DSA_87', mldsa.MLDSA87PublicKey, 4627)]
ALGORITHM = 'ML_DSA_SHAKE_256'


def representative(public, message):
    # FIPS 204: mu = H(H(pk, 64) || 0 || len(context) || context || message, 64).
    tr = hashlib.shake_256(public.public_bytes_raw()).digest(64)
    return hashlib.shake_256(tr + b'\0\0' + message).digest(64)


@pytest.mark.parametrize(('spec', 'public_type', 'signature_length'), PARAMETERS)
def test_mldsa_independent_raw_external_mu_persistence_and_aliases(emulator, spec, public_type, signature_length):
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint)
    key = api.create_key(CustomerMasterKeySpec=spec, KeyUsage='SIGN_VERIFY')['KeyMetadata']
    assert key['SigningAlgorithms'] == [ALGORITHM] and key['KeySpec'] == key['CustomerMasterKeySpec'] == spec
    assert key['KeyUsage'] == 'SIGN_VERIFY' and 'EncryptionAlgorithms' not in key and 'KeyAgreementAlgorithms' not in key
    api.create_alias(AliasName='alias/mldsa', TargetKeyId=key['KeyId'])
    alias_arn = api.list_aliases(KeyId=key['KeyId'])['Aliases'][0]['AliasArn']
    exported = api.get_public_key(KeyId=alias_arn)
    assert exported['SigningAlgorithms'] == [ALGORITHM] and exported['KeyUsage'] == 'SIGN_VERIFY'
    public = serialization.load_der_public_key(exported['PublicKey'])
    assert isinstance(public, public_type)
    # Persisted PKCS#8 must also interoperate, not merely a public-key wrapper.
    with sqlite3.connect(database) as db:
        private = serialization.load_der_private_key(db.execute('SELECT material FROM kms_keys WHERE id=?', (key['KeyId'],)).fetchone()[0], password=None)
    assert private.public_key().public_bytes_raw() == public.public_bytes_raw()
    for message in [b'\x00', b'local post-quantum signature', bytes(range(256)) * 16]:
        mu = representative(public, message)
        signatures = []
        for identifier in [key['KeyId'], key['Arn'], 'alias/mldsa', alias_arn]:
            response = api.sign(KeyId=identifier, Message=message, SigningAlgorithm=ALGORITHM)
            signature = response['Signature']; signatures.append(signature)
            assert len(signature) == signature_length and response['KeyId'] == key['Arn']
            assert response['SigningAlgorithm'] == ALGORITHM
            public.verify(signature, message)
            public.verify_mu(signature, mu)
            assert api.verify(KeyId=identifier, Message=message, Signature=signature, SigningAlgorithm=ALGORITHM)['SignatureValid']
            assert api.verify(KeyId=identifier, Message=mu, MessageType='EXTERNAL_MU', Signature=signature, SigningAlgorithm=ALGORITHM)['SignatureValid']
        assert len(set(signatures)) == len(signatures), 'ML-DSA signatures must use fresh randomness'
        for mode, body, external in [('RAW', message, private.sign(message)), ('EXTERNAL_MU', mu, private.sign_mu(mu))]:
            response = api.sign(KeyId=key['KeyId'], Message=body, MessageType=mode, SigningAlgorithm=ALGORITHM)
            public.verify(response['Signature'], message)
            assert api.verify(KeyId=key['KeyId'], Message=body, MessageType=mode, Signature=external, SigningAlgorithm=ALGORITHM)['SignatureValid']
    large_message = b'large external message' * 4096
    large_mu = representative(public, large_message)
    large_signature = api.sign(KeyId=key['KeyId'], Message=large_mu, MessageType='EXTERNAL_MU', SigningAlgorithm=ALGORITHM)['Signature']
    public.verify(large_signature, large_message)
    assert api.verify(KeyId=key['KeyId'], Message=large_mu, MessageType='EXTERNAL_MU', Signature=private.sign(large_message), SigningAlgorithm=ALGORITHM)['SignatureValid']
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert api.get_public_key(KeyId=alias_arn)['PublicKey'] == exported['PublicKey']
    assert api.verify(KeyId=alias_arn, Message=message, Signature=signature, SigningAlgorithm=ALGORITHM)['SignatureValid']
    public.verify(api.sign(KeyId=alias_arn, Message=message, SigningAlgorithm=ALGORITHM)['Signature'], message)


@pytest.mark.parametrize(('spec', 'public_type', 'signature_length'), PARAMETERS)
def test_mldsa_errors_states_scope_and_grants(emulator, spec, public_type, signature_length):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api = client(endpoint)
    key = api.create_key(KeySpec=spec, KeyUsage='SIGN_VERIFY')['KeyMetadata']
    other_key = api.create_key(KeySpec=spec, KeyUsage='SIGN_VERIFY')['KeyMetadata']['KeyId']
    message = b'original message'
    signature = api.sign(KeyId=key['KeyId'], Message=message, SigningAlgorithm=ALGORITHM)['Signature']
    for identifier, body, sig in [(other_key, message, signature), (key['KeyId'], b'changed', signature),
        (key['KeyId'], message, bytes([signature[0] ^ 1]) + signature[1:]),
        (key['KeyId'], message, signature[:-1]), (key['KeyId'], message, signature + b'\0')]:
        with pytest.raises(ClientError, match='KMSInvalidSignatureException'):
            api.verify(KeyId=identifier, Message=body, Signature=sig, SigningAlgorithm=ALGORITHM)
    for mode, body in [('RAW', b''), ('RAW', b'x' * 4097), ('DIGEST', b'x' * 64),
        ('EXTERNAL_MU', b'x' * 63), ('EXTERNAL_MU', b'x' * 65), ('unknown', message)]:
        for operation in [api.sign, api.verify]:
            args = dict(KeyId=key['KeyId'], Message=body, MessageType=mode, SigningAlgorithm=ALGORITHM)
            if operation == api.verify: args['Signature'] = signature
            with pytest.raises(ClientError, match='ValidationException'): operation(**args)
    for sig in [b'', b'x' * 6145]:
        with pytest.raises(ClientError, match='ValidationException'):
            api.verify(KeyId=key['KeyId'], Message=message, Signature=sig, SigningAlgorithm=ALGORITHM)
    for algorithm in ['ECDSA_SHA_256', 'ED25519_SHA_512', 'RSASSA_PSS_SHA_256']:
        with pytest.raises(ClientError, match='InvalidKeyUsageException'):
            api.sign(KeyId=key['KeyId'], Message=message, SigningAlgorithm=algorithm)
    for other in [client(endpoint, account='999999999999'), client(endpoint, region='eu-west-1')]:
        with pytest.raises(ClientError, match='NotFoundException'):
            other.sign(KeyId=key['Arn'], Message=message, SigningAlgorithm=ALGORITHM)
    grant = api.create_grant(KeyId=key['Arn'], GranteePrincipal='arn:aws:iam::000000000000:root', Operations=['Sign', 'Verify', 'GetPublicKey'])
    api.retire_grant(GrantToken=grant['GrantToken'])
    with pytest.raises(ClientError, match='ValidationException'):
        api.create_grant(KeyId=key['KeyId'], GranteePrincipal='arn:aws:iam::000000000000:root', Operations=['Encrypt'])
    wrapping = api.create_key()['KeyMetadata']['KeyId']
    with pytest.raises(ClientError, match='ValidationException'):
        api.generate_data_key_pair(KeyId=wrapping, KeyPairSpec=spec)
    for operation, error in [(api.disable_key, 'DisabledException'), (api.schedule_key_deletion, 'KMSInvalidStateException')]:
        operation(KeyId=key['KeyId'])
        for action in [api.sign, api.verify, api.get_public_key]:
            args = dict(KeyId=key['KeyId'])
            if action != api.get_public_key: args.update(Message=message, SigningAlgorithm=ALGORITHM)
            if action == api.verify: args['Signature'] = signature
            with pytest.raises(ClientError, match=error): action(**args)
    api.cancel_key_deletion(KeyId=key['KeyId']); api.enable_key(KeyId=key['KeyId'])
    assert api.verify(KeyId=key['KeyId'], Message=message, Signature=signature, SigningAlgorithm=ALGORITHM)['SignatureValid']


def test_known_key_specs_reject_incompatible_usages_atomically(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api = client(endpoint)
    before = api.list_keys()['Keys']
    allowed = {
        'SYMMETRIC_DEFAULT': ['ENCRYPT_DECRYPT'],
        **{spec: ['GENERATE_VERIFY_MAC'] for spec in ['HMAC_224', 'HMAC_256', 'HMAC_384', 'HMAC_512']},
        **{spec: ['ENCRYPT_DECRYPT', 'SIGN_VERIFY'] for spec in ['RSA_2048', 'RSA_3072', 'RSA_4096']},
        **{spec: ['KEY_AGREEMENT', 'SIGN_VERIFY'] for spec in ['ECC_NIST_P256', 'ECC_NIST_P384', 'ECC_NIST_P521']},
        **{spec: ['SIGN_VERIFY'] for spec in ['ML_DSA_44', 'ML_DSA_65', 'ML_DSA_87', 'ECC_SECG_P256K1', 'ECC_NIST_EDWARDS25519']},
    }
    for spec, supported in allowed.items():
        for usage in set(['ENCRYPT_DECRYPT', 'SIGN_VERIFY', 'KEY_AGREEMENT', 'GENERATE_VERIFY_MAC', 'invalid']) - set(supported):
            with pytest.raises(ClientError, match='ValidationException'):
                api.create_key(KeySpec=spec, KeyUsage=usage)
    assert api.list_keys()['Keys'] == before


@pytest.mark.parametrize(('spec', 'algorithm'), [('ECC_NIST_P256', 'ECDSA_SHA_256'), ('RSA_2048', 'RSASSA_PSS_SHA_256'), ('ECC_NIST_EDWARDS25519', 'ED25519_SHA_512')])
def test_verify_uses_current_aws_signature_size_limit_for_existing_key_types(emulator, spec, algorithm):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api = client(endpoint)
    key = api.create_key(KeySpec=spec, KeyUsage='SIGN_VERIFY')['KeyMetadata']['KeyId']
    for length in [4097, 6144]:
        with pytest.raises(ClientError, match='KMSInvalidSignatureException'):
            api.verify(KeyId=key, Message=b'message', Signature=b'x' * length, SigningAlgorithm=algorithm)
    with pytest.raises(ClientError, match='ValidationException'):
        api.verify(KeyId=key, Message=b'message', Signature=b'x' * 6145, SigningAlgorithm=algorithm)
