from concurrent.futures import ThreadPoolExecutor
import os
import json
import time

import pytest
import requests
from botocore.exceptions import ClientError
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, ed25519, padding, rsa
from test_kms_mac import client


SPECS = ['RSA_2048', 'RSA_3072', 'RSA_4096', 'ECC_NIST_P256', 'ECC_NIST_P384', 'ECC_NIST_P521', 'ECC_SECG_P256K1', 'ECC_NIST_EDWARDS25519']


@pytest.mark.parametrize('spec', SPECS)
def test_data_key_pairs_independent_crypto_context_no_storage_and_restart(emulator, spec):
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint)
    metadata = api.create_key()['KeyMetadata']
    api.create_alias(AliasName='alias/wrapping', TargetKeyId=metadata['KeyId'])
    alias_arn = api.list_aliases(KeyId=metadata['KeyId'])['Aliases'][0]['AliasArn']
    before = api.list_keys()['Keys']
    context = {'purpose': 'data key pair', 'tenant': 'local'}
    private_keys = []
    wire_responses = []
    api.meta.events.register('after-call.kms.GenerateDataKeyPairWithoutPlaintext',
        lambda http_response, **kwargs: wire_responses.append(json.loads(http_response.content)))
    for method in [api.generate_data_key_pair, api.generate_data_key_pair_without_plaintext]:
        response = method(KeyId=alias_arn, KeyPairSpec=spec, EncryptionContext=context)
        assert response['KeyId'] == metadata['Arn'] and response['KeyPairSpec'] == spec
        blob = response['PrivateKeyCiphertextBlob']
        private_bytes = api.decrypt(CiphertextBlob=blob, EncryptionContext=context)['Plaintext']
        if method == api.generate_data_key_pair:
            assert response['PrivateKeyPlaintext'] == private_bytes
        else:
            assert 'PrivateKeyPlaintext' not in response
            assert 'PrivateKeyPlaintext' not in wire_responses[-1]
        private = serialization.load_der_private_key(private_bytes, password=None)
        public = serialization.load_der_public_key(response['PublicKey'])
        assert private.public_key().public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo) == response['PublicKey']
        message = b'Independent data-key-pair signing\x00'
        if isinstance(private, rsa.RSAPrivateKey):
            assert private.key_size == int(spec[4:])
            signature = private.sign(message, padding.PKCS1v15(), hashes.SHA256())
            public.verify(signature, message, padding.PKCS1v15(), hashes.SHA256())
        elif isinstance(private, ed25519.Ed25519PrivateKey):
            public.verify(private.sign(message), message)
        else:
            public.verify(private.sign(message, ec.ECDSA(hashes.SHA256())), message, ec.ECDSA(hashes.SHA256()))
        private_keys.append(private_bytes)
        for wrong in [{}, {**context, 'tenant': 'other'}]:
            with pytest.raises(ClientError, match='InvalidCiphertextException'):
                api.decrypt(CiphertextBlob=blob, EncryptionContext=wrong)
        with pytest.raises(ClientError, match='InvalidCiphertextException'):
            api.decrypt(CiphertextBlob=blob[:-1] + bytes([blob[-1] ^ 1]), EncryptionContext=context)
        assert api.list_keys()['Keys'] == before
        for path in [database, database.with_name(database.name + '-wal')]:
            if path.exists(): assert private_bytes not in path.read_bytes()
    assert private_keys[0] != private_keys[1]
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert api.decrypt(CiphertextBlob=blob, EncryptionContext=context)['Plaintext'] == private_bytes
    for other in [client(endpoint, account='999999999999'), client(endpoint, region='eu-west-1')]:
        with pytest.raises(ClientError, match='AccessDeniedException' if other.meta.region_name=='us-east-1' else 'NotFoundException'):
            other.generate_data_key_pair(KeyId=metadata['Arn'], KeyPairSpec=spec)
    api.disable_key(KeyId=metadata['KeyId'])
    for method in [api.generate_data_key_pair, api.generate_data_key_pair_without_plaintext]:
        with pytest.raises(ClientError, match='DisabledException'):
            method(KeyId=metadata['KeyId'], KeyPairSpec=spec)
    api.enable_key(KeyId=metadata['KeyId']); api.schedule_key_deletion(KeyId=metadata['KeyId'], PendingWindowInDays=7)
    with pytest.raises(ClientError, match='KMSInvalidStateException'):
        api.generate_data_key_pair(KeyId=metadata['KeyId'], KeyPairSpec=spec)


def test_data_key_pair_validation_and_incompatible_wrapping_keys(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api = client(endpoint)
    key = api.create_key()['KeyMetadata']['KeyId']
    incompatible = [api.create_key(KeySpec=spec, KeyUsage=usage)['KeyMetadata']['KeyId'] for spec, usage in [('HMAC_256', 'GENERATE_VERIFY_MAC'), ('ECC_NIST_P256', 'SIGN_VERIFY'), ('RSA_2048', 'ENCRYPT_DECRYPT')]]
    before = api.list_keys()['Keys']
    for method in [api.generate_data_key_pair, api.generate_data_key_pair_without_plaintext]:
        for spec in ['', 'AES_256', 'HMAC_256', 'unknown']:
            with pytest.raises(ClientError, match='ValidationException'):
                method(KeyId='alias/missing', KeyPairSpec=spec)
        with pytest.raises(ClientError, match='ValidationException'): method(KeyId=key)
        with pytest.raises(ClientError, match='ValidationException'): method(KeyPairSpec='ECC_NIST_P256')
        for context in ['not-a-map', ['map'], {'number': 1}, {'nested': {}}]:
            action = 'GenerateDataKeyPair' if method == api.generate_data_key_pair else 'GenerateDataKeyPairWithoutPlaintext'
            response = requests.post(endpoint, headers={'X-Amz-Target': 'TrentService.' + action},
                json={'KeyId': key, 'KeyPairSpec': 'ECC_NIST_P256', 'EncryptionContext': context}, timeout=10)
            assert response.status_code == 400 and response.json()['__type'] == 'ValidationException'
        for identifier in incompatible:
            with pytest.raises(ClientError, match='InvalidKeyUsageException'):
                method(KeyId=identifier, KeyPairSpec='ECC_NIST_P256')
    assert api.list_keys()['Keys'] == before


def test_data_key_pair_generation_keeps_alias_target_and_rechecks_disabled_key(emulator, monkeypatch):
    monkeypatch.setenv('TOKIO_WORKER_THREADS', '1')
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api = client(endpoint)
    first, second = [api.create_key()['KeyMetadata'] for _ in range(2)]
    before = api.list_keys()['Keys']
    api.create_alias(AliasName='alias/moving', TargetKeyId=first['KeyId'])
    with ThreadPoolExecutor(max_workers=1) as pool:
        generating = pool.submit(client(endpoint).generate_data_key_pair_without_plaintext, KeyId='alias/moving', KeyPairSpec='RSA_4096')
        time.sleep(.1)
        start = time.perf_counter()
        api.update_alias(AliasName='alias/moving', TargetKeyId=second['KeyId'])
        latency = time.perf_counter() - start
        response = generating.result(timeout=120)
        assert latency < 2, f'Alias update blocked for {latency:.3f}s'
        assert response['KeyId'] == first['Arn']
        assert api.decrypt(KeyId=first['KeyId'], CiphertextBlob=response['PrivateKeyCiphertextBlob'])['Plaintext']
        generating = pool.submit(client(endpoint).generate_data_key_pair, KeyId=second['KeyId'], KeyPairSpec='RSA_4096')
        time.sleep(.1)
        start = time.perf_counter()
        api.disable_key(KeyId=second['KeyId'])
        latency = time.perf_counter() - start
        with pytest.raises(ClientError, match='DisabledException'): generating.result(timeout=120)
        assert latency < 2, f'Key disable blocked for {latency:.3f}s'
    assert api.list_keys()['Keys'] == before
