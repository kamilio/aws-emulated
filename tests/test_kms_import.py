import concurrent.futures
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from cryptography.hazmat.primitives import hashes, keywrap, serialization
from cryptography.hazmat.primitives.asymmetric import ec, padding, rsa
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from test_kms_mac import client


def parameters(api, key, algorithm='RSAES_OAEP_SHA_256', spec='RSA_2048'):
    return api.get_parameters_for_import(KeyId=key, WrappingAlgorithm=algorithm, WrappingKeySpec=spec)


def wrapped(parameters, material, algorithm='RSAES_OAEP_SHA_256'):
    public = serialization.load_der_public_key(parameters['PublicKey'])
    digest = hashes.SHA256() if algorithm.endswith('SHA_256') else hashes.SHA1()
    oaep = padding.OAEP(mgf=padding.MGF1(digest), algorithm=digest, label=None)
    if algorithm.startswith('RSA_AES_'):
        aes = os.urandom(32)
        return public.encrypt(aes, oaep) + keywrap.aes_key_wrap_with_padding(aes, material)
    return public.encrypt(material, oaep)


def import_material(api, key, material, params=None, algorithm='RSAES_OAEP_SHA_256', spec='RSA_2048', **options):
    params = params or parameters(api, key, algorithm, spec)
    return api.import_key_material(KeyId=key, ImportToken=params['ImportToken'],
        EncryptedKeyMaterial=wrapped(params, material, algorithm),
        **({'ExpirationModel': 'KEY_MATERIAL_DOES_NOT_EXPIRE'} | options))


def assert_error(code, function, **kwargs):
    with pytest.raises(ClientError, match=code) as error:
        function(**kwargs)
    assert error.value.response['ResponseMetadata']['HTTPStatusCode'] == 400


def test_symmetric_import_tokens_crypto_reimport_disabled_and_restart(emulator):
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint)
    key = api.create_key(Origin='EXTERNAL')['KeyMetadata']
    assert key['Origin'] == 'EXTERNAL' and key['KeyState'] == 'PendingImport' and not key['Enabled']
    assert 'ValidTo' not in key
    for operation in [api.enable_key, api.disable_key]:
        assert_error('KMSInvalidStateException', operation, KeyId=key['KeyId'])
    assert_error('KMSInvalidStateException', api.encrypt, KeyId=key['KeyId'], Plaintext=b'pending')
    api.create_alias(AliasName='alias/import', TargetKeyId=key['KeyId'])
    for alias in ['alias/import', api.list_aliases(KeyId=key['KeyId'])['Aliases'][0]['AliasArn']]:
        assert_error('InvalidArnException', api.get_parameters_for_import, KeyId=alias,
            WrappingAlgorithm='RSAES_OAEP_SHA_256', WrappingKeySpec='RSA_2048')
    first = parameters(api, key['Arn'])
    second = parameters(api, key['KeyId'], 'RSAES_OAEP_SHA_1', 'RSA_3072')
    third = parameters(api, key['KeyId'], spec='RSA_4096')
    for result, bits in [(first, 2048), (second, 3072), (third, 4096)]:
        assert result['KeyId'] == key['Arn'] and serialization.load_der_public_key(result['PublicKey']).key_size == bits
        assert 86380 < (result['ParametersValidTo'] - datetime.now(timezone.utc)).total_seconds() <= 86400
    process.kill(); process.wait(timeout=10); process, _, _ = emulator(executable=binary)
    material = os.urandom(32)
    result = import_material(api, key['KeyId'], material, first)
    fingerprint = hashlib.sha256(key['KeyId'].encode() + material).hexdigest()
    assert result['KeyMaterialId'] == fingerprint and result['KeyId'] == key['Arn']
    assert api.describe_key(KeyId=key['KeyId'])['KeyMetadata']['CurrentKeyMaterialId'] == fingerprint
    for params, algorithm in [(second, 'RSAES_OAEP_SHA_1'), (third, 'RSAES_OAEP_SHA_256')]:
        assert import_material(api, key['Arn'], material, params, algorithm)['KeyMaterialId'] == fingerprint
    context = {'tenant': 'local'}
    ciphertext = api.encrypt(KeyId='alias/import', Plaintext=b'external secret', EncryptionContext=context)['CiphertextBlob']
    assert AESGCM(material).decrypt(ciphertext[52:64], ciphertext[64:], ciphertext[:52] + b'{"tenant":"local"}') == b'external secret'
    api.disable_key(KeyId=key['KeyId'])
    import_material(api, key['KeyId'], material, first)
    assert api.describe_key(KeyId=key['KeyId'])['KeyMetadata']['KeyState'] == 'Disabled'
    assert_error('DisabledException', api.decrypt, CiphertextBlob=ciphertext, EncryptionContext=context)
    api.enable_key(KeyId=key['KeyId'])
    assert_error('UnsupportedOperationException', api.enable_key_rotation, KeyId=key['KeyId'])
    assert api.get_key_rotation_status(KeyId=key['KeyId'])['KeyRotationEnabled'] is False
    assert 'RotationPeriodInDays' not in api.get_key_rotation_status(KeyId=key['KeyId'])
    assert_error('IncorrectKeyMaterialException', import_material, api=api, key=key['KeyId'], material=os.urandom(32), params=first)
    assert_error('UnsupportedOperationException', import_material, api=api, key=key['KeyId'], material=material, params=first, ImportType='NEW_KEY_MATERIAL')
    deleted = api.delete_imported_key_material(KeyId=key['KeyId'], KeyMaterialId=fingerprint)
    assert deleted['KeyMaterialId'] == fingerprint
    assert_error('KMSInvalidStateException', api.decrypt, CiphertextBlob=ciphertext, EncryptionContext=context)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT length(material) FROM kms_keys WHERE id=?', (key['KeyId'],)).fetchone() == (0,)
    # AWS keeps unexpired wrapping-token pairs valid even after material deletion.
    import_material(api, key['KeyId'], material, first)
    api.delete_imported_key_material(KeyId=key['KeyId'])
    new = parameters(api, key['KeyId'])
    assert_error('IncorrectKeyMaterialException', import_material, api=api, key=key['KeyId'], material=os.urandom(32), params=new)
    import_material(api, key['KeyId'], material, new, ImportType='EXISTING_KEY_MATERIAL', KeyMaterialId=fingerprint)
    assert api.decrypt(CiphertextBlob=ciphertext, EncryptionContext=context)['Plaintext'] == b'external secret'
    process.kill(); process.wait(timeout=10); process, _, _ = emulator(executable=binary)
    assert api.decrypt(CiphertextBlob=ciphertext, EncryptionContext=context)['Plaintext'] == b'external secret'


@pytest.mark.parametrize('spec', ['SYMMETRIC_DEFAULT', 'HMAC_224', 'HMAC_256', 'HMAC_384', 'HMAC_512'])
def test_symmetric_and_hmac_exact_material_lengths_and_independent_output(emulator, spec):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api = client(endpoint)
    usage = 'ENCRYPT_DECRYPT' if spec == 'SYMMETRIC_DEFAULT' else 'GENERATE_VERIFY_MAC'
    key = api.create_key(Origin='EXTERNAL', KeySpec=spec, KeyUsage=usage)['KeyMetadata']['KeyId']
    params = parameters(api, key)
    size = 32 if spec == 'SYMMETRIC_DEFAULT' else int(spec[5:]) // 8
    for length in [size - 1, size + 1]:
        assert_error('IncorrectKeyMaterialException', import_material, api=api, key=key, material=b'a' * length, params=params)
        assert api.describe_key(KeyId=key)['KeyMetadata']['KeyState'] == 'PendingImport'
    material = os.urandom(size)
    import_material(api, key, material, params)
    if spec.startswith('HMAC_'):
        bits = spec[5:]
        result = api.generate_mac(KeyId=key, Message=b'imported MAC', MacAlgorithm='HMAC_SHA_' + bits)
        assert result['Mac'] == hmac.digest(material, b'imported MAC', 'sha' + bits)
    else:
        ciphertext = api.encrypt(KeyId=key, Plaintext=b'imported AES')['CiphertextBlob']
        assert AESGCM(material).decrypt(ciphertext[52:64], ciphertext[64:], ciphertext[:52] + b'{}') == b'imported AES'


@pytest.mark.parametrize('spec,curve,algorithm,wrap,spec_wrap', [
    ('ECC_NIST_P256', ec.SECP256R1, 'ECDSA_SHA_256', 'RSAES_OAEP_SHA_256', 'RSA_2048'),
    ('ECC_NIST_P384', ec.SECP384R1, 'ECDSA_SHA_384', 'RSAES_OAEP_SHA_1', 'RSA_2048'),
    ('ECC_NIST_P521', ec.SECP521R1, 'ECDSA_SHA_512', 'RSAES_OAEP_SHA_256', 'RSA_3072'),
    ('ECC_SECG_P256K1', ec.SECP256K1, 'ECDSA_SHA_256', 'RSA_AES_KEY_WRAP_SHA_1', 'RSA_2048'),
    ('ECC_NIST_P521', ec.SECP521R1, 'ECDSA_SHA_512', 'RSA_AES_KEY_WRAP_SHA_256', 'RSA_2048'),
])
def test_imported_ecc_signatures_and_agreement(emulator, spec, curve, algorithm, wrap, spec_wrap):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api = client(endpoint)
    private = ec.generate_private_key(curve())
    material = private.private_bytes(serialization.Encoding.DER, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    for usage in ['SIGN_VERIFY'] + (['KEY_AGREEMENT'] if spec != 'ECC_SECG_P256K1' else []):
        key = api.create_key(Origin='EXTERNAL', KeySpec=spec, KeyUsage=usage)['KeyMetadata']['KeyId']
        params = parameters(api, key, wrap, spec_wrap)
        wrong = ec.generate_private_key((ec.SECP384R1 if curve != ec.SECP384R1 else ec.SECP256R1)())
        wrong_material = wrong.private_bytes(serialization.Encoding.DER, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
        assert_error('IncorrectKeyMaterialException', import_material, api=api, key=key, material=wrong_material, params=params, algorithm=wrap)
        import_material(api, key, material, params, wrap)
        public = api.get_public_key(KeyId=key)['PublicKey']
        assert public == private.public_key().public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)
        if usage == 'SIGN_VERIFY':
            digest = getattr(hashes, 'SHA' + algorithm[-3:])()
            signature = api.sign(KeyId=key, Message=b'imported EC', SigningAlgorithm=algorithm)['Signature']
            private.public_key().verify(signature, b'imported EC', ec.ECDSA(digest))
            assert api.verify(KeyId=key, Message=b'imported EC', Signature=private.sign(b'imported EC', ec.ECDSA(digest)), SigningAlgorithm=algorithm)['SignatureValid']
        else:
            peer = ec.generate_private_key(curve())
            public_peer = peer.public_key().public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)
            result = api.derive_shared_secret(KeyId=key, PublicKey=public_peer, KeyAgreementAlgorithm='ECDH')
            assert result['KeyOrigin'] == 'EXTERNAL' and result['SharedSecret'] == private.exchange(ec.ECDH(), peer.public_key())


@pytest.mark.parametrize('bits,wrap', [(2048, 'RSA_AES_KEY_WRAP_SHA_1'), (3072, 'RSA_AES_KEY_WRAP_SHA_256'), (4096, 'RSA_AES_KEY_WRAP_SHA_256')])
def test_imported_rsa_signatures_and_decryption(emulator, bits, wrap):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api = client(endpoint)
    private = rsa.generate_private_key(public_exponent=65537, key_size=bits)
    material = private.private_bytes(serialization.Encoding.DER, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    for usage in ['SIGN_VERIFY', 'ENCRYPT_DECRYPT']:
        key = api.create_key(Origin='EXTERNAL', KeySpec='RSA_' + str(bits), KeyUsage=usage)['KeyMetadata']['KeyId']
        params = parameters(api, key, wrap)
        corrupted = wrapped(params, material, wrap)
        for bad in [corrupted[:250], corrupted[:-1], corrupted[:-1] + bytes([corrupted[-1] ^ 1])]:
            assert_error('InvalidCiphertextException', api.import_key_material, KeyId=key, ImportToken=params['ImportToken'], EncryptedKeyMaterial=bad, ExpirationModel='KEY_MATERIAL_DOES_NOT_EXPIRE')
        import_material(api, key, material, params, wrap)
        public = api.get_public_key(KeyId=key)['PublicKey']
        assert public == private.public_key().public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)
        if usage == 'SIGN_VERIFY':
            signature = api.sign(KeyId=key, Message=b'imported RSA', SigningAlgorithm='RSASSA_PKCS1_V1_5_SHA_256')['Signature']
            private.public_key().verify(signature, b'imported RSA', padding.PKCS1v15(), hashes.SHA256())
        else:
            oaep = padding.OAEP(mgf=padding.MGF1(hashes.SHA256()), algorithm=hashes.SHA256(), label=None)
            ciphertext = private.public_key().encrypt(b'imported RSA', oaep)
            assert api.decrypt(KeyId=key, CiphertextBlob=ciphertext, EncryptionAlgorithm='RSAES_OAEP_SHA_256')['Plaintext'] == b'imported RSA'


def test_expiry_deletion_cancellation_scope_and_token_validation(emulator):
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint)
    key = api.create_key(Origin='EXTERNAL')['KeyMetadata']['KeyId']
    params = parameters(api, key)
    material = os.urandom(32)
    bad_expiration = [dict(ExpirationModel='KEY_MATERIAL_EXPIRES'), dict(ValidTo=datetime.now(timezone.utc)),
        dict(ExpirationModel='KEY_MATERIAL_EXPIRES', ValidTo=datetime.now(timezone.utc) + timedelta(days=366))]
    for extra in bad_expiration:
        assert_error('ValidationException', import_material, api=api, key=key, material=material, params=params, **extra)
    other = api.create_key(Origin='EXTERNAL')['KeyMetadata']['KeyId']
    assert_error('InvalidImportTokenException', import_material, api=api, key=other, material=material, params=params)
    for other_api in [client(endpoint, account='111111111111'), client(endpoint, region='eu-west-1')]:
        assert_error('NotFoundException', import_material, api=other_api, key=key, material=material, params=params)
    with sqlite3.connect(database) as db:
        db.execute('UPDATE kms_import_tokens SET expires=0 WHERE key_id=?', (key,))
    assert_error('ExpiredImportTokenException', import_material, api=api, key=key, material=material, params=params)
    params = parameters(api, key)
    deadline = datetime.now(timezone.utc) + timedelta(seconds=2)
    import_material(api, key, material, params, ExpirationModel='KEY_MATERIAL_EXPIRES', ValidTo=deadline)
    ciphertext = api.encrypt(KeyId=key, Plaintext=b'expiration')['CiphertextBlob']
    process.kill(); process.wait(timeout=10)
    time.sleep(max(0, (deadline - datetime.now(timezone.utc)).total_seconds()) + 0.05)
    emulator(executable=binary)
    assert_error('KMSInvalidStateException', api.decrypt, CiphertextBlob=ciphertext)
    metadata = api.describe_key(KeyId=key)['KeyMetadata']
    assert metadata['KeyState'] == 'PendingImport' and not metadata['Enabled'] and 'ValidTo' not in metadata
    import_material(api, key, material)
    assert api.decrypt(CiphertextBlob=ciphertext)['Plaintext'] == b'expiration'
    api.schedule_key_deletion(KeyId=key)
    assert_error('KMSInvalidStateException', api.get_parameters_for_import, KeyId=key, WrappingAlgorithm='RSAES_OAEP_SHA_256', WrappingKeySpec='RSA_2048')
    api.delete_imported_key_material(KeyId=key)
    assert api.describe_key(KeyId=key)['KeyMetadata']['KeyState'] == 'PendingDeletion'
    api.cancel_key_deletion(KeyId=key)
    assert api.describe_key(KeyId=key)['KeyMetadata']['KeyState'] == 'PendingImport'
    import_material(api, key, material)
    api.schedule_key_deletion(KeyId=key)
    with sqlite3.connect(database) as db:
        db.execute("UPDATE kms_keys SET metadata=json_set(metadata,'$.DeletionDate',0) WHERE id=?", (key,))
    assert_error('NotFoundException', api.describe_key, KeyId=key)
    api.list_keys()
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM kms_import_tokens WHERE key_id=?', (key,)).fetchone() == (0,)
        assert db.execute('SELECT COUNT(*) FROM kms_imported_material WHERE key_id=?', (key,)).fetchone() == (0,)


def test_concurrent_import_retries_and_failed_persistence_are_atomic(emulator):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api = client(endpoint)
    key = api.create_key(Origin='EXTERNAL')['KeyMetadata']['KeyId']
    params = parameters(api, key)
    material = os.urandom(32)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_import BEFORE UPDATE OF material ON kms_keys BEGIN SELECT RAISE(ABORT,'injected'); END")
    with pytest.raises(ClientError): import_material(api, key, material, params)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM kms_imported_material').fetchone() == (0,)
        assert db.execute('SELECT length(material) FROM kms_keys WHERE id=?', (key,)).fetchone() == (0,)
        db.execute('DROP TRIGGER reject_import')
    candidates = [material, os.urandom(32)]
    def attempt(value):
        try: return (value, import_material(client(endpoint), key, value, params)['KeyMaterialId'])
        except ClientError as error: return (value, error.response['Error']['Code'])
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(attempt, candidates * 4))
    successful = {value for value, result in results if result != 'IncorrectKeyMaterialException'}
    assert len(successful) == 1
    winner = successful.pop()
    assert sum(result == 'IncorrectKeyMaterialException' for _, result in results) == 4
    assert all(result == hashlib.sha256(key.encode() + value).hexdigest() for value, result in results if value == winner)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT material FROM kms_keys WHERE id=?', (key,)).fetchone() == (winner,)


def test_invalid_import_origins_and_wrapping_combinations(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api = client(endpoint)
    for spec in ['ML_DSA_44', 'ECC_NIST_EDWARDS25519']:
        assert_error('UnsupportedOperationException', api.create_key, Origin='EXTERNAL', KeySpec=spec, KeyUsage='SIGN_VERIFY')
    native = api.create_key()['KeyMetadata']['KeyId']
    assert_error('UnsupportedOperationException', parameters, api=api, key=native)
    assert_error('UnsupportedOperationException', api.delete_imported_key_material, KeyId=native)
    for spec, usage, algorithm, wrapping in [
        ('SYMMETRIC_DEFAULT', 'ENCRYPT_DECRYPT', 'RSA_AES_KEY_WRAP_SHA_256', 'RSA_2048'),
        ('HMAC_256', 'GENERATE_VERIFY_MAC', 'RSA_AES_KEY_WRAP_SHA_1', 'RSA_2048'),
        ('RSA_2048', 'ENCRYPT_DECRYPT', 'RSAES_OAEP_SHA_256', 'RSA_2048'),
        ('ECC_NIST_P521', 'SIGN_VERIFY', 'RSAES_OAEP_SHA_1', 'RSA_2048'),
        ('ECC_NIST_P521', 'SIGN_VERIFY', 'RSAES_OAEP_SHA_256', 'RSA_2048'),
        ('SYMMETRIC_DEFAULT', 'ENCRYPT_DECRYPT', 'RSAES_PKCS1_V1_5', 'RSA_2048'),
        ('SYMMETRIC_DEFAULT', 'ENCRYPT_DECRYPT', 'SM2PKE', 'SM2'),
    ]:
        key = api.create_key(Origin='EXTERNAL', KeySpec=spec, KeyUsage=usage)['KeyMetadata']['KeyId']
        assert_error('UnsupportedOperationException', parameters, api=api, key=key, algorithm=algorithm, spec=wrapping)


@pytest.mark.parametrize('state', ['Disabled', 'PendingDeletion'])
def test_expiry_clears_material_even_while_disabled_or_pending_deletion(emulator, state):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api = client(endpoint)
    key = api.create_key(Origin='EXTERNAL')['KeyMetadata']['KeyId']
    material = os.urandom(32)
    import_material(api, key, material)
    if state == 'Disabled': api.disable_key(KeyId=key)
    else: api.schedule_key_deletion(KeyId=key)
    with sqlite3.connect(database) as db:
        db.execute("UPDATE kms_keys SET metadata=json_set(metadata,'$.ExpirationModel','KEY_MATERIAL_EXPIRES','$.ValidTo',0) WHERE id=?", (key,))
    metadata = api.describe_key(KeyId=key)['KeyMetadata']
    assert metadata['KeyState'] == ('PendingDeletion' if state == 'PendingDeletion' else 'PendingImport')
    assert 'CurrentKeyMaterialId' not in metadata and 'ExpirationModel' not in metadata and 'ValidTo' not in metadata
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT length(material) FROM kms_keys WHERE id=?', (key,)).fetchone() == (0,)
    if state == 'PendingDeletion': api.cancel_key_deletion(KeyId=key)
    assert api.describe_key(KeyId=key)['KeyMetadata']['KeyState'] == 'PendingImport'
    import_material(api, key, material)
    assert api.describe_key(KeyId=key)['KeyMetadata']['Enabled']


def test_imported_keys_and_pending_tokens_survive_removing_kms_module(emulator):
    reduced = os.environ.get('AWS_MOCK_NO_KMS_BINARY')
    if not reduced: pytest.skip('set AWS_MOCK_NO_KMS_BINARY to an S3-only executable')
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    key = api.create_key(Origin='EXTERNAL')['KeyMetadata']['KeyId']
    pending = api.create_key(Origin='EXTERNAL')['KeyMetadata']['KeyId']
    params = parameters(api, pending)
    material = os.urandom(32)
    import_material(api, key, material)
    ciphertext = api.encrypt(KeyId=key, Plaintext=b'module preservation')['CiphertextBlob']
    process.kill(); process.wait(timeout=10); process, _, _ = emulator(executable=reduced)
    import boto3
    s3 = boto3.client('s3', endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='test', aws_secret_access_key='test')
    s3.create_bucket(Bucket='kms-module-preservation')
    s3.put_object(Bucket='kms-module-preservation', Key='plain', Body=b'S3 alone')
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert api.decrypt(CiphertextBlob=ciphertext)['Plaintext'] == b'module preservation'
    import_material(api, pending, material, params)
    assert api.describe_key(KeyId=pending)['KeyMetadata']['KeyState'] == 'Enabled'
    assert s3.get_object(Bucket='kms-module-preservation', Key='plain')['Body'].read() == b'S3 alone'
