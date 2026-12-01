import hashlib
import os
from pathlib import Path
import sqlite3
import subprocess

import pytest
from botocore.exceptions import ClientError
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec
from test_kms_mac import client


P = int('FFFFFFFEFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF00000000FFFFFFFFFFFFFFFF', 16)
A = P - 3
B = int('28E9FA9E9D9F5E344D5A9E4BCF6509A7F39789F515AB8F92DDBCBD414D940E93', 16)
G = (int('32C4AE2C1F1981195F9904466A39C9948FE30BBFF2660BE1715A4589334C74C7', 16), int('BC3736A2F4F6779C59BDCEE36B692153D0A9877CC62A474002DF32E52139F0A0', 16))
IDENTITY = b'1234567812345678'


def openssl(*args, data=b''):
    result = subprocess.run(['openssl', *map(str, args)], input=data, capture_output=True, timeout=20)
    assert result.returncode == 0, result.stderr.decode(errors='replace')
    return result.stdout


def pem_keys(directory, public, private):
    public_path, private_path = directory / 'public.pem', directory / 'private.pem'
    public_path.write_bytes(openssl('pkey', '-pubin', '-inform', 'DER', data=public))
    private_path.write_bytes(openssl('pkey', '-inform', 'DER', data=private))
    return public_path, private_path


def material(database, key):
    with sqlite3.connect(database) as db:
        return db.execute('SELECT material FROM kms_keys WHERE id=?', (key,)).fetchone()[0]


def digest(public, message, identity=IDENTITY):
    assert public[-65] == 4
    za = hashlib.new('sm3', (len(identity) * 8).to_bytes(2, 'big') + identity
        + b''.join(n.to_bytes(32, 'big') for n in [A, B, *G]) + public[-64:]).digest()
    return hashlib.new('sm3', za + message).digest()


@pytest.mark.parametrize('region', ['cn-north-1', 'cn-northwest-1'])
def test_sm2_raw_digest_openssl_signatures_aliases_restart_and_states(emulator, tmp_path, region):
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint, region=region)
    key = api.create_key(KeySpec='SM2', KeyUsage='SIGN_VERIFY')['KeyMetadata']
    assert key['Arn'].startswith('arn:aws-cn:kms:' + region + ':')
    assert key['SigningAlgorithms'] == ['SM2DSA'] and 'EncryptionAlgorithms' not in key
    api.create_alias(AliasName='alias/sm2', TargetKeyId=key['KeyId'])
    alias = api.list_aliases(KeyId=key['KeyId'])['Aliases'][0]['AliasArn']
    exported = api.get_public_key(KeyId=alias)
    assert exported['SigningAlgorithms'] == ['SM2DSA'] and exported['KeyUsage'] == 'SIGN_VERIFY'
    public, private = pem_keys(tmp_path, exported['PublicKey'], material(database, key['KeyId']))
    for message in [b'\0', b'local SM2 signature', bytes(range(256)) * 16]:
        hashed = digest(exported['PublicKey'], message)
        for kind, body in [('RAW', message), ('DIGEST', hashed)]:
            response = api.sign(KeyId=alias, Message=body, MessageType=kind, SigningAlgorithm='SM2DSA')
            assert response['KeyId'] == key['Arn'] and response['SigningAlgorithm'] == 'SM2DSA'
            signature = response['Signature']; path = tmp_path / 'signature.der'; path.write_bytes(signature)
            assert b'Verified OK' in openssl('dgst', '-sm3', '-verify', public, '-signature', path, '-sigopt', 'distid:' + IDENTITY.decode(), data=message)
            assert api.verify(KeyId=key['KeyId'], Message=body, MessageType=kind, Signature=signature, SigningAlgorithm='SM2DSA')['SignatureValid']
            independent = openssl('dgst', '-sm3', '-sign', private, '-sigopt', 'distid:' + IDENTITY.decode(), data=message)
            assert api.verify(KeyId=key['Arn'], Message=body, MessageType=kind, Signature=independent, SigningAlgorithm='SM2DSA')['SignatureValid']
        assert api.sign(KeyId=key['KeyId'], Message=message, SigningAlgorithm='SM2DSA')['Signature'] != signature
    custom_identity = b'local-custom-identity'
    custom_digest = digest(exported['PublicKey'], message, custom_identity)
    custom_signature = api.sign(KeyId=alias, Message=custom_digest, MessageType='DIGEST', SigningAlgorithm='SM2DSA')['Signature']
    path.write_bytes(custom_signature)
    assert b'Verified OK' in openssl('dgst', '-sm3', '-verify', public, '-signature', path, '-sigopt', 'distid:' + custom_identity.decode(), data=message)
    assert api.verify(KeyId=alias, Message=custom_digest, MessageType='DIGEST', Signature=custom_signature, SigningAlgorithm='SM2DSA')['SignatureValid']
    with pytest.raises(ClientError, match='KMSInvalidSignatureException'):
        api.verify(KeyId=alias, Message=message, Signature=custom_signature, SigningAlgorithm='SM2DSA')
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert api.get_public_key(KeyId=alias)['PublicKey'] == exported['PublicKey']
    assert api.verify(KeyId=alias, Message=hashed, MessageType='DIGEST', Signature=signature, SigningAlgorithm='SM2DSA')['SignatureValid']
    for body, sig in [(b'wrong', signature), (message, signature[:-1]), (message, b'\0' + signature[1:])]:
        with pytest.raises(ClientError, match='KMSInvalidSignatureException'):
            api.verify(KeyId=alias, Message=body, Signature=sig, SigningAlgorithm='SM2DSA')
    for kind, body in [('RAW', b''), ('RAW', b'x' * 4097), ('DIGEST', b'x' * 31), ('DIGEST', b'x' * 33), ('EXTERNAL_MU', b'x' * 64)]:
        with pytest.raises(ClientError, match='ValidationException'):
            api.sign(KeyId=alias, Message=body, MessageType=kind, SigningAlgorithm='SM2DSA')
    with pytest.raises(ClientError, match='InvalidKeyUsageException'):
        api.sign(KeyId=alias, Message=message, SigningAlgorithm='ECDSA_SHA_256')
    with pytest.raises(ClientError, match='NotFoundException'):
        client(endpoint).get_public_key(KeyId=key['Arn'])
    api.disable_key(KeyId=key['KeyId'])
    with pytest.raises(ClientError, match='DisabledException'):
        api.sign(KeyId=alias, Message=message, SigningAlgorithm='SM2DSA')
    api.schedule_key_deletion(KeyId=key['KeyId'])
    with pytest.raises(ClientError, match='KMSInvalidStateException'): api.get_public_key(KeyId=alias)


@pytest.mark.parametrize('region', ['cn-north-1', 'cn-northwest-1'])
def test_sm2_encryption_openssl_reencrypt_context_limits_and_restart(emulator, tmp_path, region):
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint, region=region)
    key = api.create_key(KeySpec='SM2')['KeyMetadata']
    assert key['KeyUsage'] == 'ENCRYPT_DECRYPT' and key['EncryptionAlgorithms'] == ['SM2PKE']
    assert 'SigningAlgorithms' not in key
    api.create_alias(AliasName='alias/encryption', TargetKeyId=key['KeyId'])
    exported = api.get_public_key(KeyId=key['KeyId'])
    assert exported['EncryptionAlgorithms'] == ['SM2PKE'] and 'SigningAlgorithms' not in exported
    public, private = pem_keys(tmp_path, exported['PublicKey'], material(database, key['KeyId']))
    for message in [b'\0', b'local encryption', bytes(range(256)) * 4]:
        encrypted = api.encrypt(KeyId='alias/encryption', Plaintext=message, EncryptionAlgorithm='SM2PKE')
        assert encrypted['KeyId'] == key['Arn'] and encrypted['EncryptionAlgorithm'] == 'SM2PKE'
        blob = encrypted['CiphertextBlob']
        assert openssl('pkeyutl', '-decrypt', '-inkey', private, data=blob) == message
        independent = openssl('pkeyutl', '-encrypt', '-pubin', '-inkey', public, data=message)
        assert api.decrypt(KeyId=key['Arn'], CiphertextBlob=independent, EncryptionAlgorithm='SM2PKE')['Plaintext'] == message
        assert api.decrypt(KeyId=key['KeyId'], CiphertextBlob=blob, EncryptionAlgorithm='SM2PKE', EncryptionContext={})['Plaintext'] == message
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert api.decrypt(KeyId='alias/encryption', CiphertextBlob=blob, EncryptionAlgorithm='SM2PKE')['Plaintext'] == message
    symmetric = api.create_key()['KeyMetadata']['KeyId']
    destination = api.create_key(KeySpec='SM2')['KeyMetadata']['KeyId']
    encrypted = api.encrypt(KeyId=symmetric, Plaintext=b'reencrypted', EncryptionContext={'tenant': 'local'})['CiphertextBlob']
    moved = api.re_encrypt(CiphertextBlob=encrypted, SourceEncryptionContext={'tenant': 'local'}, DestinationKeyId=key['Arn'], DestinationEncryptionAlgorithm='SM2PKE')
    assert api.decrypt(KeyId=key['Arn'], CiphertextBlob=moved['CiphertextBlob'], EncryptionAlgorithm='SM2PKE')['Plaintext'] == b'reencrypted'
    rsa_key = api.create_key(KeySpec='RSA_2048')['KeyMetadata']['KeyId']
    rsa_blob = api.re_encrypt(CiphertextBlob=moved['CiphertextBlob'], SourceKeyId=key['KeyId'], SourceEncryptionAlgorithm='SM2PKE', DestinationKeyId=rsa_key, DestinationEncryptionAlgorithm='RSAES_OAEP_SHA_256')['CiphertextBlob']
    sm2_blob = api.re_encrypt(CiphertextBlob=rsa_blob, SourceKeyId=rsa_key, SourceEncryptionAlgorithm='RSAES_OAEP_SHA_256', DestinationKeyId=key['KeyId'], DestinationEncryptionAlgorithm='SM2PKE')['CiphertextBlob']
    assert api.decrypt(KeyId=key['KeyId'], CiphertextBlob=sm2_blob, EncryptionAlgorithm='SM2PKE')['Plaintext'] == b'reencrypted'
    again = api.re_encrypt(CiphertextBlob=moved['CiphertextBlob'], SourceKeyId=key['KeyId'], SourceEncryptionAlgorithm='SM2PKE', DestinationKeyId=destination, DestinationEncryptionAlgorithm='SM2PKE')
    back = api.re_encrypt(CiphertextBlob=again['CiphertextBlob'], SourceKeyId=destination, SourceEncryptionAlgorithm='SM2PKE', DestinationKeyId=symmetric, DestinationEncryptionContext={'tenant': 'new'})
    assert api.decrypt(CiphertextBlob=back['CiphertextBlob'], EncryptionContext={'tenant': 'new'})['Plaintext'] == b'reencrypted'
    for malformed in [blob[:-1], blob[:-1] + bytes([blob[-1] ^ 1]), b'not DER']:
        with pytest.raises(ClientError, match='InvalidCiphertextException'):
            api.decrypt(KeyId=key['KeyId'], CiphertextBlob=malformed, EncryptionAlgorithm='SM2PKE')
    with pytest.raises(ClientError, match='InvalidCiphertextException'):
        api.decrypt(KeyId=destination, CiphertextBlob=blob, EncryptionAlgorithm='SM2PKE')
    with pytest.raises(ClientError, match='ValidationException'):
        api.decrypt(CiphertextBlob=blob, EncryptionAlgorithm='SM2PKE')
    with pytest.raises(ClientError, match='ValidationException'):
        api.encrypt(KeyId=key['KeyId'], Plaintext=b'x' * 1025, EncryptionAlgorithm='SM2PKE')
    with pytest.raises(ClientError, match='ValidationException'):
        api.encrypt(KeyId=key['KeyId'], Plaintext=b'x', EncryptionAlgorithm='SM2PKE', EncryptionContext={'a': 'b'})
    for algorithm in ['RSAES_OAEP_SHA_256', 'SYMMETRIC_DEFAULT']:
        with pytest.raises(ClientError, match='InvalidKeyUsageException'):
            api.encrypt(KeyId=key['KeyId'], Plaintext=b'x', EncryptionAlgorithm=algorithm)
    api.disable_key(KeyId=key['KeyId'])
    with pytest.raises(ClientError, match='DisabledException'):
        api.decrypt(KeyId=key['KeyId'], CiphertextBlob=blob, EncryptionAlgorithm='SM2PKE')


def double(point):
    x, y = point
    slope = (3 * x * x + A) * pow(2 * y, -1, P) % P
    x2 = (slope * slope - 2 * x) % P
    return x2, (slope * (x - x2) - y) % P


def test_sm2_ecdh_matches_independent_curve_arithmetic_and_persists(emulator):
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint, region='cn-north-1')
    first, second = [api.create_key(KeySpec='SM2', KeyUsage='KEY_AGREEMENT')['KeyMetadata'] for _ in range(2)]
    public = api.get_public_key(KeyId=first['KeyId'])
    assert public['KeyAgreementAlgorithms'] == first['KeyAgreementAlgorithms'] == ['ECDH']
    assert 'SigningAlgorithms' not in public and 'EncryptionAlgorithms' not in public
    encoded = public['PublicKey']; assert encoded[-65] == 4
    point = (int.from_bytes(encoded[-64:-32], 'big'), int.from_bytes(encoded[-32:], 'big'))
    for peer_point, expected in [(G, point[0]), (double(G), double(point)[0])]:
        peer = encoded[:-64] + b''.join(n.to_bytes(32, 'big') for n in peer_point)
        secret = api.derive_shared_secret(KeyId=first['Arn'], PublicKey=peer, KeyAgreementAlgorithm='ECDH')['SharedSecret']
        assert secret == expected.to_bytes(32, 'big')
    peer = api.get_public_key(KeyId=second['KeyId'])['PublicKey']
    shared = api.derive_shared_secret(KeyId=first['KeyId'], PublicKey=peer, KeyAgreementAlgorithm='ECDH')['SharedSecret']
    assert shared == api.derive_shared_secret(KeyId=second['KeyId'], PublicKey=encoded, KeyAgreementAlgorithm='ECDH')['SharedSecret']
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert api.derive_shared_secret(KeyId=first['KeyId'], PublicKey=peer, KeyAgreementAlgorithm='ECDH')['SharedSecret'] == shared
    wrong_curve = ec.generate_private_key(ec.SECP256R1()).public_key().public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)
    for invalid in [b'invalid', encoded[:-64] + b'\0' * 64, wrong_curve]:
        with pytest.raises(ClientError, match='ValidationException'):
            api.derive_shared_secret(KeyId=first['KeyId'], PublicKey=invalid, KeyAgreementAlgorithm='ECDH')


def test_sm2_wrapped_pairs_and_region_restrictions(emulator, tmp_path):
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint, region='cn-northwest-1')
    wrapper = api.create_key()['KeyMetadata']['KeyId']
    before = api.list_keys()['Keys']
    context = {'application': 'local'}
    for operation in [api.generate_data_key_pair, api.generate_data_key_pair_without_plaintext]:
        pair = operation(KeyId=wrapper, KeyPairSpec='SM2', EncryptionContext=context)
        private = api.decrypt(CiphertextBlob=pair['PrivateKeyCiphertextBlob'], EncryptionContext=context)['Plaintext']
        if operation == api.generate_data_key_pair: assert pair['PrivateKeyPlaintext'] == private
        else: assert 'PrivateKeyPlaintext' not in pair
        public_path, private_path = pem_keys(tmp_path, pair['PublicKey'], private)
        assert openssl('pkey', '-in', private_path, '-pubout', '-outform', 'DER') == pair['PublicKey']
        encrypted = openssl('pkeyutl', '-encrypt', '-pubin', '-inkey', public_path, data=b'wrapped pair')
        assert openssl('pkeyutl', '-decrypt', '-inkey', private_path, data=encrypted) == b'wrapped pair'
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert api.decrypt(CiphertextBlob=pair['PrivateKeyCiphertextBlob'], EncryptionContext=context)['Plaintext'] == private
    assert api.list_keys()['Keys'] == before
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM kms_keys').fetchone()[0] == len(before)
        assert all(private not in row[0] for row in db.execute('SELECT material FROM kms_keys'))
    for region in ['us-east-1', 'eu-west-1', 'us-gov-west-1']:
        other = client(endpoint, region=region)
        other_before = other.list_keys()['Keys']
        for usage in ['SIGN_VERIFY', 'ENCRYPT_DECRYPT', 'KEY_AGREEMENT']:
            with pytest.raises(ClientError, match='UnsupportedOperationException'):
                other.create_key(KeySpec='SM2', KeyUsage=usage)
        with pytest.raises(ClientError, match='UnsupportedOperationException'):
            other.generate_data_key_pair(KeyId=wrapper, KeyPairSpec='SM2')
        assert other.list_keys()['Keys'] == other_before
