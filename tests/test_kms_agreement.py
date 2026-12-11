import os
import sqlite3

import pytest
from botocore.exceptions import ClientError
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from test_kms_mac import client


CURVES = [('ECC_NIST_P256', ec.SECP256R1, 32), ('ECC_NIST_P384', ec.SECP384R1, 48), ('ECC_NIST_P521', ec.SECP521R1, 66)]


def der(public):
    return public.public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)


@pytest.mark.parametrize(('spec', 'curve', 'length'), CURVES)
def test_ecdh_independent_exchange_aliases_grants_states_and_restart(emulator, spec, curve, length):
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint)
    key = api.create_key(CustomerMasterKeySpec=spec, KeyUsage='KEY_AGREEMENT')['KeyMetadata']
    assert key['KeyAgreementAlgorithms'] == ['ECDH'] and key['KeyUsage'] == 'KEY_AGREEMENT'
    assert key['KeySpec'] == key['CustomerMasterKeySpec'] == spec
    assert 'SigningAlgorithms' not in key and 'EncryptionAlgorithms' not in key
    api.create_alias(AliasName='alias/agreement', TargetKeyId=key['KeyId'])
    alias_arn = api.list_aliases(KeyId=key['KeyId'])['Aliases'][0]['AliasArn']
    exported = api.get_public_key(KeyId=alias_arn)
    assert exported['KeyAgreementAlgorithms'] == ['ECDH'] and exported['KeyUsage'] == 'KEY_AGREEMENT'
    assert 'SigningAlgorithms' not in exported and 'EncryptionAlgorithms' not in exported
    public = serialization.load_der_public_key(exported['PublicKey'])
    peer = ec.generate_private_key(curve())
    expected = peer.exchange(ec.ECDH(), public)
    assert len(expected) == length
    request = dict(KeyAgreementAlgorithm='ECDH', PublicKey=der(peer.public_key()))
    for identifier in [key['KeyId'], key['Arn'], 'alias/agreement', alias_arn]:
        result = api.derive_shared_secret(KeyId=identifier, **request)
        assert result['SharedSecret'] == expected
        assert result['KeyId'] == key['Arn'] and result['KeyOrigin'] == 'AWS_KMS'
        assert result['KeyAgreementAlgorithm'] == 'ECDH' and 'CiphertextForRecipient' not in result
    second = api.create_key(KeySpec=spec, KeyUsage='KEY_AGREEMENT')['KeyMetadata']
    second_public = api.get_public_key(KeyId=second['KeyId'])['PublicKey']
    a = api.derive_shared_secret(KeyId=key['KeyId'], KeyAgreementAlgorithm='ECDH', PublicKey=second_public)['SharedSecret']
    b = api.derive_shared_secret(KeyId=second['KeyId'], KeyAgreementAlgorithm='ECDH', PublicKey=exported['PublicKey'])['SharedSecret']
    assert a == b and a != expected
    grant = api.create_grant(KeyId=key['KeyId'], GranteePrincipal='arn:aws:iam::000000000000:root', Operations=['DeriveSharedSecret', 'GetPublicKey'])
    assert api.list_grants(KeyId=key['KeyId'])['Grants'][0]['GrantId'] == grant['GrantId']
    api.revoke_grant(KeyId=key['KeyId'], GrantId=grant['GrantId'])
    for other in [client(endpoint, account='999999999999'), client(endpoint, region='eu-west-1')]:
        for identifier in [key['KeyId'], key['Arn'], alias_arn]:
            with pytest.raises(ClientError, match='AccessDeniedException' if other.meta.region_name=='us-east-1' and identifier.startswith('arn:') else 'NotFoundException'):
                other.derive_shared_secret(KeyId=identifier, **request)
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert api.get_public_key(KeyId=alias_arn)['PublicKey'] == exported['PublicKey']
    assert api.derive_shared_secret(KeyId=alias_arn, **request)['SharedSecret'] == expected
    api.disable_key(KeyId=key['KeyId'])
    with pytest.raises(ClientError, match='DisabledException'):
        api.derive_shared_secret(KeyId=alias_arn, **request)
    api.schedule_key_deletion(KeyId=key['KeyId'], PendingWindowInDays=7)
    with pytest.raises(ClientError, match='KMSInvalidStateException'):
        api.derive_shared_secret(KeyId=alias_arn, **request)
    api.cancel_key_deletion(KeyId=key['KeyId']); api.enable_key(KeyId=key['KeyId'])
    assert api.derive_shared_secret(KeyId=alias_arn, **request)['SharedSecret'] == expected
    api.update_alias(AliasName='alias/agreement', TargetKeyId=second['Arn'])
    assert api.derive_shared_secret(KeyId=alias_arn, **request)['SharedSecret'] == peer.exchange(ec.ECDH(), serialization.load_der_public_key(second_public))
    # Derivation stores no peer keys or shared secrets.
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM kms_keys').fetchone()[0] == 2
        assert db.execute('SELECT COUNT(*) FROM kms_grants').fetchone()[0] == 0
        assert all(expected not in row[0] for row in db.execute('SELECT material FROM kms_keys'))


@pytest.mark.parametrize(('spec', 'curve', 'length'), CURVES)
def test_ecdh_rejects_invalid_peers_algorithms_and_wrong_key_usage(emulator, spec, curve, length):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api = client(endpoint)
    key = api.create_key(KeySpec=spec, KeyUsage='KEY_AGREEMENT')['KeyMetadata']['KeyId']
    peer = ec.generate_private_key(curve()).public_key()
    args = dict(KeyId=key, KeyAgreementAlgorithm='ECDH')
    invalid = [b'', b'x' * 8193, b'invalid DER', der(peer)[:-1],
        peer.public_bytes(serialization.Encoding.X962, serialization.PublicFormat.UncompressedPoint),
        der(rsa.generate_private_key(public_exponent=65537, key_size=2048).public_key())]
    invalid.extend(der(ec.generate_private_key(other()).public_key()) for _, other, _ in CURVES if other != curve)
    invalid.append(der(ec.generate_private_key(ec.SECP256K1()).public_key()))
    for public in invalid:
        with pytest.raises(ClientError, match='ValidationException'):
            api.derive_shared_secret(**args, PublicKey=public)
    # A DER header with an invalid point must also be rejected.
    broken = bytearray(der(peer)); broken[-length:] = b'\xff' * length
    with pytest.raises(ClientError, match='ValidationException'):
        api.derive_shared_secret(**args, PublicKey=bytes(broken))
    with pytest.raises(ClientError, match='InvalidKeyUsageException'):
        api.derive_shared_secret(KeyId=key, PublicKey=der(peer), KeyAgreementAlgorithm='invalid')
    with pytest.raises(ClientError, match='ValidationException'):
        api.derive_shared_secret(KeyId=key, PublicKey=der(peer))
    with pytest.raises(ClientError, match='NotImplemented'):
        api.derive_shared_secret(**args, PublicKey=der(peer), Recipient={'KeyEncryptionAlgorithm': 'RSAES_OAEP_SHA_256', 'AttestationDocument': b'unsupported'})
    signing = api.create_key(KeySpec=spec, KeyUsage='SIGN_VERIFY')['KeyMetadata']['KeyId']
    with pytest.raises(ClientError, match='InvalidKeyUsageException'):
        api.derive_shared_secret(KeyId=signing, PublicKey=der(peer), KeyAgreementAlgorithm='ECDH')
    with pytest.raises(ClientError, match='InvalidKeyUsageException'):
        api.sign(KeyId=key, Message=b'not signing', SigningAlgorithm='ECDSA_SHA_256')
    with pytest.raises(ClientError, match='InvalidKeyUsageException'):
        api.encrypt(KeyId=key, Plaintext=b'not encryption')
    assert api.get_key_rotation_status(KeyId=key)['KeyRotationEnabled'] is False
    with pytest.raises(ClientError, match='UnsupportedOperationException'):
        api.enable_key_rotation(KeyId=key)
