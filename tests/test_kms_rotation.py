import concurrent.futures
import hashlib
import json
import os
import sqlite3
import uuid

import pytest
from botocore.exceptions import ClientError
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from test_kms_import import assert_error, import_material
from test_kms_mac import client


def history(api, key, **options):
    return api.list_key_rotations(KeyId=key, IncludeKeyMaterial='ALL_KEY_MATERIAL', **options)['Rotations']


def test_rotation_keeps_all_ciphertext_data_keys_and_legacy_envelopes_readable(emulator):
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint)
    key = api.create_key()['KeyMetadata']; identifier = key['KeyId']
    api.create_alias(AliasName='alias/rotate', TargetKeyId=identifier)
    with sqlite3.connect(database) as db:
        original = db.execute('SELECT material FROM kms_keys WHERE id=?', (identifier,)).fetchone()[0]
    initial = history(api, identifier)
    assert initial == [{'KeyId': key['Arn'], 'KeyMaterialId': hashlib.sha256(identifier.encode() + original).hexdigest(), 'KeyMaterialState': 'CURRENT'}]
    assert api.list_key_rotations(KeyId=identifier)['Rotations'] == []
    context = {'tenant': 'λ'}
    aad = json.dumps(context, ensure_ascii=False, separators=(',', ':')).encode()
    nonce = os.urandom(12)
    legacy = b'AMK1' + uuid.UUID(identifier).bytes + nonce + AESGCM(original).encrypt(nonce, b'old format', aad)
    ciphertexts = [(legacy, b'old format')]
    for index in range(4):
        plaintext = f'generation {index}'.encode()
        encrypted = api.encrypt(KeyId='alias/rotate', Plaintext=plaintext, EncryptionContext=context)['CiphertextBlob']
        data = api.generate_data_key(KeyId=identifier, KeySpec='AES_256', EncryptionContext=context)
        ciphertexts += [(encrypted, plaintext), (data['CiphertextBlob'], data['Plaintext'])]
        response = api.rotate_key_on_demand(KeyId=key['Arn'])
        assert response['KeyId'] == key['Arn']
        records = history(api, identifier)
        assert len(records) == index + 2
        assert records[-1]['KeyMaterialState'] == 'CURRENT'
        assert all(record['KeyMaterialState'] == 'NON_CURRENT' for record in records[:-1])
        assert all(record['RotationType'] == 'ON_DEMAND' for record in records[1:])
        assert api.describe_key(KeyId=identifier)['KeyMetadata']['CurrentKeyMaterialId'] == records[-1]['KeyMaterialId']
        assert api.get_key_rotation_status(KeyId=identifier)['OnDemandRotationStartDate'] == records[-1]['RotationDate']
        with sqlite3.connect(database) as db:
            materials = dict(db.execute('SELECT material_id,material FROM kms_key_materials WHERE key_id=?', (identifier,)))
        for ciphertext, expected in ciphertexts:
            assert api.decrypt(CiphertextBlob=ciphertext, EncryptionContext=context)['Plaintext'] == expected
            if ciphertext.startswith(b'AMK2'):
                assert AESGCM(materials[ciphertext[20:52].hex()]).decrypt(ciphertext[52:64], ciphertext[64:], ciphertext[:52] + aad) == expected
    moved = api.re_encrypt(CiphertextBlob=legacy, SourceEncryptionContext=context, DestinationKeyId=identifier, DestinationEncryptionContext=context)['CiphertextBlob']
    assert moved.startswith(b'AMK2') and moved[20:52].hex() == records[-1]['KeyMaterialId']
    assert api.decrypt(CiphertextBlob=moved, EncryptionContext=context)['Plaintext'] == b'old format'
    for invalid in [moved[:79], moved[:20] + b'\0' * 32 + moved[52:], moved[:-1] + bytes([moved[-1] ^ 1])]:
        assert_error('InvalidCiphertextException', api.decrypt, CiphertextBlob=invalid, EncryptionContext=context)
    api.disable_key(KeyId=identifier)
    assert_error('DisabledException', api.decrypt, CiphertextBlob=legacy, EncryptionContext=context)
    api.enable_key(KeyId=identifier)
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert history(api, identifier) == records
    for ciphertext, expected in ciphertexts:
        assert api.decrypt(CiphertextBlob=ciphertext, EncryptionContext=context)['Plaintext'] == expected


def test_rotation_pages_scope_concurrency_quota_and_deletion(emulator):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api = client(endpoint)
    key = api.create_key()['KeyMetadata']['KeyId']
    def rotate(_):
        try: client(endpoint).rotate_key_on_demand(KeyId=key); return 'ok'
        except ClientError as e: return e.response['Error']['Code']
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        responses = list(pool.map(rotate, range(30)))
    assert responses.count('ok') == 25 and responses.count('LimitExceededException') == 5
    all_rows = history(api, key)
    assert len(all_rows) == len({row['KeyMaterialId'] for row in all_rows}) == 26
    # Independently construct one valid envelope for every retained generation.
    with sqlite3.connect(database) as db:
        materials = db.execute('SELECT material_id,material FROM kms_key_materials WHERE key_id=?', (key,)).fetchall()
    for material_id, material in materials:
        header = b'AMK2' + uuid.UUID(key).bytes + bytes.fromhex(material_id)
        nonce = os.urandom(12)
        plaintext = material_id.encode()
        blob = header + nonce + AESGCM(material).encrypt(nonce, plaintext, header + b'{}')
        assert api.decrypt(CiphertextBlob=blob)['Plaintext'] == plaintext
    first = api.list_key_rotations(KeyId=key, IncludeKeyMaterial='ALL_KEY_MATERIAL', Limit=3)
    assert first['Truncated'] and first['Rotations'] == all_rows[:3]
    rows = list(first['Rotations']); marker = first['NextMarker']
    while marker:
        result = api.list_key_rotations(KeyId=key, IncludeKeyMaterial='ALL_KEY_MATERIAL', Limit=4, Marker=marker)
        rows.extend(result['Rotations']); marker = result.get('NextMarker')
    assert rows == all_rows
    assert len(api.list_key_rotations(KeyId=key)['Rotations']) == 25
    other = api.create_key()['KeyMetadata']['KeyId']
    assert_error('InvalidMarkerException', api.list_key_rotations, KeyId=other, IncludeKeyMaterial='ALL_KEY_MATERIAL', Marker=first['NextMarker'])
    assert_error('InvalidMarkerException', api.list_key_rotations, KeyId=key, Marker=first['NextMarker'])
    for value in [0, 1001]: assert_error('ValidationException', api.list_key_rotations, KeyId=key, Limit=value)
    for region, account in [('eu-west-1','test'),('us-east-1','111111111111')]:
        assert_error('NotFoundException', client(endpoint,region=region,account=account).rotate_key_on_demand, KeyId=key)
    api.schedule_key_deletion(KeyId=key)
    assert len(history(api,key)) == 26
    assert_error('KMSInvalidStateException', api.rotate_key_on_demand, KeyId=key)
    with sqlite3.connect(database) as db:
        db.execute("UPDATE kms_keys SET metadata=json_set(metadata,'$.DeletionDate',0) WHERE id=?", (key,))
    api.list_keys()
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM kms_key_materials WHERE key_id=?', (key,)).fetchone() == (0,)


def test_rotation_failed_commit_preserves_material_history_and_quota(emulator):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api = client(endpoint)
    key = api.create_key()['KeyMetadata']['KeyId']
    plaintext = b'failure-safe rotation'
    encrypted = api.encrypt(KeyId=key, Plaintext=plaintext)['CiphertextBlob']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_rotation BEFORE UPDATE OF material ON kms_keys BEGIN SELECT RAISE(ABORT,'injected'); END")
    with pytest.raises(ClientError): api.rotate_key_on_demand(KeyId=key)
    assert api.list_key_rotations(KeyId=key)['Rotations'] == []
    assert 'CurrentKeyMaterialId' not in api.describe_key(KeyId=key)['KeyMetadata']
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM kms_key_materials').fetchone() == (0,)
        db.execute('DROP TRIGGER reject_rotation')
    api.rotate_key_on_demand(KeyId=key)
    assert len(history(api,key)) == 2
    assert api.decrypt(CiphertextBlob=encrypted)['Plaintext'] == plaintext


def test_imported_material_history_and_unsupported_rotation_states(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api = client(endpoint)
    key = api.create_key(Origin='EXTERNAL')['KeyMetadata']['KeyId']
    assert history(api,key) == []
    assert_error('KMSInvalidStateException', api.rotate_key_on_demand, KeyId=key)
    result = import_material(api,key,os.urandom(32))
    assert history(api,key) == [{'KeyId':result['KeyId'],'KeyMaterialId':result['KeyMaterialId'],'KeyMaterialState':'CURRENT','ImportState':'IMPORTED','ExpirationModel':'KEY_MATERIAL_DOES_NOT_EXPIRE'}]
    assert api.list_key_rotations(KeyId=key)['Rotations'] == []
    assert_error('KMSInvalidStateException', api.rotate_key_on_demand, KeyId=key)
    api.delete_imported_key_material(KeyId=key)
    assert history(api,key)[0]['ImportState'] == 'PENDING_IMPORT'
    asymmetric = api.create_key(KeySpec='ECC_NIST_P256',KeyUsage='SIGN_VERIFY')['KeyMetadata']['KeyId']
    assert api.list_key_rotations(KeyId=asymmetric)['Rotations'] == []
    assert_error('UnsupportedOperationException', api.list_key_rotations, KeyId=asymmetric, IncludeKeyMaterial='ALL_KEY_MATERIAL')
    assert_error('UnsupportedOperationException', api.rotate_key_on_demand, KeyId=asymmetric)
    disabled = api.create_key()['KeyMetadata']['KeyId']; api.disable_key(KeyId=disabled)
    assert_error('DisabledException', api.rotate_key_on_demand, KeyId=disabled)
    api.create_alias(AliasName='alias/rotation-input', TargetKeyId=disabled)
    assert_error('InvalidArnException', api.rotate_key_on_demand, KeyId='alias/rotation-input')


def test_ciphertext_header_cannot_be_rebound_between_keys_with_identical_imported_material(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api = client(endpoint)
    keys = [api.create_key(Origin='EXTERNAL')['KeyMetadata']['KeyId'] for _ in range(2)]
    material = os.urandom(32)
    for key in keys: import_material(api,key,material)
    blob = api.encrypt(KeyId=keys[0],Plaintext=b'belongs to the first key')['CiphertextBlob']
    rewritten = blob[:4] + uuid.UUID(keys[1]).bytes + blob[20:]
    if blob.startswith(b'AMK2'):
        rewritten = rewritten[:20] + hashlib.sha256(keys[1].encode() + material).digest() + rewritten[52:]
    assert_error('InvalidCiphertextException', api.decrypt, KeyId=keys[1],CiphertextBlob=rewritten)


def test_rotation_request_validation_precedes_resource_lookup(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api = client(endpoint)
    missing = str(uuid.uuid4())
    for arguments in [{}, {'KeyId':''}, {'KeyId':missing,'Limit':0}, {'KeyId':missing,'Limit':1001}, {'KeyId':missing,'IncludeKeyMaterial':'invalid'}]:
        assert_error('ValidationException', api.list_key_rotations, **arguments)
    assert_error('InvalidArnException', api.list_key_rotations, KeyId='alias/not-a-key-id')
