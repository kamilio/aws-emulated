import concurrent.futures
from datetime import datetime, timezone
import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_kms_import import assert_error
from test_kms_mac import client


def due(database,key):
    with sqlite3.connect(database) as db:
        db.execute("UPDATE kms_keys SET rotation=json_set(rotation,'$.NextRotationDate',0) WHERE id=?",(key,))


def test_rotation_schedule_changes_and_on_demand_does_not_reschedule(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api=client(endpoint);key=api.create_key()['KeyMetadata']['KeyId']
    assert 'NextRotationDate' not in api.get_key_rotation_status(KeyId=key)
    api.enable_key_rotation(KeyId=key,RotationPeriodInDays=90)
    first=api.get_key_rotation_status(KeyId=key)
    assert 90*86400-3 < (first['NextRotationDate']-datetime.now(timezone.utc)).total_seconds() <= 90*86400
    api.rotate_key_on_demand(KeyId=key)
    assert api.get_key_rotation_status(KeyId=key)['NextRotationDate']==first['NextRotationDate']
    for period in [89,2561]:
        assert_error('ValidationException',api.enable_key_rotation,KeyId=key,RotationPeriodInDays=period)
    assert api.get_key_rotation_status(KeyId=key)['NextRotationDate']==first['NextRotationDate']
    api.enable_key_rotation(KeyId=key,RotationPeriodInDays=180)
    changed=api.get_key_rotation_status(KeyId=key)
    assert changed['NextRotationDate']>first['NextRotationDate']
    api.disable_key_rotation(KeyId=key)
    disabled=api.get_key_rotation_status(KeyId=key)
    assert disabled['KeyRotationEnabled'] is False and 'NextRotationDate' not in disabled
    api.enable_key_rotation(KeyId=key)
    assert api.get_key_rotation_status(KeyId=key)['RotationPeriodInDays']==365


def test_due_rotation_is_once_under_concurrency_and_survives_restart(emulator):
    binary=os.environ.get('AWS_MOCK_KMS_BINARY')
    process,endpoint,database=emulator(executable=binary)
    api=client(endpoint);key=api.create_key()['KeyMetadata']['KeyId']
    old=api.encrypt(KeyId=key,Plaintext=b'before automatic rotation')['CiphertextBlob']
    api.enable_key_rotation(KeyId=key,RotationPeriodInDays=90)
    due(database,key)
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    def read(_):return client(endpoint).decrypt(CiphertextBlob=old)['Plaintext']
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
        assert list(pool.map(read,range(24)))==[b'before automatic rotation']*24
    history=api.list_key_rotations(KeyId=key)['Rotations']
    assert len(history)==1 and history[0]['RotationType']=='AUTOMATIC'
    status=api.get_key_rotation_status(KeyId=key)
    assert 'OnDemandRotationStartDate' not in status
    assert 90*86400-3 < (status['NextRotationDate']-datetime.now(timezone.utc)).total_seconds() <= 90*86400
    for _ in range(25):api.rotate_key_on_demand(KeyId=key)
    assert_error('LimitExceededException',api.rotate_key_on_demand,KeyId=key)
    due(database,key)
    assert api.decrypt(CiphertextBlob=old)['Plaintext']==b'before automatic rotation'
    history=api.list_key_rotations(KeyId=key)['Rotations']
    assert len(history)==27 and sum(row['RotationType']=='AUTOMATIC' for row in history)==2


@pytest.mark.parametrize('state',['disabled','deleting'])
def test_overdue_keys_rotate_after_reenabling_not_while_unavailable(emulator,state):
    _,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api=client(endpoint);key=api.create_key()['KeyMetadata']['KeyId']
    api.enable_key_rotation(KeyId=key)
    if state=='disabled':api.disable_key(KeyId=key)
    else:api.schedule_key_deletion(KeyId=key)
    due(database,key)
    status=api.get_key_rotation_status(KeyId=key)
    assert status['KeyRotationEnabled']==(state=='disabled')
    assert api.list_key_rotations(KeyId=key)['Rotations']==[]
    if state=='deleting':api.cancel_key_deletion(KeyId=key)
    assert api.list_key_rotations(KeyId=key)['Rotations']==[]
    api.enable_key(KeyId=key)
    assert len(api.list_key_rotations(KeyId=key)['Rotations'])==1
    assert api.get_key_rotation_status(KeyId=key)['KeyRotationEnabled']


def test_automatic_rotation_rolls_back_without_an_outer_transaction(emulator):
    _,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_KMS_BINARY'))
    api=client(endpoint)
    source,target=[api.create_key()['KeyMetadata']['KeyId'] for _ in range(2)]
    old=api.encrypt(KeyId=source,Plaintext=b'atomic re-encryption')['CiphertextBlob']
    api.enable_key_rotation(KeyId=target);due(database,target)
    with sqlite3.connect(database) as db:
        before=db.execute('SELECT material,metadata,rotation FROM kms_keys WHERE id=?',(target,)).fetchone()
        db.execute("CREATE TRIGGER reject_automatic BEFORE UPDATE OF material ON kms_keys BEGIN SELECT RAISE(ABORT,'injected'); END")
    # ReEncrypt loads its destination after releasing the source snapshot transaction.
    with pytest.raises(ClientError):api.re_encrypt(CiphertextBlob=old,DestinationKeyId=target)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT material,metadata,rotation FROM kms_keys WHERE id=?',(target,)).fetchone()==before
        assert db.execute('SELECT COUNT(*) FROM kms_key_materials WHERE key_id=?',(target,)).fetchone()==(0,)
        db.execute('DROP TRIGGER reject_automatic')
    result=api.re_encrypt(CiphertextBlob=old,DestinationKeyId=target)
    assert api.decrypt(CiphertextBlob=result['CiphertextBlob'])['Plaintext']==b'atomic re-encryption'
    assert len(api.list_key_rotations(KeyId=target)['Rotations'])==1


def test_legacy_enabled_rotation_initializes_schedule_and_preserves_ciphertext(emulator):
    binary=os.environ.get('AWS_MOCK_KMS_BINARY')
    previous=os.environ.get('AWS_MOCK_PRE_AUTOMATIC_BINARY',binary)
    process,endpoint,database=emulator(executable=previous)
    api=client(endpoint);key=api.create_key()['KeyMetadata']['KeyId']
    api.enable_key_rotation(KeyId=key,RotationPeriodInDays=90)
    old=api.encrypt(KeyId=key,Plaintext=b'legacy rotation setting')['CiphertextBlob']
    with sqlite3.connect(database) as db:
        db.execute("UPDATE kms_keys SET metadata=json_set(metadata,'$.CreationDate',?2), rotation=json_remove(rotation,'$.NextRotationDate') WHERE id=?1",(key,time.time()-100*86400))
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    assert api.decrypt(CiphertextBlob=old)['Plaintext']==b'legacy rotation setting'
    assert [row['RotationType'] for row in api.list_key_rotations(KeyId=key)['Rotations']]==['AUTOMATIC']
