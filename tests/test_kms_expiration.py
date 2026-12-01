import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_kms_mac import client


def test_expiry_removes_only_due_keys_and_aliases_across_restart_and_upgrade(emulator):
    binary = os.environ.get('AWS_MOCK_KMS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint)
    managed = {item['KeyId'] for item in api.list_keys()['Keys']}
    managed_aliases = {item['AliasName'] for item in api.list_aliases()['Aliases']}
    keys = {}
    for name in ['active', 'disabled', 'cancelled', 'future', 'expired']:
        keys[name] = api.create_key()['KeyMetadata']['KeyId']
        api.create_alias(AliasName='alias/' + name, TargetKeyId=keys[name])
    ciphertext = api.encrypt(KeyId=keys['active'], Plaintext=b'preserved')['CiphertextBlob']
    api.disable_key(KeyId=keys['disabled'])
    for name in ['cancelled', 'future', 'expired']:
        api.schedule_key_deletion(KeyId=keys[name], PendingWindowInDays=7)
    api.cancel_key_deletion(KeyId=keys['cancelled'])
    other = client(endpoint, account='999999999999', region='eu-west-1')
    other_keys = other.list_keys()['Keys']
    other_aliases = other.list_aliases()['Aliases']
    other_key = other.create_key()['KeyMetadata']['KeyId']
    other.create_alias(AliasName='alias/expired', TargetKeyId=other_key)
    other.schedule_key_deletion(KeyId=other_key, PendingWindowInDays=7)
    process.terminate(); process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('DROP INDEX kms_keys_expiring')
        # Emulate an older database with waiting periods that have elapsed.
        db.executemany("UPDATE kms_keys SET metadata=json_set(metadata,'$.DeletionDate',?) WHERE id=?",
            [(time.time() - 60, identifier) for identifier in [keys['expired'], other_key, keys['active'], keys['disabled'], keys['cancelled']]])
    process, _, _ = emulator(executable=binary)
    assert {item['KeyId'] for item in api.list_keys()['Keys']} == managed | (set(keys.values()) - {keys['expired']})
    assert {item['AliasName'] for item in api.list_aliases()['Aliases']} == managed_aliases | {'alias/' + name for name in keys if name != 'expired'}
    assert other.list_keys()['Keys'] == other_keys and other.list_aliases()['Aliases'] == other_aliases
    assert api.decrypt(CiphertextBlob=ciphertext)['Plaintext'] == b'preserved'
    for identifier in [keys['expired'], 'alias/expired']:
        with pytest.raises(ClientError, match='NotFoundException'): api.describe_key(KeyId=identifier)
    # State changes remove the key from the pending-deletion index immediately.
    api.cancel_key_deletion(KeyId=keys['future']); api.enable_key(KeyId=keys['future'])
    api.schedule_key_deletion(KeyId=keys['future'], PendingWindowInDays=7)
    with sqlite3.connect(database) as db:
        db.execute("UPDATE kms_keys SET metadata=json_set(metadata,'$.DeletionDate',?) WHERE id=?", (time.time() - 60, keys['future']))
    assert {item['KeyId'] for item in api.list_keys()['Keys']} == managed | {keys[name] for name in ['active', 'disabled', 'cancelled']}
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert {item['AliasName'] for item in api.list_aliases()['Aliases']} == managed_aliases | {'alias/active', 'alias/disabled', 'alias/cancelled'}
    api.enable_key(KeyId=keys['cancelled'])
    assert api.encrypt(KeyId='alias/cancelled', Plaintext=b'usable again')['CiphertextBlob']
