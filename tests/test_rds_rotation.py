import json
import os
import sqlite3
import time

import pytest
from test_rds import client, error
from test_rds_instances import postgres, sql
from test_rds_managed_password import create

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Set AWS_MOCK_TEST_RDS=1 for native PostgreSQL integration')


def credentials(secrets, arn, **kwargs):
    value = secrets.get_secret_value(SecretId=arn, **kwargs)
    return value['VersionId'], json.loads(value['SecretString'])['password']


def rotate(api, **kwargs):
    return api.modify_db_instance(DBInstanceIdentifier='managed', RotateMasterUserPassword=True, ApplyImmediately=True, **kwargs)['DBInstance']


def wait_rotation(secrets, arn, previous):
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        current = credentials(secrets, arn)
        if current[0] != previous: return current
        time.sleep(.1)
    raise AssertionError('RDS password did not rotate')


def test_requested_rotation_changes_sql_and_publishes_version_atomically(emulator, postgres):
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint); secrets = client(endpoint, 'secretsmanager')
    instance = create(api); arn = instance['MasterUserSecret']['SecretArn']
    first, old = credentials(secrets, arn)
    description = secrets.describe_secret(SecretId=arn)
    assert description['RotationEnabled'] and description['RotationRules'] == {'AutomaticallyAfterDays':7}
    assert description['NextRotationDate'].timestamp() > time.time() + 6 * 86400
    sql(postgres, instance, state, "CREATE TABLE items(name text); INSERT INTO items VALUES ('preserved');", password=old)
    error('InvalidParameterValue', api.modify_db_instance, DBInstanceIdentifier='managed', RotateMasterUserPassword=True)
    error('InvalidParameterValue', rotate, api=api, MasterUserPassword='conflicting-password')
    updated = rotate(api)
    second, new = credentials(secrets, arn)
    assert first != second and old != new
    assert updated['Endpoint'] == instance['Endpoint']
    assert updated['MasterUserSecret'] == instance['MasterUserSecret']
    assert credentials(secrets, arn, VersionStage='AWSPREVIOUS') == (first, old)
    error('ResourceNotFoundException', secrets.get_secret_value, SecretId=arn, VersionStage='AWSPENDING')
    assert sql(postgres, instance, state, 'SELECT name FROM items;', password=new) == 'preserved'
    assert 'password authentication failed' in sql(postgres, instance, state, 'SELECT 1;', password=old, success=False)
    description = secrets.describe_secret(SecretId=arn)
    assert description['LastRotatedDate'].timestamp() <= time.time()
    assert description['NextRotationDate'].timestamp() > description['LastRotatedDate'].timestamp() + 6 * 86400
    process.kill(); process.wait(timeout=15); emulator()
    assert credentials(secrets, arn) == (second, new)
    assert sql(postgres, instance, state, 'SELECT name FROM items;', password=new) == 'preserved'
    api.delete_db_instance(DBInstanceIdentifier='managed', SkipFinalSnapshot=True)


def test_failed_rotation_preparation_leaves_password_and_versions_unchanged(emulator, postgres):
    _, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint); secrets = client(endpoint, 'secretsmanager')
    instance = create(api); arn = instance['MasterUserSecret']['SecretArn']
    first, old = credentials(secrets, arn)
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_prepare BEFORE UPDATE ON rds_resources WHEN json_extract(NEW.document,'$.Local.PendingSecretVersion') IS NOT NULL BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError', rotate, api=api)
    assert credentials(secrets, arn) == (first, old)
    assert secrets.describe_secret(SecretId=arn)['VersionIdsToStages'] == {first:['AWSCURRENT']}
    assert api.describe_db_instances()['DBInstances'][0]['MasterUserSecret']['SecretStatus'] == 'active'
    assert sql(postgres, instance, state, 'SELECT 1;', password=old) == '1'
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM secret_versions WHERE arn=?',(arn,)).fetchone()[0] == 1
        db.execute('DROP TRIGGER fail_prepare')
    rotate(api)
    assert credentials(secrets, arn)[0] != first
    api.delete_db_instance(DBInstanceIdentifier='managed', SkipFinalSnapshot=True)


@pytest.mark.parametrize('disabled_during_restart', [False, True])
def test_rotation_commit_failure_recovers_same_pending_credential_after_crash(emulator, postgres, disabled_during_restart):
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint); secrets = client(endpoint, 'secretsmanager')
    kms = client(endpoint, 'kms')
    key = kms.create_key()['KeyMetadata']['Arn']
    instance = create(api, MasterUserSecretKmsKeyId=key); arn = instance['MasterUserSecret']['SecretArn']
    first, old = credentials(secrets, arn)
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_finish BEFORE UPDATE ON rds_resources WHEN json_extract(OLD.document,'$.Local.PendingSecretVersion') IS NOT NULL AND json_extract(NEW.document,'$.Local.PendingSecretVersion') IS NULL BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError', rotate, api=api)
    pending, password = credentials(secrets, arn, VersionStage='AWSPENDING')
    assert credentials(secrets, arn) == (first, old)
    assert api.describe_db_instances()['DBInstances'][0]['MasterUserSecret']['SecretStatus'] == 'rotating'
    assert sql(postgres, instance, state, 'SELECT 1;', password=password) == '1'
    if disabled_during_restart: kms.disable_key(KeyId=key)
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(state) as db:
        db.execute('DROP TRIGGER fail_finish')
        stored = db.execute('SELECT document FROM secret_versions WHERE arn=?',(arn,)).fetchall()
        assert all(password not in row[0] and old not in row[0] for row in stored)
    emulator()
    if disabled_during_restart:
        assert api.describe_db_instances()['DBInstances'][0]['MasterUserSecret']['SecretStatus'] == 'rotating'
        kms.enable_key(KeyId=key)
        assert wait_rotation(secrets, arn, first) == (pending, password)
    assert credentials(secrets, arn) == (pending, password)
    assert credentials(secrets, arn, VersionStage='AWSPREVIOUS') == (first, old)
    assert api.describe_db_instances()['DBInstances'][0]['MasterUserSecret']['SecretStatus'] == 'active'
    assert sql(postgres, instance, state, 'SELECT 1;', password=password) == '1'
    assert 'password authentication failed' in sql(postgres, instance, state, 'SELECT 1;', password=old, success=False)
    api.delete_db_instance(DBInstanceIdentifier='managed', SkipFinalSnapshot=True)


def test_due_rotation_waits_for_start_and_retries_disabled_key(emulator, postgres):
    _, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint); secrets = client(endpoint, 'secretsmanager'); kms = client(endpoint, 'kms')
    key = kms.create_key()['KeyMetadata']['Arn']
    instance = create(api, MasterUserSecretKmsKeyId=key); arn = instance['MasterUserSecret']['SecretArn']
    first, old = credentials(secrets, arn)
    api.stop_db_instance(DBInstanceIdentifier='managed')
    with sqlite3.connect(state) as db:
        db.execute("UPDATE secrets SET document=json_set(document,'$.NextRotationDate',0) WHERE arn=?",(arn,))
    time.sleep(5.5)
    assert credentials(secrets, arn) == (first, old)
    kms.disable_key(KeyId=key)
    api.start_db_instance(DBInstanceIdentifier='managed')
    error('EncryptionFailure', rotate, api=api)
    assert sql(postgres, instance, state, 'SELECT 1;', password=old) == '1'
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM secret_versions WHERE arn=?',(arn,)).fetchone()[0] == 1
    kms.enable_key(KeyId=key)
    second, password = wait_rotation(secrets, arn, first)
    assert second != first and password != old
    assert sql(postgres, instance, state, 'SELECT 1;', password=password) == '1'
    assert secrets.describe_secret(SecretId=arn)['NextRotationDate'].timestamp() > time.time() + 6 * 86400
    api.delete_db_instance(DBInstanceIdentifier='managed', SkipFinalSnapshot=True)


def test_pending_rotation_survives_secret_module_removal(emulator, postgres):
    reduced = os.environ.get('AWS_MOCK_RDS_ONLY_BINARY')
    if not reduced: pytest.skip('Set AWS_MOCK_RDS_ONLY_BINARY for service-removal coverage')
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint); secrets = client(endpoint, 'secretsmanager')
    instance = create(api); arn = instance['MasterUserSecret']['SecretArn']
    first, old = credentials(secrets, arn)
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_finish BEFORE UPDATE ON rds_resources WHEN json_extract(OLD.document,'$.Local.PendingSecretVersion') IS NOT NULL AND json_extract(NEW.document,'$.Local.PendingSecretVersion') IS NULL BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError', rotate, api=api)
    pending, password = credentials(secrets, arn, VersionStage='AWSPENDING')
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(state) as db:
        db.execute('DROP TRIGGER fail_finish')
    process, _, _ = emulator(executable=reduced)
    assert api.describe_db_instances()['DBInstances'][0]['MasterUserSecret']['SecretStatus'] == 'rotating'
    assert sql(postgres, instance, state, 'SELECT 1;', password=password) == '1'
    error('NotImplemented', rotate, api=api)
    with sqlite3.connect(state) as db:
        document = json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='db'").fetchone()[0])
        assert document['Local']['PendingSecretVersion'] == pending
    process.kill(); process.wait(timeout=15); emulator()
    assert credentials(secrets, arn) == (pending, password)
    assert credentials(secrets, arn, VersionStage='AWSPREVIOUS') == (first, old)
    assert api.describe_db_instances()['DBInstances'][0]['MasterUserSecret']['SecretStatus'] == 'active'
    api.delete_db_instance(DBInstanceIdentifier='managed', SkipFinalSnapshot=True)


def test_existing_managed_secret_gets_durable_rotation_schedule(emulator, postgres):
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint); secrets = client(endpoint, 'secretsmanager')
    instance = create(api); arn = instance['MasterUserSecret']['SecretArn']
    first, old = credentials(secrets, arn)
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(state) as db:
        db.execute("UPDATE secrets SET document=json_remove(json_set(document,'$.RotationEnabled',json('false')),'$.NextRotationDate','$.RotationRules') WHERE arn=?",(arn,))
    emulator()
    described = secrets.describe_secret(SecretId=arn)
    assert described['RotationEnabled']
    assert described['RotationRules'] == {'AutomaticallyAfterDays':7}
    assert described['NextRotationDate'].timestamp() > time.time() + 6 * 86400
    assert credentials(secrets, arn) == (first, old)
    api.delete_db_instance(DBInstanceIdentifier='managed', SkipFinalSnapshot=True)
