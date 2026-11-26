import os
import sqlite3

import pytest
from test_rds import client, error
from test_rds_instances import postgres, sql, create
from test_rds_rotation import credentials

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Set AWS_MOCK_TEST_RDS=1 for native PostgreSQL integration')


def manage(api, enabled, **kwargs):
    return api.modify_db_instance(DBInstanceIdentifier='application', ManageMasterUserPassword=enabled, ApplyImmediately=True, **kwargs)['DBInstance']


def test_existing_database_can_enable_and_disable_password_management(emulator, postgres):
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint); secrets = client(endpoint, 'secretsmanager'); kms = client(endpoint, 'kms')
    instance = create(api)
    sql(postgres, instance, state, 'CREATE TABLE items(id integer); INSERT INTO items VALUES (42);')
    key = kms.create_key()['KeyMetadata']['Arn']
    managed = manage(api, True, MasterUserSecretKmsKeyId=key)
    arn = managed['MasterUserSecret']['SecretArn']
    first, password = credentials(secrets, arn)
    assert managed['MasterUserSecret']['KmsKeyId'] == key
    assert managed['MasterUserSecret']['SecretStatus'] == 'active'
    error('InvalidParameterValue', manage, api=api, enabled=True, MasterUserPassword='conflicting-password')
    assert managed['Endpoint'] == instance['Endpoint']
    assert sql(postgres, instance, state, 'SELECT id FROM items;', password=password) == '42'
    assert 'password authentication failed' in sql(postgres, instance, state, 'SELECT 1;', success=False)
    error('InvalidParameterValue', manage, api=api, enabled=False)
    error('InvalidParameterValue', manage, api=api, enabled=True, MasterUserSecretKmsKeyId=kms.create_key()['KeyMetadata']['Arn'])
    assert credentials(secrets, arn) == (first, password)
    manual = "restored'password1"
    changed = manage(api, False, MasterUserPassword=manual)
    assert 'MasterUserSecret' not in changed
    assert changed['Endpoint'] == instance['Endpoint']
    error('ResourceNotFoundException', secrets.get_secret_value, SecretId=arn)
    assert sql(postgres, instance, state, 'SELECT id FROM items;', password=manual) == '42'
    assert 'password authentication failed' in sql(postgres, instance, state, 'SELECT 1;', password=password, success=False)
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM secret_versions').fetchone()[0] == 0
        assert manual not in db.execute("SELECT document FROM rds_resources WHERE kind='db'").fetchone()[0]
    process.kill(); process.wait(timeout=15); emulator()
    assert sql(postgres, instance, state, 'SELECT id FROM items;', password=manual) == '42'
    managed = manage(api, True)
    assert managed['MasterUserSecret']['SecretArn'] != arn
    new_password = credentials(secrets, managed['MasterUserSecret']['SecretArn'])[1]
    assert sql(postgres, instance, state, 'SELECT id FROM items;', password=new_password) == '42'
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    assert not secrets.list_secrets()['SecretList']


def test_enabling_managed_password_rolls_back_before_changing_sql(emulator, postgres):
    _, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint); secrets = client(endpoint, 'secretsmanager')
    instance = create(api)
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_enable BEFORE UPDATE ON rds_resources WHEN json_extract(NEW.document,'$.MasterUserSecret.SecretArn') IS NOT NULL BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError', manage, api=api, enabled=True)
    assert not secrets.list_secrets()['SecretList']
    assert 'MasterUserSecret' not in api.describe_db_instances()['DBInstances'][0]
    assert sql(postgres, instance, state, 'SELECT 1;') == '1'
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM secret_versions').fetchone()[0] == 0
        db.execute('DROP TRIGGER fail_enable')
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)


def test_disabling_management_recovers_after_secret_deletion_failure(emulator, postgres):
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint); secrets = client(endpoint, 'secretsmanager')
    instance = create(api)
    managed = manage(api, True); arn = managed['MasterUserSecret']['SecretArn']
    first, old = credentials(secrets, arn)
    manual = 'recovered-manual-password'
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_disable BEFORE DELETE ON secrets BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError', manage, api=api, enabled=False, MasterUserPassword=manual)
    assert credentials(secrets, arn) == (first, old)
    assert credentials(secrets, arn, VersionStage='AWSPENDING')[1] == manual
    assert sql(postgres, instance, state, 'SELECT 1;', password=manual) == '1'
    assert api.describe_db_instances()['DBInstances'][0]['MasterUserSecret']['SecretStatus'] == 'rotating'
    error('InvalidDBInstanceState', manage, api=api, enabled=True)
    error('InvalidDBInstanceState', api.modify_db_instance, DBInstanceIdentifier='application', RotateMasterUserPassword=True, ApplyImmediately=True)
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(state) as db:
        db.execute('DROP TRIGGER fail_disable')
    reduced = os.environ.get('AWS_MOCK_RDS_ONLY_BINARY')
    if reduced:
        process, _, _ = emulator(executable=reduced)
        assert api.describe_db_instances()['DBInstances'][0]['MasterUserSecret']['SecretStatus'] == 'rotating'
        assert sql(postgres, instance, state, 'SELECT 1;', password=manual) == '1'
        process.kill(); process.wait(timeout=15)
    emulator()
    assert 'MasterUserSecret' not in api.describe_db_instances()['DBInstances'][0]
    error('ResourceNotFoundException', secrets.get_secret_value, SecretId=arn)
    assert sql(postgres, instance, state, 'SELECT 1;', password=manual) == '1'
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)


def test_enabling_management_recovers_pending_secret_after_sql_commit(emulator, postgres):
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint); secrets = client(endpoint, 'secretsmanager')
    instance = create(api)
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_enable_finish BEFORE UPDATE ON rds_resources WHEN json_extract(OLD.document,'$.Local.PendingSecretVersion') IS NOT NULL AND json_extract(NEW.document,'$.Local.PendingSecretVersion') IS NULL BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError', manage, api=api, enabled=True)
    updated = api.describe_db_instances()['DBInstances'][0]
    arn = updated['MasterUserSecret']['SecretArn']
    assert updated['MasterUserSecret']['SecretStatus'] == 'rotating'
    error('ResourceNotFoundException', secrets.get_secret_value, SecretId=arn)
    pending, password = credentials(secrets, arn, VersionStage='AWSPENDING')
    assert sql(postgres, instance, state, 'SELECT 1;', password=password) == '1'
    error('InvalidDBInstanceState', manage, api=api, enabled=False, MasterUserPassword='must-not-replace')
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(state) as db:
        db.execute('DROP TRIGGER fail_enable_finish')
    emulator()
    assert credentials(secrets, arn) == (pending, password)
    assert api.describe_db_instances()['DBInstances'][0]['MasterUserSecret']['SecretStatus'] == 'active'
    assert sql(postgres, instance, state, 'SELECT 1;', password=password) == '1'
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
