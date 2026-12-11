import json
import os
import sqlite3

import pytest
from test_rds import client, error
from test_rds_instances import postgres, sql

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Set AWS_MOCK_TEST_RDS=1 for native PostgreSQL integration')


def create(api, name='managed', **kwargs):
    return api.create_db_instance(DBInstanceIdentifier=name, DBInstanceClass='db.t3.micro', Engine='postgres',
        EngineVersion='16', MasterUsername='developer', DBName='app', AllocatedStorage=20,
        BackupRetentionPeriod=0, ManageMasterUserPassword=True, **kwargs)['DBInstance']


@pytest.mark.parametrize('custom_key', [False, True])
def test_managed_credentials_encrypt_real_sql_preserve_ownership_restart_and_delete(emulator, postgres, custom_key):
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint); secrets = client(endpoint, 'secretsmanager'); kms = client(endpoint, 'kms')
    key = kms.create_key()['KeyMetadata']['Arn'] if custom_key else None
    instance = create(api, **({'MasterUserSecretKmsKeyId': key} if key else {}))
    secret = instance['MasterUserSecret']; arn = secret['SecretArn']
    assert secret['SecretStatus'] == 'active'
    description = secrets.describe_secret(SecretId=arn)
    assert description['OwningService'] == 'rds' and description['Name'].startswith('rds!db-')
    if custom_key: assert description['KmsKeyId'] == secret['KmsKeyId']
    else: assert 'KmsKeyId' not in description
    metadata = kms.describe_key(KeyId=secret['KmsKeyId'])['KeyMetadata']
    assert metadata['KeyManager'] == ('CUSTOMER' if custom_key else 'AWS')
    if custom_key: assert metadata['Arn'] == key
    else: assert kms.describe_key(KeyId='alias/aws/secretsmanager')['KeyMetadata']['Arn'] == metadata['Arn']
    value = secrets.get_secret_value(SecretId=arn); credentials = json.loads(value['SecretString'])
    assert credentials['username'] == 'developer'
    password = credentials['password']
    assert len(password) >= 28
    assert sql(postgres, instance, state, "CREATE TABLE items(name text); INSERT INTO items VALUES ('managed data'); SELECT name FROM items;", password=password) == 'managed data'
    assert password not in json.dumps(instance, default=str)
    with sqlite3.connect(state) as db:
        stored = db.execute('SELECT document FROM secret_versions WHERE arn=?', (arn,)).fetchone()[0]
        assert 'KmsCiphertext' in stored and password not in stored and 'SecretString' not in stored
        assert password not in db.execute("SELECT document FROM rds_resources WHERE kind='db'").fetchone()[0]
    assert not list(state.with_suffix('.rds').glob('*/bootstrap.sql'))
    assert [s['ARN'] for s in secrets.list_secrets(Filters=[{'Key':'owning-service','Values':['rds']}])['SecretList']] == [arn]
    for operation, arguments in [
        (secrets.put_secret_value, {'SecretString':'wrong'}),
        (secrets.update_secret, {'SecretString':'wrong'}),
        (secrets.delete_secret, {'ForceDeleteWithoutRecovery':True}),
        (secrets.update_secret_version_stage, {'VersionStage':'AWSCURRENT','RemoveFromVersionId':value['VersionId']}),
    ]:
        error('InvalidRequestException', operation, SecretId=arn, **arguments)
    error('InvalidParameterValue', api.modify_db_instance, DBInstanceIdentifier='managed', MasterUserPassword='must-not-apply', ApplyImmediately=True)
    assert api.modify_db_instance(DBInstanceIdentifier='managed', ManageMasterUserPassword=True, ApplyImmediately=True)['DBInstance']['MasterUserSecret'] == secret
    for isolated in [client(endpoint, 'secretsmanager', account='111222333444'), client(endpoint, 'secretsmanager', region='eu-west-1')]:
        error('ResourceNotFoundException', isolated.get_secret_value, SecretId=arn)
    process.kill(); process.wait(timeout=15); emulator()
    assert api.describe_db_instances()['DBInstances'][0]['MasterUserSecret'] == secret
    assert secrets.get_secret_value(SecretId=arn)['SecretString'] == value['SecretString']
    assert sql(postgres, instance, state, 'SELECT name FROM items;', password=password) == 'managed data'
    api.delete_db_instance(DBInstanceIdentifier='managed', SkipFinalSnapshot=True)
    error('ResourceNotFoundException', secrets.get_secret_value, SecretId=arn)
    assert not secrets.list_secrets()['SecretList']
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM secret_versions').fetchone()[0] == 0


def test_managed_credential_creation_rolls_back_with_instance(emulator, postgres):
    _, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint); secrets = client(endpoint, 'secretsmanager'); kms = client(endpoint, 'kms')
    error('InvalidParameterValue', create, api=api, MasterUserPassword='conflicting-password')
    key = kms.create_key()['KeyMetadata']['KeyId']; kms.disable_key(KeyId=key)
    aliases = kms.list_aliases()['Aliases']
    error('EncryptionFailure', create, api=api, MasterUserSecretKmsKeyId=key)
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_rds_creation BEFORE INSERT ON rds_resources WHEN NEW.kind='db' BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError', create, api=api)
    assert not api.describe_db_instances()['DBInstances']
    assert not secrets.list_secrets()['SecretList']
    assert kms.list_aliases()['Aliases'] == aliases
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM secret_versions').fetchone()[0] == 0
        db.execute('DROP TRIGGER fail_rds_creation')
    instance = create(api)
    assert instance['MasterUserSecret']['SecretStatus'] == 'active'
    api.delete_db_instance(DBInstanceIdentifier='managed', SkipFinalSnapshot=True)


def test_managed_credentials_survive_removing_secret_modules_and_cleanup(emulator, postgres):
    reduced = os.environ.get('AWS_MOCK_RDS_ONLY_BINARY')
    if not reduced: pytest.skip('Set AWS_MOCK_RDS_ONLY_BINARY for service-removal coverage')
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint); secrets = client(endpoint, 'secretsmanager')
    instance = create(api); arn = instance['MasterUserSecret']['SecretArn']
    password = json.loads(secrets.get_secret_value(SecretId=arn)['SecretString'])['password']
    sql(postgres, instance, state, 'CREATE TABLE items(id integer); INSERT INTO items VALUES (1);', password=password)
    process.kill(); process.wait(timeout=15)
    process, _, _ = emulator(executable=reduced)
    assert sql(postgres, instance, state, 'SELECT id FROM items;', password=password) == '1'
    error('NotImplemented', create, api=api, name='second')
    api.delete_db_instance(DBInstanceIdentifier='managed', SkipFinalSnapshot=True)
    process.kill(); process.wait(timeout=15); emulator()
    assert not secrets.list_secrets()['SecretList']
    assert not api.describe_db_instances()['DBInstances']


def test_managed_credential_deletion_recovers_after_failed_commit(emulator, postgres):
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint); secrets = client(endpoint, 'secretsmanager')
    instance = create(api); arn = instance['MasterUserSecret']['SecretArn']
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_secret_deletion BEFORE DELETE ON secrets BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError', api.delete_db_instance, DBInstanceIdentifier='managed', SkipFinalSnapshot=True)
    assert api.describe_db_instances()['DBInstances'][0]['DBInstanceStatus'] == 'deleting'
    assert secrets.describe_secret(SecretId=arn)['OwningService'] == 'rds'
    with sqlite3.connect(state) as db:
        db.execute('DROP TRIGGER fail_secret_deletion')
    process.kill(); process.wait(timeout=15); emulator()
    assert not api.describe_db_instances()['DBInstances']
    assert not secrets.list_secrets()['SecretList']
    assert not list(state.with_suffix('.rds').glob('*/pgdata'))
