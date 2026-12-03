"""Connect using RDS-managed secret fields across creation, rotation and restore."""
import json
import os

import pytest

from test_discovered_logs import services, until
from test_rds import client
from test_rds_instances import postgres, sql
from test_rds_managed_password import create
from test_rds_restore import restore

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Set AWS_MOCK_TEST_RDS=1 for native PostgreSQL integration')


def connection(secrets, instance):
    arn = instance['MasterUserSecret']['SecretArn']
    payload = json.loads(secrets.get_secret_value(SecretId=arn)['SecretString'])
    assert set(payload) == {'username','password','engine','host','port','dbname','dbInstanceIdentifier'}
    assert payload['username'] == instance['MasterUsername']
    assert payload['engine'] == instance['Engine']
    assert payload['host'] == instance['Endpoint']['Address']
    assert payload['port'] == instance['Endpoint']['Port']
    assert payload['dbname'] == instance.get('DBName', '')
    assert payload['dbInstanceIdentifier'] == instance['DBInstanceIdentifier']
    return payload


def query(postgres, database, payload, statement):
    return sql(postgres, {'Endpoint':{'Address':payload['host'],'Port':payload['port']}}, database, statement, password=payload['password'], database=payload['dbname'] or 'postgres')


def ownership(secrets, instance):
    metadata = secrets.describe_secret(SecretId=instance['MasterUserSecret']['SecretArn'])
    assert metadata['Description'] == 'Managed RDS master user secret for '+instance['DBInstanceIdentifier']
    assert {tag['Key']:tag['Value'] for tag in metadata['Tags']} == {
        'aws:rds:primaryDBInstanceArn':instance['DBInstanceArn'], 'aws:secretsmanager:owningService':'rds'}
    assert [row['ARN'] for row in secrets.list_secrets(Filters=[{'Key':'tag-value','Values':[instance['DBInstanceArn']]}])['SecretList']] == [metadata['ARN']]


@pytest.mark.parametrize('independent', [False, True])
@pytest.mark.parametrize('named', [False, True])
def test_secret_connects_after_rotation_restore_and_management_changes(emulator, services, postgres, independent, named):
    if independent:
        services('kms'); _, se, _ = services('secretsmanager')
        process, endpoint, database = services('rds', '--postgres-bin', str(postgres))
        def restart():
            services.stop(); services('kms'); services('secretsmanager'); services('rds','--postgres-bin',str(postgres))
    else:
        process, endpoint, database = emulator('--postgres-bin', str(postgres))
        se = endpoint
        def restart():emulator.stop();emulator()
    api = client(endpoint); secrets = client(se, 'secretsmanager')
    instance = api.create_db_instance(DBInstanceIdentifier='managed', DBInstanceClass='db.t3.micro', Engine='postgres', EngineVersion='16', MasterUsername='developer', AllocatedStorage=20, BackupRetentionPeriod=0, ManageMasterUserPassword=True, **({'DBName':'app'} if named else {}))['DBInstance']
    if not named: assert 'DBName' not in instance
    first = connection(secrets, instance); ownership(secrets, instance)
    assert query(postgres, database, first, "CREATE TABLE saved(value text); INSERT INTO saved VALUES ('secret connection');") == ''
    api.modify_db_instance(DBInstanceIdentifier='managed', RotateMasterUserPassword=True, ApplyImmediately=True)
    second = connection(secrets, instance)
    assert second['password'] != first['password']
    assert {k:v for k,v in second.items() if k!='password'} == {k:v for k,v in first.items() if k!='password'}
    assert query(postgres, database, second, 'SELECT value FROM saved;') == 'secret connection'
    arn = instance['MasterUserSecret']['SecretArn']
    assert json.loads(secrets.get_secret_value(SecretId=arn, VersionStage='AWSPREVIOUS')['SecretString']) == first
    api.create_db_snapshot(DBSnapshotIdentifier='backup', DBInstanceIdentifier='managed')
    restored = restore(api, ManageMasterUserPassword=True)
    restored_payload = connection(secrets, restored); ownership(secrets, restored)
    assert restored_payload['port'] != second['port'] and restored_payload['password'] != second['password']
    assert query(postgres, database, restored_payload, 'SELECT value FROM saved;') == 'secret connection'
    restart()
    assert connection(secrets, instance) == second
    assert connection(secrets, restored) == restored_payload
    api.modify_db_instance(DBInstanceIdentifier='managed', ManageMasterUserPassword=False, MasterUserPassword='manual-password', ApplyImmediately=True)
    instance = api.modify_db_instance(DBInstanceIdentifier='managed', ManageMasterUserPassword=True, ApplyImmediately=True)['DBInstance']
    assert instance['MasterUserSecret']['SecretArn'] != arn
    enabled = connection(secrets, instance); ownership(secrets, instance)
    assert query(postgres, database, enabled, 'SELECT value FROM saved;') == 'secret connection'
    for name in ['managed','restored']: api.delete_db_instance(DBInstanceIdentifier=name, SkipFinalSnapshot=True)
    api.delete_db_snapshot(DBSnapshotIdentifier='backup')
    until(lambda: not secrets.list_secrets()['SecretList'])


@pytest.mark.parametrize('independent', [False, True])
def test_upgrade_preserves_old_version_and_adds_fields_on_rotation(emulator, services, postgres, monkeypatch, independent):
    if independent:
        latest_rds = os.environ['AWS_MOCK_RDS_BINARY']; latest_secrets = os.environ['AWS_MOCK_SECRETSMANAGER_BINARY']
        monkeypatch.setenv('AWS_MOCK_RDS_BINARY', os.environ['AWS_MOCK_RDS_OLD_BINARY'])
        monkeypatch.setenv('AWS_MOCK_SECRETSMANAGER_BINARY', os.environ['AWS_MOCK_SECRETSMANAGER_OLD_BINARY'])
        services('kms'); _, se, _ = services('secretsmanager'); _, endpoint, database = services('rds','--postgres-bin',str(postgres))
    else:
        process, endpoint, database = emulator('--postgres-bin',str(postgres),executable=os.environ['AWS_MOCK_RDS_OLD_COMBINED_BINARY'])
        se = endpoint
    api = client(endpoint); secrets = client(se,'secretsmanager'); instance = create(api)
    arn = instance['MasterUserSecret']['SecretArn']
    old = secrets.get_secret_value(SecretId=arn)
    old_payload = json.loads(old['SecretString']); assert set(old_payload)=={'username','password'}
    if independent:
        services.stop(); monkeypatch.setenv('AWS_MOCK_RDS_BINARY',latest_rds); monkeypatch.setenv('AWS_MOCK_SECRETSMANAGER_BINARY',latest_secrets)
        services('kms');services('secretsmanager');services('rds','--postgres-bin',str(postgres))
    else:
        process.kill();process.wait(timeout=15);emulator()
    assert secrets.get_secret_value(SecretId=arn)['SecretString']==old['SecretString']
    api.modify_db_instance(DBInstanceIdentifier='managed',RotateMasterUserPassword=True,ApplyImmediately=True)
    upgraded = connection(secrets, instance)
    assert upgraded['password'] != old_payload['password']
    assert query(postgres,database,upgraded,'SELECT 42;')=='42'
    previous = secrets.get_secret_value(SecretId=arn,VersionStage='AWSPREVIOUS')
    assert previous['VersionId']==old['VersionId'] and previous['SecretString']==old['SecretString']
    api.delete_db_instance(DBInstanceIdentifier='managed',SkipFinalSnapshot=True)


def test_invalid_connection_metadata_cannot_create_credentials(services):
    import uuid
    from test_rds_discovered_credentials import secret_ipc
    services('kms'); _, endpoint, _ = services('secretsmanager')
    secrets = client(endpoint,'secretsmanager'); kms = client(services.endpoints['kms'],'kms')
    keys = kms.list_keys()['Keys']
    fields = {'engine':'postgres','host':'127.0.0.1','port':5432,'dbname':'app','dbInstanceIdentifier':'managed'}
    request = {'Token':str(uuid.uuid4()),'VersionId':str(uuid.uuid4()),'ResourceId':'db-'+uuid.uuid4().hex.upper(),'Owner':'arn:aws:rds:us-east-1:000000000000:db:managed','Username':'developer','Connection':fields}
    for change in [{'engine':'mysql'},{'host':''},{'port':0},{'port':65536},{'dbname':False},{'dbInstanceIdentifier':'another'},{'password':'must-not-be-stored'}]:
        response = secret_ipc(endpoint,'AcquireRdsSecret',dict(request,Connection=dict(fields,**change)))
        assert response.status_code == 400, response.text
    assert secrets.list_secrets()['SecretList']==[]
    assert kms.list_keys()['Keys']==keys
    first = secret_ipc(endpoint,'AcquireRdsSecret',request)
    assert first.status_code == 200, first.text
    response = secret_ipc(endpoint,'AcquireRdsSecret',dict(request,Connection=dict(fields,port=5433)))
    assert response.status_code == 400 and 'IdempotentParameterMismatch' in response.text
    assert secret_ipc(endpoint,'AcquireRdsSecret',request).json()==first.json()
    assert secret_ipc(endpoint,'ReleaseRdsSecret',{'Token':request['Token']}).status_code==200
