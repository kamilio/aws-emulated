import json
import os
import shutil
import sqlite3
import time
from pathlib import Path

import pytest
from test_rds import client, error, create_parameters
from test_rds_instances import postgres, create, sql
from test_rds_snapshots import start, archive, document

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Set AWS_MOCK_TEST_RDS=1 for native PostgreSQL integration')


def restore(api, name='restored', snapshot='backup', expected='available', **kwargs):
    doc = api.restore_db_instance_from_db_snapshot(DBInstanceIdentifier=name, DBSnapshotIdentifier=snapshot, **kwargs)['DBInstance']
    assert doc['DBInstanceStatus'] == 'creating'
    deadline = time.monotonic()+60
    while True:
        doc = api.describe_db_instances(DBInstanceIdentifier=name)['DBInstances'][0]
        if doc['DBInstanceStatus'] == expected and (not kwargs.get('ManageMasterUserPassword') or doc.get('MasterUserSecret',{}).get('SecretStatus') == 'active'):
            return doc
        assert doc['DBInstanceStatus'] != 'failed' and time.monotonic() < deadline, doc
        time.sleep(.1)


def saved_instance(state, name):
    with sqlite3.connect(state) as db:
        return json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='db' AND name=?", [name]).fetchone()[0])


def change_instance(state, name, change):
    with sqlite3.connect(state) as db:
        doc = json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='db' AND name=?", [name]).fetchone()[0])
        change(doc)
        db.execute("UPDATE rds_resources SET document=? WHERE kind='db' AND name=?", [json.dumps(doc),name])


def test_native_restore_preserves_sql_credentials_and_independent_runtime(emulator, postgres):
    process, endpoint, state = start(emulator, postgres); api = client(endpoint)
    create_parameters(api, 'source-settings')
    api.modify_db_parameter_group(DBParameterGroupName='source-settings', Parameters=[{'ParameterName':'max_connections','ParameterValue':'42','ApplyMethod':'pending-reboot'}])
    source = create(api, DBParameterGroupName='source-settings', Tags=[{'Key':'owner','Value':'instance'}])
    api.modify_db_instance(DBInstanceIdentifier='application', DBInstanceClass='db.t3.small', ApplyImmediately=True)
    sql(postgres, source, state, "CREATE TABLE saved (id serial PRIMARY KEY, value bytea); INSERT INTO saved(value) VALUES (decode(repeat('00ff',65536),'hex')); CREATE ROLE saved_role; CREATE DATABASE other;")
    snap = api.create_db_snapshot(DBSnapshotIdentifier='backup', DBInstanceIdentifier='application', Tags=[{'Key':'owner','Value':'snapshot'}])['DBSnapshot']
    sql(postgres, source, state, 'TRUNCATE saved; DROP ROLE saved_role; DROP DATABASE other;')
    api.modify_db_instance(DBInstanceIdentifier='application', MasterUserPassword='source-rotated-password', ApplyImmediately=True)
    restored = restore(api, snapshot=snap['DBSnapshotArn'], DBName='ignored')
    assert restored['DBName'] == 'app' and restored['DBInstanceClass'] == 'db.t3.small'
    assert restored['DbiResourceId'] != source['DbiResourceId'] and restored['Endpoint'] != source['Endpoint']
    assert restored['TagList'] == [{'Key':'owner','Value':'instance'}]
    assert restored['DBParameterGroups'] == [{'DBParameterGroupName':'default.postgres16','ParameterApplyStatus':'in-sync'}]
    assert 'MasterUserSecret' not in restored
    assert sql(postgres, restored, state, "SELECT count(*), sum(octet_length(value)) FROM saved; SELECT last_value FROM saved_id_seq; SELECT count(*) FROM pg_roles WHERE rolname='saved_role'; SELECT count(*) FROM pg_database WHERE datname='other'; SHOW max_connections;") == '1|131072\n1\n1\n1\n100'
    assert 'password authentication failed' in sql(postgres, restored, state, 'SELECT 1;', password='source-rotated-password', success=False)
    assert sql(postgres, source, state, 'SELECT count(*) FROM saved;', password='source-rotated-password') == '0'
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    api.delete_db_parameter_group(DBParameterGroupName='source-settings')
    api.delete_db_snapshot(DBSnapshotIdentifier='backup')
    sql(postgres, restored, state, "INSERT INTO saved(value) VALUES ('after-restore');")
    api.modify_db_instance(DBInstanceIdentifier='restored', MasterUserPassword='restored-rotated-password', ApplyImmediately=True)
    process.kill(); process.wait(timeout=15); start(emulator, postgres)
    assert api.describe_db_instances(DBInstanceIdentifier='restored')['DBInstances'][0]['Endpoint'] == restored['Endpoint']
    assert sql(postgres, restored, state, 'SELECT count(*) FROM saved;', password='restored-rotated-password') == '2'
    api.stop_db_instance(DBInstanceIdentifier='restored'); api.start_db_instance(DBInstanceIdentifier='restored')
    assert sql(postgres, restored, state, 'SELECT count(*) FROM saved;', password='restored-rotated-password') == '2'
    api.delete_db_instance(DBInstanceIdentifier='restored', SkipFinalSnapshot=True)
    assert not list(state.with_suffix('.rds').glob('*/pgdata'))


def test_restore_validation_metadata_and_older_snapshots(emulator, postgres):
    process, endpoint, state = start(emulator, postgres); api = client(endpoint)
    source = create(api); api.create_db_snapshot(DBSnapshotIdentifier='backup', DBInstanceIdentifier='application', Tags=[{'Key':'owner','Value':'backup'}])
    error('DBSnapshotNotFound', restore, api=api, snapshot='missing')
    error('DBInstanceAlreadyExists', restore, api=api, name='application')
    error('InvalidParameterValue', restore, api=api, name='bad--name')
    error('InvalidParameterValue', restore, api=api, AllocatedStorage=19)
    error('InvalidParameterValue', restore, api=api, MultiAZ=True, AvailabilityZone='us-east-1a')
    error('InvalidParameterValue', restore, api=api, Engine='mysql')
    error('DBParameterGroupNotFound', restore, api=api, DBParameterGroupName='missing')
    error('DBSnapshotNotFound', restore, api=client(endpoint, region='eu-west-1'))
    error('DBSnapshotNotFound', restore, api=client(endpoint, account='111111111111'))
    error('InvalidParameterCombination', api.restore_db_instance_from_db_snapshot, DBInstanceIdentifier='missing')
    assert len(api.describe_db_instances()['DBInstances']) == 1
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    create_parameters(api, 'restored-settings')
    api.modify_db_parameter_group(DBParameterGroupName='restored-settings', Parameters=[{'ParameterName':'max_connections','ParameterValue':'64','ApplyMethod':'pending-reboot'}])
    restored = restore(api, DBInstanceClass='db.t3.large', AllocatedStorage=30, StorageType='gp3', DBParameterGroupName='restored-settings')
    assert restored['AllocatedStorage'] == 30 and restored['StorageType'] == 'gp3'
    assert restored['TagList'] == [{'Key':'owner','Value':'backup'}]
    assert sql(postgres, restored, state, 'SHOW max_connections;') == '64'
    api.delete_db_instance(DBInstanceIdentifier='restored', SkipFinalSnapshot=True)
    api.delete_db_parameter_group(DBParameterGroupName='restored-settings')
    process.kill(); process.wait(timeout=15)
    # Snapshots captured before restore support did not retain class or DBName metadata.
    with sqlite3.connect(state) as db:
        doc = document(state, 'backup'); doc['Local'].pop('DBName'); doc['Local'].pop('DBInstanceClass')
        db.execute("UPDATE rds_resources SET document=? WHERE kind='snapshot'", [json.dumps(doc)])
    start(emulator, postgres)
    error('InvalidParameterValue', restore, api=api)
    restored = restore(api, DBInstanceClass='db.t3.micro', Tags=[{'Key':'owner','Value':'explicit'}])
    assert 'DBName' not in restored and restored['TagList'] == [{'Key':'owner','Value':'explicit'}]
    assert sql(postgres, restored, state, 'SELECT current_database();') == 'app'
    api.delete_db_instance(DBInstanceIdentifier='restored', SkipFinalSnapshot=True); api.delete_db_snapshot(DBSnapshotIdentifier='backup')


def test_restore_corruption_protects_snapshot_and_missing_data_never_reseeds(emulator, postgres):
    process, endpoint, state = start(emulator, postgres); api = client(endpoint)
    source = create(api)
    sql(postgres, source, state, "CREATE TABLE saved (value text); INSERT INTO saved VALUES ('before');")
    api.create_db_snapshot(DBSnapshotIdentifier='backup', DBInstanceIdentifier='application')
    backup = archive(state,'backup'); control = (backup/'global/pg_control').read_bytes()
    (backup/'global/pg_control').write_bytes(b'broken')
    restore(api, expected='failed')
    assert api.describe_db_instances(DBInstanceIdentifier='restored')['DBInstances'][0]['DBInstanceStatus'] == 'failed'
    error('InvalidDBSnapshotState', api.delete_db_snapshot, DBSnapshotIdentifier='backup')
    assert sql(postgres, source, state, 'SELECT value FROM saved;') == 'before'
    api.delete_db_instance(DBInstanceIdentifier='restored', SkipFinalSnapshot=True)
    (backup/'global/pg_control').write_bytes(control)
    restored = restore(api)
    sql(postgres, restored, state, "UPDATE saved SET value='after';")
    process.kill(); process.wait(timeout=15)
    snapshot_id = document(state,'backup')['Local']['Id']
    def interrupted(doc):
        doc['DBInstanceStatus'] = 'creating'
        doc['Local'].update(Initialized=False, RestoreSnapshotId=snapshot_id)
    change_instance(state, 'restored', interrupted)
    process, _, _ = start(emulator, postgres)
    assert sql(postgres, restored, state, 'SELECT value FROM saved;') == 'after'
    api.stop_db_instance(DBInstanceIdentifier='restored')
    data = state.with_suffix('.rds')/saved_instance(state,'restored')['Local']['Id']/'pgdata'
    shutil.rmtree(data)
    error('InternalError', api.start_db_instance, DBInstanceIdentifier='restored')
    assert not data.exists()
    api.delete_db_instance(DBInstanceIdentifier='restored', SkipFinalSnapshot=True)
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    api.delete_db_snapshot(DBSnapshotIdentifier='backup')


def test_unpublished_restore_recovers_without_empty_database(emulator, postgres):
    process, endpoint, state = start(emulator, postgres); api = client(endpoint)
    source = create(api)
    sql(postgres, source, state, "CREATE TABLE saved (value text); INSERT INTO saved VALUES ('snapshot');")
    api.create_db_snapshot(DBSnapshotIdentifier='backup', DBInstanceIdentifier='application')
    restored = restore(api)
    process.kill(); process.wait(timeout=15)
    doc = saved_instance(state,'restored'); directory = state.with_suffix('.rds')/doc['Local']['Id']
    shutil.rmtree(directory/'pgdata')
    (directory/'restore.partial').mkdir(); (directory/'restore.partial'/'incomplete').write_text('partial copy')
    snapshot_id = document(state,'backup')['Local']['Id']
    def interrupted(doc):
        doc['DBInstanceStatus'] = 'creating'; doc['Local'].update(Initialized=False, RestoreSnapshotId=snapshot_id)
    change_instance(state,'restored',interrupted)
    start(emulator, postgres)
    assert sql(postgres, restored, state, 'SELECT value FROM saved;') == 'snapshot'
    assert not (directory/'restore.partial').exists()
    api.delete_db_snapshot(DBSnapshotIdentifier='backup')
    for name in ['application','restored']: api.delete_db_instance(DBInstanceIdentifier=name, SkipFinalSnapshot=True)


def test_managed_restore_creates_independent_encrypted_secret_and_survives_module_removal(emulator, postgres):
    process, endpoint, state = start(emulator, postgres); api = client(endpoint)
    secrets = client(endpoint, 'secretsmanager'); kms = client(endpoint, 'kms')
    source = api.create_db_instance(DBInstanceIdentifier='application', DBInstanceClass='db.t3.micro', Engine='postgres', EngineVersion='16', MasterUsername='developer', ManageMasterUserPassword=True, DBName='app', AllocatedStorage=20, BackupRetentionPeriod=0)['DBInstance']
    source_secret = source['MasterUserSecret']['SecretArn']
    original_password = json.loads(secrets.get_secret_value(SecretId=source_secret)['SecretString'])['password']
    sql(postgres, source, state, "CREATE TABLE saved (value text); INSERT INTO saved VALUES ('managed source');", password=original_password)
    api.create_db_snapshot(DBSnapshotIdentifier='backup', DBInstanceIdentifier='application')
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    unmanaged = restore(api, name='unmanaged')
    assert 'MasterUserSecret' not in unmanaged
    assert sql(postgres, unmanaged, state, 'SELECT value FROM saved;', password=original_password) == 'managed source'
    key = kms.create_key()['KeyMetadata']['KeyId']; kms.disable_key(KeyId=key)
    error('EncryptionFailure', restore, api=api, ManageMasterUserPassword=True, MasterUserSecretKmsKeyId=key)
    assert len(api.describe_db_instances()['DBInstances']) == 1
    assert not secrets.list_secrets()['SecretList']
    kms.enable_key(KeyId=key)
    restored = restore(api, ManageMasterUserPassword=True, MasterUserSecretKmsKeyId=key)
    secret = restored['MasterUserSecret']['SecretArn']
    assert secret != source_secret and restored['MasterUserSecret']['SecretStatus'] == 'active'
    password = json.loads(secrets.get_secret_value(SecretId=secret)['SecretString'])['password']
    assert password != original_password
    assert sql(postgres, restored, state, 'SELECT value FROM saved;', password=password) == 'managed source'
    assert 'password authentication failed' in sql(postgres, restored, state, 'SELECT 1;', password=original_password, success=False)
    assert sql(postgres, unmanaged, state, 'SELECT value FROM saved;', password=original_password) == 'managed source'
    assert password.encode() not in state.read_bytes()
    assert not list(state.with_suffix('.rds').glob('*/bootstrap.sql'))
    process.kill(); process.wait(timeout=15)
    reduced = os.environ.get('AWS_MOCK_RDS_ONLY_BINARY')
    if reduced:
        emulator('--postgres-bin', str(postgres), executable=reduced)
        error('NotImplemented', restore, api=api, name='unsupported', ManageMasterUserPassword=True)
    else:
        start(emulator, postgres)
    assert sql(postgres, restored, state, 'SELECT value FROM saved;', password=password) == 'managed source'
    api.delete_db_snapshot(DBSnapshotIdentifier='backup')
    for name in ['unmanaged','restored']: api.delete_db_instance(DBInstanceIdentifier=name, SkipFinalSnapshot=True)
    with sqlite3.connect(state) as db: assert db.execute('SELECT count(*) FROM secrets').fetchone()[0] == 0


def test_restore_network_dependencies_use_new_instance_and_survive_restart(emulator, postgres):
    process, endpoint, state = start(emulator, postgres); api = client(endpoint); ec2 = client(endpoint,'ec2')
    vpc = ec2.create_vpc(CidrBlock='10.93.0.0/16')['Vpc']['VpcId']
    subnets = [ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.93.{i}.0/24', AvailabilityZone=f'us-east-1{az}')['Subnet']['SubnetId'] for i,az in enumerate(['a','b'])]
    group = ec2.create_security_group(GroupName='restored', Description='Restored SQL', VpcId=vpc)['GroupId']
    api.create_db_subnet_group(DBSubnetGroupName='restored', DBSubnetGroupDescription='Restored SQL', SubnetIds=subnets)
    source = create(api); api.create_db_snapshot(DBSnapshotIdentifier='backup',DBInstanceIdentifier='application')
    error('InvalidParameterValue', restore, api=api, DBSubnetGroupName='restored', AvailabilityZone='us-east-1c')
    restored = restore(api, DBSubnetGroupName='restored', VpcSecurityGroupIds=[group], AvailabilityZone='us-east-1b')
    assert restored['AvailabilityZone'] == 'us-east-1b' and restored['DBSubnetGroup']['VpcId'] == vpc
    process.kill(); process.wait(timeout=15); start(emulator,postgres)
    assert sql(postgres,restored,state,'SELECT 42;') == '42'
    error('DependencyViolation',ec2.delete_subnet,SubnetId=subnets[0])
    error('DependencyViolation',ec2.delete_security_group,GroupId=group)
    api.delete_db_snapshot(DBSnapshotIdentifier='backup')
    for name in ['application','restored']: api.delete_db_instance(DBInstanceIdentifier=name,SkipFinalSnapshot=True)
    api.delete_db_subnet_group(DBSubnetGroupName='restored');ec2.delete_security_group(GroupId=group)
    for subnet in subnets: ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=vpc)


def test_managed_restore_recovers_same_pending_password_after_commit_failure(emulator, postgres):
    process, endpoint, state = start(emulator,postgres);api=client(endpoint);secrets=client(endpoint,'secretsmanager')
    source=create(api)
    sql(postgres,source,state,"CREATE TABLE saved (value text); INSERT INTO saved VALUES ('snapshot');")
    api.create_db_snapshot(DBSnapshotIdentifier='backup',DBInstanceIdentifier='application')
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_restore_finish BEFORE UPDATE ON rds_resources WHEN json_extract(OLD.document,'$.Local.PendingSecretVersion') IS NOT NULL AND json_extract(NEW.document,'$.Local.PendingSecretVersion') IS NULL BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    api.restore_db_instance_from_db_snapshot(DBInstanceIdentifier='restored',DBSnapshotIdentifier='backup',ManageMasterUserPassword=True)
    deadline=time.monotonic()+60
    while True:
        restored=api.describe_db_instances(DBInstanceIdentifier='restored')['DBInstances'][0]
        if restored['DBInstanceStatus']=='available' and restored['MasterUserSecret']['SecretStatus']=='rotating': break
        assert time.monotonic()<deadline,restored
        time.sleep(.1)
    arn=restored['MasterUserSecret']['SecretArn']
    error('ResourceNotFoundException',secrets.get_secret_value,SecretId=arn)
    pending=secrets.get_secret_value(SecretId=arn,VersionStage='AWSPENDING')
    password=json.loads(pending['SecretString'])['password']
    assert sql(postgres,restored,state,'SELECT value FROM saved;',password=password)=='snapshot'
    sql(postgres,restored,state,"INSERT INTO saved VALUES ('after restore');",password=password)
    api.delete_db_snapshot(DBSnapshotIdentifier='backup')
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_restore_finish')
    start(emulator,postgres)
    current=secrets.get_secret_value(SecretId=arn)
    assert current['VersionId']==pending['VersionId'] and current['SecretString']==pending['SecretString']
    assert api.describe_db_instances(DBInstanceIdentifier='restored')['DBInstances'][0]['MasterUserSecret']['SecretStatus']=='active'
    assert sql(postgres,restored,state,'SELECT count(*) FROM saved;',password=password)=='2'
    for name in ['application','restored']: api.delete_db_instance(DBInstanceIdentifier=name,SkipFinalSnapshot=True)


def test_restore_returns_and_remains_readable_during_slow_native_verification(emulator, postgres, tmp_path):
    process,endpoint,state=start(emulator,postgres);api=client(endpoint)
    source=create(api);api.create_db_snapshot(DBSnapshotIdentifier='backup',DBInstanceIdentifier='application')
    process.kill();process.wait(timeout=15)
    tools=tmp_path/'tools';tools.mkdir();marker=tmp_path/'verifying'
    for tool in postgres.iterdir():
        path=tools/tool.name
        delay="from pathlib import Path\nimport time\nif Path(sys.argv[-1]).name=='backup':\n Path("+repr(str(marker))+").touch()\n time.sleep(12)\n" if tool.name=='pg_verifybackup' else ''
        path.write_text('#!/usr/bin/env python3\nimport os,sys\n'+delay+'os.execv('+repr(str(tool))+', ['+repr(str(tool))+', *sys.argv[1:]])\n');path.chmod(0o755)
    start(emulator,tools)
    before=time.monotonic()
    doc=api.restore_db_instance_from_db_snapshot(DBInstanceIdentifier='restored',DBSnapshotIdentifier='backup')['DBInstance']
    assert doc['DBInstanceStatus']=='creating' and time.monotonic()-before<3
    deadline=time.monotonic()+15
    while not marker.exists():
        assert time.monotonic()<deadline
        time.sleep(.05)
    before=time.monotonic()
    assert api.describe_db_instances(DBInstanceIdentifier='restored')['DBInstances'][0]['DBInstanceStatus']=='creating'
    assert api.describe_db_instances(DBInstanceIdentifier='application')['DBInstances'][0]['DBInstanceStatus']=='available'
    assert api.describe_db_snapshots()['DBSnapshots'][0]['Status']=='available'
    assert time.monotonic()-before<3
    deadline=time.monotonic()+45
    while True:
        doc=api.describe_db_instances(DBInstanceIdentifier='restored')['DBInstances'][0]
        if doc['DBInstanceStatus']=='available': break
        assert doc['DBInstanceStatus']=='creating' and time.monotonic()<deadline,doc
        time.sleep(.1)
    assert sql(postgres,doc,state,'SELECT 42;')=='42'
    api.delete_db_snapshot(DBSnapshotIdentifier='backup')
    for name in ['application','restored']: api.delete_db_instance(DBInstanceIdentifier=name,SkipFinalSnapshot=True)


def test_postgres_database_names_with_underscores_survive_snapshot_restore(emulator,postgres):
    _,endpoint,state=start(emulator,postgres);api=client(endpoint)
    for name in ['_app','app-data','app.data']:
        error('InvalidParameterValue',create,api=api,database=name)
    source=create(api,database='app_data')
    assert source['DBName']=='app_data'
    sql(postgres,source,state,"CREATE TABLE saved (value text); INSERT INTO saved VALUES ('underscores');",database='app_data')
    api.create_db_snapshot(DBSnapshotIdentifier='backup',DBInstanceIdentifier='application')
    api.delete_db_instance(DBInstanceIdentifier='application',SkipFinalSnapshot=True)
    restored=restore(api)
    assert restored['DBName']=='app_data'
    assert sql(postgres,restored,state,'SELECT value FROM saved;',database='app_data')=='underscores'
    api.delete_db_snapshot(DBSnapshotIdentifier='backup')
    api.delete_db_instance(DBInstanceIdentifier='restored',SkipFinalSnapshot=True)
