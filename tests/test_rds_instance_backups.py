"""Native instance retained backups preserve SQL data across deletion and recovery."""
import datetime
import json
import os
import sqlite3

import pytest

from test_discovered_logs import services, until
from test_rds import client, error
from test_rds_instances import postgres, sql
from test_rds_encryption import no_plaintext
from test_rds_discovered_network import count

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


def start(services, postgres, encrypted=False):
    args = ['--postgres-bin', str(postgres)]
    if encrypted:
        cryptfs = os.environ.get('AWS_MOCK_CACHE_CRYPTFS')
        if not cryptfs: pytest.skip('Set AWS_MOCK_CACHE_CRYPTFS; install gocryptfs and FUSE')
        args += ['--storage-cryptfs', cryptfs]
    process, url, state = services('rds', *args)
    return process, client(url), state


def create(api, name='application', **kwargs):
    options = dict(DBInstanceIdentifier=name, DBInstanceClass='db.t3.micro', Engine='postgres', EngineVersion='16',
        MasterUsername='developer', MasterUserPassword="local'pass\\word1", DBName='app', BackupRetentionPeriod=7)
    options.update(kwargs)
    return api.create_db_instance(**options)['DBInstance']


def restore(api, name='restored', **kwargs):
    api.restore_db_instance_to_point_in_time(TargetDBInstanceIdentifier=name, **kwargs)
    def ready():
        doc = api.describe_db_instances(DBInstanceIdentifier=name)['DBInstances'][0]
        assert doc['DBInstanceStatus'] != 'failed', doc
        return doc if doc['DBInstanceStatus'] == 'available' else None
    return until(ready, timeout=40)


def deleted(api, name='application'):
    until(lambda: all(doc['DBInstanceIdentifier'] != name for doc in api.describe_db_instances()['DBInstances']), timeout=40)


def retained(api, resource):
    return api.describe_db_instance_automated_backups(DbiResourceId=resource)['DBInstanceAutomatedBackups'][0]


def document(state, kind, name):
    with sqlite3.connect(state) as db:
        return json.loads(db.execute('SELECT document FROM rds_resources WHERE kind=? AND name=?', [kind, name]).fetchone()[0])


@pytest.mark.parametrize('encrypted', [False, True])
@pytest.mark.parametrize('final', [False, True])
def test_retained_backup_restore_after_deletion_name_reuse_and_restart(services, postgres, encrypted, final):
    process, api, state = start(services, postgres, encrypted)
    source = create(api, StorageEncrypted=encrypted, Tags=[{'Key':'owner','Value':'backup'}])
    resource = source['DbiResourceId']
    active = retained(api, resource)
    assert active['Status'] == 'active' and active['BackupRetentionPeriod'] == 7
    assert active['DBInstanceArn'] == source['DBInstanceArn']
    payload = 'retained-instance-data-9279ca'
    sql(postgres, source, state, f"CREATE TABLE saved(value text); INSERT INTO saved VALUES('{payload}'); CREATE ROLE extra; CREATE DATABASE other")
    error('InvalidDBInstanceAutomatedBackupState', api.delete_db_instance_automated_backup, DbiResourceId=resource)
    if final: api.stop_db_instance(DBInstanceIdentifier='application')
    api.delete_db_instance(DBInstanceIdentifier='application', DeleteAutomatedBackups=False,
        **({'FinalDBSnapshotIdentifier':'final'} if final else {'SkipFinalSnapshot':True}))
    deleted(api)
    backup = retained(api, resource)
    assert backup['Status'] == 'retained' and backup['Encrypted'] == encrypted
    assert backup['TagList'] == [{'Key':'owner','Value':'backup'}]
    assert 'Local' not in json.dumps(backup, default=str)
    assert api.describe_db_instance_automated_backups(DBInstanceAutomatedBackupsArn=backup['DBInstanceAutomatedBackupsArn'])['DBInstanceAutomatedBackups'] == [backup]
    assert api.describe_db_instance_automated_backups(Filters=[{'Name':'dbi-resource-id','Values':[resource]}])['DBInstanceAutomatedBackups'] == [backup]
    api.add_tags_to_resource(ResourceName=backup['DBInstanceAutomatedBackupsArn'], Tags=[{'Key':'recovery','Value':'retained'}])
    assert {'Key':'recovery','Value':'retained'} in api.list_tags_for_resource(ResourceName=backup['DBInstanceAutomatedBackupsArn'])['TagList']
    foreign = backup['DBInstanceAutomatedBackupsArn'].replace(':000000000000:', ':111122223333:')
    error('InvalidParameterValue', restore, api=api, SourceDBInstanceAutomatedBackupsArn=foreign, UseLatestRestorableTime=True)
    error('InvalidParameterValue', api.delete_db_instance_automated_backup, DBInstanceAutomatedBackupsArn=foreign)
    replacement = create(api, BackupRetentionPeriod=0)
    assert replacement['DbiResourceId'] != resource
    process.kill(); process.wait(timeout=15); start(services, postgres, encrypted)
    recovered = restore(api, SourceDBInstanceAutomatedBackupsArn=backup['DBInstanceAutomatedBackupsArn'], UseLatestRestorableTime=True)
    assert recovered['StorageEncrypted'] == encrypted and recovered['Endpoint'] != source['Endpoint']
    assert recovered['BackupRetentionPeriod'] == 7
    assert sql(postgres, recovered, state, "SELECT value FROM saved; SELECT count(*) FROM pg_roles WHERE rolname='extra'; SELECT count(*) FROM pg_database WHERE datname='other'") == payload+'\n1\n1'
    if encrypted: no_plaintext(state, payload.encode())
    api.delete_db_instance_automated_backup(DBInstanceAutomatedBackupsArn=backup['DBInstanceAutomatedBackupsArn'])
    error('DBInstanceAutomatedBackupNotFound', api.describe_db_instance_automated_backups, DbiResourceId=resource)
    assert sql(postgres, recovered, state, 'SELECT value FROM saved') == payload
    for name in ['application','restored']: api.delete_db_instance(DBInstanceIdentifier=name, SkipFinalSnapshot=True)
    if final: api.delete_db_snapshot(DBSnapshotIdentifier='final')
    assert not api.describe_db_instance_automated_backups()['DBInstanceAutomatedBackups']


def test_live_latest_copy_validation_and_backup_settings(services, postgres):
    _, api, state = start(services, postgres)
    for days in [-1, 36]: error('InvalidParameterValue', create, api=api, BackupRetentionPeriod=days)
    source = create(api, BackupRetentionPeriod=0)
    assert not api.describe_db_instance_automated_backups()['DBInstanceAutomatedBackups']
    error('InvalidDBInstanceState', restore, api=api, SourceDBInstanceIdentifier='application', UseLatestRestorableTime=True)
    source = api.modify_db_instance(DBInstanceIdentifier='application', BackupRetentionPeriod=7, ApplyImmediately=True)['DBInstance']
    assert source['BackupRetentionPeriod'] == 7
    sql(postgres, source, state, "CREATE TABLE saved(value text); INSERT INTO saved VALUES('captured')")
    error('InvalidParameterCombination', restore, api=api, SourceDBInstanceIdentifier='application')
    error('InvalidParameterValue', restore, api=api, SourceDBInstanceIdentifier='application', UseLatestRestorableTime=True, Engine='mysql')
    timestamp = datetime.datetime.now(datetime.timezone.utc)
    error('NotImplemented', restore, api=api, SourceDBInstanceIdentifier='application', RestoreTime=timestamp)
    error('InvalidParameterCombination', restore, api=api, SourceDBInstanceIdentifier='application', RestoreTime=timestamp, UseLatestRestorableTime=True)
    error('InvalidParameterValue', restore, api=api, SourceDBInstanceIdentifier='application', RestoreTime=timestamp+datetime.timedelta(days=1))
    for isolated in [client(api.meta.endpoint_url, region='eu-west-1'), client(api.meta.endpoint_url, account='111122223333')]:
        error('DBInstanceNotFound', restore, api=isolated, SourceDBInstanceIdentifier='application', UseLatestRestorableTime=True)
    recovered = restore(api, SourceDbiResourceId=source['DbiResourceId'], UseLatestRestorableTime=True, BackupRetentionPeriod=3)
    assert recovered['BackupRetentionPeriod'] == 3
    sql(postgres, source, state, "INSERT INTO saved VALUES('later')")
    assert sql(postgres, recovered, state, 'SELECT value FROM saved') == 'captured'
    until(lambda: count(state,'rds_resources',"kind='db-restore'") == 0)
    api.modify_db_instance(DBInstanceIdentifier='application', BackupRetentionPeriod=0, ApplyImmediately=True)
    assert [d['DBInstanceIdentifier'] for d in api.describe_db_instance_automated_backups()['DBInstanceAutomatedBackups']] == ['restored']
    for name in ['application','restored']: api.delete_db_instance(DBInstanceIdentifier=name, SkipFinalSnapshot=True)


@pytest.mark.parametrize('final', [False, True])
def test_backup_completion_failure_keeps_source_and_reuses_published_archive(services, postgres, final):
    process, api, state = start(services, postgres)
    source = create(api)
    sql(postgres, source, state, "CREATE TABLE saved(value text); INSERT INTO saved VALUES('captured')")
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_backup BEFORE UPDATE ON rds_resources WHEN NEW.kind='auto-backup' AND json_extract(NEW.document,'$.Status')='retained' BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    api.delete_db_instance(DBInstanceIdentifier='application', DeleteAutomatedBackups=False,
        **({'FinalDBSnapshotIdentifier':'final'} if final else {'SkipFinalSnapshot':True}))
    def published():
        doc = document(state, 'auto-backup', source['DbiResourceId'].lower())
        archive = state.with_suffix('.rds')/doc['Local']['Id']/'backup'
        return archive if archive.exists() else None
    archive = until(published)
    manifest = (archive/'backup_manifest').read_bytes()
    assert api.describe_db_instances()['DBInstances'][0]['DBInstanceStatus'] == 'deleting'
    sql(postgres, source, state, "INSERT INTO saved VALUES('later')")
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_backup')
    start(services, postgres); deleted(api)
    assert (archive/'backup_manifest').read_bytes() == manifest
    recovered = restore(api, SourceDbiResourceId=source['DbiResourceId'], UseLatestRestorableTime=True)
    assert sql(postgres, recovered, state, 'SELECT value FROM saved') == 'captured'
    api.delete_db_instance(DBInstanceIdentifier='restored', SkipFinalSnapshot=True)
    api.delete_db_instance_automated_backup(DbiResourceId=source['DbiResourceId'])
    if final: api.delete_db_snapshot(DBSnapshotIdentifier='final')


def test_backup_admission_failure_is_atomic_and_expiry_removes_archive(services, postgres):
    _, api, state = start(services, postgres)
    source = create(api)
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_delete BEFORE UPDATE ON rds_resources WHEN NEW.kind='db' AND json_extract(NEW.document,'$.DBInstanceStatus')='deleting' BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError', api.delete_db_instance, DBInstanceIdentifier='application', SkipFinalSnapshot=True, DeleteAutomatedBackups=False)
    assert api.describe_db_instances()['DBInstances'][0]['DBInstanceStatus'] == 'available'
    assert count(state,'rds_resources',"kind='auto-backup'") == 0
    assert sql(postgres, source, state, 'SELECT 42') == '42'
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_delete')
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True, DeleteAutomatedBackups=False); deleted(api)
    resource = source['DbiResourceId']
    doc = document(state,'auto-backup',resource.lower())
    archive = state.with_suffix('.rds')/doc['Local']['Id']/'backup'
    assert archive.exists()
    with sqlite3.connect(state) as db:
        db.execute("UPDATE rds_resources SET document=json_set(document,'$.RestoreWindow.LatestTime','2000-01-01T00:00:00Z') WHERE kind='auto-backup'")
    error('DBInstanceAutomatedBackupNotFound', api.describe_db_instance_automated_backups, DbiResourceId=resource)
    until(lambda: not archive.exists())
    assert count(state,'rds_resources',"kind='auto-backup'") == 0


@pytest.mark.parametrize('expired', [False, True])
def test_pending_restore_protects_backup_and_never_replays_published_sql(services, postgres, expired):
    process, api, state = start(services, postgres)
    source = create(api)
    sql(postgres, source, state, "CREATE TABLE saved(value text); INSERT INTO saved VALUES('backup')")
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True, DeleteAutomatedBackups=False); deleted(api)
    resource = source['DbiResourceId']
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_restored BEFORE UPDATE ON rds_resources WHEN NEW.kind='db' AND NEW.name='restored' AND json_extract(NEW.document,'$.DBInstanceStatus')='available' BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    restored = api.restore_db_instance_to_point_in_time(TargetDBInstanceIdentifier='restored', SourceDbiResourceId=resource, UseLatestRestorableTime=True)['DBInstance']
    doc = document(state, 'db', 'restored')
    log = state.with_suffix('.rds')/doc['Local']['Id']/'postgres.log'
    until(lambda: log.exists() and 'database system is ready to accept connections' in log.read_text())
    sql(postgres, restored, state, "INSERT INTO saved VALUES('new write')")
    error('InvalidDBInstanceAutomatedBackupState', api.delete_db_instance_automated_backup, DbiResourceId=resource)
    if expired:
        with sqlite3.connect(state) as db:
            db.execute("UPDATE rds_resources SET document=json_set(document,'$.RestoreWindow.LatestTime','2000-01-01T00:00:00Z') WHERE kind='auto-backup'")
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_restored')
    start(services, postgres)
    assert api.describe_db_instances()['DBInstances'][0]['DBInstanceStatus'] == 'available'
    assert sql(postgres, restored, state, 'SELECT value FROM saved ORDER BY value') == 'backup\nnew write'
    if expired: until(lambda: count(state,'rds_resources',"kind='auto-backup'") == 0)
    else: api.delete_db_instance_automated_backup(DbiResourceId=resource)
    api.delete_db_instance(DBInstanceIdentifier='restored', SkipFinalSnapshot=True)


@pytest.mark.parametrize('independent', [False, True])
def test_restore_uses_network_and_managed_credentials(emulator, services, postgres, independent):
    from test_rds_discovered_network import network, subnet_group
    from test_rds_rotation import credentials
    if independent:
        _, endpoint, ec2_state = services('ec2'); ec2 = client(endpoint, 'ec2')
        services('iam'); services('kms')
        _, endpoint, _ = services('secretsmanager'); secrets = client(endpoint, 'secretsmanager')
        _, api, state = start(services, postgres)
    else:
        _, endpoint, state = emulator('--postgres-bin',str(postgres))
        api = client(endpoint); ec2 = client(endpoint,'ec2'); secrets = client(endpoint,'secretsmanager'); ec2_state = state
    _, subnets, group = network(ec2); subnet_group(api, subnets[:2])
    source = api.create_db_instance(DBInstanceIdentifier='application', DBInstanceClass='db.t3.micro', Engine='postgres', EngineVersion='16',
        MasterUsername='developer', ManageMasterUserPassword=True, DBName='app', BackupRetentionPeriod=7,
        DBSubnetGroupName='database', VpcSecurityGroupIds=[group])['DBInstance']
    arn = source['MasterUserSecret']['SecretArn']; _, password = credentials(secrets, arn)
    sql(postgres, source, state, "CREATE TABLE saved(value text); INSERT INTO saved VALUES('network-managed')", password=password)
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True, DeleteAutomatedBackups=False); deleted(api)
    until(lambda: not secrets.list_secrets()['SecretList'])
    recovered = restore(api, SourceDbiResourceId=source['DbiResourceId'], UseLatestRestorableTime=True,
        DBSubnetGroupName='database', VpcSecurityGroupIds=[group], ManageMasterUserPassword=True)
    new_arn = recovered['MasterUserSecret']['SecretArn']; assert new_arn != arn
    _, password = credentials(secrets,new_arn)
    assert sql(postgres,recovered,state,'SELECT value FROM saved',password=password) == 'network-managed'
    assert recovered['DBSubnetGroup']['DBSubnetGroupName'] == 'database'
    api.delete_db_instance(DBInstanceIdentifier='restored', SkipFinalSnapshot=True)
    api.delete_db_instance_automated_backup(DbiResourceId=source['DbiResourceId'])
    until(lambda: count(ec2_state,'ec2_rds_networks','released=0') == 0)
    until(lambda: not secrets.list_secrets()['SecretList'])


def test_native_backup_default_and_snapshot_restore_inherit_retention(services, postgres):
    from test_rds_restore import restore as snapshot_restore
    _, api, state = start(services, postgres)
    source = api.create_db_instance(DBInstanceIdentifier='application', DBInstanceClass='db.t3.micro', Engine='postgres', EngineVersion='16',
        MasterUsername='developer', MasterUserPassword="local'pass\\word1", DBName='app')['DBInstance']
    assert source['BackupRetentionPeriod'] == 1
    api.modify_db_instance(DBInstanceIdentifier='application', BackupRetentionPeriod=7, ApplyImmediately=True)
    api.create_db_snapshot(DBInstanceIdentifier='application', DBSnapshotIdentifier='backup')
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    recovered = snapshot_restore(api)
    assert recovered['BackupRetentionPeriod'] == 7
    assert sql(postgres,recovered,state,'SELECT 42') == '42'
    api.delete_db_snapshot(DBSnapshotIdentifier='backup')
    api.delete_db_instance(DBInstanceIdentifier='restored', SkipFinalSnapshot=True)
