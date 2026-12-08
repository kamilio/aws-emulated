"""Native Aurora retained backups and historical point-in-time recovery."""
import datetime
import json
import os
import sqlite3

import pytest
from test_discovered_logs import services, until
from test_rds import client, error
from test_rds_clusters import sql
from test_rds_instances import postgres
from test_rds_cluster_final_snapshot import wait_deleted
from test_rds_cluster_snapshots import document, restore as snapshot_restore
from test_rds_discovered_network import count

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


def create(api, name='application', **kwargs):
    return api.create_db_cluster(DBClusterIdentifier=name, Engine='aurora-postgresql', EngineVersion='16',
        MasterUsername='developer', MasterUserPassword="local'pass\\word1", DatabaseName='app', **kwargs)['DBCluster']


def restore(api, name='restored', **kwargs):
    api.restore_db_cluster_to_point_in_time(DBClusterIdentifier=name, **kwargs)
    def ready():
        cluster = api.describe_db_clusters(DBClusterIdentifier=name)['DBClusters'][0]
        assert cluster['Status'] != 'failed', cluster
        return cluster if cluster['Status'] == 'available' else None
    return until(ready, timeout=40)


def retained(api, resource):
    return api.describe_db_cluster_automated_backups(DbClusterResourceId=resource)['DBClusterAutomatedBackups'][0]


@pytest.mark.parametrize('stopped', [False, True])
@pytest.mark.parametrize('final', [False, True])
def test_retained_backup_restores_real_data_after_source_deletion_and_name_reuse(services, postgres, stopped, final):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    source = create(api, BackupRetentionPeriod=7, Tags=[{'Key':'Owner','Value':'backup'}])
    resource = source['DbClusterResourceId']
    assert source['BackupRetentionPeriod'] == 7 and source['LatestRestorableTime'] >= source['EarliestRestorableTime']
    sql(postgres, source, state, "CREATE TABLE saved(value bytea); INSERT INTO saved VALUES(decode(repeat('00ff',32768),'hex')); CREATE DATABASE other; CREATE ROLE extra")
    assert api.describe_db_cluster_automated_backups()['DBClusterAutomatedBackups'] == []
    error('InvalidDBClusterAutomatedBackupStateFault', api.delete_db_cluster_automated_backup, DbClusterResourceId=resource)
    if stopped: api.stop_db_cluster(DBClusterIdentifier='application')
    api.delete_db_cluster(DBClusterIdentifier='application', DeleteAutomatedBackups=False,
        **({'FinalDBSnapshotIdentifier':'final'} if final else {'SkipFinalSnapshot':True}))
    wait_deleted(api)
    backup = retained(api, resource)
    assert backup['Status'] == 'retained' and backup['BackupRetentionPeriod'] == 7
    assert backup['DBClusterArn'] == source['DBClusterArn'] and backup['TagList'] == [{'Key':'Owner','Value':'backup'}]
    assert 'Local' not in json.dumps(backup, default=str)
    replacement = create(api)
    assert replacement['DbClusterResourceId'] != resource and replacement['BackupRetentionPeriod'] == 1
    process.kill(); process.wait(timeout=15); services('rds', '--postgres-bin', str(postgres))
    restored = restore(api, SourceDbClusterResourceId=resource, UseLatestRestorableTime=True)
    assert restored['DbClusterResourceId'] != resource
    assert restored['Endpoint'] != source['Endpoint'] and restored['Port'] == source['Port'] == 5432
    assert sql(postgres, restored, state, "SELECT octet_length(value) FROM saved; SELECT count(*) FROM pg_database WHERE datname='other'; SELECT count(*) FROM pg_roles WHERE rolname='extra'") == '65536\n1\n1'
    assert api.delete_db_cluster_automated_backup(DbClusterResourceId=resource)['DBClusterAutomatedBackup']['Status'] == 'deleting'
    error('DBClusterAutomatedBackupNotFoundFault', api.describe_db_cluster_automated_backups, DbClusterResourceId=resource)
    if final:
        copied = snapshot_restore(api, name='from-final', source='final')
        assert sql(postgres, copied, state, 'SELECT octet_length(value) FROM saved') == '65536'
        api.delete_db_cluster(DBClusterIdentifier='from-final', SkipFinalSnapshot=True)
        api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='final')
    for name in ['application','restored']: api.delete_db_cluster(DBClusterIdentifier=name, SkipFinalSnapshot=True)
    assert not api.describe_db_cluster_automated_backups()['DBClusterAutomatedBackups']
    assert not list(state.with_suffix('.rds').glob('*/backup'))


def test_live_point_in_time_copy_validation_scope_and_expiration(services, postgres):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    source = create(api)
    sql(postgres, source, state, "CREATE TABLE saved(value text); INSERT INTO saved VALUES('first')")
    timestamp = datetime.datetime.now(datetime.timezone.utc)
    sql(postgres, source, state, "INSERT INTO saved VALUES('second')")
    # Both restore types recover the requested historical state.
    restored = restore(api, SourceDBClusterIdentifier=source['DBClusterArn'], RestoreToTime=timestamp, RestoreType='copy-on-write')
    assert sql(postgres, restored, state, 'SELECT value FROM saved ORDER BY value') == 'first'
    until(lambda: count(state, 'rds_resources', "kind='cluster-restore'") == 0)
    error('InvalidParameterCombination', api.restore_db_cluster_to_point_in_time, DBClusterIdentifier='bad', SourceDBClusterIdentifier='application')
    error('InvalidParameterCombination', api.restore_db_cluster_to_point_in_time, DBClusterIdentifier='bad', SourceDBClusterIdentifier='application', SourceDbClusterResourceId=source['DbClusterResourceId'], UseLatestRestorableTime=True)
    error('InvalidParameterValue', api.restore_db_cluster_to_point_in_time, DBClusterIdentifier='bad', SourceDBClusterIdentifier='application', RestoreToTime=timestamp+datetime.timedelta(days=1))
    error('InvalidParameterValue', api.modify_db_cluster, DBClusterIdentifier='application', BackupRetentionPeriod=36)
    for isolated in [client(endpoint, account='111122223333'), client(endpoint, region='eu-west-1')]:
        error('DBClusterNotFoundFault', isolated.restore_db_cluster_to_point_in_time, DBClusterIdentifier='bad', SourceDBClusterIdentifier='application', UseLatestRestorableTime=True)
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True, DeleteAutomatedBackups=False); wait_deleted(api)
    resource = source['DbClusterResourceId']; backup = retained(api, resource)
    assert api.describe_db_cluster_automated_backups(Filters=[{'Name':'db-cluster-resource-id','Values':[backup['DBClusterAutomatedBackupsArn']]}])['DBClusterAutomatedBackups'] == [backup]
    with sqlite3.connect(state) as db:
        db.execute("UPDATE rds_resources SET document=json_set(document,'$.RestoreWindow.LatestTime','2000-01-01T00:00:00Z') WHERE kind='cluster-auto-backup'")
    assert not api.describe_db_cluster_automated_backups()['DBClusterAutomatedBackups']
    until(lambda: count(state, 'rds_resources', "kind='cluster-auto-backup'") == 0)
    api.delete_db_cluster(DBClusterIdentifier='restored', SkipFinalSnapshot=True)


@pytest.mark.parametrize('final', [False, True])
def test_failed_backup_checkpoint_keeps_source_and_reuses_published_archive(services, postgres, final):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    source = create(api)
    sql(postgres, source, state, "CREATE TABLE saved(value text); INSERT INTO saved VALUES('captured')")
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_backup BEFORE UPDATE ON rds_resources WHEN NEW.kind='cluster-auto-backup' AND json_extract(NEW.document,'$.Status')='retained' BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    api.delete_db_cluster(DBClusterIdentifier='application', DeleteAutomatedBackups=False,
        **({'FinalDBSnapshotIdentifier':'final'} if final else {'SkipFinalSnapshot':True}))
    def published():
        doc = document(state, 'cluster-auto-backup', source['DbClusterResourceId'].lower())
        archive = state.with_suffix('.rds')/doc['Local']['Id']/'backup'
        return archive if archive.exists() else None
    archive = until(published)
    marker = (archive/'backup_manifest').read_bytes()
    assert api.describe_db_clusters()['DBClusters'][0]['Status'] == 'deleting'
    assert not api.describe_db_cluster_automated_backups()['DBClusterAutomatedBackups']
    sql(postgres, source, state, "INSERT INTO saved VALUES('later')")
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_backup')
    services('rds', '--postgres-bin', str(postgres)); wait_deleted(api)
    assert (archive/'backup_manifest').read_bytes() == marker
    # The base backup is reused, and archived WAL preserves later acknowledged writes.
    restored = restore(api, SourceDbClusterResourceId=source['DbClusterResourceId'], UseLatestRestorableTime=True)
    assert sql(postgres, restored, state, 'SELECT value FROM saved') == 'captured\nlater'
    api.delete_db_cluster(DBClusterIdentifier='restored', SkipFinalSnapshot=True)
    api.delete_db_cluster_automated_backup(DbClusterResourceId=source['DbClusterResourceId'])


@pytest.mark.parametrize('expired', [False, True])
def test_pending_restore_survives_backup_removal_without_replaying_published_sql(services, postgres, expired):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    source = create(api)
    sql(postgres, source, state, "CREATE TABLE saved(value text); INSERT INTO saved VALUES('backup')")
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True, DeleteAutomatedBackups=False); wait_deleted(api)
    resource = source['DbClusterResourceId']
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_restored BEFORE UPDATE ON rds_resources WHEN NEW.kind='cluster' AND NEW.name='restored' AND json_extract(NEW.document,'$.Status')='available' BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    restored = api.restore_db_cluster_to_point_in_time(DBClusterIdentifier='restored', SourceDbClusterResourceId=resource, UseLatestRestorableTime=True)['DBCluster']
    doc = document(state, 'cluster', 'restored')
    log = state.with_suffix('.rds')/doc['Local']['Id']/'postgres.log'
    until(lambda: log.exists() and 'database system is ready to accept connections' in log.read_text())
    sql(postgres, restored, state, "INSERT INTO saved VALUES('new write')")
    # Historical replay owns an isolated base backup and WAL archive.
    if expired:
        with sqlite3.connect(state) as db:
            db.execute("UPDATE rds_resources SET document=json_set(document,'$.RestoreWindow.LatestTime','2000-01-01T00:00:00Z') WHERE kind='cluster-auto-backup'")
    else: api.delete_db_cluster_automated_backup(DbClusterResourceId=resource)
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_restored')
    services('rds', '--postgres-bin', str(postgres))
    assert api.describe_db_clusters()['DBClusters'][0]['Status'] == 'available'
    assert sql(postgres, restored, state, 'SELECT value FROM saved ORDER BY value') == 'backup\nnew write'
    if expired: until(lambda: count(state, 'rds_resources', "kind='cluster-auto-backup'") == 0)
    api.delete_db_cluster(DBClusterIdentifier='restored', SkipFinalSnapshot=True)


def test_failed_restore_admission_and_backup_removal_recover(services, postgres):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    source = create(api)
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_admission BEFORE INSERT ON rds_resources WHEN NEW.kind='cluster' AND NEW.name='bad' BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError', api.restore_db_cluster_to_point_in_time, DBClusterIdentifier='bad', SourceDBClusterIdentifier='application', UseLatestRestorableTime=True)
    until(lambda: count(state, 'rds_resources', "kind='cluster-restore'") == 0)
    assert not list(state.with_suffix('.rds').glob('*/backup'))
    assert sql(postgres, source, state, 'SELECT 42') == '42'
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_admission')
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True, DeleteAutomatedBackups=False); wait_deleted(api)
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_remove BEFORE DELETE ON rds_resources WHEN OLD.kind='cluster-auto-backup' BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError', api.delete_db_cluster_automated_backup, DbClusterResourceId=source['DbClusterResourceId'])
    assert not list(state.with_suffix('.rds').glob('*/backup'))
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_remove')
    services('rds', '--postgres-bin', str(postgres))
    assert count(state, 'rds_resources', "kind='cluster-auto-backup'") == 0


def test_point_restore_reserves_independent_network_and_service_role(services, postgres):
    from test_rds_discovered_network import network, subnet_group
    _, endpoint, ec2_state = services('ec2'); ec2 = client(endpoint, 'ec2')
    _, endpoint, iam_state = services('iam')
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    _, subnets, group = network(ec2); subnet_group(api, subnets[:2])
    source = create(api, DBSubnetGroupName='database', VpcSecurityGroupIds=[group])
    sql(postgres, source, state, "CREATE TABLE saved(value text); INSERT INTO saved VALUES('network')")
    restored = restore(api, SourceDBClusterIdentifier='application', UseLatestRestorableTime=True,
        DBSubnetGroupName='database', VpcSecurityGroupIds=[group])
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    assert sql(postgres, restored, state, 'SELECT value FROM saved') == 'network'
    error('InvalidDBSubnetGroupStateFault', api.delete_db_subnet_group, DBSubnetGroupName='database')
    for name in ['ec2_resources','iam_resources']:
        with sqlite3.connect(state) as db: assert not db.execute("SELECT 1 FROM sqlite_master WHERE name=?", (name,)).fetchone()
    api.delete_db_cluster(DBClusterIdentifier='restored', SkipFinalSnapshot=True)
    api.delete_db_subnet_group(DBSubnetGroupName='database')
    until(lambda: count(state, 'rds_networks') == 0 and count(state, 'rds_roles') == 0)
    assert count(iam_state, 'iam_rds_roles', 'released=0') == 0
    assert count(ec2_state, 'ec2_rds_networks', 'released=0') == 0


@pytest.mark.parametrize('independent', [False, True])
def test_retained_backup_survives_deleting_managed_secret(emulator, services, postgres, independent):
    from test_rds_cluster_credentials import owners, create as managed
    from test_rds_rotation import credentials
    if independent:
        (_, api, state), (_, secrets, _), _ = owners(services, postgres)
    else:
        _, endpoint, state = emulator('--postgres-bin', str(postgres)); api = client(endpoint); secrets = client(endpoint, 'secretsmanager')
    source = managed(api)
    api.modify_db_cluster(DBClusterIdentifier='managed', BackupRetentionPeriod=7, ApplyImmediately=True)
    arn = source['MasterUserSecret']['SecretArn']; _, password = credentials(secrets, arn)
    sql(postgres, source, state, "CREATE TABLE saved(value text); INSERT INTO saved VALUES('managed backup')", password=password)
    api.delete_db_cluster(DBClusterIdentifier='managed', SkipFinalSnapshot=True, DeleteAutomatedBackups=False); wait_deleted(api, 'managed')
    until(lambda: not secrets.list_secrets()['SecretList'])
    restored = restore(api, SourceDbClusterResourceId=source['DbClusterResourceId'], UseLatestRestorableTime=True)
    assert 'MasterUserSecret' not in restored
    assert sql(postgres, restored, state, 'SELECT value FROM saved', password=password) == 'managed backup'
    restored = api.modify_db_cluster(DBClusterIdentifier='restored', ManageMasterUserPassword=True, ApplyImmediately=True)['DBCluster']
    assert restored['MasterUserSecret']['SecretArn'] != arn
    _, password = credentials(secrets, restored['MasterUserSecret']['SecretArn'])
    assert sql(postgres, restored, state, 'SELECT value FROM saved', password=password) == 'managed backup'
    api.delete_db_cluster(DBClusterIdentifier='restored', SkipFinalSnapshot=True)
    api.delete_db_cluster_automated_backup(DbClusterResourceId=source['DbClusterResourceId'])
    until(lambda: not secrets.list_secrets()['SecretList'])


@pytest.mark.parametrize('final', [False, True])
def test_retained_backup_admission_failure_leaves_source_untouched(services, postgres, final):
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    source = create(api)
    sql(postgres, source, state, "CREATE TABLE saved(value text); INSERT INTO saved VALUES('original')")
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_delete BEFORE UPDATE ON rds_resources WHEN NEW.kind='cluster' AND json_extract(NEW.document,'$.Status')='deleting' BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError', api.delete_db_cluster, DBClusterIdentifier='application', DeleteAutomatedBackups=False,
        **({'FinalDBSnapshotIdentifier':'final'} if final else {'SkipFinalSnapshot':True}))
    assert api.describe_db_clusters()['DBClusters'][0]['Status'] == 'available'
    assert count(state, 'rds_resources', "kind IN ('cluster-auto-backup','cluster-snapshot')") == 0
    assert not list(state.with_suffix('.rds').glob('*/backup'))
    assert sql(postgres, source, state, 'SELECT value FROM saved') == 'original'
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_delete')
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
