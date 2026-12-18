"""Scheduled native PostgreSQL snapshots survive restart and restore real SQL data."""
from datetime import datetime, timedelta, timezone
import os
import re

import pytest

from test_discovered_logs import services, until
from test_rds import client, error
from test_rds_instances import postgres, sql
from test_rds_clusters import sql as cluster_sql
from test_rds_cluster_snapshots import available, document, restore as restore_cluster
from test_rds_copy import wait_copy
from test_rds_restore import restore

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


def window(offset):
    start = datetime.now(timezone.utc) + timedelta(hours=offset)
    return start.strftime('%H:%M') + '-' + (start + timedelta(hours=1)).strftime('%H:%M')


def maintenance():
    start = datetime.now(timezone.utc) + timedelta(hours=6)
    end = start + timedelta(minutes=30)
    return start.strftime('%a:%H:%M').lower() + '-' + end.strftime('%a:%H:%M').lower()


def test_scheduled_instance_snapshot_copy_restore_and_cleanup(services, postgres):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    source = api.create_db_instance(DBInstanceIdentifier='application', DBInstanceClass='db.t3.micro',
        Engine='postgres', EngineVersion='16', MasterUsername='developer', MasterUserPassword="local'pass\\word1",
        DBName='app', AllocatedStorage=20, BackupRetentionPeriod=2, PreferredBackupWindow=window(2),
        PreferredMaintenanceWindow=maintenance())['DBInstance']
    sql(postgres, source, state, "CREATE TABLE saved(value text); INSERT INTO saved VALUES('scheduled instance')")
    api.create_db_snapshot(DBSnapshotIdentifier='manual', DBInstanceIdentifier='application')
    assert api.describe_db_snapshots(SnapshotType='automated')['DBSnapshots'] == []
    api.modify_db_instance(DBInstanceIdentifier='application', PreferredBackupWindow=window(-.5), ApplyImmediately=True)

    def captured():
        docs = api.describe_db_snapshots(DBInstanceIdentifier='application', SnapshotType='automated')['DBSnapshots']
        assert len(docs) <= 1, docs
        if not docs: return None
        assert docs[0]['Status'] != 'failed', docs
        return docs[0] if docs[0]['Status'] == 'available' else None

    automatic = until(captured, timeout=60)
    name = automatic['DBSnapshotIdentifier']
    assert re.fullmatch(r'rds:application-\d{4}-\d{2}-\d{2}-\d{2}-\d{2}', name)
    assert automatic['SnapshotType'] == 'automated' and automatic['PercentProgress'] == 100
    backup = state.with_suffix('.rds') / document(state, 'snapshot', name)['Local']['Id'] / 'backup'
    manifest = (backup / 'backup_manifest').read_bytes()
    assert (backup / 'backup_manifest').stat().st_nlink == 2
    error('InvalidDBSnapshotState', api.delete_db_snapshot, DBSnapshotIdentifier=name)
    sql(postgres, source, state, "UPDATE saved SET value='after capture'")
    process.kill(); process.wait(timeout=15)
    _, endpoint, _ = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    assert until(captured, timeout=60)['DBSnapshotIdentifier'] == name
    assert (backup / 'backup_manifest').read_bytes() == manifest
    api.copy_db_snapshot(SourceDBSnapshotIdentifier=automatic['DBSnapshotArn'], TargetDBSnapshotIdentifier='copied')
    copied = wait_copy(api)
    assert copied['SnapshotType'] == 'manual'
    copy_root = state.with_suffix('.rds') / document(state, 'snapshot', 'copied')['Local']['Id']
    assert not (copy_root / 'backup/backup_manifest').samefile(backup / 'backup_manifest')
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True, DeleteAutomatedBackups=True)
    until(lambda: not api.describe_db_snapshots(SnapshotType='automated')['DBSnapshots'])
    assert not backup.parent.exists()
    assert {doc['DBSnapshotIdentifier'] for doc in api.describe_db_snapshots(SnapshotType='manual')['DBSnapshots']} == {'manual', 'copied'}
    restored = restore(api, snapshot='copied')
    assert sql(postgres, restored, state, 'SELECT value FROM saved') == 'scheduled instance'
    for snapshot in ['manual', 'copied']:
        api.delete_db_snapshot(DBSnapshotIdentifier=snapshot)
    assert sql(postgres, restored, state, 'SELECT value FROM saved') == 'scheduled instance'
    api.delete_db_instance(DBInstanceIdentifier='restored', SkipFinalSnapshot=True)
    assert not list(state.with_suffix('.rds').glob('*/backup'))


def test_scheduled_cluster_snapshot_copy_restore_and_cleanup(services, postgres):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    source = api.create_db_cluster(DBClusterIdentifier='application', Engine='aurora-postgresql', EngineVersion='16',
        MasterUsername='developer', MasterUserPassword="local'pass\\word1", DatabaseName='app',
        BackupRetentionPeriod=2, PreferredBackupWindow=window(2),
        PreferredMaintenanceWindow=maintenance())['DBCluster']
    cluster_sql(postgres, source, state, "CREATE TABLE saved(value text); INSERT INTO saved VALUES('scheduled cluster')")
    api.create_db_cluster_snapshot(DBClusterSnapshotIdentifier='manual', DBClusterIdentifier='application')
    available(api, 'manual')
    assert api.describe_db_cluster_snapshots(SnapshotType='automated')['DBClusterSnapshots'] == []
    api.modify_db_cluster(DBClusterIdentifier='application', PreferredBackupWindow=window(-.5), ApplyImmediately=True)

    def captured():
        docs = api.describe_db_cluster_snapshots(DBClusterIdentifier='application', SnapshotType='automated')['DBClusterSnapshots']
        assert len(docs) <= 1, docs
        if not docs: return None
        assert docs[0]['Status'] != 'failed', docs
        return docs[0] if docs[0]['Status'] == 'available' else None

    automatic = until(captured, timeout=60)
    name = automatic['DBClusterSnapshotIdentifier']
    assert re.fullmatch(r'rds:application-\d{4}-\d{2}-\d{2}-\d{2}-\d{2}', name)
    assert automatic['SnapshotType'] == 'automated' and automatic['PercentProgress'] == 100
    backup = state.with_suffix('.rds') / document(state, 'cluster-snapshot', name)['Local']['Id'] / 'backup'
    manifest = (backup / 'backup_manifest').read_bytes()
    assert (backup / 'backup_manifest').stat().st_nlink == 2
    error('InvalidDBClusterSnapshotStateFault', api.delete_db_cluster_snapshot, DBClusterSnapshotIdentifier=name)
    cluster_sql(postgres, source, state, "UPDATE saved SET value='after capture'")
    process.kill(); process.wait(timeout=15)
    _, endpoint, _ = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    assert until(captured, timeout=60)['DBClusterSnapshotIdentifier'] == name
    assert (backup / 'backup_manifest').read_bytes() == manifest
    api.copy_db_cluster_snapshot(SourceDBClusterSnapshotIdentifier=automatic['DBClusterSnapshotArn'], TargetDBClusterSnapshotIdentifier='copied')
    assert available(api, 'copied')['SnapshotType'] == 'manual'
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True, DeleteAutomatedBackups=True)
    until(lambda: not api.describe_db_cluster_snapshots(SnapshotType='automated')['DBClusterSnapshots'])
    assert not backup.parent.exists()
    assert {doc['DBClusterSnapshotIdentifier'] for doc in api.describe_db_cluster_snapshots(SnapshotType='manual')['DBClusterSnapshots']} == {'manual', 'copied'}
    restored = restore_cluster(api, source='copied')
    assert cluster_sql(postgres, restored, state, 'SELECT value FROM saved') == 'scheduled cluster'
    for snapshot in ['manual', 'copied']:
        api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier=snapshot)
    assert cluster_sql(postgres, restored, state, 'SELECT value FROM saved') == 'scheduled cluster'
    api.delete_db_cluster(DBClusterIdentifier='restored', SkipFinalSnapshot=True)
    assert not list(state.with_suffix('.rds').glob('*/backup'))


@pytest.mark.parametrize('cluster', [False, True])
def test_automated_snapshot_events_and_disable_retention(emulator, postgres, cluster):
    import json
    from test_rds_clusters import create as create_cluster
    from test_rds_instances import create
    from test_s3_eventbridge import listen
    from test_sns import messages

    _, endpoint, _ = emulator('--postgres-bin', str(postgres))
    api, bus, sqs = [client(endpoint, service) for service in ('rds', 'events', 'sqs')]
    codes = ['0168', '0169'] if cluster else ['0090', '0091']
    ids = ['RDS-EVENT-' + code for code in codes]
    url = listen(bus, sqs, 'automated', {'source': ['aws.rds'], 'detail': {'EventID': ids}})
    if cluster:
        create_cluster(api, PreferredMaintenanceWindow=maintenance())
        change, describe = api.modify_db_cluster, api.describe_db_cluster_snapshots
        key = 'DBCluster'
    else:
        create(api, PreferredMaintenanceWindow=maintenance())
        change, describe = api.modify_db_instance, api.describe_db_snapshots
        key = 'DB'
    identifier = {'DBClusterIdentifier' if cluster else 'DBInstanceIdentifier': 'application'}
    change(**identifier, BackupRetentionPeriod=2, PreferredBackupWindow=window(-.5), ApplyImmediately=True)
    rows = lambda: describe(SnapshotType='automated')[key+'Snapshots']
    until(lambda: rows() and rows()[0]['Status'] == 'available', timeout=45)
    snapshot, = rows()
    delivered = [json.loads(m['Body'])['detail'] for m in messages(sqs, url, count=2, wait=5)]
    assert sorted(d['EventID'] for d in delivered) == ids
    assert all(d['SourceArn'] == snapshot[key+'SnapshotArn'] for d in delivered)
    assert all(d['EventCategories'] == ['backup' if cluster else 'creation'] for d in delivered)
    change(**identifier, BackupRetentionPeriod=0, ApplyImmediately=True)
    until(lambda: not rows())
    assert messages(sqs, url, wait=1) == []


def test_stopped_time_excluded_and_expiry_preserves_recovery_baseline(services, postgres):
    import sqlite3

    process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    api.create_db_instance(DBInstanceIdentifier='application', DBInstanceClass='db.t3.micro',
        Engine='postgres', EngineVersion='16', MasterUsername='developer', MasterUserPassword="local'pass\\word1",
        DBName='app', AllocatedStorage=20, BackupRetentionPeriod=1, PreferredBackupWindow=window(-.5),
        PreferredMaintenanceWindow=maintenance())

    def snapshots():
        return api.describe_db_snapshots(SnapshotType='automated')['DBSnapshots']

    until(lambda: snapshots() and snapshots()[0]['Status'] == 'available', timeout=45)
    name = snapshots()[0]['DBSnapshotIdentifier']
    snapshot = document(state, 'snapshot', name)
    source = document(state, 'db', 'application')
    root = state.with_suffix('.rds')
    archive = root / snapshot['Local']['Id']
    baseline = root / source['Local']['Id'] / 'history' / snapshot['Local']['Baseline'] / 'backup/backup_manifest'
    assert baseline.samefile(archive / 'backup/backup_manifest')
    api.modify_db_instance(DBInstanceIdentifier='application', PreferredBackupWindow=window(2), ApplyImmediately=True)
    api.stop_db_instance(DBInstanceIdentifier='application')
    process.terminate()
    process.wait(timeout=15)
    # Age the metadata only. The 36-hour snapshot is still within one active day
    # when the instance spent the last 24 hours stopped.
    now = datetime.now(timezone.utc)
    with sqlite3.connect(state) as db:
        db.execute("UPDATE rds_resources SET document=json_set(document,'$.SnapshotCreateTime',?) WHERE kind='snapshot'",
                   [(now-timedelta(hours=36)).isoformat()])
        db.execute("UPDATE rds_resources SET document=json_set(document,'$.Local.HistoryPauses[0].Start',?) WHERE kind='db'",
                   [(now-timedelta(hours=24)).isoformat()])
    _, endpoint, _ = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    assert snapshots()[0]['DBSnapshotIdentifier'] == name
    with sqlite3.connect(state) as db:
        db.execute("UPDATE rds_resources SET document=json_set(document,'$.SnapshotCreateTime',?) WHERE kind='snapshot'",
                   [(now-timedelta(hours=50)).isoformat()])
    until(lambda: not snapshots())
    assert not archive.exists()
    assert baseline.is_file() and baseline.stat().st_nlink == 1
