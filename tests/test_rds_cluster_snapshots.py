"""Native Aurora snapshots preserve verified PostgreSQL data across copy and restore failures."""
import json
import os
import shutil
import sqlite3

import pytest

from test_discovered_logs import services, until
from test_rds import client, error
from test_rds_clusters import create, sql
from test_rds_instances import postgres
from test_rds_discovered_network import network, subnet_group, count

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


def snapshot(api, name='backup', source='application', **kwargs):
    api.create_db_cluster_snapshot(DBClusterSnapshotIdentifier=name, DBClusterIdentifier=source, **kwargs)
    return available(api, name)


def restore(api, name='restored', source='backup', **kwargs):
    api.restore_db_cluster_from_snapshot(DBClusterIdentifier=name, SnapshotIdentifier=source, Engine='aurora-postgresql', **kwargs)
    def ready():
        doc = api.describe_db_clusters(DBClusterIdentifier=name)['DBClusters'][0]
        assert doc['Status'] != 'failed', doc
        return doc if doc['Status'] == 'available' else None
    return until(ready, timeout=40)


def document(state, kind, name):
    with sqlite3.connect(state) as db:
        return json.loads(db.execute('SELECT document FROM rds_resources WHERE kind=? AND name=?', [kind, name]).fetchone()[0])


def available(api, name):
    def ready():
        doc = api.describe_db_cluster_snapshots(DBClusterSnapshotIdentifier=name)['DBClusterSnapshots'][0]
        assert doc['Status'] != 'failed', doc
        return doc if doc['Status'] == 'available' else None
    return until(ready)


def test_native_snapshot_copy_restore_keeps_data_roles_and_scope(services, postgres):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    cluster = create(api, CopyTagsToSnapshot=True, Tags=[{'Key':'Environment','Value':'source'}])
    sql(postgres, cluster, state, "CREATE TABLE saved(id serial PRIMARY KEY, value bytea); INSERT INTO saved(value) VALUES(decode('00ff80','hex')); CREATE ROLE preserved; CREATE DATABASE other;")
    sql(postgres, cluster, state, 'CREATE TABLE other_data(value integer); INSERT INTO other_data VALUES(17)', database='other')
    backup = snapshot(api)
    assert backup['Status'] == 'available' and backup['PercentProgress'] == 100
    assert backup['DBClusterIdentifier'] == 'application' and backup['TagList'] == [{'Key':'Environment','Value':'source'}]
    assert backup['StorageEncrypted'] is False and 'Local' not in backup
    assert api.describe_db_snapshots()['DBSnapshots'] == []
    assert api.describe_db_cluster_snapshot_attributes(DBClusterSnapshotIdentifier='backup')['DBClusterSnapshotAttributesResult']['DBClusterSnapshotAttributes'] == [{'AttributeName':'restore','AttributeValues':[]}]
    assert api.describe_db_cluster_snapshots(Filters=[{'Name':'db-cluster-snapshot-id','Values':[backup['DBClusterSnapshotArn']]}])['DBClusterSnapshots'][0]['DBClusterSnapshotIdentifier'] == 'backup'
    assert api.describe_db_cluster_snapshots(DBClusterIdentifier=cluster['DBClusterArn'])['DBClusterSnapshots'][0]['DBClusterSnapshotIdentifier'] == 'backup'
    api.add_tags_to_resource(ResourceName=backup['DBClusterSnapshotArn'], Tags=[{'Key':'Revision','Value':'one'}])
    assert len(api.list_tags_for_resource(ResourceName=backup['DBClusterSnapshotArn'])['TagList']) == 2
    for foreign in [client(endpoint, region='eu-west-1'), client(endpoint, account='111122223333')]:
        assert foreign.describe_db_cluster_snapshots()['DBClusterSnapshots'] == []
        error('DBClusterSnapshotNotFoundFault', restore, api=foreign)
    error('DBClusterSnapshotAlreadyExistsFault', snapshot, api=api)
    api.copy_db_cluster_snapshot(SourceDBClusterSnapshotIdentifier=backup['DBClusterSnapshotArn'], TargetDBClusterSnapshotIdentifier='copied', CopyTags=True, Tags=[{'Key':'Revision','Value':'two'}])
    copied = available(api, 'copied')
    assert copied['SourceDBClusterSnapshotArn'] == backup['DBClusterSnapshotArn']
    assert copied['TagList'] == [{'Key':'Environment','Value':'source'}, {'Key':'Revision','Value':'two'}]
    sql(postgres, cluster, state, 'DELETE FROM saved;')
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    assert api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='backup')['DBClusterSnapshot']['Status'] == 'deleted'
    replacement = create(api)
    sql(postgres, replacement, state, 'CREATE TABLE replacement(value integer)')
    restored = restore(api, source=copied['DBClusterSnapshotArn'])
    assert restored['DbClusterResourceId'] != cluster['DbClusterResourceId']
    assert restored['Endpoint'] != replacement['Endpoint'] and restored['Port'] == replacement['Port'] == 5432
    assert restored['DBClusterMembers'] == []
    assert sql(postgres, restored, state, "SELECT id,encode(value,'hex') FROM saved") == '1|00ff80'
    assert sql(postgres, restored, state, 'INSERT INTO saved(value) VALUES(NULL) RETURNING id') == '2'
    assert sql(postgres, restored, state, "SELECT count(*) FROM pg_roles WHERE rolname='preserved'") == '1'
    assert sql(postgres, restored, state, 'SELECT value FROM other_data', database='other') == '17'
    api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='copied')
    process.kill(); process.wait(timeout=10); services('rds', '--postgres-bin', str(postgres))
    assert sql(postgres, restored, state, 'SELECT count(*) FROM saved') == '2'
    for name in ['application','restored']: api.delete_db_cluster(DBClusterIdentifier=name, SkipFinalSnapshot=True)
    assert not list(state.with_suffix('.rds').glob('*/backup'))


def test_published_cluster_snapshot_and_restore_are_not_replayed_after_failed_checkpoints(services, postgres):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    cluster = create(api)
    sql(postgres, cluster, state, 'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_snapshot BEFORE UPDATE ON rds_resources WHEN NEW.kind='cluster-snapshot' AND json_extract(NEW.document,'$.Status')='available' BEGIN SELECT RAISE(FAIL,'snapshot checkpoint'); END")
    api.create_db_cluster_snapshot(DBClusterSnapshotIdentifier='backup', DBClusterIdentifier='application')
    pending = document(state, 'cluster-snapshot', 'backup')
    until(lambda: (state.with_suffix('.rds')/pending['Local']['Id']/'backup'/'backup_manifest').exists(), timeout=40)
    sql(postgres, cluster, state, 'INSERT INTO saved VALUES(99)')
    error('InvalidDBClusterStateFault', api.delete_db_cluster, DBClusterIdentifier='application', SkipFinalSnapshot=True)
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_snapshot')
    process, _, _ = services('rds', '--postgres-bin', str(postgres))
    available(api, 'backup')
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_restore BEFORE UPDATE ON rds_resources WHEN NEW.kind='cluster' AND NEW.name='restored' AND json_extract(NEW.document,'$.Status')='available' BEGIN SELECT RAISE(FAIL,'restore checkpoint'); END")
    restored = api.restore_db_cluster_from_snapshot(DBClusterIdentifier='restored', SnapshotIdentifier='backup', Engine='aurora-postgresql')['DBCluster']
    pending = document(state, 'cluster', 'restored')
    log = state.with_suffix('.rds')/pending['Local']['Id']/'postgres.log'
    until(lambda: log.exists() and 'database system is ready to accept connections' in log.read_text(), timeout=40)
    assert sql(postgres, restored, state, 'SELECT value FROM saved') == '42'
    sql(postgres, restored, state, 'INSERT INTO saved VALUES(7)')
    error('InvalidDBClusterSnapshotStateFault', api.delete_db_cluster_snapshot, DBClusterSnapshotIdentifier='backup')
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_restore')
    services('rds', '--postgres-bin', str(postgres))
    assert sql(postgres, restored, state, 'SELECT value FROM saved ORDER BY value') == '7\n42'
    api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='backup')
    for name in ['application','restored']: api.delete_db_cluster(DBClusterIdentifier=name, SkipFinalSnapshot=True)


def test_corrupted_backup_never_starts_an_empty_cluster(services, postgres):
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    cluster = create(api); sql(postgres, cluster, state, 'CREATE TABLE saved(value integer)')
    snapshot(api)
    doc = document(state, 'cluster-snapshot', 'backup')
    archive = state.with_suffix('.rds') / doc['Local']['Id'] / 'backup'
    with (archive/'PG_VERSION').open('a') as stream: stream.write('corrupt')
    api.restore_db_cluster_from_snapshot(DBClusterIdentifier='restored', SnapshotIdentifier='backup', Engine='aurora-postgresql')
    until(lambda: api.describe_db_clusters(DBClusterIdentifier='restored')['DBClusters'][0]['Status'] == 'failed')
    doc = document(state, 'cluster', 'restored')
    assert not (state.with_suffix('.rds')/doc['Local']['Id']/'pgdata').exists()
    error('InvalidDBClusterSnapshotStateFault', api.delete_db_cluster_snapshot, DBClusterSnapshotIdentifier='backup')
    api.delete_db_cluster(DBClusterIdentifier='restored', SkipFinalSnapshot=True)
    api.copy_db_cluster_snapshot(SourceDBClusterSnapshotIdentifier='backup', TargetDBClusterSnapshotIdentifier='bad-copy')
    until(lambda: api.describe_db_cluster_snapshots(DBClusterSnapshotIdentifier='bad-copy')['DBClusterSnapshots'][0]['Status'] == 'failed')
    for name in ['backup','bad-copy']: api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_cluster_restore_owns_independent_network_and_iam_dependencies(services, postgres):
    _, endpoint, network_state = services('ec2'); ec2 = client(endpoint, 'ec2')
    _, _, role_state = services('iam')
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    _, subnets, group = network(ec2); subnet_group(api, subnets)
    cluster = create(api, DBSubnetGroupName='database', VpcSecurityGroupIds=[group])
    sql(postgres, cluster, state, 'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    snapshot(api)
    restored = restore(api, DBSubnetGroupName='database', VpcSecurityGroupIds=[group])
    assert count(network_state,'ec2_rds_networks','released=0') == 2
    assert count(role_state,'iam_rds_roles','released=0') == 2
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    until(lambda: count(network_state,'ec2_rds_networks','released=0') == 1)
    until(lambda: count(role_state,'iam_rds_roles','released=0') == 1)
    error('DependencyViolation', ec2.delete_security_group, GroupId=group)
    assert sql(postgres, restored, state, 'SELECT value FROM saved') == '42'
    api.delete_db_cluster(DBClusterIdentifier='restored', SkipFinalSnapshot=True)
    until(lambda: count(network_state,'ec2_rds_networks','released=0') == 0)
    until(lambda: count(role_state,'iam_rds_roles','released=0') == 0)
    api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='backup')


@pytest.mark.parametrize('operation', ['snapshot','restore'])
def test_slow_cluster_backup_operations_return_promptly_and_recover(services, postgres, tmp_path, operation):
    import signal
    import time
    from test_rds_final_snapshot import tools_with_verifier
    slow = tmp_path/'slow'; marker = tmp_path/'verifier'
    script = 'from pathlib import Path\nimport time\nif Path('+repr(str(slow))+').exists():\n Path('+repr(str(marker))+').write_text(str(os.getpid()))\n time.sleep(30)\n'
    tools = tools_with_verifier(postgres, tmp_path/'tools', script)
    process, endpoint, state = services('rds', '--postgres-bin', str(tools)); api = client(endpoint)
    source = create(api); sql(postgres, source, state, 'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    if operation == 'restore': snapshot(api)
    slow.touch()
    before = time.monotonic()
    if operation == 'snapshot':
        doc = api.create_db_cluster_snapshot(DBClusterSnapshotIdentifier='backup', DBClusterIdentifier='application')['DBClusterSnapshot']
    else:
        doc = api.restore_db_cluster_from_snapshot(DBClusterIdentifier='restored', SnapshotIdentifier='backup', Engine='aurora-postgresql')['DBCluster']
    assert doc['Status'] == 'creating' and time.monotonic()-before < 3
    until(lambda: marker.exists())
    before = time.monotonic()
    assert api.describe_db_clusters(DBClusterIdentifier='application')['DBClusters'][0]['Status'] == 'available'
    api.describe_db_cluster_snapshots()
    assert time.monotonic()-before < 3
    process.kill(); process.wait(timeout=10)
    try: os.kill(int(marker.read_text()), signal.SIGKILL)
    except ProcessLookupError: pass
    slow.unlink(); services('rds', '--postgres-bin', str(tools))
    available(api, 'backup')
    if operation == 'snapshot': restored = restore(api)
    else: restored = api.describe_db_clusters(DBClusterIdentifier='restored')['DBClusters'][0]
    assert sql(postgres, restored, state, 'SELECT value FROM saved') == '42'
    api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='backup')
    for name in ['application','restored']: api.delete_db_cluster(DBClusterIdentifier=name, SkipFinalSnapshot=True)


@pytest.mark.parametrize('region,target', [('us-east-1','eu-west-1'), ('cn-north-1','cn-northwest-1'), ('us-gov-west-1','us-gov-east-1')])
def test_cluster_snapshot_copy_across_regions_and_missing_restored_data(services, postgres, region, target):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint, region=region); remote = client(endpoint, region=target)
    source = create(api); sql(postgres, source, state, 'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    backup = snapshot(api)
    remote.copy_db_cluster_snapshot(SourceDBClusterSnapshotIdentifier=backup['DBClusterSnapshotArn'], TargetDBClusterSnapshotIdentifier='remote')
    copied = available(remote, 'remote')
    assert copied['DBClusterSnapshotArn'].split(':')[3] == target
    api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='backup')
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    restored = restore(remote, source='remote')
    assert sql(postgres, restored, state, 'SELECT value FROM saved') == '42'
    doc = document(state, 'cluster', 'restored')
    process.kill(); process.wait(timeout=10)
    # The native postmaster receives SIGINT when the emulator exits.
    data = state.with_suffix('.rds') / doc['Local']['Id'] / 'pgdata'
    until(lambda: not (data / 'postmaster.pid').exists())
    shutil.rmtree(data)
    services('rds', '--postgres-bin', str(postgres))
    assert remote.describe_db_clusters(DBClusterIdentifier='restored')['DBClusters'][0]['Status'] == 'failed'
    assert not (state.with_suffix('.rds')/doc['Local']['Id']/'pgdata'/'PG_VERSION').exists()
    remote.delete_db_cluster(DBClusterIdentifier='restored', SkipFinalSnapshot=True)
    remote.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='remote')
