"""Group snapshots retain independent native Aurora databases across restore and restart."""
import os

import pytest

from test_discovered_logs import services, until
from test_rds import client, error
from test_rds_clusters import postgres, sql as postgres_sql
from test_rds_mysql import mysql, sql as mysql_sql, client as mysql_client


@pytest.mark.parametrize('engine,version,fixture,enabled', [
    ('aurora-postgresql', '16', 'postgres', 'AWS_MOCK_TEST_RDS'),
    ('aurora-mysql', '8.0.mysql_aurora.3.08.2', 'mysql', 'AWS_MOCK_TEST_MYSQL'),
])
def test_group_snapshot_native_restore_tags_restart_and_independence(services, request, engine, version, fixture, enabled):
    if os.environ.get(enabled) != '1':
        pytest.skip('Requires native database tools')
    native = request.getfixturevalue(fixture)
    arguments = ('--postgres-bin', str(native)) if fixture == 'postgres' else ('--mysql-server', native[0], '--mysql-client', native[1])
    process, endpoint, state = services('rds', *arguments)
    api = mysql_client(endpoint) if fixture == "mysql" else client(endpoint)

    def sql(cluster, statement):
        if fixture == 'postgres':
            return postgres_sql(native, cluster, state, statement)
        return mysql_sql(native, state, {'Address': cluster['Endpoint'], 'Port': cluster['Port']}, statement)

    def snapshot():
        return api.describe_db_cluster_group_snapshots(DBClusterGroupSnapshotIdentifier='saved')['DBClusterGroupSnapshots'][0]

    group = api.create_db_cluster_group(DBClusterGroupIdentifier='fleet', Engine=engine,
        CopyTagsToSnapshot=True, Tags=[{'Key': 'purpose', 'Value': 'backup'}])['DBClusterGroup']
    sources = []
    for index, name in enumerate(['first', 'second']):
        cluster = api.create_db_cluster(DBClusterIdentifier=name, Engine=engine, EngineVersion=version,
            MasterUsername='developer', MasterUserPassword="local'pass\\word1", DatabaseName='app',
            BackupRetentionPeriod=1)['DBCluster']
        sources.append(cluster)
        sql(cluster, f'CREATE TABLE saved(value integer); INSERT INTO saved VALUES ({index})')
        api.add_db_cluster_to_db_cluster_group(DBClusterGroupIdentifier='fleet', DBClusterIdentifier=name)
    created = api.create_db_cluster_group_snapshot(DBClusterGroupIdentifier='fleet',
        DBClusterGroupSnapshotIdentifier='Saved')['DBClusterGroupSnapshot']
    assert created['DBClusterGroupSnapshotIdentifier'] == 'saved'
    if fixture == 'postgres':
        # Write while capture is pending, not just after the backup becomes available.
        sql(sources[1], 'INSERT INTO saved VALUES (88)')
    until(lambda: snapshot()['Status'] == 'available', timeout=120)
    saved = snapshot()
    assert saved['Engine'] == engine and saved['SnapshotType'] == 'manual'
    assert saved['DBClusterGroupResourceId'] == group['DBClusterGroupResourceId']
    assert saved['SnapshotDatabaseTime'] == saved['SnapshotCreateTime']
    assert {member['DBClusterResourceId'] for member in saved['DBClusterGroupMemberSnapshots']} == {c['DbClusterResourceId'] for c in sources}
    assert {member['EngineVersion'] for member in saved['DBClusterGroupMemberSnapshots']} == {c['EngineVersion'] for c in sources}
    arn = saved['DBClusterGroupSnapshotArn']
    assert api.list_tags_for_resource(ResourceName=arn)['TagList'] == [{'Key': 'purpose', 'Value': 'backup'}]
    api.add_tags_to_resource(ResourceName=arn, Tags=[{'Key': 'owner', 'Value': 'test'}])
    api.remove_tags_from_resource(ResourceName=arn, TagKeys=['purpose'])
    assert api.list_tags_for_resource(ResourceName=arn)['TagList'] == [{'Key': 'owner', 'Value': 'test'}]
    assert api.describe_db_cluster_group_snapshots(DBClusterGroupIdentifier='fleet')['DBClusterGroupSnapshots'][0]['DBClusterGroupSnapshotArn'] == arn
    assert api.describe_db_cluster_group_snapshots(SnapshotType='automated')['DBClusterGroupSnapshots'] == []
    assert api.describe_db_cluster_group_snapshots(Filters=[{'Name': 'db-cluster-group-snapshot-id', 'Values': ['saved']}])['DBClusterGroupSnapshots'][0]['DBClusterGroupSnapshotArn'] == arn
    error('DBClusterGroupSnapshotAlreadyExists', api.create_db_cluster_group_snapshot,
        DBClusterGroupIdentifier='fleet', DBClusterGroupSnapshotIdentifier='saved')
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, account='111122223333')]:
        assert other.describe_db_cluster_group_snapshots()['DBClusterGroupSnapshots'] == []
        error('DBClusterGroupSnapshotNotFound', other.describe_db_cluster_group_snapshots,
            DBClusterGroupSnapshotIdentifier='saved')
    for cluster in sources:
        sql(cluster, 'INSERT INTO saved VALUES (99)')
        api.remove_db_cluster_from_db_cluster_group(DBClusterGroupIdentifier='fleet', DBClusterIdentifier=cluster['DBClusterIdentifier'])
        api.delete_db_cluster(DBClusterIdentifier=cluster['DBClusterIdentifier'], SkipFinalSnapshot=True)
    api.delete_db_cluster_group(DBClusterGroupIdentifier='fleet')
    process.terminate(); process.wait(timeout=20)
    _, endpoint, _ = services('rds', *arguments)
    api = mysql_client(endpoint) if fixture == "mysql" else client(endpoint)
    assert snapshot()['DBClusterGroupMemberSnapshots'] == saved['DBClusterGroupMemberSnapshots']
    assert api.list_tags_for_resource(ResourceName=arn)['TagList'] == [{'Key': 'owner', 'Value': 'test'}]
    error('DBClusterAlreadyExistsFault', api.restore_db_cluster_group_from_snapshot,
        DBClusterGroupIdentifier='rollback', DBClusterGroupSnapshotIdentifier='saved',
        MemberClusterOverrides=[{'SourceDBClusterResourceId': c['DbClusterResourceId'],
            'DBClusterIdentifier': 'collision'} for c in sources])
    error('DBClusterGroupNotFound', api.describe_db_cluster_groups, DBClusterGroupIdentifier='rollback')
    error('DBClusterNotFoundFault', api.describe_db_clusters, DBClusterIdentifier='collision')
    restored = api.restore_db_cluster_group_from_snapshot(DBClusterGroupIdentifier='restored',
        DBClusterGroupSnapshotIdentifier='saved', MemberClusterOverrides=[
            {'SourceDBClusterResourceId': cluster['DbClusterResourceId'], 'DBClusterIdentifier': 'copy-' + cluster['DBClusterIdentifier']}
            for cluster in sources])['DBClusterGroup']
    until(lambda: api.describe_db_cluster_groups(DBClusterGroupIdentifier='restored')['DBClusterGroups'][0]['Status'] == 'available', timeout=120)
    assert restored['DBClusterGroupResourceId'] != group['DBClusterGroupResourceId']
    copies = [api.describe_db_clusters(DBClusterIdentifier='copy-' + c['DBClusterIdentifier'])['DBClusters'][0] for c in sources]
    for index, cluster in enumerate(copies):
        assert cluster['DBClusterGroupIdentifier'] == 'restored'
        assert cluster['DbClusterResourceId'] != sources[index]['DbClusterResourceId']
        assert cluster['Endpoint'] != sources[index]['Endpoint']
        assert sql(cluster, 'SELECT value FROM saved') == str(index)
    sql(copies[0], 'INSERT INTO saved VALUES (42)')
    assert sql(copies[1], 'SELECT value FROM saved') == '1'
    api.delete_db_cluster_group_snapshot(DBClusterGroupSnapshotIdentifier='saved')
    error('DBClusterGroupSnapshotNotFound', api.describe_db_cluster_group_snapshots,
        DBClusterGroupSnapshotIdentifier='saved')
    assert sql(copies[0], 'SELECT COUNT(*) FROM saved') == '2'
    assert sql(copies[1], 'SELECT COUNT(*) FROM saved') == '1'
    for cluster in copies:
        api.remove_db_cluster_from_db_cluster_group(DBClusterGroupIdentifier='restored', DBClusterIdentifier=cluster['DBClusterIdentifier'])
        api.delete_db_cluster(DBClusterIdentifier=cluster['DBClusterIdentifier'], SkipFinalSnapshot=True)
    api.delete_db_cluster_group(DBClusterGroupIdentifier='restored')


def test_group_snapshot_validation_missing_empty_and_scope(services):
    _, endpoint, _ = services('rds')
    api = client(endpoint)
    assert api.describe_db_cluster_group_snapshots()['DBClusterGroupSnapshots'] == []
    for operation in [api.describe_db_cluster_group_snapshots, api.delete_db_cluster_group_snapshot]:
        error('DBClusterGroupSnapshotNotFound', operation, DBClusterGroupSnapshotIdentifier='missing')
    error('DBClusterGroupNotFound', api.create_db_cluster_group_snapshot,
        DBClusterGroupIdentifier='missing', DBClusterGroupSnapshotIdentifier='saved')
    api.create_db_cluster_group(DBClusterGroupIdentifier='empty', Engine='aurora-postgresql')
    error('InvalidDBClusterGroupState', api.create_db_cluster_group_snapshot,
        DBClusterGroupIdentifier='empty', DBClusterGroupSnapshotIdentifier='saved')
    for name in ['bad--name', 'bad-', '1bad', 'bad_name']:
        error('InvalidParameterValue', api.create_db_cluster_group_snapshot,
            DBClusterGroupIdentifier='empty', DBClusterGroupSnapshotIdentifier=name)
    error('InvalidParameterValue', api.describe_db_cluster_group_snapshots, SnapshotType='invalid')
    error('InvalidParameterValue', api.describe_db_cluster_group_snapshots, MaxRecords=19)
    error('InvalidParameterValue', api.describe_db_cluster_group_snapshots, Marker='invalid')
    assert api.describe_db_cluster_group_snapshots()['DBClusterGroupSnapshots'] == []
    api.delete_db_cluster_group(DBClusterGroupIdentifier='empty')
