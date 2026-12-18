"""Aurora group PITR preserves historical membership and independent PostgreSQL data."""
import datetime
import os
import sqlite3
import time

import pytest

from test_discovered_logs import until
from test_rds import client, error
from test_rds_mysql import mysql, client as mysql_client, sql as mysql_sql, PASSWORD
from test_rds_cluster_groups import create, describe, cluster, services, postgres, sql
from test_rds_cluster_final_snapshot import wait_deleted

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


def restore(api, name, sources, **kwargs):
    api.restore_db_cluster_group_to_point_in_time(DBClusterGroupIdentifier=name,
        MemberClusterOverrides=[{'SourceDBClusterResourceId': source['DbClusterResourceId'],
            'DBClusterIdentifier': name + '-' + source['DBClusterIdentifier']} for source in sources], **kwargs)

    def ready():
        group = describe(api, name)
        assert group['Status'] != 'failed', group
        return group if group['Status'] == 'available' else None

    group = until(ready, timeout=120)
    copies = [api.describe_db_clusters(DBClusterIdentifier=name + '-' + source['DBClusterIdentifier'])['DBClusters'][0]
        for source in sources]
    assert {member['DBClusterArn'] for member in group['DBClusterGroupMembers']} == {copy['DBClusterArn'] for copy in copies}
    for source, copy in zip(sources, copies):
        assert copy['Status'] == 'available'
        assert copy['DBClusterGroupIdentifier'] == name
        assert copy['DbClusterResourceId'] != source['DbClusterResourceId']
        assert copy['Endpoint'] != source['Endpoint']
    return copies


def remove(api, group, sources):
    for source in sources:
        name = source['DBClusterIdentifier']
        api.remove_db_cluster_from_db_cluster_group(DBClusterGroupIdentifier=group, DBClusterIdentifier=name)
        api.delete_db_cluster(DBClusterIdentifier=name, SkipFinalSnapshot=True)
        wait_deleted(api, name)


def test_retained_group_restores_historical_membership_and_sql_after_restart(services, postgres):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    group = create(api, Tags=[{'Key': 'purpose', 'Value': 'history'}])
    resource = group['DBClusterGroupResourceId']
    first = cluster(api, 'first')
    sql(postgres, first, state, "CREATE TABLE saved(value text); INSERT INTO saved VALUES('before')")
    api.add_db_cluster_to_db_cluster_group(DBClusterGroupIdentifier='fleet', DBClusterIdentifier='first', DBClusterGroupUpgradeWave=3)
    first_time = datetime.datetime.now(datetime.timezone.utc)
    sql(postgres, first, state, "INSERT INTO saved VALUES('after')")
    second = cluster(api, 'second')
    sql(postgres, second, state, "CREATE TABLE saved(value text); INSERT INTO saved VALUES('second')")
    api.add_db_cluster_to_db_cluster_group(DBClusterGroupIdentifier='fleet', DBClusterIdentifier='second', DBClusterGroupUpgradeWave=7)
    both_time = datetime.datetime.now(datetime.timezone.utc)
    sql(postgres, second, state, "INSERT INTO saved VALUES('later')")
    remove(api, 'fleet', [first])
    # The first member's historical WAL must survive its removal and deletion.
    assert len(describe(api)['DBClusterGroupMembers']) == 1
    remove(api, 'fleet', [second])
    api.delete_db_cluster_group(DBClusterGroupIdentifier='fleet', DeleteAutomatedBackups=False)
    backup = api.describe_db_cluster_group_automated_backups(DBClusterGroupResourceId=resource)['DBClusterGroupAutomatedBackups'][0]
    assert backup['Status'] == 'retained'
    assert backup['DBClusterGroupArn'] == group['DBClusterGroupArn']
    assert backup['BackupRetentionPeriod'] == 1
    assert backup['TagList'] == [{'Key': 'purpose', 'Value': 'history'}]
    assert backup['RestoreWindow']['EarliestTime'] <= first_time < both_time <= backup['RestoreWindow']['LatestTime']
    process.terminate(); process.wait(timeout=20)
    _, endpoint, _ = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    assert api.describe_db_cluster_group_automated_backups(DBClusterGroupResourceId=resource)['DBClusterGroupAutomatedBackups'] == [backup]
    for at, expected in [(first_time, [first]), (both_time, [first, second])]:
        members = api.describe_db_cluster_group_automated_backup_members(
            DBClusterGroupResourceId=resource, RestoreToTime=at)['DBClusterGroupAutomatedBackupMembers']
        assert {m['DBClusterResourceId'] for m in members} == {c['DbClusterResourceId'] for c in expected}
        assert all(m['MembershipInterval']['Start'] <= at < m['MembershipInterval']['End'] for m in members)
    early = restore(api, 'early', [first], SourceDBClusterGroupResourceId=resource, RestoreToTime=first_time)
    assert sql(postgres, early[0], state, 'SELECT value FROM saved ORDER BY value') == 'before'
    assert early[0]['DBClusterGroupUpgradeWave'] == 3
    both = restore(api, 'both', [first, second], SourceDBClusterGroupResourceId=resource, RestoreToTime=both_time)
    assert sql(postgres, both[0], state, 'SELECT value FROM saved ORDER BY value') == 'after\nbefore'
    assert sql(postgres, both[1], state, 'SELECT value FROM saved ORDER BY value') == 'second'
    assert [copy['DBClusterGroupUpgradeWave'] for copy in both] == [3, 7]
    assert api.delete_db_cluster_group_automated_backup(DBClusterGroupResourceId=resource)['DBClusterGroupAutomatedBackup']['Status'] == 'deleting'
    error('DBClusterGroupAutomatedBackupNotFound', api.describe_db_cluster_group_automated_backups, DBClusterGroupResourceId=resource)
    error('DBClusterGroupAutomatedBackupNotFound', api.restore_db_cluster_group_to_point_in_time,
        DBClusterGroupIdentifier='missing', SourceDBClusterGroupResourceId=resource, RestoreToTime=first_time)
    # Removing the retained source cannot affect the restored databases.
    assert sql(postgres, both[1], state, 'SELECT value FROM saved') == 'second'
    for name, copies in [('early', early), ('both', both)]:
        remove(api, name, copies)
        api.delete_db_cluster_group(DBClusterGroupIdentifier=name)


def test_live_group_latest_restore_and_invalid_requests(services, postgres):
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    group = create(api)
    source = cluster(api, 'first')
    api.add_db_cluster_to_db_cluster_group(DBClusterGroupIdentifier='fleet', DBClusterIdentifier='first')
    sql(postgres, source, state, "CREATE TABLE saved(value text); INSERT INTO saved VALUES('latest')")
    request = dict(DBClusterGroupIdentifier='bad', SourceDBClusterGroupIdentifier='fleet')
    error('InvalidParameterCombination', api.restore_db_cluster_group_to_point_in_time, **request)
    error('InvalidParameterCombination', api.restore_db_cluster_group_to_point_in_time, **request,
        UseLatestRestorableTime=True, RestoreToTime=datetime.datetime.now(datetime.timezone.utc))
    error('InvalidParameterCombination', api.restore_db_cluster_group_to_point_in_time, **request,
        SourceDBClusterGroupResourceId=group['DBClusterGroupResourceId'], UseLatestRestorableTime=True)
    error('InvalidParameterValue', api.restore_db_cluster_group_to_point_in_time, **request,
        RestoreToTime=datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=1))
    error('InvalidDBClusterGroupAutomatedBackupState', api.delete_db_cluster_group_automated_backup,
        DBClusterGroupResourceId=group['DBClusterGroupResourceId'])
    for isolated in [client(endpoint, region='eu-west-1'), client(endpoint, account='111122223333')]:
        error('DBClusterGroupNotFound', isolated.restore_db_cluster_group_to_point_in_time, **request, UseLatestRestorableTime=True)
    error('DBClusterGroupNotFound', describe, api=api, name='bad')
    copies = restore(api, 'latest', [source], SourceDBClusterGroupIdentifier='fleet', UseLatestRestorableTime=True)
    assert sql(postgres, copies[0], state, 'SELECT value FROM saved') == 'latest'
    sql(postgres, copies[0], state, "INSERT INTO saved VALUES('independent')")
    assert sql(postgres, source, state, 'SELECT value FROM saved') == 'latest'
    for name, members in [('fleet', [source]), ('latest', copies)]:
        remove(api, name, members)
        api.delete_db_cluster_group(DBClusterGroupIdentifier=name)
    assert api.describe_db_cluster_group_automated_backups()['DBClusterGroupAutomatedBackups'] == []


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL') != '1', reason='Requires native MySQL')
def test_group_restore_replays_retained_mysql_binlogs(services, mysql):
    _, endpoint, state = services('rds', '--mysql-server', mysql[0], '--mysql-client', mysql[1])
    api = mysql_client(endpoint)
    group = api.create_db_cluster_group(DBClusterGroupIdentifier='fleet', Engine='aurora-mysql')['DBClusterGroup']
    source = api.create_db_cluster(DBClusterIdentifier='orders', Engine='aurora-mysql',
        EngineVersion='8.0.mysql_aurora.3.08.2', MasterUsername='developer', MasterUserPassword=PASSWORD,
        DatabaseName='app', BackupRetentionPeriod=1)['DBCluster']
    api.add_db_cluster_to_db_cluster_group(DBClusterGroupIdentifier='fleet', DBClusterIdentifier='orders')
    address = {'Address': source['Endpoint'], 'Port': source['Port']}
    mysql_sql(mysql, state, address, 'CREATE TABLE saved(id INT PRIMARY KEY); INSERT INTO saved VALUES(1)')
    # Native MySQL binlog events have one-second timestamp precision.
    time.sleep(1.1)
    at = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0)
    time.sleep(1.1)
    mysql_sql(mysql, state, address, 'INSERT INTO saved VALUES(2)')
    remove(api, 'fleet', [source])
    api.delete_db_cluster_group(DBClusterGroupIdentifier='fleet', DeleteAutomatedBackups=False)
    copy, = restore(api, 'recovered', [source], SourceDBClusterGroupResourceId=group['DBClusterGroupResourceId'],
        RestoreToTime=at)
    address = {'Address': copy['Endpoint'], 'Port': copy['Port']}
    assert mysql_sql(mysql, state, address, 'SELECT id FROM saved') == '1'


def test_group_upgrade_starts_history_and_expiry_reclaims_detached_archive(services, postgres):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    group = create(api)
    source = cluster(api, 'original')
    api.add_db_cluster_to_db_cluster_group(DBClusterGroupIdentifier='fleet', DBClusterIdentifier='original')
    process.terminate()
    process.wait(timeout=20)
    with sqlite3.connect(state) as db:
        db.execute("UPDATE rds_resources SET document=json_remove(document,'$.Local.Intervals') WHERE kind='cluster-group'")
    _, endpoint, _ = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    at = datetime.datetime.now(datetime.timezone.utc)
    members = api.describe_db_cluster_group_automated_backup_members(
        DBClusterGroupIdentifier='fleet', RestoreToTime=at)['DBClusterGroupAutomatedBackupMembers']
    assert [m['DBClusterResourceId'] for m in members] == [source['DbClusterResourceId']]
    remove(api, 'fleet', [source])
    api.delete_db_cluster_group(DBClusterGroupIdentifier='fleet', DeleteAutomatedBackups=False)
    replacement = create(api)
    assert replacement['DBClusterGroupResourceId'] != group['DBClusterGroupResourceId']
    with sqlite3.connect(state) as db:
        archive, = db.execute("SELECT name FROM rds_resources WHERE kind='group-archive'").fetchone()
        path = state.with_suffix('.rds') / archive
        assert path.is_dir()
        db.execute("UPDATE rds_resources SET document=json_set(document,'$.Local.BackupEnd','2000-01-01T00:00:00Z') WHERE kind='cluster-group-auto-backup'")
    until(lambda: not path.exists())
    remaining = api.describe_db_cluster_group_automated_backups()['DBClusterGroupAutomatedBackups']
    assert [entry['DBClusterGroupResourceId'] for entry in remaining] == [replacement['DBClusterGroupResourceId']]
