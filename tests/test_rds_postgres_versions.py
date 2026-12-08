"""Native PostgreSQL 17 and 18, including physical snapshot version fencing."""
import os
import sqlite3
from pathlib import Path

import pytest
from test_rds import client, error
from test_rds_instances import sql

pytestmark = pytest.mark.parametrize('major', ['17', '18'])


def test_postgres_sql_parameters_snapshot_and_restart(emulator, major):
    binaries = os.environ.get(f'AWS_MOCK_POSTGRES{major}_BIN')
    if not binaries:
        pytest.skip(f'Set AWS_MOCK_POSTGRES{major}_BIN for PostgreSQL {major}')
    binaries = Path(binaries).resolve()
    _, endpoint, state = emulator('--postgres-bin', str(binaries))
    api = client(endpoint)
    api.create_db_parameter_group(DBParameterGroupName='application-settings', DBParameterGroupFamily=f'postgres{major}', Description='Application')
    settings = dict(DBInstanceClass='db.t3.micro', Engine='postgres', EngineVersion=major,
        MasterUsername='developer', MasterUserPassword="local'pass\\word1", DBName='app', AllocatedStorage=20,
        BackupRetentionPeriod=0)
    error('InvalidParameterValue', api.create_db_instance, DBInstanceIdentifier='wrong-family',
        DBParameterGroupName='default.postgres16', **settings)
    instance = api.create_db_instance(DBInstanceIdentifier='application', DBParameterGroupName='application-settings', **settings)['DBInstance']
    assert instance['EngineVersion'].startswith(f'{major}.')
    assert sql(binaries, instance, state, "CREATE TABLE items(value text); INSERT INTO items VALUES ('retained'); SELECT value FROM items;").endswith('retained')
    api.modify_db_parameter_group(DBParameterGroupName='application-settings', Parameters=[{
        'ParameterName': 'work_mem', 'ParameterValue': '8192', 'ApplyMethod': 'immediate'}])
    assert sql(binaries, instance, state, 'SHOW work_mem;') == '8MB'
    api.create_db_snapshot(DBInstanceIdentifier='application', DBSnapshotIdentifier='snapshot')
    restored = api.restore_db_instance_from_db_snapshot(DBInstanceIdentifier='restored', DBSnapshotIdentifier='snapshot')['DBInstance']
    api.get_waiter('db_instance_available').wait(DBInstanceIdentifier='restored', WaiterConfig={'Delay': 1, 'MaxAttempts': 30})
    assert restored['DBParameterGroups'][0]['DBParameterGroupName'] == f'default.postgres{major}'
    assert sql(binaries, restored, state, 'SELECT value FROM items;') == 'retained'
    emulator.stop()
    emulator()
    assert api.describe_db_instances(DBInstanceIdentifier='application')['DBInstances'][0]['Endpoint'] == instance['Endpoint']
    assert sql(binaries, instance, state, 'SELECT value FROM items;') == 'retained'
    assert sql(binaries, restored, state, 'SELECT value FROM items;') == 'retained'
    # Physical snapshots cannot be used for implicit major-version upgrades/downgrades.
    previous = os.environ.get('AWS_MOCK_POSTGRES_BIN')
    if previous:
        api.stop_db_instance(DBInstanceIdentifier='application')
        api.stop_db_instance(DBInstanceIdentifier='restored')
        emulator.stop()
        emulator('--postgres-bin', str(Path(previous).resolve()))
        error('InvalidParameterValue', api.restore_db_instance_from_db_snapshot,
            DBInstanceIdentifier='wrong-runtime', DBSnapshotIdentifier='snapshot')
        assert not any(db['DBInstanceIdentifier'] == 'wrong-runtime' for db in api.describe_db_instances()['DBInstances'])
        emulator.stop()
        emulator('--postgres-bin', str(binaries))
        api.start_db_instance(DBInstanceIdentifier='application')
        assert sql(binaries, instance, state, 'SELECT value FROM items;') == 'retained'
    for name in ['application', 'restored']:
        api.delete_db_instance(DBInstanceIdentifier=name, SkipFinalSnapshot=True)
    api.delete_db_snapshot(DBSnapshotIdentifier='snapshot')
    api.delete_db_parameter_group(DBParameterGroupName='application-settings')


def test_aurora_parameter_family_and_sql(emulator, major):
    binaries = os.environ.get(f'AWS_MOCK_POSTGRES{major}_BIN')
    if not binaries:
        pytest.skip(f'Set AWS_MOCK_POSTGRES{major}_BIN for PostgreSQL {major}')
    binaries = Path(binaries).resolve()
    _, endpoint, state = emulator('--postgres-bin', str(binaries))
    api = client(endpoint)
    settings = dict(Engine='aurora-postgresql', EngineVersion=major, MasterUsername='developer',
        MasterUserPassword="local'pass\\word1", DatabaseName='app')
    error('InvalidParameterValue', api.create_db_cluster, DBClusterIdentifier='wrong-family',
        DBClusterParameterGroupName='default.aurora-postgresql16', **settings)
    cluster = api.create_db_cluster(DBClusterIdentifier='application', **settings)['DBCluster']
    assert cluster['DBClusterParameterGroup'] == f'default.aurora-postgresql{major}'
    endpoint = {'Endpoint': {'Address': cluster['Endpoint'], 'Port': cluster['Port']}}
    assert sql(binaries, endpoint, state, f"SELECT current_setting('server_version_num')::int / 10000 = {major};") == 't'
    member = dict(DBClusterIdentifier='application', Engine='aurora-postgresql', DBInstanceClass='db.t3.medium')
    writer = api.create_db_instance(DBInstanceIdentifier='writer', **member)['DBInstance']
    assert writer['DBParameterGroups'] == [{'DBParameterGroupName': f'default.aurora-postgresql{major}', 'ParameterApplyStatus': 'in-sync'}]
    reader = api.create_db_instance(DBInstanceIdentifier='reader', DBParameterGroupName=f'default.aurora-postgresql{major}', **member)['DBInstance']
    assert sql(binaries, reader, state, f"SELECT current_setting('server_version_num')::int / 10000 = {major};") == 't'
    error('InvalidParameterValue', api.create_db_instance, DBInstanceIdentifier='wrong-member',
          DBParameterGroupName='default.aurora-postgresql16', **member)
    error('InvalidParameterValue', api.modify_db_instance, DBInstanceIdentifier='writer',
          DBParameterGroupName='default.aurora-postgresql16', ApplyImmediately=True)
    modified = api.modify_db_instance(DBInstanceIdentifier='writer',
        DBParameterGroupName=f'default.aurora-postgresql{major}', ApplyImmediately=True)['DBInstance']
    assert modified['DBParameterGroups'] == writer['DBParameterGroups']
    sql(binaries, endpoint, state, "CREATE TABLE saved(value text); INSERT INTO saved VALUES ('retained');")
    api.create_db_cluster_snapshot(DBClusterIdentifier='application', DBClusterSnapshotIdentifier='snapshot')
    api.get_waiter('db_cluster_snapshot_available').wait(DBClusterSnapshotIdentifier='snapshot', WaiterConfig={'Delay': 1, 'MaxAttempts': 30})
    restored = api.restore_db_cluster_from_snapshot(DBClusterIdentifier='restored', SnapshotIdentifier='snapshot', Engine='aurora-postgresql')['DBCluster']
    api.get_waiter('db_cluster_available').wait(DBClusterIdentifier='restored', WaiterConfig={'Delay': 1, 'MaxAttempts': 30})
    restored_endpoint = {'Endpoint': {'Address': restored['Endpoint'], 'Port': restored['Port']}}
    assert sql(binaries, restored_endpoint, state, 'SELECT value FROM saved;') == 'retained'
    api.delete_db_cluster(DBClusterIdentifier='restored', SkipFinalSnapshot=True, DeleteAutomatedBackups=True)
    api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='snapshot')
    emulator.stop()
    with sqlite3.connect(state) as db:
        db.execute("UPDATE rds_resources SET document=json_set(document,'$.DBParameterGroups[0].DBParameterGroupName','default.aurora-postgresql16') WHERE kind='db' AND name='writer'")
    emulator()
    assert api.describe_db_instances(DBInstanceIdentifier='writer')['DBInstances'][0]['DBParameterGroups'] == writer['DBParameterGroups']
    for name in ['writer', 'reader']:
        api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True, DeleteAutomatedBackups=True)
