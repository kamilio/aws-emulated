"""Native PostgreSQL 17, including physical snapshot version fencing."""
import os
import sqlite3
from pathlib import Path

import pytest
from test_rds import client, error
from test_rds_instances import sql

pytestmark = pytest.mark.skipif(not os.environ.get('AWS_MOCK_POSTGRES17_BIN'), reason='Set AWS_MOCK_POSTGRES17_BIN to native PostgreSQL 17 binaries')


def test_postgres17_sql_parameters_snapshot_and_restart(emulator):
    binaries = Path(os.environ['AWS_MOCK_POSTGRES17_BIN']).resolve()
    _, endpoint, state = emulator('--postgres-bin', str(binaries))
    api = client(endpoint)
    api.create_db_parameter_group(DBParameterGroupName='application17', DBParameterGroupFamily='postgres17', Description='Application')
    settings = dict(DBInstanceClass='db.t3.micro', Engine='postgres', EngineVersion='17',
        MasterUsername='developer', MasterUserPassword="local'pass\\word1", DBName='app', AllocatedStorage=20,
        BackupRetentionPeriod=0)
    error('InvalidParameterValue', api.create_db_instance, DBInstanceIdentifier='wrong-family',
        DBParameterGroupName='default.postgres16', **settings)
    instance = api.create_db_instance(DBInstanceIdentifier='application', DBParameterGroupName='application17', **settings)['DBInstance']
    assert instance['EngineVersion'].startswith('17.')
    assert sql(binaries, instance, state, "CREATE TABLE items(value text); INSERT INTO items VALUES ('retained'); SELECT value FROM items;").endswith('retained')
    api.modify_db_parameter_group(DBParameterGroupName='application17', Parameters=[{
        'ParameterName': 'work_mem', 'ParameterValue': '8192', 'ApplyMethod': 'immediate'}])
    assert sql(binaries, instance, state, 'SHOW work_mem;') == '8MB'
    api.create_db_snapshot(DBInstanceIdentifier='application', DBSnapshotIdentifier='snapshot17')
    restored = api.restore_db_instance_from_db_snapshot(DBInstanceIdentifier='restored', DBSnapshotIdentifier='snapshot17')['DBInstance']
    api.get_waiter('db_instance_available').wait(DBInstanceIdentifier='restored', WaiterConfig={'Delay': 1, 'MaxAttempts': 30})
    assert restored['DBParameterGroups'][0]['DBParameterGroupName'] == 'default.postgres17'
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
            DBInstanceIdentifier='wrong-runtime', DBSnapshotIdentifier='snapshot17')
        assert not any(db['DBInstanceIdentifier'] == 'wrong-runtime' for db in api.describe_db_instances()['DBInstances'])
        emulator.stop()
        emulator('--postgres-bin', str(binaries))
        api.start_db_instance(DBInstanceIdentifier='application')
        assert sql(binaries, instance, state, 'SELECT value FROM items;') == 'retained'
    for name in ['application', 'restored']:
        api.delete_db_instance(DBInstanceIdentifier=name, SkipFinalSnapshot=True)
    api.delete_db_snapshot(DBSnapshotIdentifier='snapshot17')
    api.delete_db_parameter_group(DBParameterGroupName='application17')


def test_aurora17_parameter_family_and_sql(emulator):
    binaries = Path(os.environ['AWS_MOCK_POSTGRES17_BIN']).resolve()
    _, endpoint, state = emulator('--postgres-bin', str(binaries))
    api = client(endpoint)
    settings = dict(Engine='aurora-postgresql', EngineVersion='17', MasterUsername='developer',
        MasterUserPassword="local'pass\\word1", DatabaseName='app')
    error('InvalidParameterValue', api.create_db_cluster, DBClusterIdentifier='wrong-family',
        DBClusterParameterGroupName='default.aurora-postgresql16', **settings)
    cluster = api.create_db_cluster(DBClusterIdentifier='application', **settings)['DBCluster']
    assert cluster['DBClusterParameterGroup'] == 'default.aurora-postgresql17'
    endpoint = {'Endpoint': {'Address': cluster['Endpoint'], 'Port': cluster['Port']}}
    assert sql(binaries, endpoint, state, "SELECT current_setting('server_version_num')::int >= 170000;") == 't'
    member = dict(DBClusterIdentifier='application', Engine='aurora-postgresql', DBInstanceClass='db.t3.medium')
    writer = api.create_db_instance(DBInstanceIdentifier='writer', **member)['DBInstance']
    assert writer['DBParameterGroups'] == [{'DBParameterGroupName': 'default.aurora-postgresql17', 'ParameterApplyStatus': 'in-sync'}]
    reader = api.create_db_instance(DBInstanceIdentifier='reader', DBParameterGroupName='default.aurora-postgresql17', **member)['DBInstance']
    assert sql(binaries, reader, state, "SELECT current_setting('server_version_num')::int >= 170000;") == 't'
    error('InvalidParameterValue', api.create_db_instance, DBInstanceIdentifier='wrong-member',
          DBParameterGroupName='default.aurora-postgresql16', **member)
    error('InvalidParameterValue', api.modify_db_instance, DBInstanceIdentifier='writer',
          DBParameterGroupName='default.aurora-postgresql16', ApplyImmediately=True)
    modified = api.modify_db_instance(DBInstanceIdentifier='writer',
        DBParameterGroupName='default.aurora-postgresql17', ApplyImmediately=True)['DBInstance']
    assert modified['DBParameterGroups'] == writer['DBParameterGroups']
    emulator.stop()
    with sqlite3.connect(state) as db:
        db.execute("UPDATE rds_resources SET document=json_set(document,'$.DBParameterGroups[0].DBParameterGroupName','default.aurora-postgresql16') WHERE kind='db' AND name='writer'")
    emulator()
    assert api.describe_db_instances(DBInstanceIdentifier='writer')['DBInstances'][0]['DBParameterGroups'] == writer['DBParameterGroups']
    for name in ['writer', 'reader']:
        api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True, DeleteAutomatedBackups=True)
