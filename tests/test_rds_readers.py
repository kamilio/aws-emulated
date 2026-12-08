"""Aurora reader instances use native recovery, including prepared SQL and TLS."""
import os
import signal
import shutil
from pathlib import Path

import pytest

from test_discovered_logs import services, until
from test_rds import client
from test_rds_clusters import create as create_cluster
from test_rds_instances import postgres, sql
from test_rds_members import create

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


@pytest.mark.parametrize('major', ['16', '17'])
def test_readers_enforce_recovery_and_follow_writer_changes(services, postgres, major):
    if major == '17':
        if not os.environ.get('AWS_MOCK_POSTGRES17_BIN'):
            pytest.skip('Set AWS_MOCK_POSTGRES17_BIN for PostgreSQL 17 readers')
        postgres = Path(os.environ['AWS_MOCK_POSTGRES17_BIN']).resolve()
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    cluster = api.create_db_cluster(DBClusterIdentifier='application', Engine='aurora-postgresql', EngineVersion=major,
                          MasterUsername='developer', MasterUserPassword="local'pass\\word1", DatabaseName='app', BackupRetentionPeriod=0)['DBCluster']
    cluster_reader = {'Endpoint': {'Address': cluster['ReaderEndpoint'], 'Port': cluster['Port']}}
    assert cluster['ReaderEndpoint'] != cluster['Endpoint']
    assert sql(postgres, cluster_reader, state, 'SELECT pg_is_in_recovery()') == 'f'
    original = create(api)
    sql(postgres, original, state, 'CREATE TABLE jobs(id int PRIMARY KEY); INSERT INTO jobs VALUES(1)')
    reader = create(api, 'reader')
    assert sql(postgres, reader, state, 'SELECT pg_is_in_recovery(), count(*) FROM jobs') == 't|1'
    assert sql(postgres, cluster_reader, state, 'SELECT pg_is_in_recovery(), count(*) FROM jobs') == 't|1'
    assert 'read-only' in sql(postgres, cluster_reader, state, 'DELETE FROM jobs', success=False)
    for statement in [
        'INSERT INTO jobs VALUES(2)',
        'PREPARE enqueue(int) AS INSERT INTO jobs VALUES($1); EXECUTE enqueue(2)',
        'BEGIN READ WRITE; INSERT INTO jobs VALUES(2); COMMIT',
        'SET default_transaction_read_only=off; INSERT INTO jobs VALUES(2)',
        'CREATE TABLE forbidden(id int)',
    ]:
        failure = sql(postgres, reader, state, statement, success=False)
        assert 'read-only' in failure or 'during recovery' in failure
    assert 'password authentication failed' in sql(postgres, reader, state, 'SELECT 1', password='wrong', success=False)
    assert 'no pg_hba.conf entry' in sql(postgres, reader, state, 'SELECT 1', ssl='disable', success=False)
    api.failover_db_cluster(DBClusterIdentifier='application', TargetDBInstanceIdentifier='reader')
    assert sql(postgres, reader, state, 'SELECT pg_is_in_recovery()') == 'f'
    sql(postgres, reader, state, 'INSERT INTO jobs VALUES(2)')
    until(lambda: sql(postgres, original, state, 'SELECT count(*) FROM jobs') == '2')
    assert 'read-only' in sql(postgres, original, state, 'DELETE FROM jobs', success=False)
    api.stop_db_cluster(DBClusterIdentifier='application')
    api.start_db_cluster(DBClusterIdentifier='application')
    assert sql(postgres, original, state, 'SELECT pg_is_in_recovery(), count(*) FROM jobs') == 't|2'
    process.terminate(); process.wait(timeout=30)
    services('rds', '--postgres-bin', str(postgres))
    assert sql(postgres, original, state, 'SELECT pg_is_in_recovery(), count(*) FROM jobs') == 't|2'
    api.delete_db_instance(DBInstanceIdentifier='reader')
    assert sql(postgres, cluster_reader, state, 'SELECT pg_is_in_recovery()') == 'f'
    sql(postgres, original, state, 'INSERT INTO jobs VALUES(3)')
    api.delete_db_instance(DBInstanceIdentifier='writer')
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    assert not list(state.with_suffix('.rds').glob('*/reader*'))


def test_reader_crash_and_disposable_copy_recovery(services, postgres):
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    create_cluster(api)
    original = create(api)
    reader = create(api, 'reader')
    sql(postgres, original, state, 'CREATE TABLE jobs(id int); INSERT INTO jobs VALUES(1)')
    reader_data = next(state.with_suffix('.rds').glob('*/reader-*/pgdata'))
    pid = int((reader_data / 'postmaster.pid').read_text().splitlines()[0])
    os.kill(pid, signal.SIGKILL)
    sql(postgres, original, state, 'INSERT INTO jobs VALUES(2)')
    def restarted():
        try:
            return int((reader_data / 'postmaster.pid').read_text().splitlines()[0]) != pid
        except (FileNotFoundError, IndexError):
            return False
    until(restarted)
    until(lambda: api.describe_db_instances(DBInstanceIdentifier='reader')['DBInstances'][0]['DBInstanceStatus'] == 'available')
    assert sql(postgres, reader, state, 'SELECT pg_is_in_recovery(), count(*) FROM jobs') == 't|2'
    api.stop_db_cluster(DBClusterIdentifier='application')
    shutil.rmtree(reader_data)
    api.start_db_cluster(DBClusterIdentifier='application')
    assert sql(postgres, reader, state, 'SELECT pg_is_in_recovery(), count(*) FROM jobs') == 't|2'
    for name in ['reader', 'writer']:
        api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_reader_parameter_reload_and_password_rotation(services, postgres):
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    api.create_db_cluster_parameter_group(DBClusterParameterGroupName='readers',
        DBParameterGroupFamily='aurora-postgresql16', Description='Reader settings')
    create_cluster(api, DBClusterParameterGroupName='readers')
    original = create(api)
    reader = create(api, 'reader')
    api.modify_db_cluster_parameter_group(DBClusterParameterGroupName='readers', Parameters=[
        dict(ParameterName='work_mem', ParameterValue='8192', ApplyMethod='immediate'),
        dict(ParameterName='rds.force_ssl', ParameterValue='0', ApplyMethod='immediate')])
    for member in [original, reader]:
        assert sql(postgres, member, state, 'SHOW work_mem', ssl='disable') == '8MB'
    api.modify_db_cluster(DBClusterIdentifier='application', MasterUserPassword='new-reader-password', ApplyImmediately=True)
    assert sql(postgres, reader, state, 'SELECT 42', password='new-reader-password') == '42'
    for name in ['reader', 'writer']:
        api.delete_db_instance(DBInstanceIdentifier=name)
    # A reader-free cluster can restart and apply settings without a standby.
    api.stop_db_cluster(DBClusterIdentifier='application')
    api.start_db_cluster(DBClusterIdentifier='application')
    api.modify_db_cluster_parameter_group(DBClusterParameterGroupName='readers', Parameters=[
        dict(ParameterName='work_mem', ParameterValue='4096', ApplyMethod='immediate')])
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    api.delete_db_cluster_parameter_group(DBClusterParameterGroupName='readers')


def test_snapshot_restore_creates_an_independent_reader_backend(services, postgres):
    from test_rds_cluster_snapshots import snapshot, restore
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    create_cluster(api)
    original = create(api)
    sql(postgres, original, state, 'CREATE TABLE saved(id int); INSERT INTO saved VALUES(1)')
    create(api, 'reader')
    snapshot(api)
    restored = restore(api)
    create(api, 'restored-writer', cluster='restored')
    copy_reader = create(api, 'restored-reader', cluster='restored')
    sql(postgres, original, state, 'INSERT INTO saved VALUES(2)')
    assert sql(postgres, copy_reader, state, 'SELECT pg_is_in_recovery(), count(*) FROM saved') == 't|1'
    endpoint = {'Endpoint': {'Address': restored['ReaderEndpoint'], 'Port': restored['Port']}}
    assert sql(postgres, endpoint, state, 'SELECT count(*) FROM saved') == '1'
    assert 'read-only' in sql(postgres, endpoint, state, 'DELETE FROM saved', success=False)
    for name in ['reader', 'writer', 'restored-reader', 'restored-writer']:
        api.delete_db_instance(DBInstanceIdentifier=name)
    for name in ['application', 'restored']:
        api.delete_db_cluster(DBClusterIdentifier=name, SkipFinalSnapshot=True)
    api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='backup')


def test_deleting_stopped_reader_does_not_reopen_cluster_listener(services, postgres):
    import socket
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    cluster = create_cluster(api)
    create(api)
    create(api, 'reader')
    api.stop_db_cluster(DBClusterIdentifier='application')
    api.delete_db_instance(DBInstanceIdentifier='reader')
    for host in [cluster['Endpoint'], cluster['ReaderEndpoint']]:
        with pytest.raises(ConnectionRefusedError):
            socket.create_connection((host, cluster['Port']), timeout=1)
    api.start_db_cluster(DBClusterIdentifier='application')
    endpoint = {'Endpoint': {'Address': cluster['ReaderEndpoint'], 'Port': cluster['Port']}}
    assert sql(postgres, endpoint, state, 'SELECT pg_is_in_recovery()') == 'f'
    api.delete_db_instance(DBInstanceIdentifier='writer')
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_external_bind_uses_member_readers_instead_of_advertising_writable_reader_alias(services, postgres):
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres), bind='0.0.0.0')
    api = client(endpoint)
    create_cluster(api)
    create(api)
    reader = create(api, 'reader')
    assert 'ReaderEndpoint' not in api.describe_db_clusters()['DBClusters'][0]
    assert [endpoint['EndpointType'] for endpoint in api.describe_db_cluster_endpoints()['DBClusterEndpoints']] == ['WRITER']
    assert sql(postgres, reader, state, 'SELECT pg_is_in_recovery()') == 't'
    assert 'read-only' in sql(postgres, reader, state, 'CREATE TABLE forbidden(id int)', success=False)
    api.delete_db_instance(DBInstanceIdentifier='reader')
    api.delete_db_instance(DBInstanceIdentifier='writer')
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
