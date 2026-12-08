"""Aurora parameter groups apply to real PostgreSQL and preserve deferred values."""
import os
import subprocess
import select

import pytest
from test_rds import client, error
from test_rds_instances import postgres
from test_rds_clusters import create as create_cluster, sql
from test_discovered_logs import services


def create_parameters(api, name='application', **kwargs):
    return api.create_db_cluster_parameter_group(DBClusterParameterGroupName=name,
        DBParameterGroupFamily='aurora-postgresql16', Description='Application cluster', **kwargs)['DBClusterParameterGroup']


def parameters(api, name='application', **kwargs):
    return {p['ParameterName']: p for p in api.describe_db_cluster_parameters(DBClusterParameterGroupName=name, **kwargs)['Parameters']}


def create(api, name='application', **kwargs):
    cluster = create_cluster(api, name=name, **kwargs)
    api.create_db_instance(DBInstanceIdentifier=name+'-writer', DBClusterIdentifier=name, Engine='aurora-postgresql', DBInstanceClass='db.t3.medium')
    return cluster


def delete(api, name):
    api.delete_db_instance(DBInstanceIdentifier=name+'-writer', SkipFinalSnapshot=True)
    api.delete_db_cluster(DBClusterIdentifier=name, SkipFinalSnapshot=True)

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Set AWS_MOCK_TEST_RDS=1 for native PostgreSQL integration')


def change(name, value, method='immediate'):
    return {'ParameterName': name, 'ParameterValue': value, 'ApplyMethod': method}


def status(api, name='application'):
    return api.describe_db_clusters(DBClusterIdentifier=name)['DBClusters'][0]['DBClusterMembers'][0]['DBClusterParameterGroupStatus']


def test_live_dynamic_and_pending_static_settings_survive_restart(services, postgres):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    create_parameters(api, 'shared')
    first = create(api, DBClusterParameterGroupName='shared')
    second = create(api, name='second', DBClusterParameterGroupName='shared')
    baseline = {p.parent: p.read_text().splitlines()[0] for p in state.with_suffix('.rds').glob('*/pgdata/postmaster.pid')}
    api.modify_db_cluster_parameter_group(DBClusterParameterGroupName='shared', Parameters=[
        change('max_connections', '45', 'pending-reboot'), change('statement_timeout', '200'),
        change('work_mem', '8192', 'pending-reboot'), change('rds.force_ssl', '0')])
    for instance in [first, second]:
        assert sql(postgres, instance, state, 'SHOW max_connections; SHOW statement_timeout; SHOW work_mem;') == '100\n200ms\n4MB'
        assert 'statement timeout' in sql(postgres, instance, state, 'SELECT pg_sleep(1);', success=False)
        assert sql(postgres, instance, state, 'SELECT 1;', ssl='disable') == '1'
        assert status(api, instance['DBClusterIdentifier']) == 'pending-reboot'
    assert {p.parent: p.read_text().splitlines()[0] for p in state.with_suffix('.rds').glob('*/pgdata/postmaster.pid')} == baseline
    # No part of an invalid parameter batch reaches either database or the group.
    before = parameters(api, 'shared', Source='user')
    error('InvalidParameterValue', api.modify_db_cluster_parameter_group, DBClusterParameterGroupName='shared', Parameters=[change('statement_timeout', '900'), change('max_connections', '0', 'pending-reboot')])
    assert parameters(api, 'shared', Source='user') == before
    assert sql(postgres, first, state, 'SHOW statement_timeout;') == '200ms'
    process.kill(); process.wait(timeout=10); process, _, _ = services('rds', '--postgres-bin', str(postgres))
    assert status(api) == 'pending-reboot'
    assert sql(postgres, first, state, 'SHOW max_connections; SHOW work_mem; SHOW statement_timeout;') == '100\n4MB\n200ms'
    api.reboot_db_cluster(DBClusterIdentifier='application')
    assert status(api) == 'in-sync'
    assert status(api, 'second') == 'pending-reboot'
    assert sql(postgres, first, state, 'SHOW max_connections; SHOW work_mem;') == '45\n8MB'
    assert sql(postgres, second, state, 'SHOW max_connections; SHOW work_mem;') == '100\n4MB'
    api.stop_db_cluster(DBClusterIdentifier='second')
    api.modify_db_cluster_parameter_group(DBClusterParameterGroupName='shared', Parameters=[change('statement_timeout', '300')])
    assert sql(postgres, first, state, 'SHOW statement_timeout;') == '300ms'
    api.start_db_cluster(DBClusterIdentifier='second')
    assert sql(postgres, second, state, 'SHOW max_connections; SHOW work_mem; SHOW statement_timeout;') == '45\n8MB\n300ms'
    assert status(api, 'second') == 'in-sync'
    # An immediate update cancels a deferred dynamic value, and resetting a deferred
    # static value to the running default cancels the need for a reboot.
    api.modify_db_cluster_parameter_group(DBClusterParameterGroupName='shared', Parameters=[change('statement_timeout', '500', 'pending-reboot')])
    assert status(api) == 'pending-reboot'
    api.modify_db_cluster_parameter_group(DBClusterParameterGroupName='shared', Parameters=[change('statement_timeout', '600')])
    assert status(api) == 'in-sync'
    assert sql(postgres, first, state, 'SHOW statement_timeout;') == '600ms'
    api.reset_db_cluster_parameter_group(DBClusterParameterGroupName='shared', ResetAllParameters=True)
    for instance in [first, second]:
        assert status(api, instance['DBClusterIdentifier']) == 'pending-reboot'
        assert sql(postgres, instance, state, 'SHOW max_connections; SHOW work_mem; SHOW statement_timeout;') == '45\n4MB\n0'
        assert 'no pg_hba.conf entry' in sql(postgres, instance, state, 'SELECT 1;', ssl='disable', success=False)
        api.reboot_db_cluster(DBClusterIdentifier=instance['DBClusterIdentifier'])
        assert sql(postgres, instance, state, 'SHOW max_connections;') == '100'
        assert status(api, instance['DBClusterIdentifier']) == 'in-sync'
        delete(api, instance['DBClusterIdentifier'])
    assert parameters(api, 'shared', Source='user') == {}
    api.delete_db_cluster_parameter_group(DBClusterParameterGroupName='shared')


def test_pending_cancellation_and_existing_sql_connection(services, postgres):
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    create_parameters(api, 'app')
    instance = create(api, DBClusterParameterGroupName='app')
    env = dict(os.environ, PGPASSWORD="local'pass\\word1", PGSSLMODE='verify-full', PGSSLROOTCERT=str(state.with_suffix('.rds') / 'ca.crt'))
    connection = subprocess.Popen([str(postgres / 'psql'), '-XqAt', '--set=ON_ERROR_STOP=1',
        '--host=' + instance['Endpoint'], '--port=' + str(instance['Port']), '--username=developer', '--dbname=app'],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, bufsize=1, env=env)
    try:
        def query(statement):
            connection.stdin.write(statement + '\n'); connection.stdin.flush()
            ready, _, _ = select.select([connection.stdout], [], [], 5)
            assert ready, 'Persistent SQL connection did not respond'
            return connection.stdout.readline().strip()
        pid = query('SELECT pg_backend_pid();')
        assert pid.isdigit()
        api.modify_db_cluster_parameter_group(DBClusterParameterGroupName='app', Parameters=[change('work_mem', '8192'), change('max_connections', '50', 'pending-reboot')])
        assert query('SHOW work_mem;') == '8MB'
        assert query('SELECT pg_backend_pid();') == pid
        api.reset_db_cluster_parameter_group(DBClusterParameterGroupName='app', Parameters=[{'ParameterName': 'max_connections', 'ApplyMethod': 'pending-reboot'}])
        assert status(api) == 'in-sync'
        api.reset_db_cluster_parameter_group(DBClusterParameterGroupName='app', Parameters=[{'ParameterName': 'work_mem', 'ApplyMethod': 'pending-reboot'}])
        assert query('SHOW work_mem;') == '8MB'
        assert status(api) == 'pending-reboot'
        api.reset_db_cluster_parameter_group(DBClusterParameterGroupName='app', Parameters=[{'ParameterName': 'work_mem', 'ApplyMethod': 'immediate'}])
        assert query('SHOW work_mem;') == '4MB'
        assert status(api) == 'in-sync'
        assert query('SELECT pg_backend_pid();') == pid
    finally:
        connection.stdin.close()
        try: connection.wait(timeout=5)
        except subprocess.TimeoutExpired: connection.kill(); connection.wait(timeout=5)
    delete(api, 'application')
    api.delete_db_cluster_parameter_group(DBClusterParameterGroupName='app')


def test_reload_failure_remains_visible_and_recovers_without_losing_other_instances(services, postgres):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    create_parameters(api, 'shared')
    first = create(api, DBClusterParameterGroupName='shared')
    second = create(api, name='second', DBClusterParameterGroupName='shared')
    native_port = sql(postgres, first, state, 'SELECT inet_server_port()')
    data = next(p.parent for p in state.with_suffix('.rds').glob('*/pgdata/postmaster.pid') if p.read_text().splitlines()[3] == native_port)
    obstruction = data / 'postgresql.conf.next'
    obstruction.mkdir()
    try:
        error('InternalError', api.modify_db_cluster_parameter_group, DBClusterParameterGroupName='shared', Parameters=[change('statement_timeout', '500')])
        assert status(api) == 'failed-to-apply'
        assert status(api, 'second') == 'in-sync'
        assert sql(postgres, first, state, 'SHOW statement_timeout;') == '0'
        assert sql(postgres, second, state, 'SHOW statement_timeout;') == '500ms'
        assert parameters(api, 'shared', Source='user')['statement_timeout']['ParameterValue'] == '500'
    finally:
        obstruction.rmdir()
    process.terminate(); process.wait(timeout=20); services('rds', '--postgres-bin', str(postgres))
    assert status(api) == 'in-sync'
    assert sql(postgres, first, state, 'SHOW statement_timeout;') == '500ms'
    obstruction.mkdir()
    try:
        error('InternalError', api.modify_db_cluster_parameter_group, DBClusterParameterGroupName='shared', Parameters=[change('statement_timeout', '750')])
    finally:
        obstruction.rmdir()
    api.modify_db_cluster_parameter_group(DBClusterParameterGroupName='shared', Parameters=[change('statement_timeout', '750')])
    assert status(api) == 'in-sync'
    for instance in [first, second]:
        assert sql(postgres, instance, state, 'SHOW statement_timeout;') == '750ms'
        delete(api, instance['DBClusterIdentifier'])
    api.delete_db_cluster_parameter_group(DBClusterParameterGroupName='shared')

def test_parameter_groups_atomic_updates_tags_copy_restart_and_reset(services):
    process, endpoint, _ = services('rds')
    api = client(endpoint)
    group = create_parameters(api, 'Application', Tags=[{'Key': 'Environment', 'Value': 'dev / test'}])
    assert group['DBClusterParameterGroupName'] == 'application'
    assert group['DBParameterGroupFamily'] == 'aurora-postgresql16'
    arn = group['DBClusterParameterGroupArn']
    assert arn == 'arn:aws:rds:us-east-1:000000000000:cluster-pg:application'
    assert api.list_tags_for_resource(ResourceName=arn)['TagList'] == [{'Key': 'Environment', 'Value': 'dev / test'}]
    api.add_tags_to_resource(ResourceName=arn, Tags=[{'Key': 'Environment', 'Value': 'development'}, {'Key': 'Owner', 'Value': 'me'}])
    api.remove_tags_from_resource(ResourceName=arn, TagKeys=['Owner'])
    assert api.list_tags_for_resource(ResourceName=arn)['TagList'] == [{'Key': 'Environment', 'Value': 'development'}]
    changes = [{'ParameterName': 'log_statement', 'ParameterValue': 'all', 'ApplyMethod': 'immediate'},
        {'ParameterName': 'max_connections', 'ParameterValue': '120', 'ApplyMethod': 'pending-reboot'}]
    api.modify_db_cluster_parameter_group(DBClusterParameterGroupName='APPLICATION', Parameters=changes)
    values = parameters(api, Source='user')
    assert set(values) == {'log_statement', 'max_connections'}
    assert values['max_connections']['ParameterValue'] == '120'
    assert values['max_connections']['ApplyType'] == 'static'
    assert values['log_statement']['ApplyMethod'] == 'immediate'
    error('InvalidParameterValue', api.modify_db_cluster_parameter_group, DBClusterParameterGroupName='application', Parameters=[
        {'ParameterName': 'log_statement', 'ParameterValue': 'none', 'ApplyMethod': 'immediate'},
        {'ParameterName': 'max_connections', 'ParameterValue': '0', 'ApplyMethod': 'pending-reboot'}])
    assert parameters(api, Source='user') == values
    error('InvalidParameterValue', api.modify_db_cluster_parameter_group, DBClusterParameterGroupName='application', Parameters=[dict(changes[1], ApplyMethod='immediate')])
    copied = api.copy_db_cluster_parameter_group(SourceDBClusterParameterGroupIdentifier=arn, TargetDBClusterParameterGroupIdentifier='copy', TargetDBClusterParameterGroupDescription='Copied')['DBClusterParameterGroup']
    assert parameters(api, 'copy', Source='user') == values
    assert api.list_tags_for_resource(ResourceName=copied['DBClusterParameterGroupArn'])['TagList'] == []
    process.kill(); process.wait(timeout=10); services('rds')
    assert parameters(api, Source='user') == values
    api.reset_db_cluster_parameter_group(DBClusterParameterGroupName='application', Parameters=[{'ParameterName': 'log_statement', 'ApplyMethod': 'immediate'}])
    assert set(parameters(api, Source='user')) == {'max_connections'}
    api.reset_db_cluster_parameter_group(DBClusterParameterGroupName='application', ResetAllParameters=True)
    assert parameters(api, Source='user') == {}
    assert parameters(api)['log_statement']['ParameterValue'] == 'none'
    for name in ['application', 'copy']:
        api.delete_db_cluster_parameter_group(DBClusterParameterGroupName=name)
    response = error('DBParameterGroupNotFound', api.describe_db_cluster_parameter_groups, DBClusterParameterGroupName='application')
    assert response['ResponseMetadata']['HTTPStatusCode'] == 404


def test_parameter_validation_defaults_pagination_and_isolation(services):
    _, endpoint, _ = services('rds')
    api = client(endpoint)
    default = api.describe_db_cluster_parameter_groups()['DBClusterParameterGroups']
    assert [p['DBClusterParameterGroupName'] for p in default] == ['default.aurora-mysql8.0', 'default.aurora-mysql8.4', 'default.aurora-postgresql16', 'default.aurora-postgresql17', 'default.aurora-postgresql18']
    engine = api.describe_engine_default_cluster_parameters(DBParameterGroupFamily='aurora-postgresql16')['EngineDefaults']
    assert engine['DBParameterGroupFamily'] == 'aurora-postgresql16'
    assert engine['Parameters'] == list(parameters(api, 'default.aurora-postgresql16').values())
    error('InvalidParameterValue', api.delete_db_cluster_parameter_group, DBClusterParameterGroupName='default.aurora-postgresql16')
    error('InvalidParameterValue', api.modify_db_cluster_parameter_group, DBClusterParameterGroupName='default.aurora-postgresql16', Parameters=[{'ParameterName': 'log_statement', 'ParameterValue': 'all', 'ApplyMethod': 'immediate'}])
    for name in ['a--b', 'a-', '1abc', 'default', 'a_b']:
        error('InvalidParameterValue', api.create_db_cluster_parameter_group, DBClusterParameterGroupName=name, DBParameterGroupFamily='aurora-postgresql16', Description='test')
    error('InvalidParameterValue', api.create_db_cluster_parameter_group, DBClusterParameterGroupName='app', DBParameterGroupFamily='mysql8.0', Description='test')
    for i in range(23):
        create_parameters(api, f'group-{i:02}')
    error('DBParameterGroupAlreadyExists', api.create_db_cluster_parameter_group, DBClusterParameterGroupName='GROUP-00', DBParameterGroupFamily='aurora-postgresql16', Description='duplicate')
    page = api.describe_db_cluster_parameter_groups(MaxRecords=20)
    assert len(page['DBClusterParameterGroups']) == 20
    rest = api.describe_db_cluster_parameter_groups(Marker=page['Marker'])
    assert len(rest['DBClusterParameterGroups']) == 8 and 'Marker' not in rest
    assert len({p['DBClusterParameterGroupName'] for p in page['DBClusterParameterGroups'] + rest['DBClusterParameterGroups']}) == 28
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, account='123456789012')]:
        assert len(other.describe_db_cluster_parameter_groups()['DBClusterParameterGroups']) == 5
        error('DBParameterGroupNotFound', other.describe_db_cluster_parameter_groups, DBClusterParameterGroupName='group-00')
        error('InvalidParameterValue', other.describe_db_cluster_parameter_groups, Marker=page['Marker'])
    error('InvalidParameterValue', api.describe_db_cluster_parameters, DBClusterParameterGroupName='group-00', Marker=page['Marker'])
    error('InvalidParameterValue', api.describe_db_cluster_parameter_groups, MaxRecords=19)
    error('InvalidParameterValue', api.describe_db_cluster_parameter_groups, Marker='invalid')
    error('InvalidParameterValue', api.describe_db_cluster_parameter_groups, Filters=[{'Name': 'unknown', 'Values': ['x']}])
    error('InvalidParameterValue', api.modify_db_cluster_parameter_group, DBClusterParameterGroupName='group-00', Parameters=[{'ParameterName': 'unknown', 'ParameterValue': '1', 'ApplyMethod': 'immediate'}])


def test_reassociation_tracks_members_and_writer_reboot_without_losing_data(services, postgres):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    create_parameters(api, 'original'); create_parameters(api, 'replacement')
    api.modify_db_cluster_parameter_group(DBClusterParameterGroupName='replacement', Parameters=[change('max_connections','60','pending-reboot'),change('work_mem','8192')])
    cluster = create(api, DBClusterParameterGroupName='original')
    sql(postgres, cluster, state, "CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)")
    api.modify_db_cluster(DBClusterIdentifier='application', DBClusterParameterGroupName='replacement', ApplyImmediately=True)
    assert status(api) == 'pending-reboot'
    api.delete_db_cluster_parameter_group(DBClusterParameterGroupName='original')
    error('InvalidDBParameterGroupState', api.delete_db_cluster_parameter_group, DBClusterParameterGroupName='replacement')
    api.create_db_instance(DBInstanceIdentifier='reader',DBClusterIdentifier='application',Engine='aurora-postgresql',DBInstanceClass='db.t3.medium')
    assert {m['DBClusterParameterGroupStatus'] for m in api.describe_db_clusters()['DBClusters'][0]['DBClusterMembers']} == {'pending-reboot'}
    process.kill(); process.wait(timeout=10); services('rds', '--postgres-bin', str(postgres))
    assert sql(postgres, cluster, state, 'SHOW max_connections; SHOW work_mem') == '100\n4MB'
    api.failover_db_cluster(DBClusterIdentifier='application', TargetDBInstanceIdentifier='reader')
    api.reboot_db_instance(DBInstanceIdentifier='application-writer')
    assert sql(postgres, cluster, state, 'SHOW max_connections; SHOW work_mem') == '100\n4MB'
    assert status(api) == 'pending-reboot'
    api.reboot_db_instance(DBInstanceIdentifier='reader')
    assert sql(postgres, cluster, state, 'SHOW max_connections; SHOW work_mem; SELECT value FROM saved') == '60\n8MB\n42'
    assert {m['DBClusterParameterGroupStatus'] for m in api.describe_db_clusters()['DBClusters'][0]['DBClusterMembers']} == {'in-sync'}
    api.modify_db_cluster(DBClusterIdentifier='application', DBClusterParameterGroupName='default.aurora-postgresql16', ApplyImmediately=False)
    assert status(api) == 'pending-reboot'
    api.delete_db_cluster_parameter_group(DBClusterParameterGroupName='replacement')
    api.stop_db_cluster(DBClusterIdentifier='application'); api.start_db_cluster(DBClusterIdentifier='application')
    assert sql(postgres, cluster, state, 'SHOW max_connections; SHOW work_mem; SELECT value FROM saved') == '100\n4MB\n42'
    assert status(api) == 'in-sync'
    api.delete_db_instance(DBInstanceIdentifier='reader',SkipFinalSnapshot=True)
    delete(api, 'application')


def test_parameter_transaction_and_reload_checkpoints_recover(services, postgres):
    import sqlite3
    from test_discovered_logs import until
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    create_parameters(api, 'shared')
    first = create(api, DBClusterParameterGroupName='shared'); second = create(api, name='second', DBClusterParameterGroupName='shared')
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_group_update BEFORE UPDATE ON rds_resources WHEN NEW.kind='cluster' AND NEW.name='second' AND json_extract(NEW.document,'$.Local.Parameters.statement_timeout.ParameterValue')='500' BEGIN SELECT RAISE(ABORT,'injected group update failure'); END")
    error('InternalError', api.modify_db_cluster_parameter_group, DBClusterParameterGroupName='shared', Parameters=[change('statement_timeout','500')])
    assert parameters(api, 'shared', Source='user') == {}
    for cluster in [first, second]:
        assert sql(postgres, cluster, state, 'SHOW statement_timeout') == '0'
        assert status(api, cluster['DBClusterIdentifier']) == 'in-sync'
    with sqlite3.connect(state) as db:
        db.execute('DROP TRIGGER fail_group_update')
        db.execute("CREATE TRIGGER fail_reload_ready BEFORE UPDATE ON rds_resources WHEN NEW.kind='cluster' AND NEW.name='application' AND json_extract(OLD.document,'$.Local.ReloadPending')=1 AND json_extract(NEW.document,'$.Local.ReloadPending')=0 BEGIN SELECT RAISE(ABORT,'injected reload checkpoint failure'); END")
    error('InternalError', api.modify_db_cluster_parameter_group, DBClusterParameterGroupName='shared', Parameters=[change('statement_timeout','750')])
    assert sql(postgres, first, state, 'SHOW statement_timeout') == '750ms'
    assert status(api) == 'applying'
    # A failed checkpoint in one cluster does not strand another cluster's pending reload.
    until(lambda: sql(postgres, second, state, 'SHOW statement_timeout') == '750ms')
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_reload_ready')
    services('rds', '--postgres-bin', str(postgres))
    for cluster in [first, second]:
        assert status(api, cluster['DBClusterIdentifier']) == 'in-sync'
        assert sql(postgres, cluster, state, 'SHOW statement_timeout') == '750ms'
        delete(api, cluster['DBClusterIdentifier'])
    api.delete_db_cluster_parameter_group(DBClusterParameterGroupName='shared')


def test_snapshot_restore_uses_selected_cluster_group_and_protects_attachment(services, postgres):
    from test_rds_cluster_snapshots import snapshot, restore
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    create_parameters(api, 'tuned')
    api.modify_db_cluster_parameter_group(DBClusterParameterGroupName='tuned', Parameters=[change('max_connections','55','pending-reboot'),change('work_mem','12288')])
    source = create_cluster(api)
    sql(postgres, source, state, 'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(7)')
    snapshot(api)
    restored = restore(api, DBClusterParameterGroupName='tuned')
    assert restored['DBClusterParameterGroup'] == 'tuned'
    assert sql(postgres, restored, state, 'SHOW max_connections; SHOW work_mem; SELECT value FROM saved') == '55\n12MB\n7'
    error('InvalidDBParameterGroupState', api.delete_db_cluster_parameter_group, DBClusterParameterGroupName='tuned')
    error('DBParameterGroupNotFound', api.modify_db_cluster, DBClusterIdentifier='restored', DBClusterParameterGroupName='missing')
    assert api.describe_db_clusters(DBClusterIdentifier='restored')['DBClusters'][0]['DBClusterParameterGroup'] == 'tuned'
    for name in ['application','restored']: api.delete_db_cluster(DBClusterIdentifier=name, SkipFinalSnapshot=True)
    api.delete_db_cluster_parameter_group(DBClusterParameterGroupName='tuned')
    api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='backup')

def test_aws_cli_parameter_defaults_apply_to_native_cluster(services, postgres):
    import json
    from test_logs_cli import cli
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    create_parameters(api, 'cli-settings')
    source = create(api, DBClusterParameterGroupName='cli-settings')
    changed = json.loads(cli(endpoint, 'rds', 'modify-db-cluster-parameter-group', '--db-cluster-parameter-group-name', 'cli-settings',
        '--parameters', 'ParameterName=work_mem,ParameterValue=8192', 'ParameterName=max_connections,ParameterValue=50'))
    assert changed['DBClusterParameterGroupName'] == 'cli-settings'
    assert sql(postgres, source, state, 'SHOW work_mem; SHOW max_connections') == '8MB\n100'
    values = parameters(api, 'cli-settings', Source='user')
    assert values['work_mem']['ApplyMethod'] == 'immediate'
    assert values['max_connections']['ApplyMethod'] == 'pending-reboot'
    error('InvalidParameterValue', api.copy_db_cluster_parameter_group,
        SourceDBClusterParameterGroupIdentifier='default.aurora-postgresql16',
        TargetDBClusterParameterGroupIdentifier='copy', TargetDBClusterParameterGroupDescription='invalid default copy')
    api.reboot_db_instance(DBInstanceIdentifier='application-writer')
    assert sql(postgres, source, state, 'SHOW max_connections') == '50'
    delete(api, 'application')
    api.delete_db_cluster_parameter_group(DBClusterParameterGroupName='cli-settings')
