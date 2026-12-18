import os
import subprocess
import select

import pytest
from test_rds import client, create_parameters, error, parameters
from test_rds_instances import postgres, create, sql

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Set AWS_MOCK_TEST_RDS=1 for native PostgreSQL integration')


def change(name, value, method='immediate'):
    return {'ParameterName': name, 'ParameterValue': value, 'ApplyMethod': method}


def status(api, name='application'):
    return api.describe_db_instances(DBInstanceIdentifier=name)['DBInstances'][0]['DBParameterGroups'][0]['ParameterApplyStatus']


def test_parameter_group_association_waits_for_reboot_and_accepts_dynamic_edits(emulator, postgres):
    _, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    create_parameters(api, 'original')
    create_parameters(api, 'replacement')
    api.create_db_parameter_group(DBParameterGroupName='incompatible', DBParameterGroupFamily='postgres17', Description='Different engine version')
    api.modify_db_parameter_group(DBParameterGroupName='original', Parameters=[change('statement_timeout', '150')])
    api.modify_db_parameter_group(DBParameterGroupName='replacement', Parameters=[
        change('statement_timeout', '200'), change('max_connections', '45', 'pending-reboot')])
    instance = create(api, DBParameterGroupName='original')
    before = api.describe_db_instances(DBInstanceIdentifier='application')['DBInstances'][0]
    error('InvalidParameterValue', api.modify_db_instance, DBInstanceIdentifier='application',
        DBParameterGroupName='incompatible', AllocatedStorage=30, ApplyImmediately=True)
    assert api.describe_db_instances(DBInstanceIdentifier='application')['DBInstances'][0] == before
    assert sql(postgres, instance, state, 'SHOW statement_timeout; SHOW max_connections;') == '150ms\n100'

    modified = api.modify_db_instance(DBInstanceIdentifier='application', DBParameterGroupName='replacement', ApplyImmediately=True)['DBInstance']
    assert modified['DBParameterGroups'] == [{'DBParameterGroupName': 'replacement', 'ParameterApplyStatus': 'pending-reboot'}]
    assert sql(postgres, instance, state, 'SHOW statement_timeout; SHOW max_connections;') == '150ms\n100'
    api.delete_db_parameter_group(DBParameterGroupName='original')
    error('InvalidDBParameterGroupState', api.delete_db_parameter_group, DBParameterGroupName='replacement')

    api.modify_db_parameter_group(DBParameterGroupName='replacement', Parameters=[change('statement_timeout', '300')])
    assert sql(postgres, instance, state, 'SHOW statement_timeout; SHOW max_connections;') == '300ms\n100'
    assert status(api) == 'pending-reboot'
    api.reboot_db_instance(DBInstanceIdentifier='application')
    assert sql(postgres, instance, state, 'SHOW statement_timeout; SHOW max_connections;') == '300ms\n45'
    assert status(api) == 'in-sync'
    error('InvalidDBParameterGroupState', api.delete_db_parameter_group, DBParameterGroupName='replacement')
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    api.delete_db_parameter_group(DBParameterGroupName='replacement')
    api.delete_db_parameter_group(DBParameterGroupName='incompatible')


def test_live_dynamic_and_pending_static_settings_survive_restart(emulator, postgres):
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    create_parameters(api, 'shared')
    first = create(api, DBParameterGroupName='shared')
    second = create(api, name='second', DBParameterGroupName='shared')
    baseline = {p.parent: p.read_text().splitlines()[0] for p in state.with_suffix('.rds').glob('*/pgdata/postmaster.pid')}
    api.modify_db_parameter_group(DBParameterGroupName='shared', Parameters=[
        change('max_connections', '45', 'pending-reboot'), change('statement_timeout', '200'),
        change('work_mem', '8192', 'pending-reboot'), change('rds.force_ssl', '0')])
    for instance in [first, second]:
        assert sql(postgres, instance, state, 'SHOW max_connections; SHOW statement_timeout; SHOW work_mem;') == '100\n200ms\n4MB'
        assert 'statement timeout' in sql(postgres, instance, state, 'SELECT pg_sleep(1);', success=False)
        assert sql(postgres, instance, state, 'SELECT 1;', ssl='disable') == '1'
        assert status(api, instance['DBInstanceIdentifier']) == 'pending-reboot'
    assert {p.parent: p.read_text().splitlines()[0] for p in state.with_suffix('.rds').glob('*/pgdata/postmaster.pid')} == baseline
    # No part of an invalid parameter batch reaches either database or the group.
    before = parameters(api, 'shared', Source='user')
    error('InvalidParameterValue', api.modify_db_parameter_group, DBParameterGroupName='shared', Parameters=[change('statement_timeout', '900'), change('max_connections', '0', 'pending-reboot')])
    assert parameters(api, 'shared', Source='user') == before
    assert sql(postgres, first, state, 'SHOW statement_timeout;') == '200ms'
    process.kill(); process.wait(timeout=10); process, _, _ = emulator()
    assert status(api) == 'pending-reboot'
    assert sql(postgres, first, state, 'SHOW max_connections; SHOW work_mem; SHOW statement_timeout;') == '100\n4MB\n200ms'
    api.reboot_db_instance(DBInstanceIdentifier='application')
    assert status(api) == 'in-sync'
    assert status(api, 'second') == 'pending-reboot'
    assert sql(postgres, first, state, 'SHOW max_connections; SHOW work_mem;') == '45\n8MB'
    assert sql(postgres, second, state, 'SHOW max_connections; SHOW work_mem;') == '100\n4MB'
    api.stop_db_instance(DBInstanceIdentifier='second')
    api.modify_db_parameter_group(DBParameterGroupName='shared', Parameters=[change('statement_timeout', '300')])
    assert sql(postgres, first, state, 'SHOW statement_timeout;') == '300ms'
    api.start_db_instance(DBInstanceIdentifier='second')
    assert sql(postgres, second, state, 'SHOW max_connections; SHOW work_mem; SHOW statement_timeout;') == '45\n8MB\n300ms'
    assert status(api, 'second') == 'in-sync'
    # An immediate update cancels a deferred dynamic value, and resetting a deferred
    # static value to the running default cancels the need for a reboot.
    api.modify_db_parameter_group(DBParameterGroupName='shared', Parameters=[change('statement_timeout', '500', 'pending-reboot')])
    assert status(api) == 'pending-reboot'
    api.modify_db_parameter_group(DBParameterGroupName='shared', Parameters=[change('statement_timeout', '600')])
    assert status(api) == 'in-sync'
    assert sql(postgres, first, state, 'SHOW statement_timeout;') == '600ms'
    api.reset_db_parameter_group(DBParameterGroupName='shared', ResetAllParameters=True)
    for instance in [first, second]:
        assert status(api, instance['DBInstanceIdentifier']) == 'pending-reboot'
        assert sql(postgres, instance, state, 'SHOW max_connections; SHOW work_mem; SHOW statement_timeout;') == '45\n4MB\n0'
        assert 'no pg_hba.conf entry' in sql(postgres, instance, state, 'SELECT 1;', ssl='disable', success=False)
        api.reboot_db_instance(DBInstanceIdentifier=instance['DBInstanceIdentifier'])
        assert sql(postgres, instance, state, 'SHOW max_connections;') == '100'
        assert status(api, instance['DBInstanceIdentifier']) == 'in-sync'
        api.delete_db_instance(DBInstanceIdentifier=instance['DBInstanceIdentifier'], SkipFinalSnapshot=True)
    assert parameters(api, 'shared', Source='user') == {}
    api.delete_db_parameter_group(DBParameterGroupName='shared')


def test_pending_cancellation_and_existing_sql_connection(emulator, postgres):
    _, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    create_parameters(api, 'app')
    instance = create(api, DBParameterGroupName='app')
    env = dict(os.environ, PGPASSWORD="local'pass\\word1", PGSSLMODE='verify-full', PGSSLROOTCERT=str(state.with_suffix('.rds') / 'ca.crt'))
    connection = subprocess.Popen([str(postgres / 'psql'), '-XqAt', '--set=ON_ERROR_STOP=1',
        '--host=' + instance['Endpoint']['Address'], '--port=' + str(instance['Endpoint']['Port']), '--username=developer', '--dbname=app'],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, bufsize=1, env=env)
    try:
        def query(statement):
            connection.stdin.write(statement + '\n'); connection.stdin.flush()
            ready, _, _ = select.select([connection.stdout], [], [], 5)
            assert ready, 'Persistent SQL connection did not respond'
            return connection.stdout.readline().strip()
        pid = query('SELECT pg_backend_pid();')
        assert pid.isdigit()
        api.modify_db_parameter_group(DBParameterGroupName='app', Parameters=[change('work_mem', '8192'), change('max_connections', '50', 'pending-reboot')])
        assert query('SHOW work_mem;') == '8MB'
        assert query('SELECT pg_backend_pid();') == pid
        api.reset_db_parameter_group(DBParameterGroupName='app', Parameters=[{'ParameterName': 'max_connections', 'ApplyMethod': 'pending-reboot'}])
        assert status(api) == 'in-sync'
        api.reset_db_parameter_group(DBParameterGroupName='app', Parameters=[{'ParameterName': 'work_mem', 'ApplyMethod': 'pending-reboot'}])
        assert query('SHOW work_mem;') == '8MB'
        assert status(api) == 'pending-reboot'
        api.reset_db_parameter_group(DBParameterGroupName='app', Parameters=[{'ParameterName': 'work_mem', 'ApplyMethod': 'immediate'}])
        assert query('SHOW work_mem;') == '4MB'
        assert status(api) == 'in-sync'
        assert query('SELECT pg_backend_pid();') == pid
    finally:
        connection.stdin.close()
        try: connection.wait(timeout=5)
        except subprocess.TimeoutExpired: connection.kill(); connection.wait(timeout=5)
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    api.delete_db_parameter_group(DBParameterGroupName='app')


def test_reload_failure_remains_visible_and_recovers_without_losing_other_instances(emulator, postgres):
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    create_parameters(api, 'shared')
    first = create(api, DBParameterGroupName='shared')
    second = create(api, name='second', DBParameterGroupName='shared')
    native_port = sql(postgres, first, state, 'SELECT inet_server_port()')
    data = next(p.parent for p in state.with_suffix('.rds').glob('*/pgdata/postmaster.pid') if p.read_text().splitlines()[3] == native_port)
    obstruction = data / 'postgresql.conf.next'
    obstruction.mkdir()
    try:
        error('InternalError', api.modify_db_parameter_group, DBParameterGroupName='shared', Parameters=[change('statement_timeout', '500')])
        assert status(api) == 'failed-to-apply'
        assert status(api, 'second') == 'in-sync'
        assert sql(postgres, first, state, 'SHOW statement_timeout;') == '0'
        assert sql(postgres, second, state, 'SHOW statement_timeout;') == '500ms'
        assert parameters(api, 'shared', Source='user')['statement_timeout']['ParameterValue'] == '500'
    finally:
        obstruction.rmdir()
    process.terminate(); process.wait(timeout=20); emulator()
    assert status(api) == 'in-sync'
    assert sql(postgres, first, state, 'SHOW statement_timeout;') == '500ms'
    obstruction.mkdir()
    try:
        error('InternalError', api.modify_db_parameter_group, DBParameterGroupName='shared', Parameters=[change('statement_timeout', '750')])
    finally:
        obstruction.rmdir()
    api.modify_db_parameter_group(DBParameterGroupName='shared', Parameters=[change('statement_timeout', '750')])
    assert status(api) == 'in-sync'
    for instance in [first, second]:
        assert sql(postgres, instance, state, 'SHOW statement_timeout;') == '750ms'
        api.delete_db_instance(DBInstanceIdentifier=instance['DBInstanceIdentifier'], SkipFinalSnapshot=True)
    api.delete_db_parameter_group(DBParameterGroupName='shared')


def test_reassociation_discards_previous_pending_values_and_survives_failover(emulator, postgres):
    _, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    create_parameters(api, 'original')
    api.modify_db_parameter_group(DBParameterGroupName='original', Parameters=[change('statement_timeout', '150')])
    instance = create(api, DBParameterGroupName='original', MultiAZ=True)
    api.modify_db_parameter_group(DBParameterGroupName='original',
        Parameters=[change('max_connections', '45', 'pending-reboot')])
    api.modify_db_instance(DBInstanceIdentifier='application', DBParameterGroupName='default.postgres16',
        ApplyImmediately=False)
    api.reboot_db_instance(DBInstanceIdentifier='application', ForceFailover=True)
    assert status(api) == 'pending-reboot'
    assert sql(postgres, instance, state, 'SHOW statement_timeout; SHOW max_connections;') == '150ms\n100'
    api.reboot_db_instance(DBInstanceIdentifier='application')
    assert status(api) == 'in-sync'
    assert sql(postgres, instance, state, 'SHOW statement_timeout; SHOW max_connections;') == '0\n100'
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    api.delete_db_parameter_group(DBParameterGroupName='original')
