"""Native preload extensions, scheduled SQL, and restricted installation privileges."""
import os
from pathlib import Path
import subprocess

import pytest

from test_discovered_logs import until
from test_rds import client, error
from test_rds_instances import sql

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS_EXTENSIONS') != '1',
    reason='Requires PostgreSQL 17 with pg_cron, pg_stat_statements and pgextwlist installed')


@pytest.mark.parametrize('cluster', [False, True])
def test_native_extensions_keep_privileges_transactions_and_scheduled_jobs(emulator, cluster):
    postgres = Path(os.environ['AWS_MOCK_POSTGRES17_BIN']).resolve()
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    key = 'DBClusterParameterGroupName' if cluster else 'DBParameterGroupName'
    create_group = api.create_db_cluster_parameter_group if cluster else api.create_db_parameter_group
    modify_group = api.modify_db_cluster_parameter_group if cluster else api.modify_db_parameter_group
    create_group(**{key: 'extensions'}, DBParameterGroupFamily=('aurora-postgresql17' if cluster else 'postgres17'), Description='Native extensions')
    settings = {'shared_preload_libraries': 'pg_stat_statements,pg_cron', 'cron.database_name': 'app',
                'cron.log_run': 'off', 'tcp_keepalives_idle': '5', 'tcp_keepalives_interval': '1', 'tcp_keepalives_count': '5'}
    modify_group(**{key: 'extensions'}, Parameters=[dict(ParameterName=name, ParameterValue=value,
        ApplyMethod='pending-reboot' if name.startswith('cron.') or name == 'shared_preload_libraries' else 'immediate') for name, value in settings.items()])
    error('InvalidParameterValue', modify_group, **{key: 'extensions'}, Parameters=[
        dict(ParameterName='shared_preload_libraries', ParameterValue='/arbitrary/library', ApplyMethod='pending-reboot')])
    request = dict(EngineVersion='17', MasterUsername='developer', MasterUserPassword="local'pass\\word1", BackupRetentionPeriod=0)
    if cluster:
        doc = api.create_db_cluster(DBClusterIdentifier='application', Engine='aurora-postgresql', DatabaseName='app', **{key: 'extensions'}, **request)['DBCluster']
        instance = {'Endpoint': {'Address': doc['Endpoint'], 'Port': doc['Port']}}
        for name in ['writer', 'reader']:
            api.create_db_instance(DBInstanceIdentifier=name, DBClusterIdentifier='application', Engine='aurora-postgresql', DBInstanceClass='db.t3.medium')
    else:
        instance = api.create_db_instance(DBInstanceIdentifier='application', Engine='postgres', DBName='app',
            DBInstanceClass='db.t3.micro', AllocatedStorage=20, **{key: 'extensions'}, **request)['DBInstance']
    query = lambda statement, **kw: sql(postgres, instance, state, statement, **kw)
    assert query('SHOW tcp_keepalives_idle; SHOW tcp_keepalives_interval; SHOW tcp_keepalives_count') == '5\n1\n5'
    assert query("SELECT current_user, rolsuper FROM pg_roles WHERE rolname=current_user") == 'developer|f'
    query("CREATE ROLE restricted LOGIN PASSWORD 'restricted-local'; GRANT CREATE ON DATABASE app TO restricted")
    env = dict(os.environ, PGPASSWORD='restricted-local', PGSSLMODE='verify-full',
        PGSSLROOTCERT=str(state.with_suffix('.rds') / 'ca.crt'), PGCONNECT_TIMEOUT='2')
    def restricted(statement):
        result = subprocess.run([str(postgres / 'psql'), '-XqAt', '--set=ON_ERROR_STOP=1',
            '--host='+instance['Endpoint']['Address'], '--port='+str(instance['Endpoint']['Port']),
            '--username=restricted', '--dbname=app', '--command='+statement], env=env, capture_output=True, text=True, timeout=10)
        assert result.returncode != 0, result.stdout
    restricted('CREATE EXTENSION pg_cron')
    restricted("SET extwlist.extensions='pg_cron'; CREATE EXTENSION pg_cron")
    query('BEGIN; CREATE EXTENSION pg_stat_statements; ROLLBACK')
    assert query("SELECT count(*) FROM pg_extension WHERE extname='pg_stat_statements'") == '0'
    query('CREATE EXTENSION pg_stat_statements; CREATE EXTENSION pg_cron')
    assert int(query('SELECT count(*) FROM pg_stat_statements')) > 0
    assert 'permission denied' in query("SELECT pg_read_file('/etc/passwd')", success=False)
    assert 'superuser' in query('ALTER ROLE developer SUPERUSER', success=False).lower()
    query('CREATE TABLE ticks(id bigserial PRIMARY KEY)')
    query("SELECT cron.schedule('local-ticks', '1 second', 'INSERT INTO public.ticks DEFAULT VALUES')")
    until(lambda: int(query('SELECT count(*) FROM ticks')) > 0, timeout=20)
    before = int(query('SELECT count(*) FROM ticks'))
    if cluster:
        api.failover_db_cluster(DBClusterIdentifier='application', TargetDBInstanceIdentifier='reader')
        until(lambda: int(query('SELECT count(*) FROM ticks')) > before, timeout=20)
        before = int(query('SELECT count(*) FROM ticks'))
    process.terminate(); process.wait(timeout=20)
    emulator()
    until(lambda: int(query('SELECT count(*) FROM ticks')) > before, timeout=20)
    assert query("SELECT cron.unschedule('local-ticks')") == 't'
    assert query('SELECT count(*) FROM cron.job_run_details') == '0'
    modify_group(**{key: 'extensions'}, Parameters=[dict(ParameterName='tcp_keepalives_idle', ParameterValue='8', ApplyMethod='immediate')])
    assert query('SHOW tcp_keepalives_idle') == '8'
    # Clearing a preload list is valid, deferred until reboot, and revokes the
    # master's extension whitelist without changing ordinary SQL privileges.
    query('DROP EXTENSION pg_cron; DROP EXTENSION pg_stat_statements')
    modify_group(**{key: 'extensions'}, Parameters=[dict(ParameterName='shared_preload_libraries',
        ParameterValue='', ApplyMethod='pending-reboot')])
    query('CREATE EXTENSION pg_stat_statements; DROP EXTENSION pg_stat_statements')
    if cluster:
        api.reboot_db_cluster(DBClusterIdentifier='application')
    else:
        api.reboot_db_instance(DBInstanceIdentifier='application')
    assert 'permission denied' in query('CREATE EXTENSION pg_stat_statements', success=False)
    assert query("SELECT count(*) FROM pg_roles WHERE rolname=current_user AND EXISTS (SELECT FROM unnest(rolconfig) c WHERE c LIKE 'extwlist.extensions=%')") == '0'
    assert query('SELECT rolsuper FROM pg_roles WHERE rolname=current_user') == 'f'
    if cluster:
        for name in ['writer', 'reader']: api.delete_db_instance(DBInstanceIdentifier=name)
        api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    else:
        api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
