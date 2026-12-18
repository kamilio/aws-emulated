"""Native MySQL proxy connections respect the target connection budget."""
import os
import select
import subprocess
import time

from test_rds_mysql import PASSWORD, client, create, mysql, proxy_subnets, pytestmark, sql


def mysql_session(mysql, state, address):
    return subprocess.Popen([mysql[1], '--no-defaults', '--batch', '--skip-column-names',
        '--unbuffered', '--skip-reconnect', '--protocol=TCP', '--host='+address['Address'],
        '--port=3306', '--user=developer', '--connect-timeout=3', '--ssl-mode=VERIFY_IDENTITY',
        '--ssl-ca='+str(state.with_suffix('.rds')/'ca.crt'), 'app'],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        env={**os.environ, 'MYSQL_PWD': PASSWORD, 'MYSQL_TEST_LOGIN_FILE': '/dev/null'})


def test_mysql_proxy_connection_budget_timeout_and_recovery(emulator, mysql):
    _, endpoint, state = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1])
    api = client(endpoint)
    db = create(api)
    assert sql(mysql, state, db['Endpoint'], 'SELECT @@max_connections') == '100'
    proxy = api.create_db_proxy(DBProxyName='application-proxy', EngineFamily='MYSQL',
        RoleArn='arn:aws:iam::000000000000:role/local-proxy',
        VpcSubnetIds=proxy_subnets(endpoint), RequireTLS=True,
        Auth=[dict(SecretArn='arn:aws:secretsmanager:us-east-1:000000000000:secret:local',
                   IAMAuth='DISABLED')])['DBProxy']
    api.register_db_proxy_targets(DBProxyName='application-proxy', DBInstanceIdentifiers=['application'])
    address = dict(Address=proxy['Endpoint'], Port=3306)
    api.modify_db_proxy_target_group(DBProxyName='application-proxy', TargetGroupName='default',
        ConnectionPoolConfig=dict(MaxConnectionsPercent=1, MaxIdleConnectionsPercent=0,
                                  ConnectionBorrowTimeout=1))
    held = mysql_session(mysql, state, address)
    try:
        held.stdin.write('BEGIN; SELECT 42;\n')
        held.stdin.flush()
        assert select.select([held.stdout], [], [], 10)[0]
        assert held.stdout.readline().strip() == '42'
        for timeout in [1, 0]:
            api.modify_db_proxy_target_group(DBProxyName='application-proxy', TargetGroupName='default',
                ConnectionPoolConfig=dict(ConnectionBorrowTimeout=timeout))
            started = time.monotonic()
            failure = sql(mysql, state, address, 'SELECT 1', success=False)
            elapsed = time.monotonic() - started
            assert 'ERROR 9501' in failure, failure
            assert timeout * 0.8 <= elapsed < timeout + 5, elapsed
            assert sql(mysql, state, db['Endpoint'], 'SELECT 7') == '7'
        held.stdin.write('SELECT 43;\n')
        held.stdin.flush()
        assert select.select([held.stdout], [], [], 10)[0]
        assert held.stdout.readline().strip() == '43'
        _, failure = held.communicate('ROLLBACK;\n', timeout=10)
        assert held.returncode == 0, failure
    finally:
        if held.poll() is None:
            held.kill()
            held.wait(timeout=5)
    api.modify_db_proxy_target_group(DBProxyName='application-proxy', TargetGroupName='default',
        ConnectionPoolConfig=dict(ConnectionBorrowTimeout=1))
    assert sql(mysql, state, address, 'SELECT 9') == '9'
    api.delete_db_proxy(DBProxyName='application-proxy')
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)


def test_mysql_read_only_proxy_endpoints_share_reader_budget(emulator, mysql):
    _, endpoint, state = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1])
    api = client(endpoint)
    subnets = proxy_subnets(endpoint)
    api.create_db_cluster(DBClusterIdentifier='application', Engine='aurora-mysql',
        EngineVersion='8.0.mysql_aurora.3.08.2', MasterUsername='developer',
        MasterUserPassword=PASSWORD, DatabaseName='app', BackupRetentionPeriod=0)
    reader_ids = set()
    for name in ['writer', 'reader-one', 'reader-two']:
        db = api.create_db_instance(DBInstanceIdentifier=name, DBClusterIdentifier='application',
            Engine='aurora-mysql', EngineVersion='8.0', DBInstanceClass='db.r6g.large')['DBInstance']
        assert sql(mysql, state, db['Endpoint'], 'SELECT @@max_connections') == '100'
        if name != 'writer':
            reader_ids.add(sql(mysql, state, db['Endpoint'], 'SELECT @@server_uuid'))
    assert len(reader_ids) == 2
    api.create_db_proxy(DBProxyName='application-proxy', EngineFamily='MYSQL',
        RoleArn='arn:aws:iam::000000000000:role/local-proxy', VpcSubnetIds=subnets,
        RequireTLS=True,
        Auth=[dict(SecretArn='arn:aws:secretsmanager:us-east-1:000000000000:secret:local',
                   IAMAuth='DISABLED')])
    api.register_db_proxy_targets(DBProxyName='application-proxy', DBClusterIdentifiers=['application'])
    api.modify_db_proxy_target_group(DBProxyName='application-proxy', TargetGroupName='default',
        ConnectionPoolConfig=dict(MaxConnectionsPercent=1, MaxIdleConnectionsPercent=0,
                                  ConnectionBorrowTimeout=1))
    addresses = []
    for name in ['read-only-one', 'read-only-two']:
        proxy_endpoint = api.create_db_proxy_endpoint(DBProxyName='application-proxy',
            DBProxyEndpointName=name, VpcSubnetIds=subnets, TargetRole='READ_ONLY')['DBProxyEndpoint']
        addresses.append(dict(Address=proxy_endpoint['Endpoint'], Port=3306))
    held = mysql_session(mysql, state, addresses[0])
    try:
        held.stdin.write('BEGIN; SELECT @@read_only, @@server_uuid;\n')
        held.stdin.flush()
        assert select.select([held.stdout], [], [], 10)[0]
        read_only, first_id = held.stdout.readline().strip().split('\t')
        assert read_only == '1'
        assert first_id in reader_ids
        read_only, second_id = sql(mysql, state, addresses[1],
            'SELECT @@read_only, @@server_uuid').split('\t')
        assert read_only == '1'
        assert {first_id, second_id} == reader_ids
        held.stdin.write('SELECT @@server_uuid;\n')
        held.stdin.flush()
        assert select.select([held.stdout], [], [], 10)[0]
        assert held.stdout.readline().strip() == first_id
        _, failure = held.communicate('ROLLBACK;\n', timeout=10)
        assert held.returncode == 0, failure
    finally:
        if held.poll() is None:
            held.kill()
            held.wait(timeout=5)
    api.delete_db_proxy(DBProxyName='application-proxy')
    for name in ['reader-two', 'reader-one', 'writer']:
        api.delete_db_instance(DBInstanceIdentifier=name, SkipFinalSnapshot=True)
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
