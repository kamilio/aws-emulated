"""Proxy idle deadlines follow completed SQL requests, including extended protocol."""
import os
import time
import socket
import struct
from pathlib import Path

import pytest

from test_discovered_logs import services, until
from test_rds import client
from test_rds_custom_endpoints import cluster
from test_rds_instances import postgres, sql
from test_rds_members import create as member
from test_rds_proxy_endpoints import proxy, endpoint
from test_rds_proxy_initialization import configure, remove

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


def connect(doc, state, **kwargs):
    import psycopg
    return psycopg.connect(host=doc['Endpoint'], port=5432, dbname='app', user='developer',
        password="local'pass\\word1", sslrootcert=str(state.with_suffix('.rds') / 'ca.crt'),
        **dict({'sslmode':'verify-full'}, **kwargs),
        connect_timeout=5, autocommit=True)


@pytest.mark.parametrize('transaction', ['idle', 'open', 'failed'])
def test_idle_disconnect_releases_native_session_and_rolls_back(services, postgres, transaction):
    import psycopg
    _, url, state = services('rds', '--postgres-bin', str(postgres)); api = client(url)
    cluster(api); native = member(api); doc = proxy(api, IdleClientTimeout=1)
    api.register_db_proxy_targets(DBProxyName='application-proxy', DBClusterIdentifiers=['application'])
    sql(postgres, native, state, 'CREATE TABLE effects(value int)')
    with connect(doc, state) as connection:
        pid = connection.info.backend_pid
        if transaction != 'idle':
            connection.execute('BEGIN')
            connection.execute('INSERT INTO effects VALUES(42)')
        if transaction == 'failed':
            with pytest.raises(psycopg.errors.DivisionByZero): connection.execute('SELECT 1/0')
        until(lambda: sql(postgres, native, state, f'SELECT count(*) FROM pg_stat_activity WHERE pid={pid}') == '0', timeout=4)
        with pytest.raises(psycopg.OperationalError): connection.execute('COMMIT')
    assert sql(postgres, native, state, 'SELECT count(*) FROM effects') == '0'
    with connect(doc, state) as connection:
        assert connection.execute('SELECT 42').fetchone() == (42,)
    remove(api)


@pytest.mark.parametrize('mode', ['tls16', 'plaintext16', 'direct17'])
def test_active_queries_pipeline_copy_and_native_session_settings(services, postgres, mode):
    import psycopg
    major = '17' if mode == 'direct17' else '16'
    if major == '17':
        if not os.environ.get('AWS_MOCK_POSTGRES17_BIN'): pytest.skip('Set AWS_MOCK_POSTGRES17_BIN')
        if psycopg.pq.version() < 170000: pytest.skip('Direct TLS requires libpq 17 or newer')
        postgres = Path(os.environ['AWS_MOCK_POSTGRES17_BIN']).resolve()
    _, url, state = services('rds', '--postgres-bin', str(postgres)); api = client(url)
    cluster(api, major=major); native = member(api); member(api, 'reader')
    options = {'channel_binding':'require'}
    if mode == 'plaintext16':
        api.create_db_cluster_parameter_group(DBClusterParameterGroupName='plain', DBParameterGroupFamily='aurora-postgresql16', Description='Local plaintext')
        api.modify_db_cluster_parameter_group(DBClusterParameterGroupName='plain', Parameters=[dict(ParameterName='rds.force_ssl', ParameterValue='0', ApplyMethod='immediate')])
        api.modify_db_cluster(DBClusterIdentifier='application', DBClusterParameterGroupName='plain', ApplyImmediately=True)
        api.reboot_db_cluster(DBClusterIdentifier='application')
        options = {'sslmode':'disable'}
    elif mode == 'direct17': options['sslnegotiation'] = 'direct'
    doc = proxy(api, IdleClientTimeout=1)
    if mode == 'plaintext16': api.modify_db_proxy(DBProxyName='application-proxy', RequireTLS=False)
    api.register_db_proxy_targets(DBProxyName='application-proxy', DBClusterIdentifiers=['application'])
    configure(api, 'SELECT pg_sleep(1.1); SET application_name=idle_test')
    with connect(doc, state, **options) as connection:
        assert connection.execute('SHOW application_name').fetchone() == ('idle_test',)
        assert connection.execute('SELECT pg_sleep(1.2), 42').fetchone()[1] == 42
        with connection.pipeline():
            rows = [connection.execute('SELECT pg_sleep(%s), %s::int', (.3, i), prepare=True) for i in range(6)]
        assert [row.fetchone()[1] for row in rows] == list(range(6))
        with pytest.raises(psycopg.errors.UndefinedTable):
            with connection.pipeline():
                connection.execute('SELECT * FROM nonexistent_table', prepare=True)
                connection.execute('SELECT 99', prepare=True)
        assert connection.execute('SELECT 43', prepare=True).fetchone() == (43,)
        connection.execute('CREATE TABLE payload(value bytea)')
        payload = bytes(range(256)) * 1024
        with connection.cursor().copy('COPY payload FROM STDIN') as copy:
            copy.write_row((payload,))
            time.sleep(1.2)
            copy.write_row((payload,))
        assert connection.execute('SELECT value FROM payload').fetchall() == [(payload,), (payload,)]
        with connection.cursor().copy('COPY payload TO STDOUT') as copy:
            assert sum(len(data) for data in copy) > len(payload) * 2
        # Native timeout GUCs must remain independent of the proxy deadline.
        connection.execute('SET idle_session_timeout=0; SET idle_in_transaction_session_timeout=0')
        if mode == 'plaintext16':
            # A complete response must not wait for the rest of a partially
            # received next frame. Use the authenticated socket directly here.
            with socket.socket(fileno=os.dup(connection.pgconn.socket)) as wire:
                wire.settimeout(5)
                def query(text):
                    data = text.encode() + b'\0'
                    return b'Q' + struct.pack('!I', len(data) + 4) + data
                def exact(size):
                    data = b''
                    while len(data) < size:
                        chunk = wire.recv(size - len(data)); assert chunk
                        data += chunk
                    return data
                def result(done=b'Z'):
                    rows = []
                    while True:
                        kind = exact(1); length, = struct.unpack('!I', exact(4)); data = exact(length - 4)
                        assert kind != b'E', data
                        if kind == b'D': rows.append(data)
                        if kind == done: return rows
                following = query('SELECT pg_sleep(1.2), 42')
                wire.sendall(query('SELECT 41') + following[:2])
                assert result()[0].endswith(b'41')
                wire.sendall(following[2:])
                assert result()[0].endswith(b'42')
                # Execute a partial portal without Sync. PortalSuspended ends
                # the request, so leaving the portal open must not evade expiry.
                def packet(kind, data): return kind + struct.pack('!I', len(data) + 4) + data
                wire.sendall(packet(b'P', b'\0SELECT generate_series(1,3)\0\0\0')
                             + packet(b'B', b'\0\0' + b'\0\0' * 3)
                             + packet(b'D', b'P\0') + packet(b'E', b'\0' + struct.pack('!I', 1)) + packet(b'H', b''))
                assert result(b's')[0].endswith(b'1')
        pid = connection.info.backend_pid
        until(lambda: sql(postgres, native, state, f'SELECT count(*) FROM pg_stat_activity WHERE pid={pid}') == '0', timeout=4)
    reader = endpoint(api, 'reads', 'READ_ONLY')
    with connect(reader, state, **options) as connection:
        assert connection.execute('SELECT pg_sleep(1.2), pg_is_in_recovery()').fetchone()[1] is True
    remove(api)
    if mode == 'plaintext16': api.delete_db_cluster_parameter_group(DBClusterParameterGroupName='plain')


def test_changed_deadline_affects_open_sessions_and_survives_restart(services, postgres):
    process, url, state = services('rds', '--postgres-bin', str(postgres)); api = client(url)
    cluster(api); native = member(api); doc = proxy(api, IdleClientTimeout=1)
    api.register_db_proxy_targets(DBProxyName='application-proxy', DBClusterIdentifiers=['application'])
    with connect(doc, state) as connection:
        pid = connection.info.backend_pid
        api.modify_db_proxy(DBProxyName='application-proxy', IdleClientTimeout=10)
        time.sleep(1.2)
        assert connection.execute('SELECT pg_backend_pid()').fetchone() == (pid,)
        api.modify_db_proxy(DBProxyName='application-proxy', IdleClientTimeout=1)
        until(lambda: sql(postgres, native, state, f'SELECT count(*) FROM pg_stat_activity WHERE pid={pid}') == '0', timeout=4)
    process.kill(); process.wait(timeout=15); services('rds', '--postgres-bin', str(postgres))
    assert api.describe_db_proxies()['DBProxies'][0]['IdleClientTimeout'] == 1
    with connect(doc, state) as connection:
        pid = connection.info.backend_pid
        until(lambda: sql(postgres, native, state, f'SELECT count(*) FROM pg_stat_activity WHERE pid={pid}') == '0', timeout=4)
    remove(api)
