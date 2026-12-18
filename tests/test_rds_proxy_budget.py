"""Native PostgreSQL proxy connections share a bounded backend budget."""
import os
import time
from concurrent.futures import ThreadPoolExecutor, TimeoutError

import pytest

from test_discovered_logs import services, until
from test_rds import client
from test_rds_custom_endpoints import cluster
from test_rds_instances import postgres, sql
from test_rds_members import create as member
from test_rds_proxy_endpoints import proxy, endpoint
from test_rds_proxy_idle import connect
from test_rds_proxy_initialization import configure, remove

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


@pytest.mark.parametrize('timeout', [0, 1])
def test_exhausted_budget_honors_borrow_timeout_and_preserves_direct_access(services, postgres, timeout):
    import psycopg
    _, url, state = services('rds', '--postgres-bin', str(postgres)); api = client(url)
    cluster(api); native = member(api); doc = proxy(api)
    api.register_db_proxy_targets(DBProxyName='application-proxy', DBClusterIdentifiers=['application'])
    assert sql(postgres, native, state, 'SHOW max_connections') == '100'
    configure(api, '', MaxConnectionsPercent=1, MaxIdleConnectionsPercent=0, ConnectionBorrowTimeout=timeout)
    with connect(doc, state, application_name='budget_test') as active:
        started = time.monotonic()
        with pytest.raises(psycopg.OperationalError, match='Timed-out waiting to acquire database connection'):
            with connect(doc, state):
                pytest.fail('A second proxy backend exceeded the one-connection budget')
        elapsed = time.monotonic() - started
        assert timeout * .9 <= elapsed < timeout + 1
        assert active.execute('SELECT 42').fetchone() == (42,)
        assert sql(postgres, native, state, "SELECT count(*) FROM pg_stat_activity WHERE application_name='budget_test'") == '1'
        assert sql(postgres, native, state, 'SELECT 43') == '43'
    until(lambda: sql(postgres, native, state, "SELECT count(*) FROM pg_stat_activity WHERE application_name='budget_test'") == '0')
    with connect(doc, state) as active:
        assert active.execute('SELECT 44').fetchone() == (44,)
    remove(api)


def test_extra_endpoint_shares_budget_and_waiter_wakes_when_connection_closes(services, postgres):
    _, url, state = services('rds', '--postgres-bin', str(postgres)); api = client(url)
    cluster(api); member(api); doc = proxy(api)
    api.register_db_proxy_targets(DBProxyName='application-proxy', DBClusterIdentifiers=['application'])
    extra = endpoint(api, 'extra')
    configure(api, '', MaxConnectionsPercent=1, MaxIdleConnectionsPercent=0, ConnectionBorrowTimeout=3)
    with connect(doc, state) as active:
        with ThreadPoolExecutor(max_workers=1) as pool:
            waiting = pool.submit(connect, extra, state)
            try:
                with pytest.raises(TimeoutError): waiting.result(timeout=.3)
            finally:
                active.close()
            with waiting.result(timeout=2) as admitted:
                assert admitted.execute('SELECT 42').fetchone() == (42,)
    remove(api)


@pytest.mark.parametrize('release', ['first', 'second'])
def test_reader_endpoints_use_spare_capacity_and_wait_for_either_reader(services, postgres, release):
    _, url, state = services('rds', '--postgres-bin', str(postgres)); api = client(url)
    cluster(api); member(api); member(api, 'reader-one'); member(api, 'reader-two'); proxy(api)
    api.register_db_proxy_targets(DBProxyName='application-proxy', DBClusterIdentifiers=['application'])
    first_endpoint = endpoint(api, 'reads-one', 'READ_ONLY')
    second_endpoint = endpoint(api, 'reads-two', 'READ_ONLY')
    configure(api, '', MaxConnectionsPercent=1, MaxIdleConnectionsPercent=0, ConnectionBorrowTimeout=3)
    with connect(first_endpoint, state) as first, connect(second_endpoint, state) as second:
        first_port, recovery = first.execute('SELECT inet_server_port(), pg_is_in_recovery()').fetchone()
        assert recovery is True
        second_port, recovery = second.execute('SELECT inet_server_port(), pg_is_in_recovery()').fetchone()
        assert recovery is True
        assert first_port != second_port
        with ThreadPoolExecutor(max_workers=1) as pool:
            waiting = pool.submit(connect, first_endpoint, state)
            try:
                with pytest.raises(TimeoutError): waiting.result(timeout=.3)
            finally:
                (first if release == 'first' else second).close()
            with waiting.result(timeout=2) as admitted:
                assert admitted.execute('SELECT inet_server_port(), pg_is_in_recovery(), 42').fetchone() == (
                    first_port if release == 'first' else second_port, True, 42)
    remove(api)


def test_budget_changes_apply_to_existing_sessions_without_closing_them(services, postgres):
    import psycopg
    _, url, state = services('rds', '--postgres-bin', str(postgres)); api = client(url)
    cluster(api); native = member(api); doc = proxy(api)
    api.register_db_proxy_targets(DBProxyName='application-proxy', DBClusterIdentifiers=['application'])
    configure(api, '', MaxConnectionsPercent=1, MaxIdleConnectionsPercent=0, ConnectionBorrowTimeout=3)
    with connect(doc, state) as first:
        first.execute('BEGIN; CREATE TEMP TABLE retained(value int); INSERT INTO retained VALUES(42)')
        pid = first.info.backend_pid
        with ThreadPoolExecutor(max_workers=1) as pool:
            waiting = pool.submit(connect, doc, state)
            with pytest.raises(TimeoutError): waiting.result(timeout=.3)
            configure(api, '', MaxConnectionsPercent=2, MaxIdleConnectionsPercent=0, ConnectionBorrowTimeout=3)
            with waiting.result(timeout=2) as second:
                assert second.info.backend_pid != pid
                configure(api, '', MaxConnectionsPercent=1, MaxIdleConnectionsPercent=0, ConnectionBorrowTimeout=0)
                assert first.execute('SELECT value, pg_backend_pid() FROM retained').fetchone() == (42, pid)
                assert second.execute('SELECT 43').fetchone() == (43,)
                with pytest.raises(psycopg.OperationalError, match='Timed-out waiting to acquire database connection'):
                    with connect(doc, state): pytest.fail('Lowered budget admitted another backend')
                assert sql(postgres, native, state, 'SELECT 44') == '44'
            # One remaining session still fills the newly lowered budget.
            with pytest.raises(psycopg.OperationalError, match='Timed-out waiting to acquire database connection'):
                with connect(doc, state): pytest.fail('Remaining session was omitted from the budget')
            first.execute('COMMIT')
        configure(api, '', MaxConnectionsPercent=1, MaxIdleConnectionsPercent=0, ConnectionBorrowTimeout=1)
    with connect(doc, state) as active:
        assert active.execute('SELECT 45').fetchone() == (45,)
    remove(api)


def test_percentage_uses_instance_parameter_and_plaintext_connections(services, postgres):
    import psycopg
    from test_rds_instances import create
    _, url, state = services('rds', '--postgres-bin', str(postgres))
    api = client(url)
    api.create_db_parameter_group(DBParameterGroupName='limited', DBParameterGroupFamily='postgres16',
                                  Description='Custom connection count')
    api.modify_db_parameter_group(DBParameterGroupName='limited', Parameters=[
        dict(ParameterName='max_connections', ParameterValue='20', ApplyMethod='pending-reboot'),
        dict(ParameterName='rds.force_ssl', ParameterValue='0', ApplyMethod='immediate')])
    native = create(api, DBParameterGroupName='limited')
    assert sql(postgres, native, state, 'SHOW max_connections') == '20'
    proxy(api)
    doc = api.modify_db_proxy(DBProxyName='application-proxy', RequireTLS=False)['DBProxy']
    api.register_db_proxy_targets(DBProxyName='application-proxy', DBInstanceIdentifiers=['application'])
    configure(api, '', MaxConnectionsPercent=5, ConnectionBorrowTimeout=0)
    with connect(doc, state, sslmode='disable') as held:
        with pytest.raises(psycopg.OperationalError, match='Timed-out waiting'):
            connect(doc, state, sslmode='disable')
        assert held.execute('SELECT 42').fetchone() == (42,)
    remove(api)


def test_writer_and_reader_have_separate_budgets_and_cancel_at_capacity(services, postgres):
    import psycopg
    _, url, state = services('rds', '--postgres-bin', str(postgres))
    api = client(url)
    cluster(api)
    native = member(api)
    member(api, 'reader')
    writer = proxy(api)
    api.register_db_proxy_targets(DBProxyName='application-proxy', DBClusterIdentifiers=['application'])
    reader = endpoint(api, 'readonly', 'READ_ONLY')
    configure(api, '', MaxConnectionsPercent=1, ConnectionBorrowTimeout=0)
    with connect(writer, state) as active, connect(reader, state) as replica:
        assert replica.execute('SELECT pg_is_in_recovery()').fetchone() == (True,)
        with pytest.raises(psycopg.OperationalError, match='Timed-out waiting'):
            connect(reader, state)
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(active.execute, 'SELECT pg_sleep(10)')
            until(lambda: sql(postgres, native, state,
                f"SELECT wait_event='PgSleep' FROM pg_stat_activity WHERE pid={active.info.backend_pid}") == 't', timeout=4)
            active.cancel_safe(timeout=3)
            with pytest.raises(psycopg.errors.QueryCanceled):
                pending.result(timeout=4)
        assert active.execute('SELECT 1').fetchone() == (1,)
    remove(api)


# https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/rds-proxy-endpoints.html
def test_reader_endpoint_waits_only_for_temporary_unavailability(services, postgres):
    import psycopg
    import sqlite3
    _, url, state = services('rds', '--postgres-bin', str(postgres))
    api = client(url)
    cluster(api); member(api); proxy(api)
    api.register_db_proxy_targets(DBProxyName='application-proxy', DBClusterIdentifiers=['application'])
    reader = endpoint(api, 'reads', 'READ_ONLY')
    configure(api, '', ConnectionBorrowTimeout=3)
    start = time.monotonic()
    with pytest.raises(psycopg.OperationalError):
        connect(reader, state)
    assert time.monotonic() - start < 1
    member(api, 'replica')

    def set_status(status):
        # Hold the reader out of service independently of native restart timing.
        with sqlite3.connect(state) as db:
            assert db.execute("""UPDATE rds_resources
                SET document=json_set(document,'$.DBInstanceStatus',?)
                WHERE kind='db' AND json_extract(document,'$.DBInstanceIdentifier')='replica'""",
                (status,)).rowcount == 1
        targets = api.describe_db_proxy_targets(DBProxyName='application-proxy')['Targets']
        return next(t['TargetHealth']['State'] for t in targets if t['RdsResourceId'] == 'replica')

    assert set_status('modifying') == 'UNAVAILABLE'
    with ThreadPoolExecutor(max_workers=1) as pool:
        waiting = pool.submit(connect, reader, state, channel_binding='require')
        with pytest.raises(TimeoutError):
            waiting.result(timeout=.3)
        assert set_status('available') == 'AVAILABLE'
        with waiting.result(timeout=2) as admitted:
            assert admitted.execute('SELECT pg_is_in_recovery()').fetchone() == (True,)
    assert set_status('modifying') == 'UNAVAILABLE'
    configure(api, '', ConnectionBorrowTimeout=1)
    start = time.monotonic()
    with pytest.raises(psycopg.OperationalError):
        connect(reader, state)
    assert .9 <= time.monotonic() - start < 2
    set_status('available')
    remove(api)
