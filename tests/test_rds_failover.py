"""Aurora writer selection changes native reboot ownership without replacing SQL data."""
import json
import os
from pathlib import Path
import signal
import socket
import sqlite3

import pytest
from botocore.exceptions import ClientError

from test_discovered_logs import services, until
from test_rds import client, error
from test_rds_clusters import create as create_cluster
from test_rds_instances import postgres, sql
from test_rds_members import create, members

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


def writer(api):
    values = [m['DBInstanceIdentifier'] for m in members(api) if m['IsClusterWriter']]
    assert len(values) == 1
    return values[0]


@pytest.mark.parametrize('region', ['us-east-1', 'cn-north-1', 'us-gov-west-1'])
def test_failover_respects_member_priority_and_scope(services, postgres, region):
    _, endpoint, _ = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint, region=region)
    error('DBClusterNotFoundFault', api.failover_db_cluster, DBClusterIdentifier='missing')
    cluster = create_cluster(api)
    error('InvalidDBClusterStateFault', api.failover_db_cluster, DBClusterIdentifier='application')
    create(api)
    error('InvalidDBClusterStateFault', api.failover_db_cluster, DBClusterIdentifier='application')
    create(api, 'first-reader', PromotionTier=15)
    last = create(api, 'last-reader', PromotionTier=0)
    # Aurora promotes the available reader with the lowest promotion tier.
    response = api.failover_db_cluster(DBClusterIdentifier='APPLICATION')['DBCluster']
    assert response['Status'] == 'available' and writer(api) == 'last-reader'
    assert response['Endpoint'] == cluster['Endpoint'] and response['Port'] == cluster['Port']
    assert 'Local' not in response
    api.failover_db_cluster(DBClusterIdentifier=cluster['DBClusterArn'], TargetDBInstanceIdentifier='WRITER')
    assert writer(api) == 'writer'
    for target in ['writer', 'missing']:
        error('InvalidDBInstanceState', api.failover_db_cluster, DBClusterIdentifier='application', TargetDBInstanceIdentifier=target)
    create_cluster(api, 'foreign')
    create(api, 'foreign-reader', cluster='foreign')
    error('InvalidDBInstanceState', api.failover_db_cluster, DBClusterIdentifier='application', TargetDBInstanceIdentifier='foreign-reader')
    for scoped in [client(endpoint, region='eu-west-1'), client(endpoint, region=region, account='111122223333')]:
        error('DBClusterNotFoundFault', scoped.failover_db_cluster, DBClusterIdentifier='application')
    assert writer(api) == 'writer'
    api.failover_db_cluster(DBClusterIdentifier='application', TargetDBInstanceIdentifier=last['DBInstanceArn'])
    assert writer(api) == 'last-reader'
    api.delete_db_instance(DBInstanceIdentifier='last-reader')
    assert writer(api) == 'writer'
    for name in ['writer', 'first-reader', 'foreign-reader']: api.delete_db_instance(DBInstanceIdentifier=name)
    for name in ['application', 'foreign']: api.delete_db_cluster(DBClusterIdentifier=name, SkipFinalSnapshot=True)


def test_failover_aborts_member_transactions_and_preserves_endpoints_and_reboot_ownership(services, postgres):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    cluster = create_cluster(api)
    original = create(api); promoted = create(api, 'reader')
    _, endpoint, _ = services('secretsmanager'); secrets = client(endpoint, 'secretsmanager')
    secret = secrets.create_secret(Name='failover', SecretString=json.dumps({'username': 'developer', 'password': "local'pass\\word1"}))['ARN']
    _, endpoint, _ = services('rds-data'); data = client(endpoint, 'rds-data')
    request = dict(resourceArn=original['DBInstanceArn'], secretArn=secret, database='app')
    sql(postgres, original, state, 'CREATE TABLE saved(value integer)')
    transaction = data.begin_transaction(**request)['transactionId']
    data.execute_statement(**request, transactionId=transaction, sql='INSERT INTO saved VALUES(42)')
    pid = next(state.with_suffix('.rds').glob('*/pgdata/postmaster.pid'))
    backend = pid.read_text().splitlines()[0]
    api.failover_db_cluster(DBClusterIdentifier='application', TargetDBInstanceIdentifier='reader')
    assert pid.read_text().splitlines()[0] == backend
    error('TransactionNotFoundException', data.commit_transaction, resourceArn=original['DBInstanceArn'], secretArn=secret, transactionId=transaction)
    assert sql(postgres, promoted, state, 'SELECT count(*) FROM saved') == '0'
    sql(postgres, promoted, state, 'INSERT INTO saved VALUES(42)')
    assert data.execute_statement(**dict(request, resourceArn=cluster['DBClusterArn']), sql='SELECT value FROM saved')['records'] == [[{'longValue': 42}]]
    assert sql(postgres, promoted, state, 'SELECT value FROM saved') == '42'
    api.reboot_db_instance(DBInstanceIdentifier='writer')
    assert pid.read_text().splitlines()[0] == backend
    api.reboot_db_instance(DBInstanceIdentifier='reader')
    assert pid.read_text().splitlines()[0] != backend
    process.kill(); process.wait(timeout=10); services('rds', '--postgres-bin', str(postgres))
    assert writer(api) == 'reader'
    api.stop_db_cluster(DBClusterIdentifier='application'); api.start_db_cluster(DBClusterIdentifier='application')
    assert writer(api) == 'reader'
    for member in [original, promoted]:
        restored = api.describe_db_instances(DBInstanceIdentifier=member['DBInstanceIdentifier'])['DBInstances'][0]
        assert restored['Endpoint'] == member['Endpoint'] and restored['DbiResourceId'] == member['DbiResourceId']
        assert sql(postgres, restored, state, 'SELECT value FROM saved') == '42'
    api.delete_db_instance(DBInstanceIdentifier='reader')
    assert writer(api) == 'writer' and sql(postgres, original, state, 'SELECT value FROM saved') == '42'
    api.delete_db_instance(DBInstanceIdentifier='writer')
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_failover_atomic_checkpoint_and_concurrent_requests(services, postgres):
    from concurrent.futures import ThreadPoolExecutor
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    create_cluster(api); original = create(api); create(api, 'reader')
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_writer BEFORE UPDATE ON rds_resources WHEN NEW.kind='cluster' BEGIN SELECT RAISE(FAIL,'writer checkpoint'); END")
    error('InternalError', api.failover_db_cluster, DBClusterIdentifier='application', TargetDBInstanceIdentifier='reader')
    assert writer(api) == 'writer' and sql(postgres, original, state, 'SELECT 42') == '42'
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_writer')
    process, _, _ = services('rds', '--postgres-bin', str(postgres))
    assert writer(api) == 'writer'
    def promote(_):
        try:
            api.failover_db_cluster(DBClusterIdentifier='application', TargetDBInstanceIdentifier='reader')
            return 'promoted'
        except ClientError as exc: return exc.response['Error']['Code']
    with ThreadPoolExecutor(max_workers=8) as pool: results = list(pool.map(promote, range(8)))
    assert results.count('promoted') == 1 and results.count('InvalidDBInstanceState') == 7
    process.kill(); process.wait(timeout=10); services('rds', '--postgres-bin', str(postgres))
    assert writer(api) == 'reader'
    for name in ['writer', 'reader']: api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_failover_rejects_unavailable_cluster_or_reader_without_changing_writer(services, postgres):
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    create_cluster(api); original = create(api); reader = create(api, 'reader')
    sql(postgres, original, state, 'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    api.stop_db_cluster(DBClusterIdentifier='application')
    error('InvalidDBClusterStateFault', api.failover_db_cluster, DBClusterIdentifier='application')
    with socket.socket() as blocker:
        blocker.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        blocker.bind(('127.0.0.1', reader['Endpoint']['Port'])); blocker.listen()
        error('InternalError', api.start_db_cluster, DBClusterIdentifier='application')
        error('InvalidDBInstanceState', api.failover_db_cluster, DBClusterIdentifier='application', TargetDBInstanceIdentifier='reader')
        assert writer(api) == 'writer' and sql(postgres, original, state, 'SELECT value FROM saved') == '42'
    until(lambda: api.describe_db_instances(DBInstanceIdentifier='reader')['DBInstances'][0]['DBInstanceStatus'] == 'available')
    pid = next(state.with_suffix('.rds').glob('*/pgdata/postmaster.pid'))
    backend = int(pid.read_text().splitlines()[0])
    os.kill(backend, signal.SIGKILL)
    def exited():
        try: return Path(f'/proc/{backend}/stat').read_text().split()[2] == 'Z'
        except FileNotFoundError: return True
    until(exited)
    error('InvalidDBClusterStateFault', api.failover_db_cluster, DBClusterIdentifier='application')
    until(lambda: api.describe_db_clusters()['DBClusters'][0]['Status'] == 'failed')
    api.start_db_cluster(DBClusterIdentifier='application')
    assert writer(api) == 'writer'
    api.failover_db_cluster(DBClusterIdentifier='application')
    assert writer(api) == 'reader' and sql(postgres, reader, state, 'SELECT value FROM saved') == '42'
    for name in ['writer', 'reader']: api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_default_failover_and_writer_deletion_respect_promotion_tiers(services, postgres):
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    create_cluster(api)
    original = create(api, 'writer', PromotionTier=15)
    create(api, 'earlier-low-priority', PromotionTier=10)
    create(api, 'preferred', PromotionTier=0)
    create(api, 'fallback', PromotionTier=2)
    sql(postgres, original, state, 'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    api.failover_db_cluster(DBClusterIdentifier='application')
    assert writer(api) == 'preferred'
    api.delete_db_instance(DBInstanceIdentifier='preferred')
    assert writer(api) == 'fallback'
    assert sql(postgres, original, state, 'SELECT value FROM saved') == '42'
    for name in ['writer', 'earlier-low-priority', 'fallback']:
        api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


@pytest.mark.parametrize('operation', ['failover', 'delete-writer'])
def test_writer_replacement_skips_unavailable_higher_priority_reader(services, postgres, operation):
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    create_cluster(api)
    create(api, 'writer', PromotionTier=15)
    preferred = create(api, 'preferred', PromotionTier=0)
    fallback = create(api, 'fallback', PromotionTier=2)
    api.stop_db_cluster(DBClusterIdentifier='application')
    with socket.socket() as blocker:
        blocker.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        blocker.bind(('127.0.0.1', preferred['Endpoint']['Port'])); blocker.listen()
        error('InternalError', api.start_db_cluster, DBClusterIdentifier='application')
        assert api.describe_db_instances(DBInstanceIdentifier='preferred')['DBInstances'][0]['DBInstanceStatus'] == 'failed'
        if operation == 'failover':
            api.failover_db_cluster(DBClusterIdentifier='application')
        else:
            api.delete_db_instance(DBInstanceIdentifier='writer')
        assert writer(api) == 'fallback'
        assert sql(postgres, fallback, state, 'SELECT pg_is_in_recovery()') == 'f'
    until(lambda: api.describe_db_instances(DBInstanceIdentifier='preferred')['DBInstances'][0]['DBInstanceStatus'] == 'available')
    for instance in api.describe_db_instances()['DBInstances']:
        api.delete_db_instance(DBInstanceIdentifier=instance['DBInstanceIdentifier'])
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
