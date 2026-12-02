"""Native workloads deliver logs across separately compiled processes and databases."""
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import time

import pytest
from botocore.exceptions import ClientError

from test_sns import client
from test_logs_cli import cli
from test_elasticache import runtime, create as create_cache, redis
from test_rds_instances import postgres, create as create_database
from test_rds_logs import warning
from test_service_discovery import publish


def until(check, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = check()
        if value: return value
        time.sleep(.1)
    raise AssertionError('Independent log delivery did not complete')


@pytest.fixture
def services(tmp_path):
    processes = []
    endpoints = {}

    def start(service, *arguments, discovery=True, bind="127.0.0.1"):
        binary = os.environ.get('AWS_MOCK_' + service.upper().replace('-', '_') + '_BINARY')
        if not binary: pytest.skip('Set AWS_MOCK_' + service.upper() + '_BINARY to a standalone executable')
        directory = tmp_path / service
        directory.mkdir(exist_ok=True)
        announcement = directory / 'endpoint.json'
        command = [binary, '--bind', bind + ':0', '--data', str(directory / 'state.sqlite'),
                   '--endpoint-file', str(announcement), *arguments]
        if discovery: command += ['--service-endpoints', str(tmp_path / 'endpoints.json')]
        with (directory / 'server.log').open('a') as output:
            process = subprocess.Popen(command, stdout=output, stderr=output)
        processes.append(process)

        def ready():
            assert process.poll() is None, (directory / 'server.log').read_text()
            if announcement.exists():
                document = json.loads(announcement.read_text())
                if document['pid'] == process.pid: return document['services']
        found = until(ready)
        assert set(found) == {service}, found
        endpoints.update(found)
        publish(tmp_path, endpoints)
        return process, found[service], directory / 'state.sqlite'

    def stop():
        for process in reversed(processes):
            if process.poll() is None:
                process.terminate()
                try: process.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    process.kill(); process.wait(timeout=5)
                    raise

    start.stop = stop
    start.endpoints = endpoints
    yield start
    stop()


def events(logs, group):
    try:
        return [event for page in logs.get_paginator('filter_log_events').paginate(logGroupName=group) for event in page['events']]
    except ClientError as error:
        if error.response['Error']['Code'] == 'ResourceNotFoundException': return []
        raise


def test_independent_redis_default_logs(services):
    _, endpoint, _ = services('logs')
    logs = client(endpoint, 'logs')
    _, endpoint, database = services('elasticache', '--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    cluster = create_cache(api)
    group = '/aws/elasticache/cache/engine-log'
    try:
        until(lambda: any('Ready to accept connections' in event['message'] for event in events(logs, group)), timeout=5)
        assert redis(cluster['CacheNodes'][0]['Endpoint'], 'PING') == b'PONG'
        with sqlite3.connect(database) as db:
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='logs_groups'").fetchone()
        assert 'Ready to accept connections' in cli(logs.meta.endpoint_url, 'logs', 'tail', group, '--since', '1h')
    finally:
        api.delete_cache_cluster(CacheClusterId='cache')


def native(services, kind, postgres, *, account='111122223333', region='eu-west-1'):
    arguments = ['--postgres-bin', str(postgres)] if kind == 'rds' else ['--redis-server', str(runtime())]
    process, endpoint, database = services(kind, *arguments)
    api = client(endpoint, kind, account=account, region=region)
    if kind == 'rds':
        instance = create_database(api)
        group = '/aws/rds/instance/application/postgresql'
        name, resource_kind, filename = 'application', 'db', 'postgres.log'
        emit = lambda text: warning(postgres, instance, database, text)
        delete = lambda: api.delete_db_instance(DBInstanceIdentifier=name, SkipFinalSnapshot=True)
    else:
        instance = create_cache(api)
        assert redis(instance['CacheNodes'][0]['Endpoint'], 'PING') == b'PONG'
        group = '/aws/elasticache/cache/engine-log'
        name, resource_kind, filename = 'cache', 'cluster', 'redis.log'
        delete = lambda: api.delete_cache_cluster(CacheClusterId=name)
    with sqlite3.connect(database) as db:
        document = json.loads(db.execute(f"SELECT document FROM {kind}_resources WHERE kind=? AND name=?", [resource_kind, name]).fetchone()[0])
    identity = document['Local']['Id']
    path = database.with_suffix('.' + kind) / identity / filename
    if kind == 'elasticache':
        def emit(text):
            with path.open('ab') as output: output.write((text + '\n').encode())
    return process, database, group, path, arguments, emit, delete


@pytest.mark.parametrize('kind', ['rds', 'elasticache'])
def test_scoped_native_logs_atomic_capture_and_remote_group_recreation(services, postgres, kind):
    _, endpoint, _ = services('logs')
    logs = client(endpoint, 'logs', account='111122223333', region='eu-west-1')
    _, database, group, path, _, emit, delete = native(services, kind, postgres)
    try:
        emit('first-independent-output')
        first = until(lambda: [e for e in events(logs, group) if 'first-independent-output' in e['message']])
        assert len(first) == 1
        assert first[0]['logStreamName'] == path.parent.name
        assert client(endpoint, 'logs').describe_log_groups()['logGroups'] == []
        assert client(endpoint, 'logs', account='111122223333').describe_log_groups()['logGroups'] == []
        with sqlite3.connect(database) as db:
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='logs_groups'").fetchone()
            db.execute(f"CREATE TRIGGER fail_checkpoint BEFORE UPDATE OF offset ON {kind}_log_sources BEGIN SELECT RAISE(FAIL,'source checkpoint failed'); END")
        emit('rolled-back-log-capture')
        time.sleep(1.3)
        assert not any('rolled-back-log-capture' in e['message'] for e in events(logs, group))
        with sqlite3.connect(database) as db:
            assert not db.execute("SELECT 1 FROM native_log_deliveries WHERE events LIKE '%rolled-back-log-capture%'").fetchone()
            db.execute('DROP TRIGGER fail_checkpoint')
        assert len(until(lambda: [e for e in events(logs, group) if 'rolled-back-log-capture' in e['message']])) == 1
        until(lambda: pending(database) == 0)
        logs.delete_log_group(logGroupName=group)
        emit('recreated-independent-group')
        assert len(until(lambda: [e for e in events(logs, group) if 'recreated-independent-group' in e['message']])) == 1
    finally: delete()


def pending(database):
    with sqlite3.connect(database) as db:
        return db.execute('SELECT count(*) FROM native_log_deliveries').fetchone()[0]


@pytest.mark.parametrize('kind', ['rds', 'elasticache'])
def test_remote_log_outage_survives_workload_deletion_crash_and_missing_discovery(services, postgres, kind):
    target, endpoint, target_database = services('logs')
    logs = client(endpoint, 'logs', account='111122223333', region='eu-west-1')
    source, database, group, path, arguments, emit, delete = native(services, kind, postgres)
    emit('delivered-before-outage')
    first = until(lambda: [e for e in events(logs, group) if 'delivered-before-outage' in e['message']])
    until(lambda: pending(database) == 0)
    target.terminate(); assert target.wait(timeout=20) == 0
    emit('pending-independent-destination')
    until(lambda: pending(database) > 0)
    # Workload removal is not held up by the unavailable log server.
    delete()
    until(lambda: not path.exists())
    source.kill(); source.wait(timeout=10)
    _, restored_endpoint, _ = services('logs')
    assert restored_endpoint == endpoint
    # With discovery deliberately omitted, queued remote batches must stay queued.
    source, _, _ = services(kind, *arguments, discovery=False)
    time.sleep(1.3)
    assert not any('pending-independent-destination' in e['message'] for e in events(logs, group))
    assert pending(database) > 0
    source.terminate(); assert source.wait(timeout=20) == 0
    services(kind, *arguments)
    assert len(until(lambda: [e for e in events(logs, group) if 'pending-independent-destination' in e['message']])) == 1
    until(lambda: pending(database) == 0)
    assert [e for e in events(logs, group) if 'delivered-before-outage' in e['message']] == first
    with sqlite3.connect(target_database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name=?", [kind + '_resources']).fetchone()


@pytest.mark.parametrize('kind', ['rds', 'elasticache'])
def test_remote_log_acknowledgement_failure_retries_without_loss(services, postgres, kind):
    _, endpoint, _ = services('logs')
    logs = client(endpoint, 'logs', account='111122223333', region='eu-west-1')
    _, database, group, _, _, emit, delete = native(services, kind, postgres)
    try:
        emit('before-lost-log-acknowledgement')
        until(lambda: any('before-lost-log-acknowledgement' in e['message'] for e in events(logs, group)))
        until(lambda: pending(database) == 0)
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER fail_ack BEFORE DELETE ON native_log_deliveries BEGIN SELECT RAISE(FAIL,'lost source acknowledgement'); END")
        emit('replayed-log-batch')
        until(lambda: len([e for e in events(logs, group) if 'replayed-log-batch' in e['message']]) >= 2)
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_ack')
        until(lambda: pending(database) == 0)
        emit('after-lost-log-acknowledgement')
        assert len(until(lambda: [e for e in events(logs, group) if 'after-lost-log-acknowledgement' in e['message']])) == 1
    finally: delete()


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_terraform_independent_native_logs(services, postgres, tmp_path, version):
    import shutil
    from test_rds_instances import sql
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    log_process, logs_endpoint, _ = services('logs')
    rds_process, rds_endpoint, database = services('rds', '--postgres-bin', str(postgres))
    cache_process, cache_endpoint, cache_database = services('elasticache', '--redis-server', str(runtime()))
    work = tmp_path / 'terraform'; work.mkdir()
    source = Path('tests/terraform/standalone-logs/main.tf').read_text()
    (work / 'main.tf').write_text(source.replace('= 6.74.0', '= ' + version))
    shutil.copyfile('tests/terraform/provider-compatibility/' + version + '.lock.hcl', work / '.terraform.lock.hcl')
    env = {**os.environ, 'TF_VAR_discovery_file': str(tmp_path / 'endpoints.json'), 'TMPDIR': str(Path('.work').resolve()), 'CHECKPOINT_DISABLE': '1'}

    def run(*arguments):
        result = subprocess.run([terraform, *arguments], cwd=work, env=env, capture_output=True, text=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    logs = client(logs_endpoint, 'logs')
    rds = client(rds_endpoint, 'rds')
    cache = client(cache_endpoint, 'elasticache')
    group = '/aws/rds/instance/standalone-postgres/postgresql'

    def logged_sql(marker):
        instance = rds.describe_db_instances(DBInstanceIdentifier='standalone-postgres')['DBInstances'][0]
        assert sql(postgres, instance, database, "SELECT '" + marker + "';", password='local-terraform-password') == marker
        until(lambda: any(marker in e['message'] for e in events(logs, group)))

    run('init', '-input=false', '-no-color', '-lockfile=readonly')
    run('apply', '-input=false', '-no-color', '-auto-approve')
    assert 'No changes' in run('plan', '-input=false', '-no-color', '-detailed-exitcode')
    logged_sql('terraform-independent-sql')
    original_database = rds.describe_db_instances(DBInstanceIdentifier='standalone-postgres')['DBInstances'][0]
    sql(postgres, original_database, database, "CREATE TABLE discovery_data(value text); INSERT INTO discovery_data VALUES ('persistent');", password='local-terraform-password')
    until(lambda: any('Ready to accept connections' in e['message'] for e in events(logs, '/aws/elasticache/standalone-cache/engine-log')))
    node = cache.describe_cache_clusters(CacheClusterId='standalone-cache', ShowCacheNodeInfo=True)['CacheClusters'][0]['CacheNodes'][0]['Endpoint']
    assert redis(node, 'SET', 'terraform-discovery', 'persistent') == b'OK'
    for address, name in [('aws_db_instance.database', 'standalone-postgres'), ('aws_db_parameter_group.database', 'standalone-postgres'), ('aws_elasticache_cluster.cache', 'standalone-cache')]:
        run('state', 'rm', address)
        run('import', '-input=false', '-no-color', address, name)
    # Import may restore configuration-only settings, but must preserve the workloads.
    run('plan', '-input=false', '-no-color', '-out=import.plan')
    imported = json.loads(run('show', '-json', 'import.plan'))
    assert all(change['change']['actions'] in (['no-op'], ['update']) for change in imported['resource_changes'])
    run('apply', '-input=false', '-no-color', 'import.plan')
    assert 'No changes' in run('plan', '-input=false', '-no-color', '-detailed-exitcode')
    (work / 'settings.auto.tfvars.json').write_text('{"environment":"updated"}')
    run('apply', '-input=false', '-no-color', '-auto-approve')
    for process in [rds_process, cache_process, log_process]:
        process.terminate(); assert process.wait(timeout=20) == 0
    services('logs'); services('rds', '--postgres-bin', str(postgres)); services('elasticache', '--redis-server', str(runtime()))
    assert 'No changes' in run('plan', '-input=false', '-no-color', '-detailed-exitcode')
    assert redis(node, 'GET', 'terraform-discovery') == b'persistent'
    assert sql(postgres, original_database, database, 'SELECT value FROM discovery_data;', password='local-terraform-password') == 'persistent'
    logged_sql('terraform-independent-after-restart')
    run('destroy', '-input=false', '-no-color', '-auto-approve')
    assert rds.describe_db_instances()['DBInstances'] == []
    assert cache.describe_cache_clusters()['CacheClusters'] == []
    until(lambda: pending(database) == pending(cache_database) == 0)
    assert any('terraform-independent-sql' in e['message'] for e in events(logs, group))


def test_stack_wires_native_workload_logs_without_docker(tmp_path, postgres):
    binaries = {kind: os.environ.get('AWS_MOCK_' + kind.upper() + '_BINARY') for kind in ('rds', 'elasticache', 'logs')}
    if not all(binaries.values()): pytest.skip('Set standalone RDS, ElastiCache and Logs binaries')
    command = [binaries['rds'], 'stack', '--data-dir', str(tmp_path)]
    for kind, binary in binaries.items(): command += ['--service', kind + '=' + binary]
    env = {**os.environ, 'AWS_MOCK_POSTGRES_BIN': str(postgres), 'AWS_MOCK_REDIS_SERVER': str(runtime()), 'AWS_MOCK_DOCKER': '/does-not-exist'}
    with (tmp_path / 'launcher.log').open('w') as output:
        process = subprocess.Popen(command, env=env, stdout=output, stderr=output)
    try:
        def ready():
            assert process.poll() is None, (tmp_path / 'launcher.log').read_text()
            path = tmp_path / 'endpoints.json'
            if path.exists(): return json.loads(path.read_text())['services']
        endpoints = until(ready)
        assert set(endpoints) == set(binaries)
        logs = client(endpoints['logs'], 'logs')
        rds = client(endpoints['rds'], 'rds'); cache = client(endpoints['elasticache'], 'elasticache')
        database = create_database(rds)
        warning(postgres, database, tmp_path / 'rds/state.sqlite', 'supervised-native-output')
        create_cache(cache)
        until(lambda: any('supervised-native-output' in e['message'] for e in events(logs, '/aws/rds/instance/application/postgresql')))
        until(lambda: any('Ready to accept connections' in e['message'] for e in events(logs, '/aws/elasticache/cache/engine-log')))
        rds.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
        cache.delete_cache_cluster(CacheClusterId='cache')
    finally:
        process.terminate()
        try: assert process.wait(timeout=25) == 0
        except subprocess.TimeoutExpired:
            process.kill(); process.wait(timeout=5)
            raise


def test_pending_remote_output_survives_native_file_reclamation(services, postgres):
    source, database, group, path, arguments, emit, delete = native(services, 'elasticache', postgres)
    payload = '~' * (2 * 1024 * 1024 + 123) + '界' * 100000
    emit(payload)
    emit('after-reclaimed-remote-output')
    if os.name == 'posix' and Path('/proc').is_dir():
        until(lambda: path.stat().st_blocks * 512 <= 1024 * 1024 + 65536 + 8192, timeout=30)
    delete()
    archive = database.with_suffix('.elasticache-logs') / (path.parent.name + '.log')
    until(lambda: not path.exists())
    until(lambda: not archive.exists(), timeout=30)
    assert pending(database) > 1
    source.kill(); source.wait(timeout=10)
    services('elasticache', *arguments)
    _, endpoint, _ = services('logs')
    logs = client(endpoint, 'logs', account='111122223333', region='eu-west-1')
    until(lambda: any('after-reclaimed-remote-output' in e['message'] for e in events(logs, group)), timeout=45)
    received = events(logs, group)
    assert sum(e['message'].count('~') for e in received) == 2 * 1024 * 1024 + 123
    assert sum(e['message'].count('界') for e in received) == 100000
    assert not any('\x00' in e['message'] or '\ufffd' in e['message'] for e in received)
    until(lambda: pending(database) == 0)
