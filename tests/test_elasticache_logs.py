"""Native Redis engine output captured through CloudWatch Logs."""
import json
import os
import sqlite3
import sys
import time

import pytest
from botocore.exceptions import ClientError

from test_elasticache import runtime, create, redis
from test_elasticache_replication import create as replication, ready
from test_sns import client
from test_logs import client as logs_client
from test_logs_cli import cli


def start(emulator, binary=None):
    return emulator('--redis-server', str(runtime()), executable=binary or os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))


def group(name): return '/aws/elasticache/' + name + '/engine-log'


def events(logs, name='cache'):
    try:
        return [event for page in logs.get_paginator('filter_log_events').paginate(logGroupName=group(name)) for event in page['events']]
    except ClientError as error:
        if error.response['Error']['Code'] == 'ResourceNotFoundException': return []
        raise


def until(check, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result: return result
        time.sleep(.1)
    raise AssertionError('Redis log delivery did not complete')


def marker(logs, text, name='cache'):
    return until(lambda: [event for event in events(logs, name) if text in event['message']])


def source(database, name='cache'):
    with sqlite3.connect(database) as db:
        document = json.loads(db.execute("SELECT document FROM elasticache_resources WHERE kind='cluster' AND name=?", [name]).fetchone()[0])
    identity = document['Local']['Id']
    return identity, database.with_suffix('.elasticache') / identity / 'redis.log'


def append(path, message):
    with path.open('ab') as output: output.write((message + '\n').encode())


def test_native_redis_logs_cli_restart_failed_checkpoint_and_deletion(emulator):
    process, endpoint, database = start(emulator)
    api = client(endpoint, 'elasticache'); logs = logs_client(endpoint)
    cluster = create(api); node = cluster['CacheNodes'][0]['Endpoint']
    assert cluster['LogDeliveryConfigurations'] == []
    marker(logs, 'Ready to accept connections')
    assert redis(node, 'SET', 'logged', 'persisted') == b'OK'
    assert redis(node, 'BGSAVE') == b'Background saving started'
    marker(logs, 'Background saving terminated with success')
    assert 'Ready to accept connections' in cli(endpoint, 'logs', 'tail', group('cache'), '--since', '1h')
    assert logs_client(endpoint, account='111122223333').describe_log_groups()['logGroups'] == []
    assert logs_client(endpoint, region='eu-west-1').describe_log_groups()['logGroups'] == []
    identity, path = source(database)
    append(path, 'committed-before-redis-crash')
    before = marker(logs, 'committed-before-redis-crash')
    process.kill(); process.wait(timeout=10); start(emulator)
    assert redis(node, 'GET', 'logged') == b'persisted'
    append(path, 'after-redis-restart'); marker(logs, 'after-redis-restart')
    assert marker(logs, 'committed-before-redis-crash') == before
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_cache_delivery BEFORE UPDATE OF offset ON elasticache_log_sources BEGIN SELECT RAISE(FAIL,'injected cache checkpoint failure'); END")
    append(path, 'pending-at-cache-deletion')
    api.delete_cache_cluster(CacheClusterId='cache')
    until(lambda: not api.describe_cache_clusters()['CacheClusters'])
    archive = database.with_suffix('.elasticache-logs') / (identity + '.log')
    assert archive.exists() and not path.exists()
    time.sleep(1.2)
    assert not [event for event in events(logs) if 'pending-at-cache-deletion' in event['message']]
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_cache_delivery')
    assert len(marker(logs, 'pending-at-cache-deletion')) == 1
    until(lambda: not archive.exists())
    assert marker(logs, 'committed-before-redis-crash') == before
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM elasticache_log_sources').fetchone()[0] == 0


@pytest.mark.parametrize('initially_enabled', [False, True])
def test_cache_deletion_without_logs_keeps_undelivered_output(emulator, initially_enabled):
    binary = os.environ.get('AWS_MOCK_ELASTICACHE_NO_LOGS_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_ELASTICACHE_NO_LOGS_BINARY for module recovery')
    process, endpoint, database = start(emulator, None if initially_enabled else binary)
    api = client(endpoint, 'elasticache'); logs = logs_client(endpoint)
    create(api); identity, path = source(database)
    if initially_enabled:
        append(path, 'already-delivered')
        before = marker(logs, 'already-delivered')
        process.kill(); process.wait(timeout=10)
        process, _, _ = start(emulator, binary)
    append(path, 'written-without-logs')
    api.delete_cache_cluster(CacheClusterId='cache')
    until(lambda: not api.describe_cache_clusters()['CacheClusters'])
    archive = database.with_suffix('.elasticache-logs') / (identity + '.log')
    assert archive.exists()
    process.kill(); process.wait(timeout=10); start(emulator)
    assert len(marker(logs, 'written-without-logs')) == 1
    if initially_enabled: assert marker(logs, 'already-delivered') == before
    until(lambda: not archive.exists())


def test_replica_removal_and_group_deletion_retain_each_members_logs(emulator):
    _, endpoint, database = start(emulator)
    api = client(endpoint, 'elasticache'); logs = logs_client(endpoint)
    replication(api, NumCacheClusters=2, AutomaticFailoverEnabled=False, MultiAZEnabled=False)
    cluster = ready(api)
    names = cluster['MemberClusters']
    identities = {}
    for name in names:
        marker(logs, 'Ready to accept connections', name)
        identities[name], path = source(database, name)
        append(path, 'before-removal-' + name)
        marker(logs, 'before-removal-' + name, name)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_cache_delivery BEFORE UPDATE OF offset ON elasticache_log_sources BEGIN SELECT RAISE(FAIL,'injected cache checkpoint failure'); END")
    for name in names: append(source(database, name)[1], 'pending-removal-' + name)
    api.decrease_replica_count(ReplicationGroupId='replicated', NewReplicaCount=0, ApplyImmediately=True)
    assert len(ready(api)['MemberClusters']) == 1
    api.delete_replication_group(ReplicationGroupId='replicated', RetainPrimaryCluster=False)
    until(lambda: not api.describe_cache_clusters()['CacheClusters'])
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_cache_delivery')
    for name in names:
        assert len(marker(logs, 'pending-removal-' + name, name)) == 1
        assert {v['logStreamName'] for v in events(logs, name)} == {identities[name]}
    until(lambda: not list(database.with_suffix('.elasticache-logs').glob('*.log')))


@pytest.mark.skipif(sys.platform != 'linux', reason='Linux sparse-file reclamation')
def test_redis_committed_output_reclaims_disk_and_resumes_without_replay(emulator):
    process, endpoint, database = start(emulator)
    api = client(endpoint, 'elasticache'); logs = logs_client(endpoint)
    create(api); marker(logs, 'Ready to accept connections')
    _, path = source(database)
    payload = b'\n' + b'~' * (2 * 1024 * 1024 + 123) + b'\nredis-tail-after-reclaim\n'
    with path.open('ab') as output: output.write(payload)
    marker(logs, 'redis-tail-after-reclaim')
    stored = events(logs)
    assert sum(event['message'].count('~') for event in stored if '~~~' in event['message']) == 2 * 1024 * 1024 + 123
    until(lambda: path.stat().st_blocks * 512 <= 1024 * 1024 + 65536 + 8192, timeout=10)
    status = path.stat()
    assert status.st_size >= len(payload)
    assert status.st_blocks * 512 <= 1024 * 1024 + 65536 + 8192, status
    process.kill(); process.wait(timeout=10); start(emulator)
    append(path, 'redis-after-storage-restart'); marker(logs, 'redis-after-storage-restart')
    restored = events(logs)
    assert {event['eventId'] for event in stored} <= {event['eventId'] for event in restored}
    assert sum(event['message'].count('~') for event in restored if '~~~' in event['message']) == 2 * 1024 * 1024 + 123
    assert not any('\x00' in event['message'] for event in restored)
    api.delete_cache_cluster(CacheClusterId='cache')
