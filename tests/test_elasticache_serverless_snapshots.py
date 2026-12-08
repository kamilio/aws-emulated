"""Serverless backups preserve native streams and fence cache deletion until durable."""
import sqlite3
import time

import pytest
import redis

from test_ec2_acls import failure
from test_elasticache_serverless import ready
from test_elasticache_streams import streams
from test_elasticache_tls import TOKEN
from test_sns import client


def snapshot(api, name):
    deadline = time.monotonic() + 20
    while True:
        doc = api.describe_serverless_cache_snapshots(ServerlessCacheSnapshotName=name)['ServerlessCacheSnapshots'][0]
        if doc['Status'] == 'available':
            return doc
        assert time.monotonic() < deadline, doc
        time.sleep(.1)


def connect(streams, cache):
    address = cache['Endpoint']
    return redis.Redis(host=address['Address'], port=address['Port'], password=TOKEN,
                       ssl=True, ssl_ca_certs=str(streams['state'].with_suffix('.elasticache') / 'tls' / 'ca.crt'),
                       socket_timeout=5)


@pytest.mark.parametrize('streams', ['serverless'], indirect=True)
@pytest.mark.parametrize('interrupted', [False, True])
def test_snapshot_copy_restore_preserves_pending_streams(streams, interrupted):
    api = streams['api']
    source = streams['connect']()
    key = '{jobs}:queue'
    source.xgroup_create(key, 'workers', id='0', mkstream=True)
    message = source.xadd(key, {'payload': b'work\x00\xff'})
    source.xreadgroup('workers', 'lost-worker', {key: '>'})
    request = dict(ServerlessCacheName='streams', ServerlessCacheSnapshotName='saved', Tags=[dict(Key='purpose', Value='restore')])
    if interrupted:
        with sqlite3.connect(streams['state']) as db:
            db.execute("CREATE TRIGGER fail_snapshot BEFORE UPDATE ON elasticache_resources WHEN NEW.kind='snapshot' AND json_extract(NEW.document,'$.SnapshotStatus')='available' BEGIN SELECT RAISE(FAIL,'checkpoint failed'); END")
        failure('InternalError', api.create_serverless_cache_snapshot, **request)
        source.set('other:later', 'excluded')
        failure('InvalidCacheClusterState', api.delete_serverless_cache, ServerlessCacheName='streams')
        streams['process'].kill(); streams['process'].wait(timeout=15)
        with sqlite3.connect(streams['state']) as db:
            db.execute('DROP TRIGGER fail_snapshot')
        streams['process'], _, _ = streams['restart']()
        ready(api, 'streams')
    else:
        api.create_serverless_cache_snapshot(**request)
    saved = snapshot(api, 'saved')
    assert saved['SnapshotType'] == 'manual'
    assert saved['ServerlessCacheConfiguration']['ServerlessCacheName'] == 'streams'
    assert saved['ServerlessCacheConfiguration']['Engine'] == 'valkey'
    assert 'sl-' not in str(saved) and 'Local' not in str(saved)
    assert api.describe_snapshots()['Snapshots'] == []
    with sqlite3.connect(streams['state']) as db:
        internal = db.execute("SELECT name FROM elasticache_resources WHERE kind='snapshot'").fetchone()[0]
    failure('InvalidParameterValue', api.delete_snapshot, SnapshotName=internal.upper())
    assert api.list_tags_for_resource(ResourceName=saved['ARN'])['TagList'] == [dict(Key='purpose', Value='restore')]
    api.add_tags_to_resource(ResourceName=saved['ARN'], Tags=[dict(Key='checked', Value='yes')])
    api.remove_tags_from_resource(ResourceName=saved['ARN'], TagKeys=['purpose'])
    assert api.list_tags_for_resource(ResourceName=saved['ARN'])['TagList'] == [dict(Key='checked', Value='yes')]
    failure('ServerlessCacheSnapshotAlreadyExistsFault', api.create_serverless_cache_snapshot, **request)
    failure('NotImplemented', api.copy_serverless_cache_snapshot, SourceServerlessCacheSnapshotName='saved', TargetServerlessCacheSnapshotName='kms', KmsKeyId='unsupported')
    copied = api.copy_serverless_cache_snapshot(SourceServerlessCacheSnapshotName='saved', TargetServerlessCacheSnapshotName='copied')['ServerlessCacheSnapshot']
    assert copied['Status'] == 'available' and copied['CreateTime'] == saved['CreateTime']
    source.xack(key, 'workers', message)
    source.xdel(key, message)
    request = dict(ServerlessCacheName='restored', Engine='valkey', UserGroupId='workers', SnapshotArnsToRestore=[copied['ARN']])
    failure('InvalidParameterValue', api.create_serverless_cache, **dict(request, SnapshotArnsToRestore=[copied['ARN'], saved['ARN']]))
    for scoped in [client(api.meta.endpoint_url, 'elasticache', region='eu-west-1'), client(api.meta.endpoint_url, 'elasticache', account='111111111111')]:
        assert scoped.describe_serverless_cache_snapshots()['ServerlessCacheSnapshots'] == []
        failure('ServerlessCacheSnapshotNotFoundFault', scoped.describe_serverless_cache_snapshots, ServerlessCacheSnapshotName='saved')
        failure('InvalidParameterValue', scoped.create_serverless_cache, **request)
    api.create_serverless_cache(**request)
    restored = ready(api, 'restored')
    with connect(streams, restored) as recovered:
        assert recovered.get('other:later') is None
        assert recovered.xpending(key, 'workers')['pending'] == 1
        assert recovered.xautoclaim(key, 'workers', 'new-worker', min_idle_time=0)[1] == [(message, {b'payload': b'work\x00\xff'})]
        assert recovered.xack(key, 'workers', message) == 1
        assert source.xlen(key) == 0
        for name in ['saved', 'copied']:
            api.delete_serverless_cache_snapshot(ServerlessCacheSnapshotName=name)
        streams['process'].kill(); streams['process'].wait(timeout=15)
        streams['process'], _, _ = streams['restart']()
        ready(api, 'restored')
        assert recovered.xpending(key, 'workers')['pending'] == 0
        assert recovered.xlen(key) == 1
    if interrupted:
        with sqlite3.connect(streams['state']) as db:
            db.execute("CREATE TRIGGER fail_final BEFORE UPDATE ON elasticache_resources WHEN NEW.kind='snapshot' AND json_extract(NEW.document,'$.SnapshotStatus')='available' BEGIN SELECT RAISE(FAIL,'final checkpoint failed'); END")
        failure('InternalError', api.delete_serverless_cache, ServerlessCacheName='restored', FinalSnapshotName='final')
        with sqlite3.connect(streams['state']) as db:
            assert db.execute("SELECT count(*) FROM elasticache_resources WHERE kind='serverlesscache' AND name='restored'").fetchone()[0] == 1
            assert db.execute("SELECT json_extract(document,'$.Status') FROM elasticache_resources WHERE kind='serverlesscache' AND name='restored'").fetchone()[0] == 'deleting'
        streams['process'].kill(); streams['process'].wait(timeout=15)
        with sqlite3.connect(streams['state']) as db:
            db.execute('DROP TRIGGER fail_final')
        streams['process'], _, _ = streams['restart']()
    else:
        api.delete_serverless_cache(ServerlessCacheName='restored', FinalSnapshotName='final')
    final = snapshot(api, 'final')
    api.create_serverless_cache(**dict(request, SnapshotArnsToRestore=[final['ARN']]))
    with connect(streams, ready(api, 'restored')) as recovered:
        assert recovered.xlen(key) == 1
        assert recovered.xpending(key, 'workers')['pending'] == 0
    api.delete_serverless_cache(ServerlessCacheName='restored')
    api.delete_serverless_cache_snapshot(ServerlessCacheSnapshotName='final')
    assert api.describe_serverless_cache_snapshots()['ServerlessCacheSnapshots'] == []


def test_redis_snapshot_pagination_and_restore(emulator):
    import os
    from test_elasticache import runtime
    cryptfs = os.environ.get('AWS_MOCK_CACHE_CRYPTFS')
    if not cryptfs:
        pytest.skip('Set AWS_MOCK_CACHE_CRYPTFS')
    _, endpoint, state = emulator('--redis-server', str(runtime()), '--cache-cryptfs', cryptfs)
    api = client(endpoint, 'elasticache')
    api.create_serverless_cache(ServerlessCacheName='redis', Engine='redis')
    original = ready(api, 'redis')
    ca = str(state.with_suffix('.elasticache') / 'tls' / 'ca.crt')
    with redis.Redis(host=original['Endpoint']['Address'], port=original['Endpoint']['Port'], ssl=True, ssl_ca_certs=ca) as source:
        source.set('durable', b'redis\x00data')
    api.create_serverless_cache_snapshot(ServerlessCacheName='redis', ServerlessCacheSnapshotName='original')
    original = snapshot(api, 'original')
    failure('ServerlessCacheSnapshotNotFoundFault', api.copy_serverless_cache_snapshot,
            SourceServerlessCacheSnapshotName='missing', TargetServerlessCacheSnapshotName='no-copy')
    for index in range(21):
        api.copy_serverless_cache_snapshot(SourceServerlessCacheSnapshotName='original', TargetServerlessCacheSnapshotName=f'copy-{index:02}')
    page = api.describe_serverless_cache_snapshots(ServerlessCacheName='redis', SnapshotType='manual', MaxResults=20)
    assert len(page['ServerlessCacheSnapshots']) == 20 and page['NextToken']
    failure('InvalidParameterValue', api.describe_serverless_cache_snapshots, ServerlessCacheName='different', NextToken=page['NextToken'])
    last = api.describe_serverless_cache_snapshots(ServerlessCacheName='redis', SnapshotType='manual', NextToken=page['NextToken'])
    assert len(last['ServerlessCacheSnapshots']) == 2 and 'NextToken' not in last
    assert api.describe_serverless_cache_snapshots(SnapshotType='automated')['ServerlessCacheSnapshots'] == []
    failure('ServerlessCacheSnapshotAlreadyExistsFault', api.delete_serverless_cache, ServerlessCacheName='redis', FinalSnapshotName='original')
    assert ready(api, 'redis')['Status'] == 'available'
    api.delete_serverless_cache(ServerlessCacheName='redis')
    api.create_serverless_cache(ServerlessCacheName='restored', Engine='redis', SnapshotArnsToRestore=[original['ARN']])
    restored = ready(api, 'restored')
    with redis.Redis(host=restored['Endpoint']['Address'], port=restored['Endpoint']['Port'], ssl=True, ssl_ca_certs=ca) as connection:
        assert connection.get('durable') == b'redis\x00data'
    api.delete_serverless_cache(ServerlessCacheName='restored')
    for doc in api.describe_serverless_cache_snapshots()['ServerlessCacheSnapshots']:
        api.delete_serverless_cache_snapshot(ServerlessCacheSnapshotName=doc['ServerlessCacheSnapshotName'])


@pytest.mark.parametrize('streams', ['serverless'], indirect=True)
@pytest.mark.parametrize('interrupted', [False, True])
def test_daily_backup_retention_recovery_and_stream_restore(streams, interrupted):
    from test_elasticache_automatic import window, edit, age
    from test_elasticache_final_snapshot import documents
    api = streams['api']
    source = streams['connect']()
    key = '{jobs}:daily'
    source.xgroup_create(key, 'workers', id='0', mkstream=True)
    message = source.xadd(key, {'payload': 'daily'})
    source.xreadgroup('workers', 'lost-worker', {key: '>'})
    api.add_tags_to_resource(ResourceName=streams['document']['ARN'], Tags=[dict(Key='backup', Value='automatic')])
    for fields in [dict(SnapshotRetentionLimit=-1), dict(SnapshotRetentionLimit=36),
                   dict(DailySnapshotTime='24:00'), dict(DailySnapshotTime='00:60'), dict(DailySnapshotTime='1:00')]:
        failure('InvalidParameterValue', api.modify_serverless_cache, ServerlessCacheName='streams', **fields)
    assert ready(api, 'streams')['SnapshotRetentionLimit'] == 0
    api.modify_serverless_cache(ServerlessCacheName='streams', SnapshotRetentionLimit=2, DailySnapshotTime=window(False).split('-')[0])
    ready(api, 'streams')
    assert not api.describe_serverless_cache_snapshots()['ServerlessCacheSnapshots']
    daily = window().split('-')[0]
    if interrupted:
        with sqlite3.connect(streams['state']) as db:
            db.execute("CREATE TRIGGER fail_daily BEFORE UPDATE ON elasticache_resources WHEN NEW.kind='snapshot' AND json_extract(NEW.document,'$.SnapshotStatus')='available' BEGIN SELECT RAISE(FAIL,'daily checkpoint failed'); END")
        api.modify_serverless_cache(ServerlessCacheName='streams', DailySnapshotTime=daily)
        deadline = time.monotonic() + 20
        while True:
            pending = documents(streams['state'], 'snapshot')
            if pending and list((streams['state'].with_suffix('.elasticache-secure') / pending[0]['Local']['Id']).glob('snapshot*.rdb')):
                break
            assert time.monotonic() < deadline
            time.sleep(.1)
        assert len(pending) == 1 and pending[0]['SnapshotStatus'] == 'creating'
        source.set('other:after-backup', 'excluded')
        streams['process'].kill(); streams['process'].wait(timeout=15)
        with sqlite3.connect(streams['state']) as db:
            db.execute('DROP TRIGGER fail_daily')
        streams['process'], _, _ = streams['restart']()
    else:
        api.modify_serverless_cache(ServerlessCacheName='streams', DailySnapshotTime=daily)
    ready(api, 'streams')
    deadline = time.monotonic() + 20
    while True:
        saved = api.describe_serverless_cache_snapshots(SnapshotType='automated')['ServerlessCacheSnapshots']
        if len(saved) == 1 and saved[0]['Status'] == 'available':
            saved = saved[0]
            break
        assert time.monotonic() < deadline, saved
        time.sleep(.1)
    name = saved['ServerlessCacheSnapshotName']
    assert name.startswith('automatic-streams-')
    assert api.describe_snapshots()['Snapshots'] == []
    assert api.list_tags_for_resource(ResourceName=saved['ARN'])['TagList'] == [dict(Key='backup', Value='automatic')]
    api.copy_serverless_cache_snapshot(SourceServerlessCacheSnapshotName=name, TargetServerlessCacheSnapshotName='kept')
    api.create_serverless_cache(ServerlessCacheName='restored', Engine='valkey', UserGroupId='workers', SnapshotArnsToRestore=[saved['ARN']])
    with connect(streams, ready(api, 'restored')) as recovered:
        assert recovered.get('other:after-backup') is None
        assert recovered.xautoclaim(key, 'workers', 'replacement', min_idle_time=0)[1] == [(message, {b'payload': b'daily'})]
    api.delete_serverless_cache(ServerlessCacheName='restored')
    streams['process'].kill(); streams['process'].wait(timeout=15)
    streams['process'], _, _ = streams['restart']()
    ready(api, 'streams')
    assert api.describe_serverless_cache_snapshots(SnapshotType='automated')['ServerlessCacheSnapshots'] == [saved]
    changed = api.modify_serverless_cache(ServerlessCacheName='streams', Description='retains backup configuration')['ServerlessCache']
    assert changed['SnapshotRetentionLimit'] == 2 and changed['DailySnapshotTime'] == daily
    api.modify_serverless_cache(ServerlessCacheName='streams', SnapshotRetentionLimit=0)
    ready(api, 'streams')
    streams['process'].kill(); streams['process'].wait(timeout=15)
    for doc in documents(streams['state'], 'snapshot'):
        edit(streams['state'], 'snapshot', doc['SnapshotName'], lambda doc: age(doc, 40))
    streams['process'], _, _ = streams['restart']()
    ready(api, 'streams')
    deadline = time.monotonic() + 20
    while api.describe_serverless_cache_snapshots(SnapshotType='automated')['ServerlessCacheSnapshots']:
        assert time.monotonic() < deadline
        time.sleep(.1)
    assert snapshot(api, 'kept')['SnapshotType'] == 'manual'
    api.delete_serverless_cache_snapshot(ServerlessCacheSnapshotName='kept')


def test_daily_snapshot_schedule_at_redis_cache_creation(emulator):
    import os
    from test_elasticache import runtime
    from test_elasticache_automatic import window
    cryptfs = os.environ.get('AWS_MOCK_CACHE_CRYPTFS')
    if not cryptfs:
        pytest.skip('Set AWS_MOCK_CACHE_CRYPTFS')
    _, endpoint, _ = emulator('--redis-server', str(runtime()), '--cache-cryptfs', cryptfs)
    api = client(endpoint, 'elasticache')
    daily = window().split('-')[0]
    request = dict(ServerlessCacheName='scheduled', Engine='redis', SnapshotRetentionLimit=1, DailySnapshotTime=daily)
    failure('InvalidParameterValue', api.create_serverless_cache, **dict(request, DailySnapshotTime='25:00'))
    assert api.describe_serverless_caches()['ServerlessCaches'] == []
    api.create_serverless_cache(**request)
    cache = ready(api, 'scheduled')
    assert cache['SnapshotRetentionLimit'] == 1 and cache['DailySnapshotTime'] == daily
    deadline = time.monotonic() + 20
    while True:
        saved = api.describe_serverless_cache_snapshots(SnapshotType='automated')['ServerlessCacheSnapshots']
        if len(saved) == 1 and saved[0]['Status'] == 'available':
            break
        assert time.monotonic() < deadline
        time.sleep(.1)
    assert saved[0]['ServerlessCacheConfiguration']['Engine'] == 'redis'
    api.delete_serverless_cache(ServerlessCacheName='scheduled')
    deadline = time.monotonic() + 20
    while api.describe_serverless_cache_snapshots()['ServerlessCacheSnapshots']:
        assert time.monotonic() < deadline
        time.sleep(.1)
