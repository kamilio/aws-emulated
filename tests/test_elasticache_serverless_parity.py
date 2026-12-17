"""SDK contracts with native Redis/Valkey stream persistence."""
import os

import pytest
import redis

from test_ec2_acls import failure
from test_elasticache import runtime
from test_elasticache_serverless import ready
from test_elasticache_serverless_snapshots import snapshot
from test_sns import client


@pytest.mark.parametrize('engine', ['redis', 'valkey'])
def test_serverless_copy_describe_modify_native_streams(emulator, engine):
    cryptfs = os.environ.get('AWS_MOCK_CACHE_CRYPTFS')
    if not cryptfs:
        pytest.skip('Set AWS_MOCK_CACHE_CRYPTFS')
    args = ['--redis-server', str(runtime()), '--cache-cryptfs', cryptfs]
    if engine == 'valkey':
        executable = os.environ.get('AWS_MOCK_VALKEY_SERVER')
        if not executable:
            pytest.skip('Set AWS_MOCK_VALKEY_SERVER')
        args += ['--cache-runtime', executable]
    _, endpoint, state = emulator(*args)
    api = client(endpoint, 'elasticache')
    api.create_serverless_cache(
        ServerlessCacheName='source', Engine=engine, Description='initial',
        CacheUsageLimits={'DataStorage': {'Maximum': 1, 'Unit': 'GB'}})
    original = ready(api, 'source')
    ca = str(state.with_suffix('.elasticache') / 'tls' / 'ca.crt')

    def connect(cache):
        return redis.Redis(host=cache['Endpoint']['Address'], port=cache['Endpoint']['Port'],
                           ssl=True, ssl_ca_certs=ca, socket_timeout=5)

    key = '{jobs}:parity'
    with connect(original) as source:
        source.xgroup_create(key, 'workers', id='0', mkstream=True)
        message = source.xadd(key, {'payload': b'work\x00\xff'})
        source.xreadgroup('workers', 'original-worker', {key: '>'})
        failure('InvalidParameterValue', api.modify_serverless_cache,
                ServerlessCacheName='source', Description='x' * 256,
                CacheUsageLimits={'DataStorage': {'Maximum': 2, 'Unit': 'GB'}})
        unchanged = ready(api, 'source')
        assert unchanged['Description'] == 'initial'
        assert source.info('memory')['maxmemory'] == 1024 ** 3
        api.modify_serverless_cache(
            ServerlessCacheName='source', Description='x' * 255,
            CacheUsageLimits={'DataStorage': {'Maximum': 2, 'Unit': 'GB'}},
            SnapshotRetentionLimit=0, DailySnapshotTime='23:59')
        changed = ready(api, 'source')
        assert changed['Description'] == 'x' * 255
        assert changed['Endpoint'] == original['Endpoint']
        assert changed['DailySnapshotTime'] == '23:59'
        assert source.info('memory')['maxmemory'] == 2 * 1024 ** 3
        assert source.xpending(key, 'workers')['pending'] == 1
        api.modify_serverless_cache(ServerlessCacheName='source', Description='updated')
        changed = ready(api, 'source')
        assert changed['CacheUsageLimits']['DataStorage']['Maximum'] == 2
        assert changed['DailySnapshotTime'] == '23:59'
        api.create_serverless_cache_snapshot(
            ServerlessCacheName='source', ServerlessCacheSnapshotName='original',
            Tags=[{'Key': 'source', 'Value': 'original'}])
        snapshot(api, 'original')
        for index in range(50):
            copied = api.copy_serverless_cache_snapshot(
                SourceServerlessCacheSnapshotName='original',
                TargetServerlessCacheSnapshotName=f'COPY-{index:02}',
                Tags=[{'Key': 'copy', 'Value': str(index)}])['ServerlessCacheSnapshot']
        assert copied['ServerlessCacheSnapshotName'] == 'copy-49'
        assert api.list_tags_for_resource(ResourceName=copied['ARN'])['TagList'] == [
            {'Key': 'copy', 'Value': '49'}]
        failure('ServerlessCacheSnapshotAlreadyExistsFault', api.copy_serverless_cache_snapshot,
                SourceServerlessCacheSnapshotName='original', TargetServerlessCacheSnapshotName='COPY-49')
        for maximum in [0, 51, 100]:
            failure('InvalidParameterValue', api.describe_serverless_cache_snapshots, MaxResults=maximum)
        page = api.describe_serverless_cache_snapshots(ServerlessCacheName='SOURCE', SnapshotType='manual')
        assert len(page['ServerlessCacheSnapshots']) == 50
        tail = api.describe_serverless_cache_snapshots(
            ServerlessCacheName='SOURCE', SnapshotType='manual', NextToken=page['NextToken'])
        assert len(tail['ServerlessCacheSnapshots']) == 1 and 'NextToken' not in tail
        page = api.describe_serverless_cache_snapshots(MaxResults=1)
        assert len(page['ServerlessCacheSnapshots']) == 1 and page['NextToken']
        failure('InvalidParameterValue', api.describe_serverless_cache_snapshots,
                SnapshotType='automated', NextToken=page['NextToken'])
        assert api.describe_serverless_cache_snapshots(
            ServerlessCacheName='different', ServerlessCacheSnapshotName='copy-49')['ServerlessCacheSnapshots'] == []
        assert api.describe_serverless_cache_snapshots(SnapshotType='automated')['ServerlessCacheSnapshots'] == []
        source.xack(key, 'workers', message)
        source.xdel(key, message)
        api.delete_serverless_cache_snapshot(ServerlessCacheSnapshotName='original')
        api.create_serverless_cache(ServerlessCacheName='restored', Engine=engine,
                                    SnapshotArnsToRestore=[copied['ARN']])
        with connect(ready(api, 'restored')) as recovered:
            assert recovered.xpending(key, 'workers')['pending'] == 1
            assert recovered.xautoclaim(key, 'workers', 'replacement', min_idle_time=0)[1] == [
                (message, {b'payload': b'work\x00\xff'})]
            assert recovered.xack(key, 'workers', message) == 1
            assert source.xlen(key) == 0
        api.delete_serverless_cache(ServerlessCacheName='restored')
    api.delete_serverless_cache(ServerlessCacheName='source')
    for item in api.describe_serverless_cache_snapshots()['ServerlessCacheSnapshots']:
        api.delete_serverless_cache_snapshot(ServerlessCacheSnapshotName=item['ServerlessCacheSnapshotName'])
