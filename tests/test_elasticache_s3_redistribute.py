"""S3 shard archives restore by key slot, independently of archive order."""
import time

import pytest
import redis
from redis.crc import key_slot

from test_ec2_acls import failure
from test_elasticache_replication import ready
from test_elasticache_snapshots import snapshot
from test_elasticache_streams import streams
from test_sns import client


@pytest.mark.parametrize('streams', ['cluster'], indirect=True)
@pytest.mark.parametrize('topology', ['uneven-cluster', 'single'])
def test_exported_shards_redistribute_and_survive_restart(streams, topology):
    api = streams['api']
    source = streams['connect']()
    s3 = client(api.meta.endpoint_url, 's3')
    ranges = ['0-2047', '2048-12287', '12288-16383']
    expires = int(time.time() * 1000) + 600_000
    payload = bytes(range(256)) * 16
    library = "#!lua name=example\nredis.register_function('example', function() return 42 end)"
    for index, node in enumerate(source.get_primaries()):
        assert source.execute_command('FUNCTION', 'LOAD', library, target_nodes=node) == b'example'
        unique = (f"#!lua name=unique{index}\nredis.register_function{{function_name='unique{index}', "
                  f"callback=function() return {index} end, flags={{'no-writes'}}}}")
        assert source.execute_command('FUNCTION', 'LOAD', unique, target_nodes=node) == f'unique{index}'.encode()
    keys = [f'other:{{{index}}}:binary'.encode() + b'\x00\xff' for index in range(64)]
    queues = [f'other:{{{index}}}:queue'.encode() + b'\x00\xff' for index in range(64)]
    assert len({source.get_node_from_key(key).name for key in keys}) == 2
    for slots in ranges:
        start, end = map(int, slots.split('-'))
        assert any(start <= key_slot(key) <= end for key in keys)
    for key, queue in zip(keys, queues):
        assert source.set(key, payload)
        assert source.pexpireat(key, expires)
        assert source.xgroup_create(queue, 'workers', id='0', mkstream=True)
        assert source.xadd(queue, {b'payload': payload}, id='123-0') == b'123-0'
        assert source.xreadgroup('workers', 'lost-worker', {queue: '>'}) == [
            [queue, [(b'123-0', {b'payload': payload})]]]

    api.create_snapshot(SnapshotName='saved', ReplicationGroupId='streams')
    snapshot(api, 'saved')
    s3.create_bucket(Bucket='redistribute')
    api.copy_snapshot(SourceSnapshotName='saved', TargetSnapshotName='export',
                      TargetBucket='redistribute')
    objects = [item['Key'] for item in s3.list_objects_v2(Bucket='redistribute')['Contents']]
    assert objects == ['export-0001.rdb', 'export-0002.rdb']
    settings = dict(ReplicationGroupId='restored', ReplicationGroupDescription='Redistributed shards',
                    Engine='valkey', CacheNodeType='cache.t3.micro', SnapshotRetentionLimit=0,
                    SnapshotArns=[f'arn:aws:s3:::redistribute/{key}' for key in reversed(objects)])
    failure('InvalidParameterValue', api.create_replication_group, **settings, NumCacheClusters=1)
    failure('InvalidParameterValue', api.create_cache_cluster, CacheClusterId='standalone',
            CacheNodeType='cache.t3.micro', Engine='valkey', NumCacheNodes=1,
            SnapshotArns=settings['SnapshotArns'][:1])
    failure('InvalidParameterValue', api.create_replication_group, **settings, NumNodeGroups=2)
    failure('InvalidParameterValue', api.create_replication_group, **settings,
            NodeGroupConfiguration=[{'ReplicaCount': 0}])
    if topology == 'single':
        ranges = ['0-16383']
    settings.update(NumNodeGroups=len(ranges), ReplicasPerNodeGroup=0,
                    NodeGroupConfiguration=[{'NodeGroupId': f'{index:04}', 'Slots': slots, 'ReplicaCount': 0}
                                            for index, slots in enumerate(ranges, 1)])
    api.create_replication_group(**settings)
    restored = ready(api, 'restored')
    assert restored['ClusterEnabled']
    assert [group['Slots'] for group in restored['NodeGroups']] == ranges
    api.delete_snapshot(SnapshotName='saved')
    for key in objects:
        s3.delete_object(Bucket='redistribute', Key=key)
    s3.delete_bucket(Bucket='redistribute')

    # Direct primary connections prove each key lives on its destination shard.
    for restarted in [False, True]:
        if restarted:
            streams['process'].kill()
            streams['process'].wait(timeout=15)
            streams['restart']()
            assert ready(api, 'restored')['NodeGroups'] == restored['NodeGroups']
        for group in restored['NodeGroups']:
            address = group['PrimaryEndpoint']
            start, end = map(int, group['Slots'].split('-'))
            expected_keys = {key for key in keys + queues if start <= key_slot(key) <= end}
            with redis.Redis(host=address['Address'], port=address['Port'],
                             socket_connect_timeout=3, socket_timeout=20) as target:
                assert target.fcall('example', 0) == 42
                assert target.fcall_ro('unique0', 0) == 0
                assert target.fcall_ro('unique1', 0) == 1
                assert set(target.scan_iter()) == expected_keys
                for key, queue in zip(keys, queues):
                    if key not in expected_keys:
                        continue
                    assert target.get(key) == payload
                    assert 0 < target.pttl(key) <= 600_000
                    assert target.execute_command('PEXPIRETIME', key) == expires
                    expected = [(b'123-0', {b'payload': payload})]
                    assert target.xrange(queue) == expected
                    assert target.xpending(queue, 'workers')['pending'] == 1
                    pending = target.xpending_range(queue, 'workers', '-', '+', 10)
                    assert len(pending) == 1
                    assert pending[0]['message_id'] == b'123-0'
                    assert pending[0]['consumer'] == b'lost-worker'
                    assert pending[0]['times_delivered'] == 1
                    if restarted:
                        assert target.xautoclaim(queue, 'workers', 'replacement', 0, '0-0')[1] == expected
                        assert target.xack(queue, 'workers', '123-0') == 1
                        assert target.xpending(queue, 'workers')['pending'] == 0
    api.delete_replication_group(ReplicationGroupId='restored')


def test_redis_split_and_rollback_before_group_publication(emulator):
    import sqlite3
    from test_elasticache import create, runtime

    _, endpoint, state = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    s3 = client(endpoint, 's3')
    addr = create(api)['CacheNodes'][0]['Endpoint']
    keys = [b'a{}b', b'a{b', b'a{{b}}', b'{a}{b}', b'\xff\x00{}', b''] + [
        f'key:{i}'.encode() for i in range(2048)]
    with redis.Redis(host=addr['Address'], port=addr['Port']) as source:
        source.function_load("#!lua name=readtest\nredis.register_function{function_name='probe', "
                             "callback=function() return 42 end, flags={'no-writes'}}")
        source.mset({k: b'value:' + k for k in keys})
        source.hset('hash', mapping={b'field': b'binary\x00\xff'})
        source.rpush('list', 'a', 'b')
        source.zadd('scores', {'a': 1.25})
    api.create_snapshot(SnapshotName='saved', CacheClusterId='cache')
    snapshot(api, 'saved')
    s3.create_bucket(Bucket='split-source')
    api.copy_snapshot(SourceSnapshotName='saved', TargetSnapshotName='split', TargetBucket='split-source')
    arn = 'arn:aws:s3:::split-source/split-0001.rdb'
    s3.put_object(Bucket='split-source', Key='corrupt.rdb', Body=b'REDIS0010truncated')
    request = dict(ReplicationGroupId='target', ReplicationGroupDescription='Split seed',
                   Engine='redis', EngineVersion='7.0', CacheNodeType='cache.t3.micro',
                   NumNodeGroups=2, ReplicasPerNodeGroup=1, AutomaticFailoverEnabled=True,
                   NodeGroupConfiguration=[{'Slots': '0-8191', 'ReplicaCount': 1},
                                           {'Slots': '8192-16383', 'ReplicaCount': 1}])
    root = state.with_suffix('.elasticache')
    original = set(root.iterdir())

    def assert_unpublished():
        assert api.describe_replication_groups()['ReplicationGroups'] == []
        assert [c['CacheClusterId'] for c in api.describe_cache_clusters()['CacheClusters']] == ['cache']
        assert set(root.iterdir()) == original

    for second in [arn, 'arn:aws:s3:::split-source/corrupt.rdb', 'arn:aws:s3:::split-source/missing.rdb']:
        failure('InvalidParameterValue', api.create_replication_group, **request, SnapshotArns=[arn, second])
        assert_unpublished()
    with sqlite3.connect(state) as db:
        db.execute("""CREATE TRIGGER reject_group BEFORE INSERT ON elasticache_resources
                      WHEN NEW.kind='replicationgroup' AND NEW.name='target'
                      BEGIN SELECT RAISE(FAIL,'injected group write failure'); END""")
    try:
        failure('InternalError', api.create_replication_group, **request, SnapshotArns=[arn])
        assert_unpublished()
    finally:
        with sqlite3.connect(state) as db:
            db.execute('DROP TRIGGER reject_group')
    api.create_replication_group(**request, SnapshotArns=[arn])
    group = ready(api, 'target')
    assert len(group['NodeGroups']) == 2
    for shard in group['NodeGroups']:
        low, high = map(int, shard['Slots'].split('-'))
        expected = {k for k in keys + [b'hash', b'list', b'scores'] if low <= key_slot(k) <= high}
        for member in shard['NodeGroupMembers']:
            addr = member['ReadEndpoint']
            with redis.Redis(host=addr['Address'], port=addr['Port'], socket_timeout=5) as node:
                if member['CurrentRole'] == 'replica':
                    node.execute_command('READONLY')
                assert node.fcall_ro('probe', 0) == 42
                assert set(node.scan_iter()) == expected
                with node.pipeline(transaction=False) as pipe:
                    for key in keys:
                        if key in expected:
                            pipe.get(key)
                    assert pipe.execute() == [b'value:' + key for key in keys if key in expected]
                if b'hash' in expected:
                    assert node.hgetall('hash') == {b'field': b'binary\x00\xff'}
                if b'list' in expected:
                    assert node.lrange('list', 0, -1) == [b'a', b'b']
                if b'scores' in expected:
                    assert node.zscore('scores', 'a') == 1.25


def test_redis_split_validates_databases_and_libraries_and_preserves_empty_shards(emulator):
    from test_elasticache import create, runtime

    process, endpoint, state = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    s3 = client(endpoint, 's3')
    s3.create_bucket(Bucket='redis-archives')
    addr = create(api)['CacheNodes'][0]['Endpoint']
    request = dict(ReplicationGroupId='target', ReplicationGroupDescription='Sparse keys',
                   Engine='redis', EngineVersion='7.0', CacheNodeType='cache.t3.micro',
                   NumNodeGroups=2, ReplicasPerNodeGroup=0,
                   NodeGroupConfiguration=[{'Slots': '0-8191'}, {'Slots': '8192-16383'}])

    def export(name):
        api.create_snapshot(SnapshotName=name, CacheClusterId='cache')
        snapshot(api, name)
        api.copy_snapshot(SourceSnapshotName=name, TargetSnapshotName=name, TargetBucket='redis-archives')
        return [f'arn:aws:s3:::redis-archives/{name}-0001.rdb']

    with redis.Redis(host=addr['Address'], port=addr['Port'], db=1) as other:
        other.set('extra', 'database')
        failure('NotImplemented', api.create_replication_group, **request, SnapshotArns=export('multiple'))
        other.delete('extra')
    with redis.Redis(host=addr['Address'], port=addr['Port']) as source:
        empty = export('empty')
        source.set('only', 'value')
        source.function_load(b"#!lua name=example\n-- \xff\r\nredis.register_function('example', function() return 1 end)")
        sparse = export('sparse')
        source.delete('only')
        source.function_load("#!lua name=readtest\nredis.register_function{function_name='probe', "
                             "callback=function() return 42 end, flags={'no-writes'}}")
        shared = export('shared')
        source.function_delete('example')
        disjoint = export('disjoint')
        source.function_flush()
        source.function_load("#!lua name=example\nredis.register_function('example', function() return 2 end)")
        conflicting_code = export('conflicting-code')
        source.function_flush()
        source.function_load("#!lua name=other\nredis.register_function('example', function() return 1 end)")
        conflicting_name = export('conflicting-name')
    root = state.with_suffix('.elasticache')
    original = set(root.iterdir())
    for conflicting in [conflicting_code, conflicting_name]:
        failure('NotImplemented', api.create_replication_group, **request,
                SnapshotArns=empty + sparse + shared + conflicting)
        assert api.describe_replication_groups()['ReplicationGroups'] == []
        assert [c['CacheClusterId'] for c in api.describe_cache_clusters()['CacheClusters']] == ['cache']
        assert set(root.iterdir()) == original
    api.create_replication_group(**request, SnapshotArns=empty + sparse + disjoint + shared)
    group = ready(api, 'target')
    for restarted in [False, True]:
        if restarted:
            process.kill()
            process.wait(timeout=15)
            emulator('--redis-server', str(runtime()))
            assert ready(api, 'target')['NodeGroups'] == group['NodeGroups']
        for shard in group['NodeGroups']:
            low, high = map(int, shard['Slots'].split('-'))
            addr = shard['PrimaryEndpoint']
            with redis.Redis(host=addr['Address'], port=addr['Port']) as node:
                assert node.fcall('example', 0) == 1
                assert node.fcall_ro('probe', 0) == 42
                if low <= key_slot(b'only') <= high:
                    assert node.get('only') == b'value'
                else:
                    assert node.dbsize() == 0
