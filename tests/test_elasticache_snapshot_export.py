"""Provisioned snapshot exports contain independently restorable native shards."""
import pytest

from test_ec2_acls import failure
from test_elasticache_serverless_export import restore_rdb
from test_elasticache_snapshots import snapshot
from test_elasticache_streams import streams
from test_sns import client


@pytest.mark.parametrize('streams', ['single', 'cluster'], indirect=True)
def test_export_restores_pending_streams_without_changing_source(streams, tmp_path):
    api = streams['api']
    source = streams['connect']()
    s3 = client(api.meta.endpoint_url, 's3')
    bucket = 'provisioned-export'
    s3.create_bucket(Bucket=bucket)
    messages = {}
    for index in range(16):
        key = f'other:stream:{index}'
        source.xgroup_create(key, 'workers', id='0', mkstream=True)
        messages[key] = source.xadd(key, {'payload': bytes([index, 0, 255])}, id='123-0')
        source.xreadgroup('workers', 'lost-worker', {key: '>'})
    shard_count = 2 if streams['kind'] == 'cluster' else 1
    if shard_count == 2:
        assert len({source.get_node_from_key(key).name for key in messages}) == 2
    api.create_snapshot(SnapshotName='Saved', ReplicationGroupId='streams')
    saved = snapshot(api, 'saved')
    for key, message in messages.items():
        assert source.xack(key, 'workers', message) == 1
        assert source.xdel(key, message) == 1
        source.xadd(key, {'payload': 'after-snapshot'}, id='124-0')
    source.set('other:later', 'excluded')

    api.copy_snapshot(SourceSnapshotName='SAVED', TargetSnapshotName='Target', TargetBucket=bucket)
    assert snapshot(api, 'saved') == saved
    assert [item['SnapshotName'] for item in api.describe_snapshots()['Snapshots']] == ['saved']
    failure('SnapshotNotFoundFault', api.describe_snapshots, SnapshotName='target')
    keys = [f'target-{index:04}.rdb' for index in range(1, shard_count + 1)]
    assert [item['Key'] for item in s3.list_objects_v2(Bucket=bucket)['Contents']] == keys
    archives = {key: s3.get_object(Bucket=bucket, Key=key)['Body'].read() for key in keys}
    assert all(data.startswith((b'REDIS', b'VALKEY')) for data in archives.values())

    failure('SnapshotAlreadyExistsFault', api.copy_snapshot, SourceSnapshotName='saved',
            TargetSnapshotName='TARGET', TargetBucket=bucket)
    api.copy_snapshot(SourceSnapshotName='saved', TargetSnapshotName='Repeated', TargetBucket=bucket)
    assert snapshot(api, 'saved') == saved
    for key, data in archives.items():
        repeated_key = key.replace('target-', 'repeated-')
        assert s3.get_object(Bucket=bucket, Key=repeated_key)['Body'].read() == data
    api.delete_snapshot(SnapshotName='saved')
    assert api.describe_snapshots()['Snapshots'] == []
    recovered = set()
    for archive_key, data in archives.items():
        assert s3.get_object(Bucket=bucket, Key=archive_key)['Body'].read() == data
        restored = restore_rdb(data, tmp_path / archive_key)
        try:
            target = next(restored)
            assert target.get('other:later') is None
            shard_keys = {key.decode() for key in target.scan_iter(match='other:stream:*')}
            assert shard_keys and not recovered.intersection(shard_keys)
            for key in shard_keys:
                index = int(key.rsplit(':', 1)[1])
                message = messages[key]
                expected = [(message, {b'payload': bytes([index, 0, 255])})]
                assert target.xrange(key) == expected
                assert target.xpending(key, 'workers')['pending'] == 1
                pending = target.xpending_range(key, 'workers', '-', '+', 10)
                assert pending[0]['consumer'] == b'lost-worker'
                assert pending[0]['message_id'] == message
                assert target.xautoclaim(key, 'workers', 'replacement', 0, '0-0')[1] == expected
                assert target.xack(key, 'workers', message) == 1
                assert target.xpending(key, 'workers')['pending'] == 0
                assert source.xrange(key) == [(b'124-0', {b'payload': b'after-snapshot'})]
            recovered.update(shard_keys)
        finally:
            restored.close()
    assert recovered == set(messages)


def test_export_copied_redis_snapshot_after_restart(emulator, tmp_path):
    from test_elasticache import create, redis, runtime

    process, endpoint, _ = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    node = create(api)['CacheNodes'][0]['Endpoint']
    assert redis(node, 'SET', 'saved', 'before') == b'OK'
    api.create_snapshot(SnapshotName='original', CacheClusterId='cache')
    snapshot(api, 'original')
    api.copy_snapshot(SourceSnapshotName='original', TargetSnapshotName='copy')
    saved = snapshot(api, 'copy')
    api.delete_snapshot(SnapshotName='original')
    process.kill()
    process.wait(timeout=15)
    emulator('--redis-server', str(runtime()))
    s3 = client(endpoint, 's3')
    s3.create_bucket(Bucket='redis-export')
    request = dict(SourceSnapshotName='copy', TargetSnapshotName='backup', TargetBucket='redis-export')
    failure('NotImplemented', api.copy_snapshot, **request, Tags=[{'Key': 'team', 'Value': 'cache'}])
    result = api.copy_snapshot(**request)['Snapshot']
    assert result['ARN'] == saved['ARN']
    data = s3.get_object(Bucket='redis-export', Key='backup-0001.rdb')['Body'].read()
    assert data.startswith(b'REDIS')
    restored = restore_rdb(data, tmp_path / 'redis')
    try:
        assert next(restored).get('saved') == b'before'
    finally:
        restored.close()
