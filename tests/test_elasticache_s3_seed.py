"""Provisioned caches seed native data from exported S3 snapshot objects."""
import os
from pathlib import Path

import pytest
import redis

from test_elasticache import runtime, create as cluster, describe
from test_elasticache_replication import create as replication_group, ready
from test_elasticache_snapshots import snapshot
from test_sns import client


@pytest.mark.parametrize('engine', ['redis', 'valkey', 'valkey-replicated'])
def test_s3_seed_preserves_binary_and_pending_stream_after_object_deletion(emulator, engine):
    replicas = int(engine == 'valkey-replicated')
    engine = engine.split('-')[0]
    arguments = ['--redis-server', str(runtime())]
    if engine == 'valkey':
        executable = os.environ.get('AWS_MOCK_VALKEY_SERVER')
        if not executable:
            pytest.skip('Set AWS_MOCK_VALKEY_SERVER to native Valkey')
        arguments += ['--cache-runtime', str(Path(executable).resolve())]
    process, endpoint, _ = emulator(*arguments)
    api = client(endpoint, 'elasticache')
    s3 = client(endpoint, 's3')
    version = api.describe_cache_engine_versions(Engine=engine)['CacheEngineVersions'][0]['EngineVersion']
    source = api.create_cache_cluster(
        CacheClusterId='source', Engine=engine, EngineVersion=version,
        CacheNodeType='cache.t3.micro', NumCacheNodes=1,
        SnapshotRetentionLimit=0)['CacheCluster']['CacheNodes'][0]['Endpoint']
    payload = bytes(range(256)) * 1024
    with redis.Redis(host=source['Address'], port=source['Port'],
                     socket_connect_timeout=2, socket_timeout=5) as connection:
        assert connection.set(b'binary\x00\xff', payload)
        connection.xgroup_create('jobs', 'workers', id='0', mkstream=True)
        message = connection.xadd('jobs', {b'payload': b'pending\x00\xff'}, id='123-0')
        assert connection.xreadgroup('workers', 'lost-worker', {'jobs': '>'})[0][1] == [
            (message, {b'payload': b'pending\x00\xff'})]
    api.create_snapshot(SnapshotName='saved', CacheClusterId='source')
    snapshot(api, 'saved')
    s3.create_bucket(Bucket='seed-bucket')
    api.copy_snapshot(SourceSnapshotName='saved', TargetSnapshotName='export', TargetBucket='seed-bucket')
    assert [item['Key'] for item in s3.list_objects_v2(Bucket='seed-bucket')['Contents']] == ['export-0001.rdb']
    api.delete_snapshot(SnapshotName='saved')
    api.delete_cache_cluster(CacheClusterId='source')
    arns = ['arn:aws:s3:::seed-bucket/export-0001.rdb']
    if engine == 'redis':
        restored = cluster(api, 'restored', SnapshotArns=arns)
        address = restored['CacheNodes'][0]['Endpoint']
    else:
        replication_group(api, 'restored', Engine=engine, EngineVersion=version,
                          NumCacheClusters=1 + replicas, AutomaticFailoverEnabled=bool(replicas),
                          MultiAZEnabled=False, SnapshotArns=arns)
        restored = ready(api, 'restored')
        assert len(restored['NodeGroups']) == 1
        address = restored['NodeGroups'][0]['PrimaryEndpoint']

    with redis.Redis(host=address['Address'], port=address['Port'],
                     socket_connect_timeout=2, socket_timeout=5) as connection:
        assert connection.get(b'binary\x00\xff') == payload
        assert connection.xrange('jobs') == [(message, {b'payload': b'pending\x00\xff'})]
        assert connection.xpending('jobs', 'workers')['pending'] == 1
        assert connection.set('after-seeding', b'persisted\x00\xff')
        if replicas:
            assert connection.wait(1, 5000) == 1
    if replicas:
        member = next(n for n in restored['NodeGroups'][0]['NodeGroupMembers'] if n['CurrentRole'] == 'replica')
        reader = member['ReadEndpoint']
        with redis.Redis(host=reader['Address'], port=reader['Port'], socket_timeout=5) as replica:
            assert replica.get(b'binary\x00\xff') == payload
            assert replica.xpending('jobs', 'workers')['pending'] == 1
    s3.delete_object(Bucket='seed-bucket', Key='export-0001.rdb')
    s3.delete_bucket(Bucket='seed-bucket')
    process.kill()
    process.wait(timeout=15)
    emulator()
    if engine == 'redis':
        assert describe(api, 'restored')['CacheNodes'][0]['Endpoint'] == address
    else:
        assert ready(api, 'restored')['NodeGroups'][0]['PrimaryEndpoint'] == address
    with redis.Redis(host=address['Address'], port=address['Port'],
                     socket_connect_timeout=2, socket_timeout=5) as connection:
        assert connection.get(b'binary\x00\xff') == payload
        assert connection.get('after-seeding') == b'persisted\x00\xff'
        assert connection.xpending('jobs', 'workers')['pending'] == 1
        pending = connection.xpending_range('jobs', 'workers', '-', '+', 10)
        assert len(pending) == 1
        assert pending[0]['consumer'] == b'lost-worker'
        assert pending[0]['message_id'] == message
        assert connection.xautoclaim('jobs', 'workers', 'replacement', 0, '0-0')[1] == [
            (message, {b'payload': b'pending\x00\xff'})]
        assert connection.xack('jobs', 'workers', message) == 1
        assert connection.xpending('jobs', 'workers')['pending'] == 0
    if engine == 'redis':
        api.delete_cache_cluster(CacheClusterId='restored')
    else:
        api.delete_replication_group(ReplicationGroupId='restored')


def test_s3_seed_rejects_unusable_sources_before_publishing_cache(emulator):
    from test_ec2_acls import failure

    _, endpoint, _ = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    s3 = client(endpoint, 's3')
    bucket = 'seed-source'
    arn = f'arn:aws:s3:::{bucket}/nested/data.rdb'
    s3.create_bucket(Bucket=bucket)
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={'Status': 'Enabled'})
    west = client(endpoint, 's3', region='us-west-2')
    west.create_bucket(Bucket='seed-west', CreateBucketConfiguration={'LocationConstraint': 'us-west-2'})
    west.put_object(Bucket='seed-west', Key='nested/data.rdb', Body=b'REDIS0010')
    for sources in [[arn], [arn, arn], [arn + ',other'], ['bad'], [arn.replace(bucket, 'seed-west')]]:
        failure('InvalidParameterValue', cluster, api=api, SnapshotArns=sources)
    failure('InvalidParameterCombination', cluster, api=api, SnapshotName='other', SnapshotArns=[arn])
    s3.put_object(Bucket=bucket, Key='nested/data.rdb', Body=b'not an RDB')
    failure('InvalidParameterValue', cluster, api=api, SnapshotArns=[arn])
    failure('InvalidParameterValue', replication_group, api=api, SnapshotArns=[arn])
    s3.delete_object(Bucket=bucket, Key='nested/data.rdb')
    failure('InvalidParameterValue', cluster, api=api, SnapshotArns=[arn])
    failure('InvalidParameterValue', replication_group, api=api, SnapshotArns=[arn, arn])
    failure('InvalidParameterValue', api.create_replication_group, ReplicationGroupId='shards',
            ReplicationGroupDescription='Two shards', Engine='redis', EngineVersion='7.0',
            CacheNodeType='cache.t3.micro', NumNodeGroups=2, ReplicasPerNodeGroup=1,
            AutomaticFailoverEnabled=True, SnapshotArns=[arn])
    assert api.describe_cache_clusters()['CacheClusters'] == []
    assert api.describe_replication_groups()['ReplicationGroups'] == []


def test_cluster_mode_seeds_latest_version_of_nested_object(emulator):
    from test_elasticache import redis as command

    _, endpoint, _ = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    s3 = client(endpoint, 's3')
    node = cluster(api)['CacheNodes'][0]['Endpoint']
    assert command(node, 'SET', 'source', 'redis') == b'OK'
    api.create_snapshot(SnapshotName='original', CacheClusterId='cache')
    snapshot(api, 'original')
    bucket = 'versioned-seed'
    key = 'folder/cache backup.rdb'
    s3.create_bucket(Bucket=bucket)
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={'Status': 'Enabled'})
    s3.put_object(Bucket=bucket, Key=key, Body=b'old version')
    api.copy_snapshot(SourceSnapshotName='original', TargetSnapshotName='archive', TargetBucket=bucket)
    s3.copy_object(Bucket=bucket, Key=key, CopySource={'Bucket': bucket, 'Key': 'archive-0001.rdb'})
    api.create_replication_group(ReplicationGroupId='restored', ReplicationGroupDescription='Cluster mode',
                                 Engine='redis', EngineVersion='7.0', CacheNodeType='cache.t3.micro',
                                 NumNodeGroups=1, ReplicasPerNodeGroup=1, AutomaticFailoverEnabled=True,
                                 NodeGroupConfiguration=[{'Slots': '0-16383', 'ReplicaCount': 1}],
                                 SnapshotArns=[f'arn:aws:s3:::{bucket}/{key}'])
    group = ready(api, 'restored')
    assert group['ClusterEnabled']
    assert command(group['NodeGroups'][0]['PrimaryEndpoint'], 'GET', 'source') == b'redis'
