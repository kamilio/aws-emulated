import os
from pathlib import Path

import pytest
from botocore.exceptions import ClientError
from test_elasticache import runtime, redis
from test_elasticache_replication import create, ready, primary
from test_elasticache_tls import connect, command, TOKEN
from test_elasticache_optional_auth import frame, reply
from test_elasticache_snapshots import snapshot
from test_sns import client


def engines(emulator):
    paths = [os.environ.get('AWS_MOCK_VALKEY_SERVER'), os.environ.get('AWS_MOCK_REDIS_NEW_SERVER')]
    if not all(paths):
        pytest.skip('Set AWS_MOCK_VALKEY_SERVER and AWS_MOCK_REDIS_NEW_SERVER to native engines')
    args = ['--redis-server', str(runtime())]
    for path in paths:
        args += ['--cache-runtime', str(Path(path).resolve())]
    process, endpoint, database = emulator(*args)
    return process, client(endpoint, 'elasticache'), database


def test_native_engines_catalog_parameters_snapshot_and_restart(emulator):
    process, api, _ = engines(emulator)
    catalog = api.describe_cache_engine_versions()['CacheEngineVersions']
    valkey = next(v for v in catalog if v['Engine'] == 'valkey')
    newer = next(v for v in catalog if v['Engine'] == 'redis' and v['EngineVersion'] != '7.0.15')
    family = valkey['CacheParameterGroupFamily']
    api.create_cache_parameter_group(CacheParameterGroupName='app', CacheParameterGroupFamily=family, Description='Native Valkey')
    api.modify_cache_parameter_group(CacheParameterGroupName='app', ParameterNameValues=[{'ParameterName':'maxmemory-policy','ParameterValue':'allkeys-lfu'}])
    nodes = {}
    for name, version, group in [('valkey', valkey, 'app'), ('redis', newer, 'default.redis7')]:
        cache = api.create_cache_cluster(CacheClusterId=name, Engine=version['Engine'], EngineVersion=version['EngineVersion'], CacheNodeType='cache.t3.micro', NumCacheNodes=1, CacheParameterGroupName=group)['CacheCluster']
        node = cache['CacheNodes'][0]['Endpoint']; nodes[name] = node
        assert cache['EngineVersion'] == version['EngineVersion']
        info = redis(node, 'INFO', 'server')
        key = b'valkey_version:' if name == 'valkey' else b'redis_version:'
        assert key + version['EngineVersion'].encode() in info
        assert redis(node, 'SET', 'durable', name) == b'OK'
        assert redis(node, 'EVAL', 'return redis.call("GET", KEYS[1])', '1', 'durable') == name.encode()
    assert redis(nodes['valkey'], 'CONFIG', 'GET', 'maxmemory-policy') == b'maxmemory-policy\nallkeys-lfu'
    api.create_snapshot(CacheClusterId='redis', SnapshotName='redis-source'); snapshot(api, 'redis-source')
    restored = api.create_cache_cluster(CacheClusterId='migrated', Engine='valkey', CacheNodeType='cache.t3.micro', NumCacheNodes=1, SnapshotName='redis-source')['CacheCluster']
    assert redis(restored['CacheNodes'][0]['Endpoint'], 'GET', 'durable') == b'redis'
    api.create_snapshot(CacheClusterId='valkey', SnapshotName='valkey-source'); snapshot(api, 'valkey-source')
    with pytest.raises(ClientError, match='incompatible snapshot'):
        api.create_cache_cluster(CacheClusterId='invalid', Engine='redis', CacheNodeType='cache.t3.micro', NumCacheNodes=1, SnapshotName='valkey-source')
    with pytest.raises(ClientError, match='family'):
        api.create_cache_cluster(CacheClusterId='invalid', Engine='valkey', CacheNodeType='cache.t3.micro', NumCacheNodes=1, CacheParameterGroupName='default.redis7')
    process.kill(); process.wait(timeout=10); emulator()
    for name, node in nodes.items():
        assert redis(node, 'GET', 'durable') == name.encode()
    for name in [*nodes, 'migrated']: api.delete_cache_cluster(CacheClusterId=name)


def test_valkey_tls_pubsub_replication_failover_scaling_and_rbac(emulator):
    _, api, database = engines(emulator)
    api.create_user(UserId='appuser', UserName='default', Engine='valkey', AccessString='on ~* &events:* +@all', Passwords=[TOKEN])
    api.create_user_group(UserGroupId='appusers', Engine='valkey', UserIds=['appuser'])
    create(api, Engine='valkey', EngineVersion=api.describe_cache_engine_versions(Engine='valkey')['CacheEngineVersions'][0]['EngineVersion'], NumCacheClusters=2, TransitEncryptionEnabled=True, UserGroupIds=['appusers'])
    group = ready(api)
    writer = group['NodeGroups'][0]['PrimaryEndpoint']
    ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
    with connect(writer, ca) as publisher, connect(writer, ca) as subscriber:
        assert command(publisher,'AUTH',TOKEN)==b'+OK'
        assert command(subscriber,'AUTH',TOKEN)==b'+OK'
        with subscriber.makefile('rb') as reader:
            subscriber.sendall(frame('PSUBSCRIBE','events:*'))
            assert reply(reader)==[b'psubscribe',b'events:*',b':1']
            assert command(publisher,'PUBLISH','events:updates',b'data\x00\xff')==b':1'
            assert reply(reader)==[b'pmessage',b'events:*',b'events:updates',b'data\x00\xff']
            assert command(publisher,'PUBLISH','denied','data').startswith(b'-NOPERM')
            assert command(publisher,'SET','durable','valkey')==b'+OK'
            assert command(publisher,'WAIT','1','5000')==b':1'
    previous = primary(group)
    api.test_failover(ReplicationGroupId='replicated',NodeGroupId='0001')
    ready(api,previous=previous)
    api.increase_replica_count(ReplicationGroupId='replicated',NewReplicaCount=2,ApplyImmediately=True)
    ready(api)
    with connect(writer,ca) as connection:
        assert command(connection,'AUTH',TOKEN)==b'+OK'
        assert command(connection,'GET','durable')==b'valkey'
    api.delete_replication_group(ReplicationGroupId='replicated')


def test_native_upgrades_and_live_resize_preserve_data_and_endpoints(emulator):
    process, api, _ = engines(emulator)
    versions = api.describe_cache_engine_versions()['CacheEngineVersions']
    newer = next(v['EngineVersion'] for v in versions if v['Engine']=='redis' and v['EngineVersion']!='7.0.15')
    cache = api.create_cache_cluster(CacheClusterId='upgrade', Engine='redis', EngineVersion='7.0', CacheNodeType='cache.t3.micro', NumCacheNodes=1)['CacheCluster']
    node = cache['CacheNodes'][0]['Endpoint']
    assert redis(node,'SET','durable','before-upgrade') == b'OK'
    info = redis(node,'INFO','server')
    pid = next(line for line in info.splitlines() if line.startswith(b'process_id:'))
    api.modify_cache_cluster(CacheClusterId='upgrade', CacheNodeType='cache.t3.small',ApplyImmediately=True)
    assert redis(node,'CONFIG','GET','maxmemory')==b'maxmemory\n268435456'
    assert pid in redis(node,'INFO','server').splitlines()
    with pytest.raises(ClientError, match='ApplyImmediately'):
        api.modify_cache_cluster(CacheClusterId='upgrade', EngineVersion=newer)
    api.modify_cache_cluster(CacheClusterId='upgrade', EngineVersion=newer,ApplyImmediately=True)
    assert b'redis_version:'+newer.encode() in redis(node,'INFO','server')
    with pytest.raises(ClientError, match='downgrades'):
        api.modify_cache_cluster(CacheClusterId='upgrade', EngineVersion='7.0',ApplyImmediately=True)
    api.modify_cache_cluster(CacheClusterId='upgrade', Engine='valkey',ApplyImmediately=True)
    assert b'valkey_version:' in redis(node,'INFO','server')
    assert redis(node,'GET','durable')==b'before-upgrade'
    process.kill();process.wait(timeout=10);emulator()
    current=api.describe_cache_clusters(CacheClusterId='upgrade',ShowCacheNodeInfo=True)['CacheClusters'][0]
    assert current['Engine']=='valkey' and current['CacheNodeType']=='cache.t3.small'
    assert current['CacheNodes'][0]['Endpoint']==node
    assert redis(node,'GET','durable')==b'before-upgrade'
    assert redis(node,'CONFIG','GET','maxmemory')==b'maxmemory\n268435456'
    api.delete_cache_cluster(CacheClusterId='upgrade')


def test_replication_group_engine_migration_preserves_tls_and_data(emulator):
    _,api,database=engines(emulator)
    create(api,NumCacheClusters=2,TransitEncryptionEnabled=True,AuthToken=TOKEN)
    group=ready(api); writer=group['NodeGroups'][0]['PrimaryEndpoint']
    ca=database.with_suffix('.elasticache')/'tls'/'ca.crt'
    with connect(writer,ca) as connection:
        assert command(connection,'AUTH',TOKEN)==b'+OK'
        assert command(connection,'SET','durable','before-migration')==b'+OK'
        assert command(connection,'WAIT','1','5000')==b':1'
    api.modify_replication_group(ReplicationGroupId='replicated',Engine='valkey',CacheNodeType='cache.t3.small',ApplyImmediately=True)
    group=ready(api)
    assert group['Engine']=='valkey' and group['CacheNodeType']=='cache.t3.small'
    assert group['NodeGroups'][0]['PrimaryEndpoint']==writer
    for member in group['NodeGroups'][0]['NodeGroupMembers']:
        with connect(member['ReadEndpoint'],ca) as connection:
            assert command(connection,'AUTH',TOKEN)==b'+OK'
            assert command(connection,'GET','durable')==b'before-migration'
            assert b'valkey_version:' in command(connection,'INFO','server')
    api.delete_replication_group(ReplicationGroupId='replicated')
