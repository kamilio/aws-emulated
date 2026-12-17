import os

import pytest
from botocore.exceptions import ClientError
from test_elasticache import redis, runtime
from test_elasticache_replication import create, ready
from test_sns import client


@pytest.mark.parametrize('engine', ['redis', 'valkey'])
def test_advertised_native_resizes_preserve_streams_endpoints_and_memory(emulator, engine):
    args = ['--redis-server', str(runtime())]
    if engine == 'valkey':
        path = os.environ.get('AWS_MOCK_VALKEY_SERVER')
        if not path:
            pytest.skip('Set AWS_MOCK_VALKEY_SERVER to a native Valkey executable')
        args += ['--cache-runtime', path]
    process, endpoint, _ = emulator(*args)
    api = client(endpoint, 'elasticache')
    cache = api.create_cache_cluster(CacheClusterId='resizable', Engine=engine,
                                    CacheNodeType='cache.t3.micro', NumCacheNodes=1)['CacheCluster']
    node = cache['CacheNodes'][0]['Endpoint']
    identifier = redis(node, 'XADD', 'events', '*', 'value', 'durable')
    assert redis(node, 'XGROUP', 'CREATE', 'events', 'workers', '0') == b'OK'
    assert identifier in redis(node, 'XREADGROUP', 'GROUP', 'workers', 'worker', 'STREAMS', 'events', '>')
    pid = next(line for line in redis(node, 'INFO', 'server').splitlines() if line.startswith(b'process_id:'))
    for target, direction, budget in [('cache.t3.small', 'ScaleUpModifications', 268435456),
                                      ('cache.r5.large', 'ScaleUpModifications', 1073741824),
                                      ('cache.t3.micro', 'ScaleDownModifications', 134217728)]:
        options = api.list_allowed_node_type_modifications(CacheClusterId='resizable')
        assert target in options[direction]
        assert cache['CacheNodeType'] not in options['ScaleUpModifications'] + options['ScaleDownModifications']
        assert len(set(options['ScaleUpModifications'])) == len(options['ScaleUpModifications'])
        assert 'cache.r6gd.large' not in options['ScaleUpModifications']
        assert ('cache.r8g.large' in options['ScaleUpModifications']) == (engine == 'valkey')
        cache = api.modify_cache_cluster(CacheClusterId='resizable', CacheNodeType=target, ApplyImmediately=True)['CacheCluster']
        assert cache['CacheNodeType'] == target
        assert cache['CacheNodes'][0]['Endpoint'] == node
        assert redis(node, 'CONFIG', 'GET', 'maxmemory') == f'maxmemory\n{budget}'.encode()
        assert pid in redis(node, 'INFO', 'server').splitlines()
        assert identifier in redis(node, 'XRANGE', 'events', '-', '+')
        assert identifier in redis(node, 'XPENDING', 'events', 'workers')
    # Exercise every advertised upsize from the smallest native budget, then
    # its advertised inverse, using CONFIG SET on the real engine each time.
    options = api.list_allowed_node_type_modifications(CacheClusterId='resizable')
    for target in options['ScaleUpModifications']:
        api.modify_cache_cluster(CacheClusterId='resizable', CacheNodeType=target, ApplyImmediately=True)
        inverse = api.list_allowed_node_type_modifications(CacheClusterId='resizable')
        assert 'cache.t3.micro' in inverse['ScaleDownModifications'] + inverse['ScaleUpModifications']
        assert redis(node, 'GET', 'nonexistent') == b''
        api.modify_cache_cluster(CacheClusterId='resizable', CacheNodeType='cache.t3.micro', ApplyImmediately=True)
    assert identifier in redis(node, 'XPENDING', 'events', 'workers')
    process.terminate(); process.wait(timeout=30)
    emulator()
    assert identifier in redis(node, 'XPENDING', 'events', 'workers')
    assert redis(node, 'CONFIG', 'GET', 'maxmemory') == b'maxmemory\n134217728'
    api.delete_cache_cluster(CacheClusterId='resizable')


def test_node_type_validation_and_replication_resize(emulator):
    _, endpoint, _ = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    for params in [{}, {'CacheClusterId':'missing', 'ReplicationGroupId':'missing'}]:
        with pytest.raises(ClientError) as error:
            api.list_allowed_node_type_modifications(**params)
        assert error.value.response['Error']['Code'] == 'InvalidParameterCombination'
    for field, code in [('CacheClusterId', 'CacheClusterNotFound'), ('ReplicationGroupId', 'ReplicationGroupNotFoundFault')]:
        with pytest.raises(ClientError) as error:
            api.list_allowed_node_type_modifications(**{field:'missing'})
        assert error.value.response['Error']['Code'] == code
    create(api, NumCacheClusters=2)
    before = ready(api)
    writer = before['NodeGroups'][0]['PrimaryEndpoint']
    assert redis(writer, 'SET', 'durable', 'replicated') == b'OK'
    assert redis(writer, 'WAIT', '1', '5000') == b'1'
    options = api.list_allowed_node_type_modifications(ReplicationGroupId='replicated')
    assert 'cache.r5.large' in options['ScaleUpModifications']
    assert 'cache.r8g.large' not in options['ScaleUpModifications']
    with pytest.raises(ClientError, match='target engine'):
        api.modify_replication_group(ReplicationGroupId='replicated', CacheNodeType='cache.r8g.large', ApplyImmediately=True)
    api.modify_replication_group(ReplicationGroupId='replicated', CacheNodeType='cache.r5.large', ApplyImmediately=True)
    group = ready(api)
    assert group['CacheNodeType'] == 'cache.r5.large'
    assert group['NodeGroups'][0]['PrimaryEndpoint'] == writer
    for member in group['NodeGroups'][0]['NodeGroupMembers']:
        assert redis(member['ReadEndpoint'], 'GET', 'durable') == b'replicated'
        assert redis(member['ReadEndpoint'], 'CONFIG', 'GET', 'maxmemory') == b'maxmemory\n1073741824'
    # AWS RAM grows from m5.xlarge to r5.large, but the emulator's historical
    # size budgets shrink. Such a transition must not be advertised or applied.
    api.modify_replication_group(ReplicationGroupId='replicated', CacheNodeType='cache.t3.micro', ApplyImmediately=True)
    ready(api)
    api.modify_replication_group(ReplicationGroupId='replicated', CacheNodeType='cache.m5.xlarge', ApplyImmediately=True)
    ready(api)
    options = api.list_allowed_node_type_modifications(ReplicationGroupId='replicated')
    assert 'cache.r5.large' not in options['ScaleUpModifications'] + options['ScaleDownModifications']
    with pytest.raises(ClientError, match='native memory budgets'):
        api.modify_replication_group(ReplicationGroupId='replicated', CacheNodeType='cache.r5.large', ApplyImmediately=True)
    api.delete_replication_group(ReplicationGroupId='replicated')
