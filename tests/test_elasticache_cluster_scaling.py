"""Changing cluster replicas preserves stream groups and native cluster membership."""
import sqlite3
from concurrent.futures import ThreadPoolExecutor

import pytest
import redis

from test_discovered_logs import until
from test_elasticache_replication import ready
from test_elasticache_streams import streams
from test_elasticache_tls import TOKEN
from test_ec2_acls import failure


@pytest.mark.parametrize('streams', ['cluster'], indirect=True)
def test_shard_replica_scaling_preserves_pending_streams_and_failover(streams):
    api = streams['api']
    connection = streams['connect']()
    original = streams['document']
    endpoint = original['ConfigurationEndpoint']
    queues = {}
    for i in range(100):
        key = f'other:queue:{i}'
        owner = connection.get_node_from_key(key)
        shard = next(g['NodeGroupId'] for g in original['NodeGroups']
                     if any(m['ReadEndpoint'] == dict(Address=owner.host, Port=owner.port)
                            for m in g['NodeGroupMembers']))
        if shard not in queues:
            connection.xgroup_create(key, 'workers', id='0', mkstream=True)
            message = connection.xadd(key, {'job': shard})
            connection.xreadgroup('workers', 'lost', {key: '>'})
            queues[shard] = key, message
        if len(queues) == 2:
            break
    assert len(queues) == 2

    def counts():
        group = ready(api, 'streams')
        assert group['ConfigurationEndpoint'] == endpoint
        return [len(g['NodeGroupMembers']) - 1 for g in group['NodeGroups']]

    waiting_key = 'other:waiting'
    connection.xgroup_create(waiting_key, 'workers', id='0', mkstream=True)
    with ThreadPoolExecutor(max_workers=1) as pool:
        waiting = pool.submit(streams['connect']().xreadgroup, 'workers', 'waiting', {waiting_key: '>'}, block=20_000)
        until(lambda: len(connection.xinfo_consumers(waiting_key, 'workers')) == 1)
        api.increase_replica_count(ReplicationGroupId='streams', ApplyImmediately=True,
            ReplicaConfiguration=[dict(NodeGroupId='0002', NewReplicaCount=2)])
        assert counts() == [1, 2]
        wakeup = connection.xadd(waiting_key, {'event': 'scaled'})
        assert waiting.result(timeout=5)[0][1] == [(wakeup, {b'event': b'scaled'})]
    before = api.describe_cache_clusters()['CacheClusters']
    # A later invalid shard must roll back earlier changes in the same request.
    failure('InvalidParameterValue', api.increase_replica_count, ReplicationGroupId='streams', ApplyImmediately=True,
        ReplicaConfiguration=[dict(NodeGroupId='0001', NewReplicaCount=2), dict(NodeGroupId='0002', NewReplicaCount=1)])
    assert api.describe_cache_clusters()['CacheClusters'] == before
    failure('InvalidParameterValue', api.increase_replica_count, ReplicationGroupId='streams', ApplyImmediately=True,
        ReplicaConfiguration=[dict(NodeGroupId='0001', NewReplicaCount=2), dict(NodeGroupId='0001', NewReplicaCount=3)])
    failure('NodeGroupNotFoundFault', api.increase_replica_count, ReplicationGroupId='streams', ApplyImmediately=True,
        ReplicaConfiguration=[dict(NodeGroupId='9999', NewReplicaCount=2)])
    api.increase_replica_count(ReplicationGroupId='streams', NewReplicaCount=3, ApplyImmediately=True)
    assert counts() == [3, 3]
    group = ready(api, 'streams')
    ca = str(streams['state'].with_suffix('.elasticache') / 'tls' / 'ca.crt')
    for shard in group['NodeGroups']:
        key, message = queues[shard['NodeGroupId']]
        for member in shard['NodeGroupMembers']:
            address = member['ReadEndpoint']
            with redis.Redis(host=address['Address'], port=address['Port'], password=TOKEN,
                             ssl=True, ssl_ca_certs=ca, socket_timeout=5) as replica:
                replica.readonly()
                assert replica.xpending(key, 'workers')['pending'] == 1
                assert replica.xrange(key) == [(message, {b'job': shard['NodeGroupId'].encode()})]
    api.decrease_replica_count(ReplicationGroupId='streams', ApplyImmediately=True,
        ReplicaConfiguration=[dict(NodeGroupId='0001', NewReplicaCount=1), dict(NodeGroupId='0002', NewReplicaCount=2)])
    assert counts() == [1, 2]
    group = ready(api, 'streams')
    assert len(api.describe_cache_clusters()['CacheClusters']) == 5
    for shard in group['NodeGroups']:
        key, _ = queues[shard['NodeGroupId']]
        topology = connection.execute_command('CLUSTER NODES', target_nodes=connection.get_node_from_key(key))
        assert len(topology) == 5
    api.test_failover(ReplicationGroupId='streams', NodeGroupId='0002')
    ready(api, 'streams')
    streams['process'].terminate(); streams['process'].wait(timeout=30)
    streams['restart']()
    assert counts() == [1, 2]
    recovered = streams['connect']()
    for shard, (key, message) in queues.items():
        claimed = recovered.xautoclaim(key, 'workers', 'replacement', min_idle_time=0)
        assert claimed[1] == [(message, {b'job': shard.encode()})]
        assert recovered.xack(key, 'workers', message) == 1


@pytest.mark.parametrize('streams', ['cluster'], indirect=True)
def test_cluster_replica_changes_recover_failed_checkpoints(streams):
    api = streams['api']
    connection = streams['connect']()
    key = '{jobs}:scaling-recovery'
    connection.xgroup_create(key, 'workers', id='0', mkstream=True)
    message = connection.xadd(key, {'job': 'durable'})
    connection.xreadgroup('workers', 'lost', {key: '>'})
    with sqlite3.connect(streams['state']) as db:
        db.execute("CREATE TRIGGER fail_started BEFORE UPDATE ON elasticache_resources WHEN NEW.kind='cluster' AND NEW.name='streams-005' AND json_extract(NEW.document,'$.CacheClusterStatus')='available' BEGIN SELECT RAISE(FAIL,'started checkpoint failed'); END")
    failure('InternalError', api.increase_replica_count, ReplicationGroupId='streams', NewReplicaCount=2, ApplyImmediately=True)
    assert api.describe_replication_groups()['ReplicationGroups'][0]['Status'] == 'modifying'
    assert connection.xpending(key, 'workers')['pending'] == 1
    streams['process'].kill(); streams['process'].wait(timeout=15)
    with sqlite3.connect(streams['state']) as db:
        db.execute('DROP TRIGGER fail_started')
    process, _, _ = streams['restart']()
    group = ready(api, 'streams')
    assert [len(shard['NodeGroupMembers']) for shard in group['NodeGroups']] == [3, 3]
    with sqlite3.connect(streams['state']) as db:
        db.execute("CREATE TRIGGER fail_removed BEFORE DELETE ON elasticache_resources WHEN OLD.kind='cluster' AND OLD.name='streams-005' BEGIN SELECT RAISE(FAIL,'removal checkpoint failed'); END")
    failure('InternalError', api.decrease_replica_count, ReplicationGroupId='streams',
            ReplicasToRemove=['streams-005', 'streams-006'], ApplyImmediately=True)
    assert api.describe_replication_groups()['ReplicationGroups'][0]['Status'] == 'modifying'
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(streams['state']) as db:
        db.execute('DROP TRIGGER fail_removed')
    streams['restart']()
    group = ready(api, 'streams')
    assert group['MemberClusters'] == streams['document']['MemberClusters']
    assert len(api.describe_cache_clusters()['CacheClusters']) == 4
    recovered = streams['connect']()
    assert len(recovered.cluster_nodes()) == 4
    assert recovered.xautoclaim(key, 'workers', 'replacement', min_idle_time=0)[1] == [(message, {b'job': b'durable'})]
    assert recovered.xack(key, 'workers', message) == 1
