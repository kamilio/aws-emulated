"""Sharded native backups preserve stream messages, groups and pending deliveries."""
import sqlite3

import pytest
import redis

from test_ec2_acls import failure
from test_elasticache_automatic import backups, window
from test_elasticache_replication import ready
from test_elasticache_snapshots import snapshot
from test_elasticache_streams import streams
from test_elasticache_tls import TOKEN


@pytest.mark.parametrize('streams', ['cluster'], indirect=True)
@pytest.mark.parametrize('interrupted', [False, True])
def test_sharded_snapshot_copy_restore_preserves_streams_and_independence(streams, interrupted):
    api = streams['api']
    source = streams['connect']()
    messages = {}
    for index in range(16):
        key = f'other:stream:{index}'
        source.xgroup_create(key, 'workers', id='0', mkstream=True)
        messages[key] = source.xadd(key, {'payload': bytes([index, 0, 255])})
        source.xreadgroup('workers', 'lost', {key: '>'})
    assert len({source.get_node_from_key(key).name for key in messages}) == 2
    if interrupted:
        with sqlite3.connect(streams['state']) as db:
            db.execute("CREATE TRIGGER fail_snapshot BEFORE UPDATE ON elasticache_resources WHEN NEW.kind='snapshot' AND json_extract(NEW.document,'$.SnapshotStatus')='available' BEGIN SELECT RAISE(FAIL,'snapshot checkpoint failed'); END")
        failure('InternalError', api.create_snapshot, SnapshotName='sharded', ReplicationGroupId='streams')
        for index in range(16):
            source.set(f'other:later:{index}', 'not-in-backup')
        failure('InvalidCacheClusterState', api.delete_replication_group, ReplicationGroupId='streams')
        streams['process'].kill(); streams['process'].wait(timeout=15)
        with sqlite3.connect(streams['state']) as db:
            db.execute('DROP TRIGGER fail_snapshot')
        streams['process'], _, _ = streams['restart']()
        ready(api, 'streams')
    else:
        api.create_snapshot(SnapshotName='sharded', ReplicationGroupId='streams')
    captured = snapshot(api, 'sharded')
    assert captured['NumNodeGroups'] == 2 and len(captured['NodeSnapshots']) == 2
    configured = api.describe_snapshots(SnapshotName='sharded', ShowNodeGroupConfig=True)['Snapshots'][0]
    assert [s['NodeGroupConfiguration']['Slots'] for s in configured['NodeSnapshots']] == ['0-8191', '8192-16383']
    api.copy_snapshot(SourceSnapshotName='sharded', TargetSnapshotName='copied')
    copied = snapshot(api, 'copied')
    assert copied['NodeSnapshots'] == captured['NodeSnapshots']
    for key, message in messages.items():
        assert source.xack(key, 'workers', message) == 1
        assert source.xdel(key, message) == 1
    request = dict(ReplicationGroupId='restored', ReplicationGroupDescription='Restored streams',
                   Engine='valkey', CacheNodeType='cache.t3.micro', TransitEncryptionEnabled=True,
                   UserGroupIds=['workers'], SnapshotRetentionLimit=0, SnapshotName='copied',
                   AutomaticFailoverEnabled=False)
    failure('InvalidParameterValue', api.create_replication_group, **request, NumNodeGroups=3)
    api.create_replication_group(**request)
    restored = ready(api, 'restored')
    assert len(restored['NodeGroups']) == 2
    address = restored['ConfigurationEndpoint']
    ca = str(streams['state'].with_suffix('.elasticache') / 'tls' / 'ca.crt')
    with redis.RedisCluster(host=address['Address'], port=address['Port'], password=TOKEN,
                           ssl=True, ssl_ca_certs=ca, socket_timeout=5) as recovered:
        for index in range(16):
            assert recovered.get(f'other:later:{index}') is None
        for index, (key, message) in enumerate(messages.items()):
            claimed = recovered.xautoclaim(key, 'workers', 'replacement', min_idle_time=0)
            assert claimed[1] == [(message, {b'payload': bytes([index, 0, 255])})]
            assert recovered.xack(key, 'workers', message) == 1
            assert source.xlen(key) == 0
        for name in ['sharded', 'copied']:
            api.delete_snapshot(SnapshotName=name)
        api.increase_replica_count(ReplicationGroupId='restored', NewReplicaCount=2, ApplyImmediately=True)
        ready(api, 'restored')
        streams['process'].kill(); streams['process'].wait(timeout=15)
        streams['restart']()
        ready(api, 'restored')
        for key in messages:
            assert recovered.xpending(key, 'workers')['pending'] == 0
            assert recovered.xlen(key) == 1
    api.modify_replication_group(ReplicationGroupId='restored', SnapshotRetentionLimit=1,
                                 SnapshotWindow=window(), ApplyImmediately=True)
    automatic = backups(api, 1)[0]
    assert len(automatic['NodeSnapshots']) == 2
    api.modify_replication_group(ReplicationGroupId='restored', SnapshotRetentionLimit=0, ApplyImmediately=True)
    api.delete_replication_group(ReplicationGroupId='restored', FinalSnapshotIdentifier='final')
    assert len(snapshot(api, 'final')['NodeSnapshots']) == 2
    backups(api, 0)
    api.create_replication_group(**dict(request, SnapshotName='final'))
    restored = ready(api, 'restored')
    address = restored['ConfigurationEndpoint']
    with redis.RedisCluster(host=address['Address'], port=address['Port'], password=TOKEN,
                           ssl=True, ssl_ca_certs=ca, socket_timeout=5) as recovered:
        for key in messages:
            assert recovered.xpending(key, 'workers')['pending'] == 0
            assert recovered.xlen(key) == 1
    api.delete_replication_group(ReplicationGroupId='restored')
    api.delete_snapshot(SnapshotName='final')
