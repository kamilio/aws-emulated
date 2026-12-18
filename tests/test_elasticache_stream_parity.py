"""Native stream metadata is durable; Pub/Sub notifications are ephemeral."""
import pytest
import redis

from test_elasticache_replication import primary, ready
from test_elasticache_snapshots import snapshot
from test_elasticache_streams import streams
from test_elasticache_tls import TOKEN


@pytest.mark.parametrize('streams', ['single', 'replicated', 'cluster'], indirect=True)
def test_restart_retains_pending_tombstones_and_unread_backlog(streams):
    connection = streams['connect']()
    key = '{jobs}:restart-tombstones'
    ids = [connection.xadd(key, {'payload': str(index)}, id=f'{index + 1}-0')
           for index in range(3)]
    connection.xgroup_create(key, 'workers', id='0')
    connection.xreadgroup('workers', 'original', {key: '>'}, count=2)
    assert connection.xdel(key, ids[0]) == 1
    streams['process'].terminate()
    streams['process'].wait(timeout=30)
    streams['restart']()
    ready(streams['api'], 'streams')
    restored = streams['connect']()
    assert restored.xpending(key, 'workers')['pending'] == 2
    # Reading one's pending history retains the deleted ID with an empty payload.
    assert restored.xreadgroup('workers', 'original', {key: '0'}) == [
        [key.encode(), [(ids[0], {}), (ids[1], {b'payload': b'1'})]]]
    claimed = restored.xautoclaim(key, 'workers', 'replacement', min_idle_time=0)
    assert claimed == [b'0-0', [(ids[1], {b'payload': b'1'})], [ids[0]]]
    assert restored.xpending(key, 'workers')['pending'] == 1
    assert restored.xack(key, 'workers', ids[1]) == 1
    assert restored.xreadgroup('workers', 'replacement', {key: '>'}) == [
        [key.encode(), [(ids[2], {b'payload': b'2'})]]]


@pytest.mark.parametrize('streams', ['single', 'replicated', 'cluster'], indirect=True)
def test_trimmed_pending_entries_survive_restart_until_reclaimed(streams):
    connection = streams['connect']()
    key = '{jobs}:trimmed-pending'
    ids = [connection.xadd(key, {'payload': str(index)}, id=f'{index + 1}-0')
           for index in range(5)]
    connection.xgroup_create(key, 'workers', id='0')
    assert connection.xreadgroup('workers', 'original', {key: '>'}, count=3) == [
        [key.encode(), [(ids[index], {b'payload': str(index).encode()}) for index in range(3)]]]
    assert connection.xtrim(key, maxlen=3, approximate=False) == 2
    assert connection.xpending(key, 'workers')['pending'] == 3
    assert connection.xreadgroup('workers', 'original', {key: '0'}) == [
        [key.encode(), [(ids[0], {}), (ids[1], {}), (ids[2], {b'payload': b'2'})]]]

    streams['process'].terminate()
    streams['process'].wait(timeout=30)
    streams['restart']()
    ready(streams['api'], 'streams')
    restored = streams['connect']()
    assert restored.xrange(key) == [
        (ids[index], {b'payload': str(index).encode()}) for index in range(2, 5)]
    assert restored.xpending(key, 'workers')['pending'] == 3
    assert restored.xreadgroup('workers', 'original', {key: '0'}) == [
        [key.encode(), [(ids[0], {}), (ids[1], {}), (ids[2], {b'payload': b'2'})]]]
    assert restored.xautoclaim(key, 'workers', 'replacement', min_idle_time=0) == [
        b'0-0', [(ids[2], {b'payload': b'2'})], ids[:2]]
    assert restored.xpending(key, 'workers')['pending'] == 1
    assert restored.xack(key, 'workers', ids[2]) == 1
    assert restored.xreadgroup('workers', 'replacement', {key: '>'}) == [
        [key.encode(), [(ids[3], {b'payload': b'3'}), (ids[4], {b'payload': b'4'})]]]


@pytest.mark.parametrize('protocol', [2, 3])
def test_pubsub_overlapping_subscriptions_and_unsubscribe_counts(streams, protocol):
    connection = streams['connect'](protocol)
    channel, pattern = b'{jobs}:events\x00\xff', b'{jobs}:events*'
    payload = b'notification\x00\xff'
    with connection.pubsub() as subscription:
        subscription.subscribe(channel)
        assert subscription.get_message(timeout=5) == {
            'type': 'subscribe', 'pattern': None, 'channel': channel, 'data': 1}
        subscription.psubscribe(pattern)
        assert subscription.get_message(timeout=5) == {
            'type': 'psubscribe', 'pattern': None, 'channel': pattern, 'data': 2}
        # The same socket receives one message for each matching subscription.
        connection.publish(channel, payload)
        messages = [subscription.get_message(timeout=5) for _ in range(2)]
        assert sorted(messages, key=lambda message: message['type']) == [
            {'type': 'message', 'pattern': None, 'channel': channel, 'data': payload},
            {'type': 'pmessage', 'pattern': pattern, 'channel': channel, 'data': payload}]
        subscription.unsubscribe(channel)
        assert subscription.get_message(timeout=5) == {
            'type': 'unsubscribe', 'pattern': None, 'channel': channel, 'data': 1}
        connection.publish(channel, b'pattern-only')
        assert subscription.get_message(timeout=5) == {
            'type': 'pmessage', 'pattern': pattern, 'channel': channel, 'data': b'pattern-only'}
        subscription.punsubscribe(pattern)
        assert subscription.get_message(timeout=5) == {
            'type': 'punsubscribe', 'pattern': None, 'channel': pattern, 'data': 0}
        connection.publish(channel, b'no-subscribers')
        subscription.subscribe(channel)
        assert subscription.get_message(timeout=5) == {
            'type': 'subscribe', 'pattern': None, 'channel': channel, 'data': 1}
        assert subscription.get_message(timeout=.1) is None
        connection.publish(channel, b'resubscribed')
        assert subscription.get_message(timeout=5) == {
            'type': 'message', 'pattern': None, 'channel': channel, 'data': b'resubscribed'}


@pytest.mark.parametrize('streams', ['single', 'replicated', 'cluster'], indirect=True)
def test_snapshot_preserves_groups_tombstones_and_delivery_counts(streams):
    api = streams['api']
    source = streams['connect']()
    key = '{jobs}:snapshot-metadata'
    ids = [source.xadd(key, {'payload': bytes([index, 0, 255])}, id=f'{index + 1}-0')
           for index in range(4)]
    for group in ['billing', 'analytics']:
        source.xgroup_create(key, group, id='0')
        source.xreadgroup(group, 'original', {key: '>'}, count=3)
    source.xclaim(key, 'billing', 'replacement', min_idle_time=0, message_ids=[ids[0]])
    source.xack(key, 'analytics', ids[0])
    # Deleting a payload retains its pending reference in both groups.
    source.xdel(key, ids[1])
    groups = source.xinfo_groups(key)
    pending = {group: source.xpending_range(key, group, '-', '+', 10)
               for group in ['billing', 'analytics']}
    api.create_snapshot(SnapshotName='stream-metadata', ReplicationGroupId='streams')
    snapshot(api, 'stream-metadata')
    source.delete(key)
    api.create_replication_group(
        ReplicationGroupId='restored', ReplicationGroupDescription='Stream metadata restore',
        Engine='valkey', CacheNodeType='cache.t3.micro', TransitEncryptionEnabled=True,
        UserGroupIds=['workers'], SnapshotRetentionLimit=0, SnapshotName='stream-metadata',
        AutomaticFailoverEnabled=False)
    try:
        document = ready(api, 'restored')
        address = (document['ConfigurationEndpoint'] if streams['kind'] == 'cluster'
                   else document['NodeGroups'][0]['PrimaryEndpoint'])
        factory = redis.RedisCluster if streams['kind'] == 'cluster' else redis.Redis
        with factory(host=address['Address'], port=address['Port'], password=TOKEN,
                     ssl=True, ssl_ca_certs=str(streams['state'].with_suffix('.elasticache') / 'tls' / 'ca.crt'),
                     socket_timeout=5) as restored:
            assert restored.xinfo_groups(key) == groups
            assert restored.xrange(key) == [(ids[i], {b'payload': bytes([i, 0, 255])}) for i in [0, 2, 3]]
            for group in ['billing', 'analytics']:
                actual = restored.xpending_range(key, group, '-', '+', 10)
                # Idle time advances while capturing/restoring; delivery identity and count must not.
                for entries in [actual, pending[group]]:
                    for entry in entries:
                        entry.pop('time_since_delivered')
                assert actual == pending[group]
                claimed = restored.xautoclaim(key, group, 'recovered', min_idle_time=0)
                assert claimed[2] == [ids[1]]
                expected = [ids[0], ids[2]] if group == 'billing' else [ids[2]]
                assert [entry[0] for entry in claimed[1]] == expected
                assert restored.xack(key, group, *expected) == len(expected)
                assert restored.xreadgroup(group, 'recovered', {key: '>'}) == [
                    [key.encode(), [(ids[3], {b'payload': bytes([3, 0, 255])})]]]
            assert source.exists(key) == 0
    finally:
        api.delete_replication_group(ReplicationGroupId='restored')
        api.delete_snapshot(SnapshotName='stream-metadata')


@pytest.mark.parametrize('streams', ['replicated'], indirect=True)
def test_pubsub_scale_out_and_failover_reconnect_keeps_only_stream_backlog(streams):
    api = streams['api']
    connection = streams['connect']()
    key, channel = '{jobs}:durable', '{jobs}:notifications'
    connection.xgroup_create(key, 'workers', id='0', mkstream=True)
    reader_address = streams['document']['NodeGroups'][0]['ReaderEndpoint']
    with redis.Redis(host=reader_address['Address'], port=reader_address['Port'], password=TOKEN,
                     ssl=True, ssl_ca_certs=str(streams['state'].with_suffix('.elasticache') / 'tls' / 'ca.crt'),
                     socket_timeout=5) as reader, reader.pubsub() as subscription:
        subscription.subscribe(channel)
        assert subscription.get_message(timeout=5)['type'] == 'subscribe'
        api.increase_replica_count(ReplicationGroupId='streams', NewReplicaCount=2, ApplyImmediately=True)
        before = ready(api, 'streams')
        first = connection.xadd(key, {'payload': 'before-failover'})
        connection.publish(channel, first)
        assert subscription.get_message(ignore_subscribe_messages=True, timeout=5)['data'] == first
        connection.xreadgroup('workers', 'lost', {key: '>'})
        assert connection.wait(2, 5000) == 2
    api.test_failover(ReplicationGroupId='streams', NodeGroupId='0001')
    after = ready(api, 'streams', previous=primary(before))
    assert after['NodeGroups'][0]['PrimaryEndpoint'] == before['NodeGroups'][0]['PrimaryEndpoint']
    recovered = streams['connect']()
    missed = recovered.xadd(key, {'payload': 'while-disconnected'})
    recovered.publish(channel, missed)
    with recovered.pubsub() as subscription:
        subscription.subscribe(channel)
        assert subscription.get_message(timeout=5)['type'] == 'subscribe'
        assert subscription.get_message(ignore_subscribe_messages=True, timeout=.1) is None
        claimed = recovered.xautoclaim(key, 'workers', 'replacement', min_idle_time=0)
        assert claimed[1] == [(first, {b'payload': b'before-failover'})]
        assert recovered.xack(key, 'workers', first) == 1
        assert recovered.xreadgroup('workers', 'replacement', {key: '>'}) == [
            [key.encode(), [(missed, {b'payload': b'while-disconnected'})]]]
        last = recovered.xadd(key, {'payload': 'after-reconnect'})
        recovered.publish(channel, last)
        assert subscription.get_message(ignore_subscribe_messages=True, timeout=5)['data'] == last


@pytest.mark.parametrize('streams', ['single', 'replicated'], indirect=True)
@pytest.mark.parametrize('protocol', [2, 3])
def test_pubsub_subscriber_counts(streams, protocol):
    client = streams['connect'](protocol)
    channel = b'{jobs}:metrics'
    with client.pubsub() as sub:
        for command, name in [('subscribe', channel), ('psubscribe', b'{jobs}:*'),
                              ('ssubscribe', channel)]:
            getattr(sub, command)(name)
            assert sub.get_message(timeout=5)['type'] == command
        assert client.pubsub_numsub(channel) == [(channel, 1)]
        assert client.pubsub_numpat() == 1
        assert client.pubsub_shardnumsub(channel) == [(channel, 1)]
        assert client.pubsub_shardchannels() == [channel]
        sub.sunsubscribe(channel)
        assert sub.get_message(timeout=5)['type'] == 'sunsubscribe'
        assert client.pubsub_shardnumsub(channel) == [(channel, 0)]
        assert client.pubsub_shardchannels() == []
        assert client.pubsub_numsub(channel) == [(channel, 1)]
        assert client.pubsub_numpat() == 1
