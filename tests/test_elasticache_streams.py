"""Durable worker queues use native Valkey Streams through the AWS endpoints."""
import os
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack

import pytest
import redis as redis_client

from test_elasticache import runtime
from test_elasticache_replication import ready, primary
from test_elasticache_serverless import ready as serverless_ready
from test_elasticache_tls import TOKEN
from test_sns import client


@pytest.fixture(params=['single', 'replicated', 'cluster', 'serverless'])
def streams(emulator, request):
    executable = os.environ.get('AWS_MOCK_VALKEY_SERVER')
    if not executable:
        pytest.skip('Set AWS_MOCK_VALKEY_SERVER to a native Valkey executable')
    args = ['--redis-server', str(runtime()), '--cache-runtime', executable]
    kind = request.param
    if kind == 'serverless':
        cryptfs = os.environ.get('AWS_MOCK_CACHE_CRYPTFS')
        if not cryptfs:
            pytest.skip('Set AWS_MOCK_CACHE_CRYPTFS for encrypted serverless caches')
        args += ['--cache-cryptfs', cryptfs]
    process, endpoint, state = emulator(*args)
    api = client(endpoint, 'elasticache')
    api.create_user(UserId='workers', UserName='default', Engine='valkey',
                    AccessString='on ~{jobs}:* ~other:* &* +@all', Passwords=[TOKEN])
    api.create_user_group(UserGroupId='workers', Engine='valkey', UserIds=['workers'])
    if kind == 'serverless':
        api.create_serverless_cache(ServerlessCacheName='streams', Engine='valkey', UserGroupId='workers')
        document = serverless_ready(api, 'streams')
        address = document['Endpoint']
    else:
        settings = dict(ReplicationGroupId='streams', ReplicationGroupDescription='Durable stream workers',
                        Engine='valkey', CacheNodeType='cache.t3.micro', TransitEncryptionEnabled=True,
                        UserGroupIds=['workers'], SnapshotRetentionLimit=0)
        if kind == 'cluster':
            settings.update(NumNodeGroups=2, ReplicasPerNodeGroup=1, AutomaticFailoverEnabled=True)
        else:
            settings.update(NumCacheClusters=1 if kind == 'single' else 2,
                            AutomaticFailoverEnabled=kind == 'replicated')
        api.create_replication_group(**settings)
        document = ready(api, 'streams')
        address = document['ConfigurationEndpoint'] if kind == 'cluster' else document['NodeGroups'][0]['PrimaryEndpoint']
    ca = str(state.with_suffix('.elasticache') / 'tls' / 'ca.crt')
    with ExitStack() as connections:
        def connect(protocol=2):
            factory = redis_client.RedisCluster if kind == 'cluster' else redis_client.Redis
            connection = factory(host=address['Address'], port=address['Port'], username='default',
                                 password=TOKEN, ssl=True, ssl_ca_certs=ca, protocol=protocol,
                                 socket_connect_timeout=3, socket_timeout=20)
            connections.callback(connection.close)
            return connection
        yield dict(api=api, process=process, state=state, document=document, kind=kind,
                   connect=connect, restart=emulator)
    if kind == 'serverless':
        api.delete_serverless_cache(ServerlessCacheName='streams')
    else:
        api.delete_replication_group(ReplicationGroupId='streams')
    api.delete_user_group(UserGroupId='workers')
    api.delete_user(UserId='workers')


@pytest.mark.parametrize('protocol', [2, 3])
def test_stream_worker_ack_claim_trim_and_restart(streams, protocol):
    connection = streams['connect'](protocol)
    key = '{jobs}:queue'
    assert connection.xgroup_create(key, 'workers', id='0', mkstream=True)
    payload = b'workspace-change\x00\xff' * 1024
    ids = [connection.xadd(key, {'payload': payload, 'sequence': str(i)}, id=f'{i + 1}-0') for i in range(4)]
    delivered = connection.xreadgroup('workers', 'lost-worker', {key: '>'}, count=4)
    # RESP3 maps and RESP2 arrays represent the same native stream entries.
    entries = list(delivered.values())[0][0] if isinstance(delivered, dict) else delivered[0][1]
    assert [entry[0] for entry in entries] == ids
    assert entries[0][1] == {b'payload': payload, b'sequence': b'0'}
    assert connection.xack(key, 'workers', ids[0]) == 1
    assert connection.xpending(key, 'workers')['pending'] == 3
    assert connection.xdel(key, ids[1]) == 1
    claimed = connection.xautoclaim(key, 'workers', 'replacement', min_idle_time=0, count=10)
    assert claimed[0] == b'0-0'
    assert [entry[0] for entry in claimed[1]] == ids[2:]
    assert claimed[2] == [ids[1]]
    assert connection.xpending(key, 'workers')['pending'] == 2
    with pytest.raises(redis_client.ResponseError, match='NOPERM|permissions'):
        connection.xadd('forbidden:queue', {'payload': 'must not be written'})
    streams['process'].terminate(); streams['process'].wait(timeout=30)
    streams['restart']()
    if streams['kind'] == 'serverless':
        serverless_ready(streams['api'], 'streams')
    else:
        ready(streams['api'], 'streams')
    restored = streams['connect'](protocol)
    assert restored.xlen(key) == 3
    pending = restored.xpending_range(key, 'workers', '-', '+', 10)
    assert [entry['message_id'] for entry in pending] == ids[2:]
    assert all(entry['consumer'] == b'replacement' and entry['times_delivered'] == 2 for entry in pending)
    assert restored.xack(key, 'workers', *ids[2:]) == 2
    assert restored.xpending(key, 'workers')['pending'] == 0
    assert restored.xtrim(key, minid=ids[3], approximate=False) == 2
    assert restored.xrange(key) == [(ids[3], {b'payload': payload, b'sequence': b'3'})]
    assert restored.xgroup_destroy(key, 'workers')


def test_blocked_stream_consumers_do_not_serialize_other_connections(streams):
    connection = streams['connect']()
    key = '{jobs}:concurrent'
    connection.xgroup_create(key, 'workers', id='0', mkstream=True)
    consumers = [streams['connect']() for _ in range(8)]
    with ThreadPoolExecutor(max_workers=len(consumers)) as pool:
        futures = [pool.submit(worker.xreadgroup, 'workers', f'worker-{i}', {key: '>'}, count=1, block=10_000)
                   for i, worker in enumerate(consumers)]
        # Concurrent readers must not hold a cache-wide request lock. Native
        # consumer registration confirms that their blocking requests arrived.
        deadline = time.monotonic() + 5
        while len(connection.xinfo_consumers(key, 'workers')) != len(consumers):
            assert time.monotonic() < deadline
            time.sleep(.02)
        with connection.pipeline(transaction=False) as pipeline:
            for i in range(len(consumers)):
                pipeline.xadd(key, {'work': f'item-{i}'})
            ids = pipeline.execute()
        delivered = [future.result(timeout=15)[0][1][0][0] for future in futures]
    assert set(delivered) == set(ids)
    assert connection.xpending(key, 'workers')['pending'] == len(consumers)
    assert connection.xack(key, 'workers', *delivered) == len(consumers)
    assert connection.xread({key: ids[-1]}, block=20) == []


@pytest.mark.parametrize('protocol', [2, 3])
def test_blocked_stream_readers_receive_same_new_entry_without_backlog(streams, protocol):
    connection = streams['connect'](protocol)
    key = '{jobs}:broadcast'
    connection.xadd(key, {'payload': 'old backlog'})
    native = (connection.get_redis_connection(connection.get_node_from_key(key))
              if streams['kind'] == 'cluster' else connection)
    readers = [streams['connect'](protocol) for _ in range(2)]
    with ThreadPoolExecutor(max_workers=len(readers)) as pool:
        futures = [pool.submit(reader.xread, {key: '$'}, block=10_000)
                   for reader in readers]
        # Wait on the owning primary so every $ cursor is fixed before appending.
        deadline = time.monotonic() + 5
        while native.info('clients')['blocked_clients'] != len(readers):
            assert time.monotonic() < deadline
            time.sleep(.02)
        payload = b'new event\x00\xff'
        message = connection.xadd(key, {'payload': payload})
        entries = [(message, {b'payload': payload})]
        expected = {key.encode(): [entries]} if protocol == 3 else [[key.encode(), entries]]
        for future in futures:
            assert future.result(timeout=15) == expected


def test_pending_stream_work_survives_primary_failover(streams):
    if streams['kind'] not in ('replicated', 'cluster'):
        pytest.skip('TestFailover requires a provisioned replica')
    connection = streams['connect']()
    key = '{jobs}:failover'
    connection.xgroup_create(key, 'workers', id='0', mkstream=True)
    message = connection.xadd(key, {'event': 'bill-only-once', 'idempotency-key': 'turn-1'})
    assert connection.xreadgroup('workers', 'failed-owner', {key: '>'})[0][1][0][0] == message
    if streams['kind'] == 'cluster':
        # WAIT must use the primary that accepted this stream's pending entry.
        node = connection.get_node_from_key(key)
        assert connection.execute_command('WAIT', 1, 5000, target_nodes=node) == 1
        shard = next(group for group in streams['document']['NodeGroups']
                     if any(member['ReadEndpoint'] == dict(Address=node.host, Port=node.port)
                            for member in group['NodeGroupMembers']))
        shard_id = shard['NodeGroupId']
        previous = next(member['CacheClusterId'] for member in shard['NodeGroupMembers'] if member['CurrentRole'] == 'primary')
    else:
        assert connection.wait(1, 5000) == 1
        shard_id = '0001'
        previous = primary(streams['document'])
    streams['api'].test_failover(ReplicationGroupId='streams', NodeGroupId=shard_id)
    deadline = time.monotonic() + 30
    while True:
        document = ready(streams['api'], 'streams')
        shard = next(group for group in document['NodeGroups'] if group['NodeGroupId'] == shard_id)
        current = next(member['CacheClusterId'] for member in shard['NodeGroupMembers'] if member['CurrentRole'] == 'primary')
        if current != previous:
            break
        assert time.monotonic() < deadline
        time.sleep(.1)
    recovered = streams['connect']()
    assert recovered.xpending(key, 'workers')['pending'] == 1
    claimed = recovered.xautoclaim(key, 'workers', 'new-owner', min_idle_time=0)
    assert claimed[1] == [(message, {b'event': b'bill-only-once', b'idempotency-key': b'turn-1'})]
    assert recovered.xack(key, 'workers', message) == 1
    assert recovered.xreadgroup('workers', 'new-owner', {key: '>'}, block=20) == []


def test_atomic_enqueue_deduplication_and_pubsub_notification(streams):
    connection = streams['connect']()
    key, dedup, channel = '{jobs}:atomic', '{jobs}:turn-1', '{jobs}:ready'
    # The hash tag keeps both keys on one shard; the same application script
    # works on standalone, replicated, cluster, and serverless Valkey.
    script = """
        local previous = redis.call('GET', KEYS[2])
        if previous then return previous end
        local id = redis.call('XADD', KEYS[1], '*', 'event', ARGV[1])
        redis.call('SET', KEYS[2], id, 'EX', 60)
        redis.call('PUBLISH', ARGV[2], id)
        return id
    """
    with connection.pubsub() as subscription:
        subscription.subscribe(channel)
        deadline = time.monotonic() + 5
        while not subscription.get_message(timeout=.1):
            assert time.monotonic() < deadline
        first = connection.eval(script, 2, key, dedup, 'turn-created', channel)
        assert connection.eval(script, 2, key, dedup, 'duplicate-turn', channel) == first
        notification = subscription.get_message(ignore_subscribe_messages=True, timeout=5)
        assert notification['data'] == first
        assert subscription.get_message(ignore_subscribe_messages=True, timeout=.1) is None
    assert connection.xrange(key) == [(first, {b'event': b'turn-created'})]
    # A transaction can acknowledge a delivery and publish the follow-up work.
    connection.xgroup_create(key, 'workers', id='0')
    connection.xreadgroup('workers', 'worker-1', {key: '>'})
    with connection.pipeline(transaction=True) as transaction:
        transaction.xack(key, 'workers', first)
        transaction.xadd('{jobs}:completed', {'source': first})
        acknowledged, completed = transaction.execute()
    assert acknowledged == 1
    assert connection.xpending(key, 'workers')['pending'] == 0
    assert connection.xrange('{jobs}:completed') == [(completed, {b'source': first})]
    assert connection.xinfo_groups(key)[0]['lag'] == 0


def test_reference_aware_stream_deletion_across_consumer_groups(streams):
    connection = streams['connect']()
    if 'xackdel' not in connection.command():
        pytest.skip('Requires Valkey 9.2 stream reference policies')
    key = '{jobs}:references'
    ids = [connection.xadd(key, {'event': str(i)}) for i in range(3)]
    for group in ['billing', 'analytics']:
        connection.xgroup_create(key, group, id='0')
        connection.xreadgroup(group, 'worker', {key: '>'})
    # ACKED keeps the stream entry until every group has acknowledged it.
    assert connection.execute_command('XACKDEL', key, 'billing', 'ACKED', 'IDS', 1, ids[0]) == [2]
    assert connection.xlen(key) == 3
    assert connection.xpending(key, 'billing')['pending'] == 2
    assert connection.execute_command('XACKDEL', key, 'analytics', 'ACKED', 'IDS', 1, ids[0]) == [1]
    assert connection.xlen(key) == 2
    # DELREF removes both the entry and its pending references in every group.
    assert connection.execute_command('XDELEX', key, 'DELREF', 'IDS', 1, ids[1]) == [1]
    for group in ['billing', 'analytics']:
        assert connection.xpending(key, group)['pending'] == 1
    # KEEPREF retains pending references; normal abandoned-work recovery must
    # clean these tombstones without delivering an already deleted payload.
    assert connection.execute_command('XDELEX', key, 'KEEPREF', 'IDS', 1, ids[2]) == [1]
    for group in ['billing', 'analytics']:
        assert connection.xpending(key, group)['pending'] == 1
        reclaimed = connection.xautoclaim(key, group, 'replacement', min_idle_time=0)
        assert reclaimed[1] == [] and reclaimed[2] == [ids[2]]
        assert connection.xpending(key, group)['pending'] == 0
    assert connection.xlen(key) == 0
