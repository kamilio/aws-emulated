"""Native subscriptions and blocked stream readers survive global replica growth."""
import os
import socket
from contextlib import ExitStack

import pytest
import redis

from test_elasticache import runtime
from test_elasticache_global import connection, wait
from test_elasticache_optional_auth import frame, reply
from test_elasticache_replication import create, ready
from test_sns import client


def wire(stack, endpoint, *args):
    sock = stack.enter_context(socket.create_connection(
        (endpoint['Address'], endpoint['Port']), timeout=30))
    reader = stack.enter_context(sock.makefile('rb'))
    sock.sendall(frame(*args))
    return sock, reader


@pytest.mark.parametrize('engine', ['redis', 'valkey'])
def test_global_reader_growth_keeps_native_pubsub_and_blocked_streams(emulator, engine):
    valkey = os.environ.get('AWS_MOCK_VALKEY_SERVER')
    if not valkey:
        pytest.skip('Set AWS_MOCK_VALKEY_SERVER to native Valkey 8.1')
    process, endpoint, _ = emulator('--redis-server', str(runtime()), '--cache-runtime', valkey)
    east = client(endpoint, 'elasticache')
    west = client(endpoint, 'elasticache', region='us-west-2')
    europe = client(endpoint, 'elasticache', region='eu-west-1')
    options = dict(Engine=engine, EngineVersion='8.1' if engine == 'valkey' else '7.0',
                   CacheNodeType='cache.m5.large', NumCacheClusters=2)
    create(east, 'source', **options)
    source = ready(east, 'source')
    identifier = east.create_global_replication_group(
        GlobalReplicationGroupIdSuffix='streams', PrimaryReplicationGroupId='source'
    )['GlobalReplicationGroup']['GlobalReplicationGroupId']
    west.create_replication_group(ReplicationGroupId='secondary',
                                 ReplicationGroupDescription='Cascaded native replica',
                                 GlobalReplicationGroupId=identifier, NumCacheClusters=2,
                                 SnapshotRetentionLimit=0)
    secondary = ready(west, 'secondary')
    create(europe, 'isolated', **options)
    isolated = ready(europe, 'isolated')
    with ExitStack() as stack:
        writer = stack.enter_context(connection(source))
        independent = stack.enter_context(connection(isolated))
        writer.xgroup_create('jobs', 'workers', '0', mkstream=True)
        pending = writer.xadd('jobs', {b'payload': b'\x00pending\xff'})
        writer.xreadgroup('workers', 'original', {'jobs': '>'})
        independent.xadd('jobs', {'payload': 'isolated'})
        subscribers = []
        blocked = []
        originals = []
        for api, name, group in [(east, 'source', source), (west, 'secondary', secondary)]:
            replica = next(node for node in group['NodeGroups'][0]['NodeGroupMembers']
                           if node['CurrentRole'] == 'replica')
            originals.append((api, name, replica['CacheClusterId']))
            address = replica['ReadEndpoint']
            native = stack.enter_context(redis.Redis(
                host=address['Address'], port=address['Port'], socket_timeout=5))
            wait(lambda: native.xpending('jobs', 'workers')['pending'] == 1)
            reader_endpoint = group['NodeGroups'][0]['ReaderEndpoint']
            _, subscribed = wire(stack, reader_endpoint, 'SUBSCRIBE', 'events')
            assert reply(subscribed) == [b'subscribe', b'events', b':1']
            subscribers.append(subscribed)
            _, reading = wire(stack, reader_endpoint, 'XREAD', 'BLOCK', '0',
                              'STREAMS', 'jobs', pending.decode())
            wait(lambda: native.info('clients')['blocked_clients'] == 1)
            blocked.append(reading)

        isolated_socket, isolated_reader = wire(
            stack, isolated['NodeGroups'][0]['ReaderEndpoint'], 'SUBSCRIBE', 'events')
        assert reply(isolated_reader) == [b'subscribe', b'events', b':1']

        for api, name, _ in originals:
            api.increase_replica_count(ReplicationGroupId=name, NewReplicaCount=2,
                                      ApplyImmediately=True)
            expanded = ready(api, name)
            assert len(expanded['MemberClusters']) == 3
            for node in expanded['NodeGroups'][0]['NodeGroupMembers']:
                address = node['ReadEndpoint']
                native = stack.enter_context(redis.Redis(
                    host=address['Address'], port=address['Port'], socket_timeout=5))
                wait(lambda: native.xpending('jobs', 'workers')['pending'] == 1)
                assert native.xrange('jobs') == [(pending, {b'payload': b'\x00pending\xff'})]

        # Raw sockets cannot reconnect or resubscribe and hide a dropped connection.
        delivered = writer.xadd('jobs', {b'payload': b'\x00after-growth\xff'})
        writer.publish('events', b'\x00broadcast\xff')
        for subscribed, reading in zip(subscribers, blocked):
            assert reply(subscribed) == [b'message', b'events', b'\x00broadcast\xff']
            assert reply(reading) == [[b'jobs', [
                [delivered, [b'payload', b'\x00after-growth\xff']]]]]
        assert independent.xrange('jobs')[0][1] == {b'payload': b'isolated'}
        assert independent.xlen('jobs') == 1
        isolated_socket.settimeout(.2)
        with pytest.raises(socket.timeout):
            isolated_socket.recv(1)

        assert writer.xautoclaim('jobs', 'workers', 'replacement', 0, '0-0')[1] == [
            (pending, {b'payload': b'\x00pending\xff'})]
        assert writer.xack('jobs', 'workers', pending) == 1
        with connection(secondary) as follower:
            wait(lambda: follower.xpending('jobs', 'workers')['pending'] == 0)

        # A removed reader must still disconnect its old subscribers.
        for (api, name, removed), subscribed in zip(originals, subscribers):
            api.decrease_replica_count(ReplicationGroupId=name, NewReplicaCount=1,
                                      ReplicasToRemove=[removed], ApplyImmediately=True)
            ready(api, name)
            assert subscribed.read(1) == b''

    process.kill()
    process.wait(timeout=15)
    emulator()
    source = ready(east, 'source')
    secondary = ready(west, 'secondary')
    with ExitStack() as stack:
        writer = stack.enter_context(connection(source))
        follower = stack.enter_context(connection(secondary))
        assert writer.xreadgroup('workers', 'recovered', {'jobs': '>'}) == [
            [b'jobs', [(delivered, {b'payload': b'\x00after-growth\xff'})]]]
        wait(lambda: follower.xpending('jobs', 'workers')['pending'] == 1)
        _, subscribed = wire(stack, secondary['NodeGroups'][0]['ReaderEndpoint'],
                             'SUBSCRIBE', 'events')
        assert reply(subscribed) == [b'subscribe', b'events', b':1']
        writer.publish('events', 'recovered')
        assert reply(subscribed) == [b'message', b'events', b'recovered']
        for group in (source, secondary):
            address = group['NodeGroups'][0]['ReaderEndpoint']
            reader = stack.enter_context(redis.Redis(
                host=address['Address'], port=address['Port'], socket_timeout=5))
            wait(lambda: reader.xpending('jobs', 'workers')['pending'] == 1)
            assert reader.xrange('jobs') == [
                (pending, {b'payload': b'\x00pending\xff'}),
                (delivered, {b'payload': b'\x00after-growth\xff'})]
