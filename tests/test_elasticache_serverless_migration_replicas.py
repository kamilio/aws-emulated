"""Migrate a native primary without disturbing its existing cluster replica."""
import socket
import subprocess

import pytest
import redis
from botocore.exceptions import ClientError

from test_elasticache_global import wait
from test_elasticache_serverless import ready
from test_elasticache_serverless_migration import source, setup


@pytest.fixture
def source_peer(source, tmp_path):
    endpoint, original = source
    directory = tmp_path / 'source-peer'
    directory.mkdir()
    sockets = [socket.socket() for _ in range(2)]
    for sock in sockets:
        sock.bind(('127.0.0.1', 0))
    port, bus = [sock.getsockname()[1] for sock in sockets]
    for sock in sockets:
        sock.close()
    with (directory / 'log').open('wb') as log:
        process = subprocess.Popen([
            original.process.args[0], '--bind', '127.0.0.1', '--port', str(port),
            '--cluster-enabled', 'yes', '--cluster-port', str(bus),
            '--cluster-announce-ip', '127.0.0.1', '--cluster-replica-no-failover', 'yes',
            '--cluster-config-file', str(directory / 'nodes.conf'), '--dir', str(directory),
            '--save', '', '--appendonly', 'yes', '--appendfsync', 'always',
            '--protected-mode', 'no', '--repl-diskless-sync-delay', '0',
        ], stdout=log, stderr=log)
        peer = redis.Redis(host='127.0.0.1', port=port, socket_timeout=5,
                           single_connection_client=True)
        try:
            wait(peer.ping)
            assert original('CLUSTER', 'MEET', '127.0.0.1', str(port), str(bus)) == b'+OK'
            primary_id = original('CLUSTER', 'MYID')
            peer_id = peer.execute_command('CLUSTER', 'MYID')
            wait(lambda: peer_id in original('CLUSTER', 'NODES'))
            wait(lambda: primary_id in peer.execute_command('CLUSTER', 'NODES'))
            yield dict(endpoint={'Address': '127.0.0.1', 'Port': port},
                       peer=peer, process=process, primary_id=primary_id, peer_id=peer_id)
        finally:
            peer.close()
            process.terminate()
            process.wait(timeout=10)


def replicate(source, source_peer):
    _, original = source
    peer = source_peer['peer']
    peer.execute_command('CLUSTER', 'REPLICATE', source_peer['primary_id'])
    wait(lambda: peer.info('replication').get('master_link_status') == 'up')
    wait(lambda: any(line.split()[0] == source_peer['peer_id']
                     and b'slave' in line.split()[2].split(b',')
                     for line in original('CLUSTER', 'NODES').splitlines()))
    peer.execute_command('READONLY')


def test_primary_with_replica_migrates_pending_streams_and_survives_restart(emulator, source, source_peer):
    endpoint, original = source
    replicate(source, source_peer)
    peer = source_peer['peer']
    entry = original('XADD', 'events', '*', 'value', 'pending')
    original('XGROUP', 'CREATE', 'events', 'workers', '0')
    original('XREADGROUP', 'GROUP', 'workers', 'lost-worker', 'STREAMS', 'events', '>')
    wait(lambda: peer.xpending('events', 'workers')['pending'] == 1)
    process, api, _, document, target = setup(emulator)
    api.prepare_migration(ServerlessCacheName='target', CustomerNodeEndpointList=[endpoint])
    api.start_migration(ServerlessCacheName='target')
    # Both the existing cluster replica and the migration staging replica must
    # be connected to the original primary before restarting the emulator.
    wait(lambda: original('INFO', 'replication').count(b'state=online') >= 2)
    during = target('XADD', 'events', '*', 'value', 'during')
    wait(lambda: peer.xlen('events') == 2)
    process.kill()
    process.wait(timeout=15)
    emulator()
    api.complete_migration(ServerlessCacheName='target')
    assert ready(api, 'target')['Endpoint'] == document['Endpoint']
    assert target('XRANGE', 'events', '-', '+') == [
        [entry, [b'value', b'pending']], [during, [b'value', b'during']]]
    assert target('XPENDING', 'events', 'workers')[0] == b':1'
    assert target('XAUTOCLAIM', 'events', 'workers', 'replacement', '0', '0-0')[1] == [
        [entry, [b'value', b'pending']]]
    assert target('XACK', 'events', 'workers', entry.decode()) == b':1'
    assert target('XREADGROUP', 'GROUP', 'workers', 'replacement', 'STREAMS', 'events', '>') == [
        [b'events', [[during, [b'value', b'during']]]]]
    assert peer.xpending('events', 'workers')['pending'] == 1
    assert peer.info('replication')['role'] == 'slave'
    assert peer.info('replication')['master_port'] == endpoint['Port']
    assert original('SET', 'source-after-cutover', 'kept') == b'+OK'
    wait(lambda: peer.get('source-after-cutover') == b'kept')
    assert target('GET', 'source-after-cutover') is None
    assert target('SET', 'target-only', 'kept') == b'+OK'
    assert peer.get('target-only') is None
    api.delete_serverless_cache(ServerlessCacheName='target')


def test_disconnected_replica_is_rejected_without_mutation(emulator, source, source_peer):
    endpoint, original = source
    replicate(source, source_peer)
    _, api, _, _, target = setup(emulator)
    original('CONFIG', 'SET', 'cluster-node-timeout', '1000')
    source_peer['process'].terminate()
    source_peer['process'].wait(timeout=10)
    wait(lambda: any(line.split()[0] == source_peer['peer_id']
                     and (line.split()[7] == b'disconnected'
                          or any(flag in (b'fail', b'fail?') for flag in line.split()[2].split(b',')))
                     for line in original('CLUSTER', 'NODES').splitlines()))
    with pytest.raises(ClientError, match='connected replicas'):
        api.prepare_migration(ServerlessCacheName='target', CustomerNodeEndpointList=[endpoint])
    assert 'Migration' not in ready(api, 'target')
    assert target('SET', 'unchanged', 'yes') == b'+OK'
    assert target('GET', 'unchanged') == b'yes'
    api.delete_serverless_cache(ServerlessCacheName='target')


def test_extra_primary_and_replica_source_endpoint_are_rejected_without_mutation(emulator, source, source_peer):
    endpoint, _ = source
    _, api, _, _, target = setup(emulator)
    # The peer is connected but still a master, with no slots. This must not
    # turn an arbitrary multi-primary topology into an accepted migration.
    with pytest.raises(ClientError, match='connected replicas'):
        api.prepare_migration(ServerlessCacheName='target', CustomerNodeEndpointList=[endpoint])
    assert 'Migration' not in ready(api, 'target')
    replicate(source, source_peer)
    with pytest.raises(ClientError, match='cluster primary'):
        api.prepare_migration(ServerlessCacheName='target', CustomerNodeEndpointList=[source_peer['endpoint']])
    assert 'Migration' not in ready(api, 'target')
    assert target('SET', 'unchanged', 'yes') == b'+OK'
    assert target('GET', 'unchanged') == b'yes'
    api.delete_serverless_cache(ServerlessCacheName='target')
