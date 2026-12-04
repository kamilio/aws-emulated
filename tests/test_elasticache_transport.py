import os
import socket
import sqlite3
import json

import pytest
from test_elasticache import runtime, redis
from test_elasticache_replication import create, ready, primary
from test_elasticache_tls import connect, command
from test_sns import client
from test_ec2_acls import failure


def change(api, **values):
    return api.modify_replication_group(ReplicationGroupId='replicated', ApplyImmediately=True, **values)['ReplicationGroup']


def pids(database):
    with sqlite3.connect(database) as db:
        docs = [json.loads(row[0]) for row in db.execute("SELECT document FROM elasticache_resources WHERE kind='cluster'")]
    return {doc['CacheClusterId']: int((database.with_suffix('.elasticache')/doc['Local']['Id']/'redis.pid').read_text()) for doc in docs}


def assert_encrypted_replication(connection, replicas):
    # This connection completed a verified native TLS handshake. Replicas must
    # connect to that same native TLS listener, rather than an old plaintext one.
    address = next(field for field in command(connection, 'CLIENT', 'INFO').decode().split() if field.startswith('laddr='))
    links = command(connection, 'CLIENT', 'LIST', 'TYPE', 'replica').decode().splitlines()
    assert len(links) == replicas and all(address in link.split() for link in links), links


def assert_plaintext_closed(endpoint):
    with socket.create_connection((endpoint['Address'], endpoint['Port']), timeout=3) as connection:
        connection.sendall(b'*1\r\n$4\r\nPING\r\n')
        try: assert connection.recv(64) != b'+PONG\r\n'
        except (ConnectionResetError, TimeoutError): pass


def test_existing_plaintext_group_migrates_without_restarting_native_nodes(emulator):
    binary = os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process, endpoint, database = emulator('--redis-server', str(runtime()), executable=binary)
    api = client(endpoint, 'elasticache')
    create(api, NumCacheClusters=2)
    group = ready(api)
    writer, reader = [group['NodeGroups'][0][key] for key in ['PrimaryEndpoint', 'ReaderEndpoint']]
    original_pids = pids(database)
    with socket.create_connection((writer['Address'], writer['Port']), timeout=5) as plain, socket.create_connection((reader['Address'], reader['Port']), timeout=5) as plain_reader:
        assert command(plain, 'SET', 'durable', 'migrated') == b'+OK'
        assert command(plain, 'WAIT', '1', '5000') == b':1'
        change(api, TransitEncryptionEnabled=True, TransitEncryptionMode='preferred')
        group = ready(api)
        assert group['TransitEncryptionEnabled'] and group['TransitEncryptionMode'] == 'preferred'
        assert pids(database) == original_pids
        assert command(plain, 'GET', 'durable') == b'migrated'
        assert command(plain_reader, 'GET', 'durable') == b'migrated'
        ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
        with connect(writer, ca) as encrypted, connect(reader, ca) as encrypted_reader:
            assert command(encrypted, 'GET', 'durable') == b'migrated'
            assert command(encrypted, 'SET', 'durable', 'encrypted') == b'+OK'
            assert command(encrypted, 'WAIT', '1', '5000') == b':1'
            assert_encrypted_replication(encrypted, 1)
            assert redis(reader, 'GET', 'durable') == b'encrypted'
            for member in group['NodeGroups'][0]['NodeGroupMembers']:
                with connect(member['ReadEndpoint'], ca) as direct:
                    assert command(direct, 'GET', 'durable') == b'encrypted'
                assert redis(member['ReadEndpoint'], 'GET', 'durable') == b'encrypted'
            change(api, TransitEncryptionMode='required')
            group = ready(api)
            assert group['TransitEncryptionMode'] == 'required'
            assert pids(database) == original_pids
            assert command(encrypted, 'PING') == b'+PONG'
            assert command(encrypted_reader, 'PING') == b'+PONG'
            try: assert command(plain, 'PING') != b'+PONG'
            except (ConnectionError, OSError): pass
            for address in [writer, reader, *[m['ReadEndpoint'] for m in group['NodeGroups'][0]['NodeGroupMembers']]]:
                assert_plaintext_closed(address)
            change(api, TransitEncryptionMode='preferred')
            ready(api)
            assert command(encrypted, 'PING') == b'+PONG'
            assert command(encrypted_reader, 'PING') == b'+PONG'
            assert redis(writer, 'GET', 'durable') == b'encrypted'
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    group = ready(api)
    assert group['NodeGroups'][0]['PrimaryEndpoint'] == writer
    assert redis(writer, 'GET', 'durable') == b'encrypted'
    with connect(reader, ca) as connection:
        assert command(connection, 'GET', 'durable') == b'encrypted'
    api.delete_replication_group(ReplicationGroupId='replicated')
    assert {p.name for p in database.with_suffix('.elasticache').iterdir()} == {'tls'}


def test_preferred_creation_scaling_failover_and_required_restart(emulator):
    binary = os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process, endpoint, database = emulator('--redis-server', str(runtime()), executable=binary)
    api = client(endpoint, 'elasticache')
    create(api, NumCacheClusters=2, TransitEncryptionEnabled=True, TransitEncryptionMode='preferred')
    group = ready(api)
    ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
    writer, reader = [group['NodeGroups'][0][key] for key in ['PrimaryEndpoint', 'ReaderEndpoint']]
    assert redis(writer, 'SET', 'durable', 'mixed') == b'OK'
    api.increase_replica_count(ReplicationGroupId='replicated', NewReplicaCount=2, ApplyImmediately=True)
    group = ready(api)
    with connect(writer, ca) as connection:
        assert command(connection, 'SET', 'durable', 'scaled') == b'+OK'
        assert command(connection, 'WAIT', '2', '5000') == b':2'
    assert redis(reader, 'GET', 'durable') == b'scaled'
    previous = primary(group)
    api.test_failover(ReplicationGroupId='replicated', NodeGroupId='0001')
    ready(api, previous=previous)
    change(api, TransitEncryptionMode='required')
    ready(api)
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    ready(api)
    with connect(writer, ca) as connection:
        assert command(connection, 'GET', 'durable') == b'scaled'
    assert_plaintext_closed(writer)
    api.delete_replication_group(ReplicationGroupId='replicated')


def test_invalid_tls_migrations_are_atomic(emulator):
    _, endpoint, _ = emulator('--redis-server', str(runtime()), executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api = client(endpoint, 'elasticache')
    create(api, NumCacheClusters=2)
    group = ready(api)
    for fields in [{'TransitEncryptionEnabled': True}, {'TransitEncryptionEnabled': True, 'TransitEncryptionMode': 'required'}, {'TransitEncryptionMode': 'preferred'}]:
        failure('InvalidParameterCombination', change, api=api, ReplicationGroupDescription='must roll back', **fields)
        assert ready(api)['Description'] == group['Description']
        assert ready(api)['TransitEncryptionEnabled'] is False
    failure('InvalidParameterValue', change, api=api, TransitEncryptionMode='unknown')
    change(api, TransitEncryptionEnabled=True, TransitEncryptionMode='preferred')
    ready(api)
    failure('InvalidParameterCombination', change, api=api, TransitEncryptionEnabled=False)
    change(api, TransitEncryptionMode='required')
    ready(api)
    change(api, TransitEncryptionEnabled=True, TransitEncryptionMode='required')
    assert ready(api)['TransitEncryptionMode'] == 'required'
    api.delete_replication_group(ReplicationGroupId='replicated')


@pytest.mark.parametrize('mode', ['preferred', 'required'])
def test_interrupted_migration_resumes_after_restart(emulator, mode):
    import signal
    binary = os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process, endpoint, database = emulator('--redis-server', str(runtime()), executable=binary)
    api = client(endpoint, 'elasticache')
    options = {} if mode == 'preferred' else dict(TransitEncryptionEnabled=True, TransitEncryptionMode='preferred')
    create(api, NumCacheClusters=2, **options)
    group = ready(api)
    writer = group['NodeGroups'][0]['PrimaryEndpoint']
    assert redis(writer, 'SET', 'durable', 'pending') == b'OK'
    from test_elasticache_replication import write_and_replicate
    write_and_replicate(writer, 'pending', replicas=1)
    pid = next(pid for name, pid in pids(database).items() if name != primary(group))
    os.kill(pid, signal.SIGSTOP)
    try:
        pending = change(api, TransitEncryptionEnabled=True, TransitEncryptionMode=mode)
        assert pending['Status'] == 'modifying'
        process.kill(); process.wait(timeout=15)
    finally:
        try: os.kill(pid, signal.SIGCONT)
        except ProcessLookupError: pass
    emulator(executable=binary)
    group = ready(api)
    assert group['TransitEncryptionMode'] == mode
    assert group['NodeGroups'][0]['PrimaryEndpoint'] == writer
    ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
    with connect(writer, ca) as connection:
        assert command(connection, 'GET', 'durable') == b'pending'
        assert command(connection, 'SET', 'durable', 'recovered') == b'+OK'
        assert command(connection, 'WAIT', '1', '5000') == b':1'
    if mode == 'preferred': assert redis(writer, 'GET', 'durable') == b'recovered'
    else: assert_plaintext_closed(writer)
    api.delete_replication_group(ReplicationGroupId='replicated')
    with pytest.raises(ConnectionRefusedError):
        socket.create_connection((writer['Address'], writer['Port']), timeout=3)


def test_existing_required_tls_connections_survive_both_mode_changes(emulator):
    _, endpoint, database = emulator('--redis-server', str(runtime()), executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api = client(endpoint, 'elasticache')
    create(api, NumCacheClusters=2, TransitEncryptionEnabled=True)
    group = ready(api)
    writer = group['NodeGroups'][0]['PrimaryEndpoint']
    ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
    original = pids(database)
    with connect(writer, ca) as encrypted:
        change(api, TransitEncryptionMode='preferred')
        ready(api)
        assert command(encrypted, 'SET', 'durable', 'unchanged-connection') == b'+OK'
        assert command(encrypted, 'WAIT', '1', '5000') == b':1'
        with socket.create_connection((writer['Address'], writer['Port']), timeout=5) as plain:
            assert command(plain, 'GET', 'durable') == b'unchanged-connection'
            change(api, TransitEncryptionMode='required')
            ready(api)
            try: assert command(plain, 'PING') != b'+PONG'
            except (ConnectionError, OSError): pass
        assert command(encrypted, 'GET', 'durable') == b'unchanged-connection'
        assert pids(database) == original
    api.delete_replication_group(ReplicationGroupId='replicated')


def test_certificate_failure_leaves_migration_pending_and_data_usable(emulator):
    _, endpoint, database = emulator('--redis-server', str(runtime()), executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api = client(endpoint, 'elasticache')
    create(api, NumCacheClusters=2)
    group = ready(api)
    writer = group['NodeGroups'][0]['PrimaryEndpoint']
    original = pids(database)
    assert redis(writer, 'SET', 'durable', 'certificate-recovery') == b'OK'
    authority = database.with_suffix('.elasticache')/'tls'
    authority.mkdir(mode=0o700)
    partial = authority/'ca.key'
    partial.write_text('incomplete authority')
    pending = change(api, TransitEncryptionEnabled=True, TransitEncryptionMode='preferred')
    assert pending['Status'] == 'modifying'
    assert pids(database) == original
    assert redis(writer, 'GET', 'durable') == b'certificate-recovery'
    partial.unlink()
    ready(api)
    assert pids(database) == original
    with connect(writer, authority/'ca.crt') as connection:
        assert command(connection, 'GET', 'durable') == b'certificate-recovery'
    api.delete_replication_group(ReplicationGroupId='replicated')


def test_tls_pipeline_flushes_before_partial_next_request(emulator):
    from test_elasticache_optional_auth import frame, reply
    _, endpoint, database = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    create(api, NumCacheClusters=1, AutomaticFailoverEnabled=False, MultiAZEnabled=False,
           TransitEncryptionEnabled=True)
    writer = ready(api)['NodeGroups'][0]['PrimaryEndpoint']
    ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
    with connect(writer, ca) as connection:
        reader = connection.makefile('rb')
        batch = frame('SET', 'pipeline', 'value') * 1000
        partial = frame('GET', 'pipeline')
        connection.sendall(batch + partial[:-3])
        for _ in range(1000): assert reply(reader) == b'+OK'
        connection.sendall(partial[-3:])
        assert reply(reader) == b'value'
        # Inline requests and transactions must retain native ordering too.
        connection.sendall(b'MULTI\r\nSET pipeline next\r\nGET pipeline\r\nEXEC\r\n')
        assert [reply(reader) for _ in range(4)] == [b'+OK', b'+QUEUED', b'+QUEUED', [b'+OK', b'next']]
