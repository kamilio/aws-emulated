import os
import socket
import ssl

import pytest
from test_elasticache import runtime
from test_elasticache_replication import create, ready, primary
from test_sns import client

TOKEN = 'LocalCachePassword-123!'


def connect(endpoint, ca):
    context = ssl.create_default_context(cafile=str(ca))
    return context.wrap_socket(socket.create_connection((endpoint['Address'], endpoint['Port']), timeout=5), server_hostname=endpoint['Address'])


def command(connection, *args):
    values = [a.encode() if isinstance(a, str) else a for a in args]
    connection.sendall(b'*'+str(len(values)).encode()+b'\r\n'+b''.join(b'$'+str(len(v)).encode()+b'\r\n'+v+b'\r\n' for v in values))
    reader = connection.makefile('rb')
    try:
        line = reader.readline()
        if line.startswith(b'$'):
            length = int(line[1:-2])
            if length < 0: return None
            result = reader.read(length)
            assert reader.read(2) == b'\r\n'
            return result
        return line.rstrip(b'\r\n')
    finally:
        reader.close()


def test_tls_auth_replication_failover_scale_and_restart(emulator):
    binary = os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process, endpoint, database = emulator('--redis-server', str(runtime()), executable=binary)
    api = client(endpoint, 'elasticache')
    create(api, NumCacheClusters=2, TransitEncryptionEnabled=True, AuthToken=TOKEN)
    group = ready(api)
    ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
    trust = ca.read_bytes()
    writer, reader = [group['NodeGroups'][0][key] for key in ['PrimaryEndpoint', 'ReaderEndpoint']]
    assert group['TransitEncryptionEnabled'] and group['AuthTokenEnabled']
    assert group['TransitEncryptionMode'] == 'required'
    with connect(writer, ca) as connection:
        assert command(connection, 'GET', 'durable').startswith(b'-NOAUTH')
        assert command(connection, 'AUTH', 'wrong-token-12345').startswith(b'-WRONGPASS')
        assert command(connection, 'AUTH', TOKEN) == b'+OK'
        assert command(connection, 'SET', 'durable', 'tls-data') == b'+OK'
        assert command(connection, 'WAIT', '1', '5000') == b':1'
    with connect(reader, ca) as connection:
        assert command(connection, 'AUTH', TOKEN) == b'+OK'
        assert command(connection, 'GET', 'durable') == b'tls-data'
        assert command(connection, 'SET', 'readonly', 'x').startswith(b'-READONLY')
    for node in group['NodeGroups'][0]['NodeGroupMembers']:
        with connect(node['ReadEndpoint'], ca) as connection:
            assert command(connection, 'AUTH', TOKEN) == b'+OK'
            assert command(connection, 'GET', 'durable') == b'tls-data'
    previous = primary(group)
    api.test_failover(ReplicationGroupId='replicated', NodeGroupId='0001')
    ready(api, previous=previous)
    api.increase_replica_count(ReplicationGroupId='replicated', NewReplicaCount=2, ApplyImmediately=True)
    group = ready(api)
    with connect(writer, ca) as connection:
        assert command(connection, 'AUTH', TOKEN) == b'+OK'
        assert command(connection, 'SET', 'durable', 'tls-scaled') == b'+OK'
        assert command(connection, 'WAIT', '2', '5000') == b':2'
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    group = ready(api)
    assert ca.read_bytes() == trust
    assert group['NodeGroups'][0]['PrimaryEndpoint'] == writer
    with connect(reader, ca) as connection:
        assert command(connection, 'AUTH', TOKEN) == b'+OK'
        assert command(connection, 'GET', 'durable') == b'tls-scaled'
    api.delete_replication_group(ReplicationGroupId='replicated')
    assert not api.describe_cache_clusters()['CacheClusters']
    assert {path.name for path in database.with_suffix('.elasticache').iterdir()} == {'tls'}


def test_tls_only_cluster_rejects_plaintext_and_untrusted_certificates(emulator):
    import json
    import stat
    from test_elasticache import create as cluster
    _, endpoint, database = emulator('--redis-server', str(runtime()), executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api = client(endpoint, 'elasticache')
    cache = cluster(api, 'encrypted', TransitEncryptionEnabled=True)
    node = cache['CacheNodes'][0]['Endpoint']
    ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
    with connect(node, ca) as connection:
        assert command(connection, 'SET', 'secure', 'value') == b'+OK'
        assert command(connection, 'GET', 'secure') == b'value'
    with socket.create_connection((node['Address'], node['Port']), timeout=3) as plain:
        plain.sendall(b'*1\r\n$4\r\nPING\r\n')
        try: assert plain.recv(1024) != b'+PONG\r\n'
        except (ConnectionResetError, TimeoutError): pass
    for context, hostname in [(ssl.create_default_context(), node['Address']),
                              (ssl.create_default_context(cafile=str(ca)), 'unrelated.invalid')]:
        with socket.create_connection((node['Address'], node['Port']), timeout=3) as connection:
            with pytest.raises(ssl.SSLCertVerificationError):
                context.wrap_socket(connection, server_hostname=hostname)
    import sqlite3
    with sqlite3.connect(database) as db:
        doc = json.loads(db.execute("SELECT document FROM elasticache_resources WHERE kind='cluster'").fetchone()[0])
    directory = database.with_suffix('.elasticache')/doc['Local']['Id']
    assert stat.S_IMODE(directory.stat().st_mode) == 0o700
    assert stat.S_IMODE((directory/'server.key').stat().st_mode) == 0o600
    assert stat.S_IMODE((directory/'admin.sock').stat().st_mode) == 0o700
    api.delete_cache_cluster(CacheClusterId='encrypted')
    assert not api.describe_cache_clusters()['CacheClusters']


def test_invalid_auth_and_tls_creation_are_atomic(emulator):
    from test_ec2_acls import failure
    _, endpoint, _ = emulator('--redis-server', str(runtime()), executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api = client(endpoint, 'elasticache')
    for fields in [dict(TransitEncryptionEnabled=False, AuthToken=TOKEN),
                   dict(TransitEncryptionEnabled=True, TransitEncryptionMode='preferred', AuthToken=TOKEN),
                   dict(TransitEncryptionEnabled=False, TransitEncryptionMode='required'),
                   *[dict(TransitEncryptionEnabled=True, AuthToken=token) for token in ['', 'short', 'x'*129, 'x'*16+'@', 'x'*16+'é', 'x'*16+' ']]]:
        failure('InvalidParameterValue', create, api=api, NumCacheClusters=2, **fields)
        assert not api.describe_replication_groups()['ReplicationGroups']
        assert not api.describe_cache_clusters()['CacheClusters']
    group = create(api, NumCacheClusters=2, TransitEncryptionEnabled=True, AuthToken=TOKEN)
    ready(api)
    import json
    assert TOKEN not in json.dumps(api.describe_replication_groups(), default=str)
    assert TOKEN not in json.dumps(api.describe_cache_clusters(ShowCacheNodeInfo=True), default=str)
    api.delete_replication_group(ReplicationGroupId=group['ReplicationGroupId'])


@pytest.mark.parametrize('token', ['a'*16, 'z'*128, 'RedisToken!&#$^<>-123'])
def test_auth_token_boundaries_and_allowed_symbols_reach_native_redis(emulator, token):
    from test_elasticache import create as cluster
    _, endpoint, database = emulator('--redis-server', str(runtime()), executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api = client(endpoint, 'elasticache')
    cache = cluster(api, 'token-boundaries', TransitEncryptionEnabled=True, AuthToken=token)
    ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
    with connect(cache['CacheNodes'][0]['Endpoint'], ca) as connection:
        assert command(connection, 'PING').startswith(b'-NOAUTH')
        assert command(connection, 'AUTH', token) == b'+OK'
        assert command(connection, 'PING') == b'+PONG'
    api.delete_cache_cluster(CacheClusterId='token-boundaries')
