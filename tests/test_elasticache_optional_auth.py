import json
import os
import signal
import sqlite3

import pytest
from test_elasticache import runtime
from test_elasticache_auth import update, check, NEW_TOKEN, LAST_TOKEN
from test_elasticache_replication import create, ready, primary
from test_elasticache_rbac import users, login
from test_elasticache_tls import TOKEN, connect, command
from test_elasticache_transport import pids
from test_ec2_acls import failure
from test_sns import client


def closed(connection):
    try:
        assert command(connection, 'PING') == b''
    except (ConnectionResetError, BrokenPipeError):
        pass


def optional(group, ca, tokens):
    for endpoint in [group['NodeGroups'][0]['PrimaryEndpoint'], group['NodeGroups'][0]['ReaderEndpoint'],
                     *[m['ReadEndpoint'] for m in group['NodeGroups'][0]['NodeGroupMembers']]]:
        with connect(endpoint, ca) as connection:
            assert command(connection, 'GET', 'durable') == b'preserved'
            assert command(connection, 'AUTH', 'wrong-password-123').startswith(b'-WRONGPASS')
            assert command(connection, 'GET', 'durable') == b'preserved'
        for token in tokens:
            with connect(endpoint, ca) as connection:
                assert command(connection, 'AUTH', token) == b'+OK'
                assert command(connection, 'GET', 'durable') == b'preserved'


def test_optional_rotation_set_scaling_failover_restart_and_sessions(emulator):
    binary = os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process, endpoint, database = emulator('--redis-server', str(runtime()), executable=binary)
    api = client(endpoint, 'elasticache')
    create(api, NumCacheClusters=2, TransitEncryptionEnabled=True)
    group = ready(api); writer = group['NodeGroups'][0]['PrimaryEndpoint']
    ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
    original_pids = pids(database)
    with connect(writer, ca) as anonymous:
        assert command(anonymous, 'SET', 'durable', 'preserved') == b'+OK'
        assert command(anonymous, 'WAIT', '1', '5000') == b':1'
        update(api, TOKEN); group = ready(api)
        assert group['AuthTokenEnabled'] and 'AuthTokenLastModifiedDate' in group
        assert command(anonymous, 'GET', 'durable') == b'preserved'
        optional(group, ca, [TOKEN])
        update(api, NEW_TOKEN); update(api, LAST_TOKEN); group = ready(api)
        optional(group, ca, [NEW_TOKEN, LAST_TOKEN])
        with connect(writer, ca) as authenticated, connect(writer, ca) as reset:
            assert command(authenticated, 'AUTH', 'default', NEW_TOKEN) == b'+OK'
            assert command(reset, 'AUTH', LAST_TOKEN) == b'+OK'
            assert command(reset, 'RESET') == b'+RESET'
            assert command(authenticated, 'AUTH', TOKEN).startswith(b'-WRONGPASS')
            update(api, LAST_TOKEN, 'SET'); group = ready(api)
            check(group, ca, [LAST_TOKEN], [TOKEN, NEW_TOKEN])
            # Rejected AUTH does not log out an already authenticated client.
            assert command(authenticated, 'GET', 'durable') == b'preserved'
            closed(anonymous); closed(reset)
            assert pids(database) == original_pids
    update(api, LAST_TOKEN, 'SET'); update(api, LAST_TOKEN)
    api.increase_replica_count(ReplicationGroupId='replicated', NewReplicaCount=2, ApplyImmediately=True)
    group = ready(api)
    with connect(writer, ca) as connection:
        assert command(connection, 'AUTH', LAST_TOKEN) == b'+OK'
        assert command(connection, 'SET', 'durable', 'preserved') == b'+OK'
        assert command(connection, 'WAIT', '2', '5000') == b':2'
    before = primary(group)
    api.test_failover(ReplicationGroupId='replicated', NodeGroupId='0001')
    check(ready(api, previous=before), ca, [LAST_TOKEN], [NEW_TOKEN])
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    group = ready(api)
    assert group['NodeGroups'][0]['PrimaryEndpoint'] == writer
    check(group, ca, [LAST_TOKEN], [NEW_TOKEN])
    api.delete_replication_group(ReplicationGroupId='replicated')


def frame(*args):
    args = [a.encode() if isinstance(a, str) else a for a in args]
    return b'*%d\r\n' % len(args) + b''.join(b'$%d\r\n' % len(a)+a+b'\r\n' for a in args)


def reply(reader):
    line = reader.readline()
    assert line, 'Redis connection closed'
    if line[:1] in [b'$', b'=']:
        size = int(line[1:-2])
        if size < 0: return None
        value = reader.read(size)
        assert reader.read(2) == b'\r\n'
        return value
    if line[:1] in [b'*', b'>', b'~', b'%']:
        size = int(line[1:-2])
        if size < 0: return None
        return [reply(reader) for _ in range(size*(2 if line[:1] == b'%' else 1))]
    return line.rstrip(b'\r\n')


def test_optional_auth_native_transactions_resp3_pubsub_and_binary_requests(emulator):
    _, endpoint, database = emulator('--redis-server', str(runtime()), executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api = client(endpoint, 'elasticache')
    create(api, NumCacheClusters=2, TransitEncryptionEnabled=True)
    writer = ready(api)['NodeGroups'][0]['PrimaryEndpoint']
    ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
    update(api, TOKEN); ready(api)
    with connect(writer, ca) as discarded, connect(writer, ca) as executed, connect(writer, ca) as subscriber, connect(writer, ca) as connection:
        dr, er, sr, reader = [c.makefile('rb') for c in [discarded, executed, subscriber, connection]]
        try:
            for c, r, ending in [(discarded, dr, 'DISCARD'), (executed, er, 'EXEC')]:
                c.sendall(frame('MULTI')+frame('AUTH', TOKEN)+frame(ending))
                assert reply(r) == b'+OK'
                assert reply(r) == b'+QUEUED'
                assert reply(r) == ([b'+OK'] if ending == 'EXEC' else b'+OK')
            subscriber.sendall(frame('SUBSCRIBE', 'channel'))
            assert reply(sr) == [b'subscribe', b'channel', b':1']
            subscriber.sendall(frame('AUTH', TOKEN))
            # Redis rejects AUTH in RESP2 subscribed mode; knowing a token
            # must not make this rejected command count as authentication.
            assert reply(sr).startswith(b"-ERR Can't execute 'auth'")
            connection.sendall(frame('HELLO', '3', 'AUTH', 'default', 'wrong-token-12345'))
            assert reply(reader).startswith(b'-WRONGPASS')
            connection.sendall(frame('HELLO', '3', 'AUTH', 'default', TOKEN, 'SETNAME', 'application'))
            hello = reply(reader)
            assert hello[hello.index(b'proto')+1] == b':3'
            payload = bytes(range(256))*4096
            requests = frame('SET', 'binary', payload)+frame('GET', 'binary')
            for offset in range(0, len(requests), 1379): connection.sendall(requests[offset:offset+1379])
            assert reply(reader) == b'+OK'; assert reply(reader) == payload
            connection.sendall(b'AUTH "'+TOKEN.encode()+b'"\r\nPING\r\n')
            assert reply(reader) == b'+OK'; assert reply(reader) == b'+PONG'
            update(api, TOKEN, 'SET'); ready(api)
            assert dr.readline() == b''  # A discarded AUTH never authenticated.
            assert sr.readline() == b''
            executed.sendall(frame('PING')); assert reply(er) == b'+PONG'
            executed.sendall(frame('SUBSCRIBE', 'channel'))
            assert reply(er) == [b'subscribe', b'channel', b':1']
            connection.sendall(frame('PUBLISH', 'channel', 'after-set')); assert reply(reader) == b':1'
            assert reply(er) == [b'message', b'channel', b'after-set']
        finally:
            for r in [dr, er, sr, reader]: r.close()
    api.delete_replication_group(ReplicationGroupId='replicated')


def test_rbac_to_optional_auth_and_back_preserves_data_and_private_replication(emulator):
    _, endpoint, database = emulator('--redis-server', str(runtime()), executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api = client(endpoint, 'elasticache'); users(api)
    create(api, NumCacheClusters=2, TransitEncryptionEnabled=True, UserGroupIds=['applications'])
    group = ready(api); writer = group['NodeGroups'][0]['PrimaryEndpoint']
    ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
    with login(writer, ca) as app:
        assert command(app, 'SET', 'app:key', 'preserved') == b'+OK'
        assert command(app, 'WAIT', '1', '5000') == b':1'
        failure('InvalidParameterValue', update, api=api, token=TOKEN, strategy='SET', RemoveUserGroups=True)
        assert ready(api)['UserGroupIds'] == ['applications']
        assert command(app, 'GET', 'app:key') == b'preserved'
        update(api, TOKEN, RemoveUserGroups=True); group = ready(api)
        assert group['UserGroupIds'] == [] and group['AuthTokenEnabled']
        closed(app)
    with connect(writer, ca) as anonymous:
        assert command(anonymous, 'GET', 'app:key') == b'preserved'
        update(api, TOKEN, 'SET'); ready(api); closed(anonymous)
    with connect(writer, ca) as authenticated:
        assert command(authenticated, 'AUTH', TOKEN) == b'+OK'
        assert command(authenticated, 'GET', 'app:key') == b'preserved'
        api.modify_replication_group(ReplicationGroupId='replicated', UserGroupIdsToAdd=['applications'], AuthTokenUpdateStrategy='DELETE', ApplyImmediately=True)
        group = ready(api); assert not group['AuthTokenEnabled']
        closed(authenticated)
    with login(writer, ca) as app:
        assert command(app, 'GET', 'app:key') == b'preserved'
        assert command(app, 'SET', 'app:key', 'after-rbac') == b'+OK'
        assert command(app, 'WAIT', '1', '5000') == b':1'
    api.delete_replication_group(ReplicationGroupId='replicated')
    api.delete_user_group(UserGroupId='applications'); api.delete_user(UserId='app'); api.delete_user(UserId='disabled')


@pytest.mark.parametrize('strategy', ['ROTATE', 'SET'])
def test_pending_optional_auth_change_recovers_after_interruption(emulator, strategy):
    binary = os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process, endpoint, database = emulator('--redis-server', str(runtime()), executable=binary)
    api = client(endpoint, 'elasticache')
    create(api, NumCacheClusters=2, TransitEncryptionEnabled=True)
    group = ready(api); writer = group['NodeGroups'][0]['PrimaryEndpoint']
    ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
    with connect(writer, ca) as connection:
        assert command(connection, 'SET', 'durable', 'preserved') == b'+OK'
        assert command(connection, 'WAIT', '1', '5000') == b':1'
    if strategy == 'SET': update(api, TOKEN); ready(api)
    with sqlite3.connect(database) as db:
        docs = [json.loads(row[0]) for row in db.execute("SELECT document FROM elasticache_resources WHERE kind='cluster'")]
    replica = next(doc for doc in docs if doc['CacheClusterId'] != primary(group))
    pid = int((database.with_suffix('.elasticache')/replica['Local']['Id']/'redis.pid').read_text())
    os.kill(pid, signal.SIGSTOP)
    try:
        assert update(api, TOKEN, strategy)['Status'] == 'modifying'
        process.kill(); process.wait(timeout=15)
    finally:
        try: os.kill(pid, signal.SIGCONT)
        except ProcessLookupError: pass
    emulator(executable=binary); group = ready(api)
    if strategy == 'ROTATE': optional(group, ca, [TOKEN])
    else: check(group, ca, [TOKEN], [NEW_TOKEN])
    api.delete_replication_group(ReplicationGroupId='replicated')


def test_older_native_tls_listener_migrates_and_optional_state_survives_scale_and_restart(emulator):
    binary = os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process, endpoint, database = emulator('--redis-server', str(runtime()), executable=binary)
    api = client(endpoint, 'elasticache')
    create(api, NumCacheClusters=2, TransitEncryptionEnabled=True)
    group = ready(api); writer = group['NodeGroups'][0]['PrimaryEndpoint']
    ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
    with connect(writer, ca) as connection:
        assert command(connection, 'SET', 'durable', 'preserved') == b'+OK'
        assert command(connection, 'WAIT', '1', '5000') == b':1'
    process.kill(); process.wait(timeout=15)
    # Earlier releases used the native TLS listener directly at the public port.
    with sqlite3.connect(database) as db:
        for name, value in db.execute("SELECT name,document FROM elasticache_resources WHERE kind='cluster'").fetchall():
            doc = json.loads(value); doc['Local'].pop('Transport')
            db.execute("UPDATE elasticache_resources SET document=? WHERE kind='cluster' AND name=?", [json.dumps(doc), name])
    process, _, _ = emulator(executable=binary); ready(api)
    original = pids(database)
    with connect(writer, ca) as old:
        assert command(old, 'GET', 'durable') == b'preserved'
        update(api, TOKEN); group = ready(api)
        # Handoff of legacy native TLS needs a one-time reconnect; Redis stays up.
        closed(old)
    assert pids(database) == original
    optional(group, ca, [TOKEN])
    api.increase_replica_count(ReplicationGroupId='replicated', NewReplicaCount=2, ApplyImmediately=True)
    optional(ready(api), ca, [TOKEN])
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    group = ready(api); optional(group, ca, [TOKEN])
    with connect(writer, ca) as connection:
        assert command(connection, 'AUTH', TOKEN) == b'+OK'
        assert command(connection, 'SET', 'durable', 'preserved') == b'+OK'
        assert command(connection, 'WAIT', '2', '5000') == b':2'
    update(api, TOKEN, 'SET'); check(ready(api), ca, [TOKEN], [NEW_TOKEN])
    api.delete_replication_group(ReplicationGroupId='replicated')
