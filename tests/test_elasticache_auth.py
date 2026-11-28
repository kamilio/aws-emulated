import json
import os
import signal
import sqlite3

from test_elasticache import runtime
from test_elasticache_replication import create, ready, primary
from test_elasticache_tls import TOKEN, connect, command
from test_sns import client
from test_ec2_acls import failure

NEW_TOKEN = 'RotatedCachePassword-456!'
LAST_TOKEN = 'FinalCachePassword-789!'


def update(api, token, strategy='ROTATE', **extra):
    return api.modify_replication_group(ReplicationGroupId='replicated', AuthToken=token,
        AuthTokenUpdateStrategy=strategy, ApplyImmediately=True, **extra)['ReplicationGroup']


def check(group, ca, accepted, rejected=()):
    endpoints = [group['NodeGroups'][0][key] for key in ['PrimaryEndpoint', 'ReaderEndpoint']]
    endpoints += [member['ReadEndpoint'] for member in group['NodeGroups'][0]['NodeGroupMembers']]
    for endpoint in endpoints:
        for token in accepted:
            with connect(endpoint, ca) as connection:
                assert command(connection, 'AUTH', token) == b'+OK'
                assert command(connection, 'GET', 'durable') == b'preserved'
        for token in rejected:
            with connect(endpoint, ca) as connection:
                assert command(connection, 'AUTH', token).startswith(b'-WRONGPASS')
                assert command(connection, 'GET', 'durable').startswith(b'-NOAUTH')


def test_native_token_rotation_set_failover_scaling_and_restart(emulator):
    binary = os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    previous_binary = os.environ.get('AWS_MOCK_ELASTICACHE_PRE_AUTH_BINARY')
    process, endpoint, database = emulator('--redis-server', str(runtime()), executable=previous_binary or binary)
    api = client(endpoint, 'elasticache')
    create(api, NumCacheClusters=2, TransitEncryptionEnabled=True, AuthToken=TOKEN)
    group = ready(api)
    if previous_binary:
        process.kill(); process.wait(timeout=15)
        process, _, _ = emulator(executable=binary)
        group = ready(api)
    ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
    writer = group['NodeGroups'][0]['PrimaryEndpoint']
    with connect(writer, ca) as connection:
        assert command(connection, 'AUTH', TOKEN) == b'+OK'
        assert command(connection, 'SET', 'durable', 'preserved') == b'+OK'
        assert command(connection, 'WAIT', '1', '5000') == b':1'
        update(api, NEW_TOKEN)
        group = ready(api)
        # An already authenticated application connection survives rotation.
        assert command(connection, 'PING') == b'+PONG'
        check(group, ca, [TOKEN, NEW_TOKEN], ['wrong-password-123'])
        assert 'AuthTokenLastModifiedDate' in group
        assert NEW_TOKEN not in json.dumps(group, default=str)
        update(api, LAST_TOKEN)
        group = ready(api)
        check(group, ca, [NEW_TOKEN, LAST_TOKEN], [TOKEN])
        update(api, LAST_TOKEN, 'SET')
        group = ready(api)
        check(group, ca, [LAST_TOKEN], [TOKEN, NEW_TOKEN])
        assert command(connection, 'PING') == b'+PONG'
    api.increase_replica_count(ReplicationGroupId='replicated', NewReplicaCount=2, ApplyImmediately=True)
    group = ready(api)
    with connect(writer, ca) as connection:
        assert command(connection, 'AUTH', LAST_TOKEN) == b'+OK'
        assert command(connection, 'SET', 'durable', 'preserved') == b'+OK'
        assert command(connection, 'WAIT', '2', '5000') == b':2'
    previous = primary(group)
    api.test_failover(ReplicationGroupId='replicated', NodeGroupId='0001')
    group = ready(api, previous=previous)
    check(group, ca, [LAST_TOKEN], [NEW_TOKEN])
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    group = ready(api)
    assert group['NodeGroups'][0]['PrimaryEndpoint'] == writer
    check(group, ca, [LAST_TOKEN], [TOKEN, NEW_TOKEN])
    api.delete_replication_group(ReplicationGroupId='replicated')


def test_invalid_auth_updates_leave_tokens_and_metadata_unchanged(emulator):
    _, endpoint, database = emulator('--redis-server', str(runtime()), executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api = client(endpoint, 'elasticache')
    create(api, NumCacheClusters=2, TransitEncryptionEnabled=True, AuthToken=TOKEN)
    group = ready(api)
    ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
    writer = group['NodeGroups'][0]['PrimaryEndpoint']
    with connect(writer, ca) as connection:
        assert command(connection, 'AUTH', TOKEN) == b'+OK'
        assert command(connection, 'SET', 'durable', 'preserved') == b'+OK'
        assert command(connection, 'WAIT', '1', '5000') == b':1'
    for token, strategy in [('', 'ROTATE'), ('short', 'ROTATE'), ('x'*129, 'ROTATE'), ('x'*16+'@', 'ROTATE'), (NEW_TOKEN, 'INVALID'), (NEW_TOKEN, 'SET')]:
        failure('InvalidParameterValue', update, api=api, token=token, strategy=strategy, ReplicationGroupDescription='must roll back')
        assert ready(api)['Description'] == group['Description']
    failure('NotImplemented', update, api=api, token=NEW_TOKEN, strategy='DELETE')
    update(api, NEW_TOKEN)
    failure('InvalidParameterValue', update, api=api, token=TOKEN, strategy='SET')
    check(ready(api), ca, [TOKEN, NEW_TOKEN], [LAST_TOKEN])
    update(api, NEW_TOKEN, 'SET')
    update(api, NEW_TOKEN, 'SET')  # Idempotent retry after completion.
    update(api, NEW_TOKEN)  # Terraform import may resend the current token.
    check(ready(api), ca, [NEW_TOKEN], [TOKEN])
    api.delete_replication_group(ReplicationGroupId='replicated')


def test_pending_rotation_recovers_after_process_interruption(emulator):
    binary = os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process, endpoint, database = emulator('--redis-server', str(runtime()), executable=binary)
    api = client(endpoint, 'elasticache')
    create(api, NumCacheClusters=2, TransitEncryptionEnabled=True, AuthToken=TOKEN)
    group = ready(api)
    ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
    writer = group['NodeGroups'][0]['PrimaryEndpoint']
    with connect(writer, ca) as connection:
        assert command(connection, 'AUTH', TOKEN) == b'+OK'
        assert command(connection, 'SET', 'durable', 'preserved') == b'+OK'
        assert command(connection, 'WAIT', '1', '5000') == b':1'
    with sqlite3.connect(database) as db:
        docs = [json.loads(row[0]) for row in db.execute("SELECT document FROM elasticache_resources WHERE kind='cluster'")]
    replica = next(doc for doc in docs if doc['CacheClusterId'] != primary(group))
    pid = int((database.with_suffix('.elasticache')/replica['Local']['Id']/'redis.pid').read_text())
    os.kill(pid, signal.SIGSTOP)
    try:
        pending = update(api, NEW_TOKEN)
        assert pending['Status'] == 'modifying'
        # Mutation intent is durable even though one native node cannot respond.
        with sqlite3.connect(database) as db:
            assert all(json.loads(row[0])['Local']['AuthToken'] == NEW_TOKEN for row in db.execute("SELECT document FROM elasticache_resources WHERE kind='cluster'"))
        process.kill(); process.wait(timeout=15)
    finally:
        try: os.kill(pid, signal.SIGCONT)
        except ProcessLookupError: pass
    emulator(executable=binary)
    check(ready(api), ca, [TOKEN, NEW_TOKEN])
    update(api, NEW_TOKEN, 'SET')
    check(ready(api), ca, [NEW_TOKEN], [TOKEN])
    api.delete_replication_group(ReplicationGroupId='replicated')


def test_auth_requires_tls_and_optional_auth_migration_is_explicitly_rejected(emulator):
    _, endpoint, database = emulator('--redis-server', str(runtime()), executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api = client(endpoint, 'elasticache')
    for encrypted in [False, True]:
        create(api, NumCacheClusters=2, TransitEncryptionEnabled=encrypted)
        group = ready(api)
        failure('NotImplemented' if encrypted else 'InvalidParameterValue', update, api=api, token=TOKEN)
        assert ready(api)['AuthTokenEnabled'] is False
        if encrypted:
            ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
            with connect(group['NodeGroups'][0]['PrimaryEndpoint'], ca) as connection:
                assert command(connection, 'PING') == b'+PONG'
        api.delete_replication_group(ReplicationGroupId='replicated')


def test_auth_rejects_preferred_tls_without_changing_live_cache(emulator):
    from test_elasticache_transport import change, pids, assert_plaintext_closed
    _, endpoint, database = emulator('--redis-server', str(runtime()), executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api = client(endpoint, 'elasticache')
    create(api, NumCacheClusters=2, TransitEncryptionEnabled=True, AuthToken=TOKEN)
    group = ready(api)
    ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
    writer = group['NodeGroups'][0]['PrimaryEndpoint']
    original_pids = pids(database)
    with connect(writer, ca) as connection:
        assert command(connection, 'AUTH', TOKEN) == b'+OK'
        assert command(connection, 'SET', 'durable', 'preserved') == b'+OK'
        assert command(connection, 'WAIT', '1', '5000') == b':1'
        for values in [{}, dict(AuthToken=NEW_TOKEN, AuthTokenUpdateStrategy='ROTATE')]:
            failure('InvalidParameterValue', change, api=api, TransitEncryptionMode='preferred',
                    ReplicationGroupDescription='must roll back', **values)
            current = ready(api)
            assert current['Description'] == group['Description']
            assert current['TransitEncryptionMode'] == 'required'
            assert pids(database) == original_pids
            assert command(connection, 'GET', 'durable') == b'preserved'
            check(current, ca, [TOKEN], [NEW_TOKEN])
            assert_plaintext_closed(writer)
    api.delete_replication_group(ReplicationGroupId='replicated')
    create(api, NumCacheClusters=2, TransitEncryptionEnabled=True, TransitEncryptionMode='preferred')
    group = ready(api)
    failure('InvalidParameterValue', update, api=api, token=TOKEN,
            ReplicationGroupDescription='must roll back')
    current = ready(api)
    assert current['Description'] == group['Description']
    assert current['AuthTokenEnabled'] is False and current['TransitEncryptionMode'] == 'preferred'
    api.delete_replication_group(ReplicationGroupId='replicated')


def test_preferred_auth_state_from_older_build_can_be_repaired(emulator):
    from test_elasticache_transport import assert_plaintext_closed
    binary = os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process, endpoint, database = emulator('--redis-server', str(runtime()), executable=binary)
    api = client(endpoint, 'elasticache')
    create(api, NumCacheClusters=2, TransitEncryptionEnabled=True, TransitEncryptionMode='preferred')
    ready(api)
    process.kill(); process.wait(timeout=15)
    # Older releases accepted AUTH with preferred mode. Reproduce their durable
    # representation, including the transport ports allocated above.
    with sqlite3.connect(database) as db:
        for kind, name, value in db.execute("SELECT kind,name,document FROM elasticache_resources WHERE kind IN ('cluster','replicationgroup')").fetchall():
            doc = json.loads(value)
            doc['AuthTokenEnabled'] = True
            if kind == 'cluster': doc['Local']['AuthToken'] = TOKEN
            db.execute('UPDATE elasticache_resources SET document=? WHERE kind=? AND name=?', [json.dumps(doc), kind, name])
    emulator(executable=binary)
    group = ready(api)
    ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
    with connect(group['NodeGroups'][0]['PrimaryEndpoint'], ca) as connection:
        assert command(connection, 'AUTH', TOKEN) == b'+OK'
        assert command(connection, 'SET', 'durable', 'preserved') == b'+OK'
        assert command(connection, 'WAIT', '1', '5000') == b':1'
        failure('InvalidParameterValue', update, api=api, token=NEW_TOKEN)
        update(api, NEW_TOKEN, TransitEncryptionMode='required')
        group = ready(api)
        assert group['TransitEncryptionMode'] == 'required'
        assert command(connection, 'GET', 'durable') == b'preserved'
        check(group, ca, [TOKEN, NEW_TOKEN])
        assert_plaintext_closed(group['NodeGroups'][0]['PrimaryEndpoint'])
    api.delete_replication_group(ReplicationGroupId='replicated')
