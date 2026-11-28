import os

from test_elasticache import runtime, redis
from test_elasticache_replication import create, ready, primary, write_and_replicate
from test_sns import client


def test_native_replica_scaling_preserves_data_primary_and_endpoints(emulator):
    binary = os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process, endpoint, database = emulator('--redis-server', str(runtime()), executable=binary)
    api = client(endpoint, 'elasticache')
    create(api, NumCacheClusters=2)
    group = ready(api)
    original = set(group['MemberClusters'])
    writer, reader = [group['NodeGroups'][0][key] for key in ('PrimaryEndpoint', 'ReaderEndpoint')]
    original_primary = primary(group)
    write_and_replicate(writer, 'before-scaling', replicas=1)
    import socket
    with socket.create_connection((writer['Address'], writer['Port']), timeout=5) as connection:
        connection.sendall(b'*1\r\n$4\r\nPING\r\n')
        assert connection.recv(64) == b'+PONG\r\n'
        api.increase_replica_count(ReplicationGroupId='replicated', NewReplicaCount=3, ApplyImmediately=True)
        group = ready(api)
        assert len(group['MemberClusters']) == 4 and original <= set(group['MemberClusters'])
        assert primary(group) == original_primary
        assert group['NodeGroups'][0]['PrimaryEndpoint'] == writer and group['NodeGroups'][0]['ReaderEndpoint'] == reader
        write_and_replicate(writer, 'after-increase', replicas=3)
        for member in group['NodeGroups'][0]['NodeGroupMembers']:
            assert redis(member['ReadEndpoint'], 'GET', 'durable') == b'after-increase'
        api.decrease_replica_count(ReplicationGroupId='replicated', NewReplicaCount=1, ApplyImmediately=True)
        group = ready(api)
        assert len(group['MemberClusters']) == 2 and primary(group) == original_primary
        write_and_replicate(writer, 'after-decrease', replicas=1)
        assert redis(reader, 'GET', 'durable') == b'after-decrease'
        connection.sendall(b'*1\r\n$4\r\nPING\r\n')
        assert connection.recv(64) == b'+PONG\r\n'
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    group = ready(api)
    assert len(group['MemberClusters']) == 2 and primary(group) == original_primary
    assert group['NodeGroups'][0]['PrimaryEndpoint'] == writer and group['NodeGroups'][0]['ReaderEndpoint'] == reader
    assert redis(reader, 'GET', 'durable') == b'after-decrease'
    api.delete_replication_group(ReplicationGroupId='replicated')
    assert not api.describe_cache_clusters()['CacheClusters']
    assert not list(database.with_suffix('.elasticache').iterdir())


def test_scaling_after_failover_and_explicit_removal_to_zero(emulator):
    from test_elasticache_replication import kill_node
    _, endpoint, database = emulator('--redis-server', str(runtime()), executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api = client(endpoint, 'elasticache')
    api.create_cache_parameter_group(CacheParameterGroupName='settings', CacheParameterGroupFamily='redis7', Description='Replica settings')
    api.modify_cache_parameter_group(CacheParameterGroupName='settings', ParameterNameValues=[{'ParameterName': 'timeout', 'ParameterValue': '45'}])
    create(api, NumCacheClusters=2, MultiAZEnabled=False, CacheParameterGroupName='settings', Tags=[{'Key': 'team', 'Value': 'cache'}])
    group = ready(api)
    writer = group['NodeGroups'][0]['PrimaryEndpoint']
    old_primary = primary(group)
    write_and_replicate(writer, 'before-promotion', replicas=1)
    api.test_failover(ReplicationGroupId='replicated', NodeGroupId='0001')
    group = ready(api, previous=old_primary)
    selected = primary(group)
    api.increase_replica_count(ReplicationGroupId='replicated', ApplyImmediately=True,
        ReplicaConfiguration=[{'NodeGroupId': '0001', 'NewReplicaCount': 3, 'PreferredAvailabilityZones': ['us-east-1a', 'us-east-1b', 'us-east-1a', 'us-east-1b']}])
    group = ready(api)
    assert primary(group) == selected
    assert [m['PreferredAvailabilityZone'] for m in group['NodeGroups'][0]['NodeGroupMembers'][-2:]] == ['us-east-1a', 'us-east-1b']
    write_and_replicate(writer, 'new-replicas', replicas=3)
    for member in group['NodeGroups'][0]['NodeGroupMembers']:
        assert redis(member['ReadEndpoint'], 'GET', 'durable') == b'new-replicas'
        assert redis(member['ReadEndpoint'], 'CONFIG', 'GET', 'timeout') == b'timeout\n45'
        cache = api.describe_cache_clusters(CacheClusterId=member['CacheClusterId'])['CacheClusters'][0]
        assert api.list_tags_for_resource(ResourceName=cache['ARN'])['TagList'] == [{'Key': 'team', 'Value': 'cache'}]
    api.decrease_replica_count(ReplicationGroupId='replicated', ReplicasToRemove=[old_primary], NewReplicaCount=1, ApplyImmediately=True)
    group = ready(api)
    assert old_primary not in group['MemberClusters'] and len(group['MemberClusters']) == 2
    zone = next(m['PreferredAvailabilityZone'] for m in group['NodeGroups'][0]['NodeGroupMembers'] if m['CacheClusterId'] == selected)
    api.decrease_replica_count(ReplicationGroupId='replicated', ReplicaConfiguration=[{'NodeGroupId': '0001', 'NewReplicaCount': 0, 'PreferredAvailabilityZones': [zone]}], ApplyImmediately=True)
    group = ready(api)
    assert group['MemberClusters'] == [selected]
    assert redis(group['NodeGroups'][0]['ReaderEndpoint'], 'SET', 'alone', 'value') == b'OK'
    # No promotion is possible with zero replicas; a failed primary restarts in place.
    kill_node(database, selected)
    import time
    deadline = time.monotonic()+20
    while True:
        try:
            if redis(writer, 'GET', 'durable') == b'new-replicas': break
        except AssertionError: pass
        assert time.monotonic() < deadline
        time.sleep(.1)
    assert primary(ready(api)) == selected
    api.modify_replication_group(ReplicationGroupId='replicated', ReplicationGroupDescription='Single primary', ApplyImmediately=True)
    api.increase_replica_count(ReplicationGroupId='replicated', NewReplicaCount=1, ApplyImmediately=True)
    group = ready(api)
    assert primary(group) == selected and len(group['MemberClusters']) == 2
    write_and_replicate(writer, 'grown-again', replicas=1)
    api.delete_replication_group(ReplicationGroupId='replicated')
    api.delete_cache_parameter_group(CacheParameterGroupName='settings')
    assert not list(database.with_suffix('.elasticache').iterdir())


def test_invalid_and_failed_membership_changes_preserve_running_nodes(emulator):
    import sqlite3
    from test_ec2_acls import failure
    from test_elasticache_replication import describe
    _, endpoint, database = emulator('--redis-server', str(runtime()), executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api = client(endpoint, 'elasticache')
    create(api, NumCacheClusters=2)
    original = ready(api)
    writer = original['NodeGroups'][0]['PrimaryEndpoint']
    write_and_replicate(writer, 'unchanged', replicas=1)
    for operation, fields in [
        (api.increase_replica_count, {'NewReplicaCount': 1}),
        (api.increase_replica_count, {'NewReplicaCount': 6}),
        (api.increase_replica_count, {'NewReplicaCount': 2, 'ApplyImmediately': False}),
        (api.increase_replica_count, {'NewReplicaCount': 2, 'ReplicaConfiguration': [{'NodeGroupId': '0001', 'NewReplicaCount': 2}]}),
        (api.increase_replica_count, {'ReplicaConfiguration': [{'NodeGroupId': '0001', 'NewReplicaCount': 3, 'PreferredAvailabilityZones': ['us-east-1a']}]}),
        (api.increase_replica_count, {'ReplicaConfiguration': [{'NodeGroupId': '0001', 'NewReplicaCount': 2, 'PreferredAvailabilityZones': ['us-east-1a', 'us-east-1b', 'eu-west-1a']}]}),
        (api.decrease_replica_count, {'NewReplicaCount': 0}),
        (api.decrease_replica_count, {'ReplicasToRemove': [primary(original)]}),
        (api.decrease_replica_count, {'ReplicasToRemove': ['missing']}),
    ]:
        failure('InvalidParameterValue', operation, **dict(dict(ReplicationGroupId='replicated', ApplyImmediately=True), **fields))
        assert describe(api) == original
    for other in [client(endpoint, 'elasticache', account='999999999999'), client(endpoint, 'elasticache', region='eu-west-1')]:
        failure('ReplicationGroupNotFoundFault', other.increase_replica_count, ReplicationGroupId='replicated', NewReplicaCount=2, ApplyImmediately=True)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_members BEFORE UPDATE ON elasticache_resources WHEN NEW.kind='replicationgroup' AND json_array_length(NEW.document,'$.MemberClusters') != json_array_length(OLD.document,'$.MemberClusters') BEGIN SELECT RAISE(FAIL,'membership failed'); END")
    failure('InternalError', api.increase_replica_count, ReplicationGroupId='replicated', NewReplicaCount=3, ApplyImmediately=True)
    assert describe(api) == original
    assert {c['CacheClusterId'] for c in api.describe_cache_clusters()['CacheClusters']} == set(original['MemberClusters'])
    write_and_replicate(writer, 'still-running', replicas=1)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_members')
    api.delete_replication_group(ReplicationGroupId='replicated')


def test_scaling_resumes_after_failed_runtime_checkpoint_and_removal(emulator):
    import sqlite3
    from test_ec2_acls import failure
    from test_elasticache_replication import describe
    binary = os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process, endpoint, database = emulator('--redis-server', str(runtime()), executable=binary)
    api = client(endpoint, 'elasticache')
    create(api, NumCacheClusters=2)
    group = ready(api)
    writer = group['NodeGroups'][0]['PrimaryEndpoint']
    write_and_replicate(writer, 'checkpoint-data', replicas=1)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_started BEFORE UPDATE ON elasticache_resources WHEN NEW.kind='cluster' AND NEW.name='replicated-003' AND json_extract(NEW.document,'$.CacheClusterStatus')='available' BEGIN SELECT RAISE(FAIL,'started checkpoint failed'); END")
    failure('InternalError', api.increase_replica_count, ReplicationGroupId='replicated', NewReplicaCount=2, ApplyImmediately=True)
    assert describe(api)['Status'] == 'modifying'
    failure('InvalidReplicationGroupState', api.increase_replica_count, ReplicationGroupId='replicated', NewReplicaCount=3, ApplyImmediately=True)
    assert redis(writer, 'GET', 'durable') == b'checkpoint-data'
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_started')
    process, _, _ = emulator(executable=binary)
    group = ready(api)
    assert len(group['MemberClusters']) == 3
    write_and_replicate(writer, 'recovered-increase', replicas=2)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_removed BEFORE DELETE ON elasticache_resources WHEN OLD.kind='cluster' AND OLD.name='replicated-003' BEGIN SELECT RAISE(FAIL,'removal checkpoint failed'); END")
    failure('InternalError', api.decrease_replica_count, ReplicationGroupId='replicated', ReplicasToRemove=['replicated-003'], ApplyImmediately=True)
    assert describe(api)['Status'] == 'modifying'
    assert redis(writer, 'GET', 'durable') == b'recovered-increase'
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_removed')
    emulator(executable=binary)
    group = ready(api)
    assert group['MemberClusters'] == ['replicated-001', 'replicated-002']
    write_and_replicate(writer, 'recovered-decrease', replicas=1)
    assert len(list(database.with_suffix('.elasticache').iterdir())) == 2
    api.delete_replication_group(ReplicationGroupId='replicated')
    assert not list(database.with_suffix('.elasticache').iterdir())


def test_new_replica_startup_retries_without_losing_primary_after_restart(emulator, tmp_path):
    import json
    import sqlite3
    import sys
    binary = os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    wrapper, blocked, allowed = [tmp_path/name for name in ['redis-wrapper', 'blocked', 'allowed.json']]
    wrapper.write_text(f'''#!{sys.executable}
import json,os,sys
from pathlib import Path
if sys.argv[1:] != ['--version'] and Path({str(blocked)!r}).exists():
    if Path(sys.argv[1]).parent.name not in json.loads(Path({str(allowed)!r}).read_text()):
        sys.exit(1)
os.execv({str(runtime())!r}, [{str(runtime())!r}, *sys.argv[1:]])
''')
    wrapper.chmod(0o755)
    process, endpoint, database = emulator('--redis-server', str(wrapper), executable=binary)
    api = client(endpoint, 'elasticache')
    create(api, NumCacheClusters=2)
    group = ready(api)
    writer, reader = [group['NodeGroups'][0][key] for key in ['PrimaryEndpoint', 'ReaderEndpoint']]
    write_and_replicate(writer, 'startup-retry', replicas=1)
    with sqlite3.connect(database) as db:
        allowed.write_text(json.dumps([json.loads(row[0])['Local']['Id'] for row in db.execute("SELECT document FROM elasticache_resources WHERE kind='cluster'")]))
    blocked.touch()
    pending = api.increase_replica_count(ReplicationGroupId='replicated', NewReplicaCount=2, ApplyImmediately=True)['ReplicationGroup']
    assert pending['Status'] == 'modifying'
    members = pending['MemberClusters']
    assert len(members) == 3
    assert redis(writer, 'GET', 'durable') == b'startup-retry'
    assert redis(reader, 'GET', 'durable') == b'startup-retry'
    process.kill(); process.wait(timeout=15)
    emulator(executable=binary)
    from test_elasticache_replication import describe
    assert describe(api)['Status'] == 'modifying'
    # Existing nodes can recover while the new replica's executable still fails.
    assert redis(writer, 'GET', 'durable') == b'startup-retry'
    blocked.unlink()
    group = ready(api)
    assert group['MemberClusters'] == members
    write_and_replicate(writer, 'startup-recovered', replicas=2)
    blocked.touch()
    assert api.increase_replica_count(ReplicationGroupId='replicated', NewReplicaCount=3, ApplyImmediately=True)['ReplicationGroup']['Status'] == 'modifying'
    # Deletion cancels an admitted change whose new process cannot start.
    api.delete_replication_group(ReplicationGroupId='replicated')
    assert not list(database.with_suffix('.elasticache').iterdir())
