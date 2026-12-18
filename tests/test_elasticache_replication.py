import json
import os
import signal
import sqlite3
import subprocess
import time

import pytest
from botocore.exceptions import ClientError
from test_elasticache import runtime, redis, create as cluster, describe as cache
from test_sns import client


def create(api, name='replicated', **kwargs):
    request = dict(ReplicationGroupId=name, ReplicationGroupDescription='Application cache', Engine='redis', EngineVersion='7.0', CacheNodeType='cache.t3.micro', NumCacheClusters=3, AutomaticFailoverEnabled=True, MultiAZEnabled=True, AtRestEncryptionEnabled=False, TransitEncryptionEnabled=False, SnapshotRetentionLimit=0)
    request.update(kwargs)
    return api.create_replication_group(**request)['ReplicationGroup']


def describe(api, name='replicated'):
    return api.describe_replication_groups(ReplicationGroupId=name)['ReplicationGroups'][0]


def primary(group):
    return next(member['CacheClusterId'] for member in group['NodeGroups'][0]['NodeGroupMembers'] if member['CurrentRole'] == 'primary')


def ready(api, name='replicated', previous=None):
    deadline = time.monotonic() + 30
    while True:
        group = describe(api, name)
        if group['Status'] == 'available' and (previous is None or primary(group) != previous):
            return group
        assert time.monotonic() < deadline, group
        time.sleep(.1)


def write_and_replicate(endpoint, value, replicas=2):
    result = subprocess.run([str(runtime().with_name('redis-cli')), '--raw', '-h', endpoint['Address'], '-p', str(endpoint['Port'])], input=f'SET durable {value}\nWAIT {replicas} 5000\n'.encode(), capture_output=True, timeout=10)
    assert result.returncode == 0, result.stdout + result.stderr
    assert result.stdout.splitlines() == [b'OK', str(replicas).encode()], result.stdout


def kill_node(database, name):
    with sqlite3.connect(database) as db:
        local = json.loads(db.execute("SELECT document FROM elasticache_resources WHERE kind='cluster' AND name=?", [name]).fetchone()[0])['Local']['Id']
    pid = int((database.with_suffix('.elasticache') / local / 'redis.pid').read_text())
    os.kill(pid, signal.SIGKILL)


def test_elasticache_real_replication_stable_endpoints_and_failover(emulator):
    process, endpoint, database = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    create(api, Tags=[{'Key': 'team', 'Value': 'cache'}])
    group = ready(api)
    writer, reader = [group['NodeGroups'][0][key] for key in ('PrimaryEndpoint', 'ReaderEndpoint')]
    assert group['AutomaticFailover'] == 'enabled' and group['MultiAZ'] == 'enabled'
    assert len(group['MemberClusters']) == 3
    assert api.describe_cache_clusters(ShowCacheClustersNotInReplicationGroups=True)['CacheClusters'] == []
    write_and_replicate(writer, 'before-failover')
    for member in group['NodeGroups'][0]['NodeGroupMembers']:
        assert redis(member['ReadEndpoint'], 'GET', 'durable') == b'before-failover'
    assert redis(reader, 'GET', 'durable') == b'before-failover'
    assert redis(reader, 'SET', 'forbidden', 'value').startswith(b'READONLY')
    processes = set()
    for _ in range(4):
        lines = redis(reader, 'INFO', 'server').splitlines()
        processes.add(next(line for line in lines if line.startswith(b'process_id:')))
    assert len(processes) == 2
    first_member = group['MemberClusters'][0]
    api.add_tags_to_resource(ResourceName=cache(api, first_member)['ARN'], Tags=[{'Key': 'member', 'Value': 'retained'}])
    api.add_tags_to_resource(ResourceName=group['ARN'], Tags=[{'Key': 'team', 'Value': 'updated'}])
    for name in group['MemberClusters']:
        expected = {'team': 'updated', **({'member': 'retained'} if name == first_member else {})}
        assert {t['Key']: t['Value'] for t in api.list_tags_for_resource(ResourceName=cache(api, name)['ARN'])['TagList']} == expected
        with pytest.raises(ClientError, match='InvalidCacheClusterState'):
            api.delete_cache_cluster(CacheClusterId=name)
    previous = primary(group)
    api.test_failover(ReplicationGroupId='replicated', NodeGroupId='0001')
    group = ready(api, previous=previous)
    assert group['NodeGroups'][0]['PrimaryEndpoint'] == writer
    assert group['NodeGroups'][0]['ReaderEndpoint'] == reader
    write_and_replicate(writer, 'after-manual-failover')
    previous = primary(group)
    kill_node(database, previous)
    group = ready(api, previous=previous)
    assert redis(writer, 'GET', 'durable') == b'after-manual-failover'
    write_and_replicate(writer, 'after-process-failure')
    saved_primary = primary(group)
    process.kill(); process.wait(timeout=10)
    emulator()
    group = ready(api)
    assert primary(group) == saved_primary
    assert group['NodeGroups'][0]['PrimaryEndpoint'] == writer
    assert group['NodeGroups'][0]['ReaderEndpoint'] == reader
    assert redis(writer, 'GET', 'durable') == b'after-process-failure'
    assert redis(reader, 'GET', 'durable') == b'after-process-failure'
    api.delete_replication_group(ReplicationGroupId='replicated')
    assert api.describe_replication_groups()['ReplicationGroups'] == []
    assert api.describe_cache_clusters()['CacheClusters'] == []
    assert list(database.with_suffix('.elasticache').iterdir()) == []


def test_elasticache_replication_validation_is_atomic_and_scoped(emulator):
    _, endpoint, _ = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    for values in [{'NumCacheClusters': 1}, {'MultiAZEnabled': True, 'AutomaticFailoverEnabled': False}, {'ClusterMode': 'enabled'}, {'TransitEncryptionEnabled': True, 'TransitEncryptionMode': 'unknown'}, {'NumCacheClusters': 7}, {'PreferredCacheClusterAZs': ['us-east-1a']}, {'PreferredCacheClusterAZs': ['us-east-1a'] * 3}]:
        with pytest.raises(ClientError):
            create(api, **values)
        assert api.describe_replication_groups()['ReplicationGroups'] == []
        assert api.describe_cache_clusters()['CacheClusters'] == []
    cluster(api, 'replicated-002')
    with pytest.raises(ClientError, match='CacheClusterAlreadyExists'):
        create(api)
    assert [c['CacheClusterId'] for c in api.describe_cache_clusters()['CacheClusters']] == ['replicated-002']
    api.delete_cache_cluster(CacheClusterId='replicated-002')
    create(api, NumCacheClusters=1, AutomaticFailoverEnabled=False, MultiAZEnabled=False)
    group = ready(api)
    assert redis(group['NodeGroups'][0]['ReaderEndpoint'], 'PING') == b'PONG'
    for other in [client(endpoint, 'elasticache', account='111222333444'), client(endpoint, 'elasticache', region='eu-west-1')]:
        assert other.describe_replication_groups()['ReplicationGroups'] == []
        with pytest.raises(ClientError):
            other.delete_replication_group(ReplicationGroupId='replicated')
    with pytest.raises(ClientError):
        api.modify_replication_group(ReplicationGroupId='replicated', ReplicationGroupDescription='must roll back', AutomaticFailoverEnabled=True, ApplyImmediately=True)
    assert describe(api)['Description'] == 'Application cache'
    with pytest.raises(ClientError):
        api.test_failover(ReplicationGroupId='replicated', NodeGroupId='0001')
    api.delete_replication_group(ReplicationGroupId='replicated')


def test_elasticache_replication_parameters_and_unrelated_stalled_group(emulator):
    _, endpoint, _ = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    api.create_cache_parameter_group(CacheParameterGroupName='app', CacheParameterGroupFamily='redis7', Description='Application')
    api.create_cache_parameter_group(CacheParameterGroupName='blocked', CacheParameterGroupFamily='redis7', Description='Blocked')
    create(api, 'a-stalled', NumCacheClusters=1, AutomaticFailoverEnabled=False, MultiAZEnabled=False, CacheParameterGroupName='blocked')
    stalled = ready(api, 'a-stalled')['NodeGroups'][0]['PrimaryEndpoint']
    assert redis(stalled, 'CLIENT', 'PAUSE', '30000', 'ALL') == b'OK'
    api.modify_cache_parameter_group(CacheParameterGroupName='blocked', ParameterNameValues=[{'ParameterName': 'timeout', 'ParameterValue': '30'}])
    assert cache(api, 'a-stalled-001')['CacheParameterGroup']['ParameterApplyStatus'] == 'applying'
    create(api, 'b-healthy', NumCacheClusters=2, CacheParameterGroupName='app')
    group = ready(api, 'b-healthy')
    inputs = {
        'DescribeCacheParameters': {'CacheParameterGroupName': 'blocked'},
        'DescribeEngineDefaultParameters': {'CacheParameterGroupFamily': 'redis7'},
        'ListAllowedNodeTypeModifications': {'ReplicationGroupId': 'b-healthy'},
        'ListTagsForResource': {'ResourceName': group['ARN']},
    }
    started = time.monotonic()
    for method, action in api.meta.method_to_api_mapping.items():
        if action.startswith(('Describe', 'List')):
            result = getattr(api, method)(**inputs.get(action, {}))
            if action == 'DescribeCacheClusters':
                assert len(result['CacheClusters']) == 3
            if action == 'DescribeReplicationGroups':
                assert len(result['ReplicationGroups']) == 2
    elapsed = time.monotonic() - started
    assert elapsed < 1.5, f'Metadata batch blocked for {elapsed:.3f}s'
    time.sleep(1.2)
    started = time.monotonic()
    api.modify_cache_parameter_group(CacheParameterGroupName='app', ParameterNameValues=[{'ParameterName': 'timeout', 'ParameterValue': '40'}])
    api.modify_replication_group(ReplicationGroupId='b-healthy', ReplicationGroupDescription='Updated', ApplyImmediately=True)
    api.add_tags_to_resource(ResourceName=group['ARN'], Tags=[{'Key': 'team', 'Value': 'healthy'}])
    elapsed = time.monotonic() - started
    assert elapsed < 1.5, f'Healthy write batch blocked for {elapsed:.3f}s'
    for member in group['NodeGroups'][0]['NodeGroupMembers']:
        assert redis(member['ReadEndpoint'], 'CONFIG', 'GET', 'timeout') == b'timeout\n40'
    assert describe(api, 'b-healthy')['Description'] == 'Updated'
    assert api.list_tags_for_resource(ResourceName=group['ARN'])['TagList'] == [{'Key': 'team', 'Value': 'healthy'}]
    api.delete_replication_group(ReplicationGroupId='b-healthy')
    assert cache(api, 'a-stalled-001')['CacheParameterGroup']['ParameterApplyStatus'] == 'applying'
    deadline = time.monotonic() + 30
    while cache(api, 'a-stalled-001')['CacheParameterGroup']['ParameterApplyStatus'] != 'in-sync':
        assert time.monotonic() < deadline
        time.sleep(.1)
    assert redis(stalled, 'CONFIG', 'GET', 'timeout') == b'timeout\n30'
    ready(api, 'a-stalled')
    api.delete_replication_group(ReplicationGroupId='a-stalled')
    api.delete_cache_parameter_group(CacheParameterGroupName='blocked')
    api.delete_cache_parameter_group(CacheParameterGroupName='app')


def test_elasticache_replication_recovers_saved_promotion_and_deletion(emulator):
    process, endpoint, database = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    create(api, NumCacheClusters=2)
    group = ready(api)
    writer = group['NodeGroups'][0]['PrimaryEndpoint']
    write_and_replicate(writer, 'promotion-checkpoint', replicas=1)
    previous = primary(group)
    selected = next(name for name in group['MemberClusters'] if name != previous)
    process.terminate(); process.wait(timeout=20)
    # Reproduce the durable checkpoint between choosing a primary and changing native roles.
    with sqlite3.connect(database) as db:
        document = json.loads(db.execute("SELECT document FROM elasticache_resources WHERE kind='replicationgroup'").fetchone()[0])
        document['Local']['Primary'] = selected
        document['Local']['PreviousPrimary'] = previous
        document['Status'] = 'modifying'
        db.execute("UPDATE elasticache_resources SET document=? WHERE kind='replicationgroup'", [json.dumps(document)])
    process, _, _ = emulator()
    group = ready(api)
    assert primary(group) == selected
    assert group['NodeGroups'][0]['PrimaryEndpoint'] == writer
    assert redis(writer, 'GET', 'durable') == b'promotion-checkpoint'
    for member in group['NodeGroups'][0]['NodeGroupMembers']:
        role = b'role:master' if member['CacheClusterId'] == selected else b'role:slave'
        assert role in redis(member['ReadEndpoint'], 'INFO', 'replication').splitlines()
    process.terminate(); process.wait(timeout=20)
    # Reproduce deletion committed before child-process/data cleanup.
    with sqlite3.connect(database) as db:
        db.execute("UPDATE elasticache_resources SET document=json_set(document,'$.Status','deleting') WHERE kind='replicationgroup'")
        db.execute("UPDATE elasticache_resources SET document=json_set(document,'$.CacheClusterStatus','deleting') WHERE kind='cluster'")
    emulator()
    assert api.describe_replication_groups()['ReplicationGroups'] == []
    assert api.describe_cache_clusters()['CacheClusters'] == []
    assert list(database.with_suffix('.elasticache').iterdir()) == []


def test_elasticache_replication_restarts_failed_nodes_without_unrequested_promotion(emulator):
    _, endpoint, database = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    create(api, NumCacheClusters=2, AutomaticFailoverEnabled=False, MultiAZEnabled=False)
    group = ready(api)
    original = primary(group)
    writer = group['NodeGroups'][0]['PrimaryEndpoint']
    write_and_replicate(writer, 'repair', replicas=1)
    for selected in [name for name in group['MemberClusters'] if name != original] + [original]:
        with sqlite3.connect(database) as db:
            local = json.loads(db.execute("SELECT document FROM elasticache_resources WHERE kind='cluster' AND name=?", [selected]).fetchone()[0])['Local']['Id']
        path = database.with_suffix('.elasticache') / local / 'redis.pid'
        before = path.read_text()
        kill_node(database, selected)
        deadline = time.monotonic() + 20
        while not path.exists() or path.read_text() == before:
            assert time.monotonic() < deadline
            time.sleep(.1)
        group = ready(api)
        assert primary(group) == original
        assert redis(writer, 'GET', 'durable') == b'repair'
    api.delete_replication_group(ReplicationGroupId='replicated')


def test_elasticache_replication_survives_service_module_switching(emulator):
    cache_binary = os.environ.get('AWS_MOCK_TEST_ELASTICACHE_ONLY')
    s3_binary = os.environ.get('AWS_MOCK_TEST_S3_BINARY')
    if not cache_binary or not s3_binary:
        pytest.skip('Set AWS_MOCK_TEST_ELASTICACHE_ONLY and AWS_MOCK_TEST_S3_BINARY')
    process, endpoint, database = emulator('--redis-server', str(runtime()), executable=cache_binary)
    api = client(endpoint, 'elasticache')
    create(api, NumCacheClusters=2)
    group = ready(api)
    writer = group['NodeGroups'][0]['PrimaryEndpoint']
    write_and_replicate(writer, 'module-switch', replicas=1)
    with sqlite3.connect(database) as db:
        tables = [row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")]
        assert tables and all(name.startswith(('elasticache_', 'sqlite_')) or name in {'native_log_deliveries', 'discovered_credentials'} for name in tables)
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator('--endpoint', endpoint, executable=s3_binary)
    s3 = client(endpoint, 's3')
    s3.create_bucket(Bucket='replication-module-switch')
    s3.put_object(Bucket='replication-module-switch', Key='state', Body=b'object')
    process.terminate(); process.wait(timeout=20)
    emulator('--redis-server', str(runtime()))
    group = ready(api)
    assert group['NodeGroups'][0]['PrimaryEndpoint'] == writer
    assert redis(writer, 'GET', 'durable') == b'module-switch'
    assert redis(group['NodeGroups'][0]['ReaderEndpoint'], 'GET', 'durable') == b'module-switch'
    assert s3.get_object(Bucket='replication-module-switch', Key='state')['Body'].read() == b'object'
    api.delete_replication_group(ReplicationGroupId='replicated')


def test_elasticache_replication_failed_creation_stops_partial_native_group(emulator, tmp_path):
    import socket
    wrapper = tmp_path / 'fail-replicas.py'
    wrapper.write_text('#!/usr/bin/env python3\nimport os, sys\nfrom pathlib import Path\n' + f'executable={str(runtime())!r}\n' + 'if len(sys.argv)>1 and sys.argv[1]!="--version" and "replicaof " in Path(sys.argv[1]).read_text():\n sys.exit(1)\nos.execv(executable,[executable,*sys.argv[1:]])\n')
    wrapper.chmod(0o755)
    process, endpoint, database = emulator('--redis-server', str(wrapper))
    api = client(endpoint, 'elasticache')
    create(api, 'healthy', NumCacheClusters=1, AutomaticFailoverEnabled=False, MultiAZEnabled=False)
    healthy = ready(api, 'healthy')['NodeGroups'][0]['PrimaryEndpoint']
    assert redis(healthy, 'SET', 'kept', 'alive') == b'OK'
    with pytest.raises(ClientError, match='CacheRuntimeError'):
        create(api, NumCacheClusters=2)
    assert describe(api)['Status'] == 'create-failed'
    try:
        assert redis(healthy, 'GET', 'kept') == b'alive'
        for node in api.describe_cache_clusters(ShowCacheNodeInfo=True)['CacheClusters']:
            if node.get('ReplicationGroupId') != 'replicated':
                continue
            address = node['CacheNodes'][0]['Endpoint']
            with socket.socket() as connection:
                connection.settimeout(1)
                assert connection.connect_ex((address['Address'], address['Port'])) != 0
            assert node['CacheClusterStatus'] == 'failed'
        process.terminate(); process.wait(timeout=20); emulator()
        assert describe(api)['Status'] == 'create-failed'
        assert redis(healthy, 'GET', 'kept') == b'alive'
        for node in api.describe_cache_clusters(ShowCacheNodeInfo=True)['CacheClusters']:
            if node.get('ReplicationGroupId') != 'replicated':
                continue
            address = node['CacheNodes'][0]['Endpoint']
            with socket.socket() as connection:
                connection.settimeout(1)
                assert connection.connect_ex((address['Address'], address['Port'])) != 0
    finally:
        api.delete_replication_group(ReplicationGroupId='replicated')
        api.delete_replication_group(ReplicationGroupId='healthy')
    assert list(database.with_suffix('.elasticache').iterdir()) == []
