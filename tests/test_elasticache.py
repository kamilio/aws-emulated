import os
import signal
import sqlite3
import subprocess
import time
from pathlib import Path

import pytest
from botocore.exceptions import ClientError
from test_sns import client


def runtime():
    server = Path(os.environ.get('AWS_MOCK_REDIS_SERVER', '.tools/redis/bin/redis-server')).resolve()
    if not server.is_file():
        pytest.skip('Install native Redis with scripts/install-redis.py')
    return server


def redis(node, *arguments, data=None):
    command = [str(runtime().with_name('redis-cli')), '--raw', '-h', node['Address'], '-p', str(node['Port'])]
    if data is not None:
        command.append('-x')
    result = subprocess.run([*command, *arguments], input=data, capture_output=True, timeout=10)
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout.removesuffix(b'\n')


def create(api, name='cache', **kwargs):
    return api.create_cache_cluster(CacheClusterId=name, CacheNodeType='cache.t3.micro', Engine='redis', EngineVersion='7.0', NumCacheNodes=1, SnapshotRetentionLimit=0, **kwargs)['CacheCluster']


def describe(api, name='cache'):
    return api.describe_cache_clusters(CacheClusterId=name, ShowCacheNodeInfo=True)['CacheClusters'][0]


def test_elasticache_real_redis_data_parameters_reboot_and_crash(emulator):
    process, endpoint, database = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    api.create_cache_parameter_group(CacheParameterGroupName='app', CacheParameterGroupFamily='redis7', Description='Application cache')
    api.modify_cache_parameter_group(CacheParameterGroupName='app', ParameterNameValues=[{'ParameterName': 'maxmemory-policy', 'ParameterValue': 'allkeys-lru'}])
    cluster = create(api, CacheParameterGroupName='app', Port=6379, Tags=[{'Key': 'team', 'Value': 'local'}])
    assert cluster['CacheClusterStatus'] == 'available'
    node = cluster['CacheNodes'][0]['Endpoint']
    assert node['Port'] == 6379
    assert redis(node, 'PING') == b'PONG'
    assert redis(node, 'SET', 'binary', data=b'bytes\x00\xff\n') == b'OK'
    assert redis(node, 'GET', 'binary') == b'bytes\x00\xff\n'
    assert redis(node, 'HSET', 'hash', 'field', 'value') == b'1'
    assert redis(node, 'LPUSH', 'list', 'first', 'second') == b'2'
    assert redis(node, 'EVAL', 'return redis.call("INCR", KEYS[1])', '1', 'counter') == b'1'
    assert redis(node, 'CONFIG', 'GET', 'maxmemory-policy') == b'maxmemory-policy\nallkeys-lru'
    api.modify_cache_parameter_group(CacheParameterGroupName='app', ParameterNameValues=[{'ParameterName': 'timeout', 'ParameterValue': '30'}])
    assert redis(node, 'CONFIG', 'GET', 'timeout') == b'timeout\n30'
    with pytest.raises(ClientError):
        api.modify_cache_parameter_group(CacheParameterGroupName='app', ParameterNameValues=[{'ParameterName': 'timeout', 'ParameterValue': '40'}, {'ParameterName': 'maxmemory-policy', 'ParameterValue': 'invalid'}])
    assert redis(node, 'CONFIG', 'GET', 'timeout') == b'timeout\n30'
    with pytest.raises(ClientError):
        api.delete_cache_parameter_group(CacheParameterGroupName='app')
    api.reboot_cache_cluster(CacheClusterId='cache', CacheNodeIdsToReboot=['0001'])
    assert describe(api)['CacheNodes'][0]['Endpoint'] == node
    assert redis(node, 'GET', 'binary') == b'bytes\x00\xff\n'
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator()
    assert describe(api)['CacheNodes'][0]['Endpoint'] == node
    assert redis(node, 'HGET', 'hash', 'field') == b'value'
    assert redis(node, 'LRANGE', 'list', '0', '-1') == b'second\nfirst'
    assert redis(node, 'GET', 'counter') == b'1'
    assert redis(node, 'CONFIG', 'GET', 'timeout') == b'timeout\n30'
    api.reset_cache_parameter_group(CacheParameterGroupName='app', ResetAllParameters=True)
    assert redis(node, 'CONFIG', 'GET', 'timeout') == b'timeout\n0'
    assert redis(node, 'CONFIG', 'GET', 'maxmemory-policy') == b'maxmemory-policy\nvolatile-lru'
    api.delete_cache_cluster(CacheClusterId='cache')
    assert api.describe_cache_clusters()['CacheClusters'] == []
    assert list(database.with_suffix('.elasticache').iterdir()) == []
    api.delete_cache_parameter_group(CacheParameterGroupName='app')


def test_elasticache_native_failure_and_missing_data_recovery(emulator):
    process, endpoint, database = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    cluster = create(api)
    node = cluster['CacheNodes'][0]['Endpoint']
    redis(node, 'SET', 'durable', 'value')
    directory = next(database.with_suffix('.elasticache').iterdir())
    pid = int((directory / 'redis.pid').read_text())
    os.kill(pid, signal.SIGKILL)
    deadline = time.monotonic() + 5
    while describe(api)['CacheClusterStatus'] != 'failed':
        assert time.monotonic() < deadline
        time.sleep(.1)
    process.terminate(); process.wait(timeout=20)
    process, _, _ = emulator()
    assert describe(api)['CacheClusterStatus'] == 'available'
    assert redis(node, 'GET', 'durable') == b'value'
    process.terminate(); process.wait(timeout=20)
    moved = directory.with_name(directory.name + '-saved')
    directory.rename(moved)
    with pytest.raises(AssertionError, match='Saved cache data is missing'):
        emulator()
    assert not directory.exists()
    moved.rename(directory)
    emulator()
    assert redis(node, 'GET', 'durable') == b'value'
    api.delete_cache_cluster(CacheClusterId='cache')


def test_elasticache_groups_tags_scope_pagination_and_validation(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint, 'elasticache')
    for index in range(21):
        api.create_cache_parameter_group(CacheParameterGroupName=f'parameters-{index:02}', CacheParameterGroupFamily='redis7', Description='Application', Tags=[{'Key': 'env', 'Value': 'dev'}])
    first = api.describe_cache_parameter_groups(MaxRecords=20)
    second = api.describe_cache_parameter_groups(MaxRecords=20, Marker=first['Marker'])
    assert len(first['CacheParameterGroups']) == 20
    groups = first['CacheParameterGroups'] + second['CacheParameterGroups']
    assert {g['CacheParameterGroupName'] for g in groups if not g['CacheParameterGroupName'].startswith('default.')} == {f'parameters-{i:02}' for i in range(21)}
    group = api.describe_cache_parameter_groups(CacheParameterGroupName='parameters-00')['CacheParameterGroups'][0]
    api.add_tags_to_resource(ResourceName=group['ARN'], Tags=[{'Key': 'env', 'Value': 'staging'}, {'Key': 'team', 'Value': 'cache'}])
    api.remove_tags_from_resource(ResourceName=group['ARN'], TagKeys=['team'])
    assert api.list_tags_for_resource(ResourceName=group['ARN'])['TagList'] == [{'Key': 'env', 'Value': 'staging'}]
    for other in [client(endpoint, 'elasticache', account='111222333444'), client(endpoint, 'elasticache', region='eu-west-1')]:
        with pytest.raises(ClientError):
            other.describe_cache_parameter_groups(CacheParameterGroupName='parameters-00')
        with pytest.raises(ClientError):
            other.describe_cache_parameter_groups(Marker=first['Marker'])
    api.modify_cache_parameter_group(CacheParameterGroupName='parameters-00', ParameterNameValues=[{'ParameterName': 'notify-keyspace-events', 'ParameterValue': 'Ex'}])
    user = api.describe_cache_parameters(CacheParameterGroupName='parameters-00', Source='user')['Parameters']
    assert len(user) == 1 and user[0]['ParameterValue'] == 'Ex'
    process.kill(); process.wait(timeout=10); emulator()
    assert api.describe_cache_parameters(CacheParameterGroupName='parameters-00', Source='user')['Parameters'] == user
    defaults = api.describe_engine_default_parameters(CacheParameterGroupFamily='redis7')['EngineDefaults']
    assert any(p['ParameterName'] == 'maxmemory-policy' for p in defaults['Parameters'])
    assert api.describe_cache_engine_versions(Engine='redis')['CacheEngineVersions'][0]['EngineVersion'] == '7.0.15'
    with pytest.raises(ClientError):
        api.delete_cache_parameter_group(CacheParameterGroupName='default.redis7')


def test_elasticache_network_dependencies_and_rejected_creation(emulator):
    _, endpoint, _ = emulator('--redis-server', str(runtime()))
    api, ec2 = client(endpoint, 'elasticache'), client(endpoint, 'ec2')
    vpc = ec2.create_vpc(CidrBlock='10.80.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.80.0.0/24', AvailabilityZone='us-east-1b')['Subnet']['SubnetId']
    group = ec2.create_security_group(VpcId=vpc, GroupName='cache', Description='Cache')['GroupId']
    api.create_cache_subnet_group(CacheSubnetGroupName='network', CacheSubnetGroupDescription='Cache network', SubnetIds=[subnet])
    for values in [{'TransitEncryptionEnabled': True, 'AuthToken': 'short'}, {'EngineVersion': '8.0'}, {'SnapshotRetentionLimit': 36}, {'NumCacheNodes': 2}, {'AuthToken': 'requires-tls-1234'}]:
        request = dict(CacheClusterId='invalid', CacheNodeType='cache.t3.micro', Engine='redis', NumCacheNodes=1, SnapshotRetentionLimit=0)
        request.update(values)
        with pytest.raises(ClientError):
            api.create_cache_cluster(**request)
    assert api.describe_cache_clusters()['CacheClusters'] == []
    cluster = create(api, CacheSubnetGroupName='network', SecurityGroupIds=[group])
    assert cluster['PreferredAvailabilityZone'] == 'us-east-1b'
    for action in [lambda: ec2.delete_subnet(SubnetId=subnet), lambda: ec2.delete_security_group(GroupId=group), lambda: api.delete_cache_subnet_group(CacheSubnetGroupName='network'), lambda: api.modify_cache_subnet_group(CacheSubnetGroupName='network', SubnetIds=[subnet])]:
        with pytest.raises(ClientError):
            action()
    api.delete_cache_cluster(CacheClusterId='cache')
    api.delete_cache_subnet_group(CacheSubnetGroupName='network')
    ec2.delete_security_group(GroupId=group); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)


def test_elasticache_stalled_native_process_can_be_deleted(emulator):
    _, endpoint, _ = emulator('--redis-server', str(runtime()))
    api = client(endpoint, 'elasticache')
    api.create_cache_parameter_group(CacheParameterGroupName='app', CacheParameterGroupFamily='redis7', Description='Application')
    node = create(api, CacheParameterGroupName='app')['CacheNodes'][0]['Endpoint']
    assert redis(node, 'CLIENT', 'PAUSE', '60000', 'ALL') == b'OK'
    api.modify_cache_parameter_group(CacheParameterGroupName='app', ParameterNameValues=[{'ParameterName': 'timeout', 'ParameterValue': '30'}])
    assert describe(api)['CacheParameterGroup']['ParameterApplyStatus'] == 'applying'
    api.delete_cache_cluster(CacheClusterId='cache')
    assert api.describe_cache_clusters()['CacheClusters'] == []
    api.delete_cache_parameter_group(CacheParameterGroupName='app')


def test_elasticache_independent_module_and_disabled_state_preservation(emulator):
    cache_binary = os.environ.get('AWS_MOCK_TEST_ELASTICACHE_ONLY')
    s3_binary = os.environ.get('AWS_MOCK_TEST_S3_BINARY')
    if not cache_binary or not s3_binary:
        pytest.skip('Set AWS_MOCK_TEST_ELASTICACHE_ONLY and AWS_MOCK_TEST_S3_BINARY')
    process, endpoint, database = emulator('--redis-server', str(runtime()), executable=cache_binary)
    api = client(endpoint, 'elasticache')
    node = create(api)['CacheNodes'][0]['Endpoint']
    redis(node, 'SET', 'modular', 'preserved')
    with sqlite3.connect(database) as db:
        tables = [r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")]
        assert all(name.startswith(('elasticache_', 'sqlite_')) or name in {'native_log_deliveries', 'discovered_credentials'} for name in tables)
    process.kill(); process.wait(timeout=10)
    # Explicit unrelated arguments replace the fixture's remembered Redis arguments.
    process, _, _ = emulator('--endpoint', endpoint, executable=s3_binary)
    s3 = client(endpoint, 's3')
    s3.create_bucket(Bucket='module-switch-cache')
    s3.put_object(Bucket='module-switch-cache', Key='state', Body=b'preserved independently')
    process.terminate(); process.wait(timeout=20)
    emulator('--redis-server', str(runtime()))
    assert describe(api)['CacheNodes'][0]['Endpoint'] == node
    assert redis(node, 'GET', 'modular') == b'preserved'
    assert s3.get_object(Bucket='module-switch-cache', Key='state')['Body'].read() == b'preserved independently'
    api.delete_cache_cluster(CacheClusterId='cache')
