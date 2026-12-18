import os

from test_ec2_acls import failure
from test_elasticache import create, describe, redis, runtime
from test_elasticache_replication import create as replication, ready
from test_sns import client


def test_classic_membership_modify_restart_and_in_use_delete(emulator):
    process, endpoint, _ = emulator('--redis-server', str(runtime()),
                                    executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api = client(endpoint, 'elasticache')
    for name in ['applications', 'workers']:
        api.create_cache_security_group(CacheSecurityGroupName=name, Description=name)
    cluster = create(api, CacheSecurityGroupNames=['APPLICATIONS'])
    assert cluster['CacheSecurityGroups'] == [
        {'CacheSecurityGroupName': 'applications', 'Status': 'active'}]
    assert cluster['SecurityGroups'] == []
    node = cluster['CacheNodes'][0]['Endpoint']
    assert redis(node, 'SET', 'durable', 'value') == b'OK'
    failure('InvalidCacheSecurityGroupState', api.delete_cache_security_group,
            CacheSecurityGroupName='applications')
    cluster = api.modify_cache_cluster(CacheClusterId='cache',
                                      CacheSecurityGroupNames=['workers'],
                                      ApplyImmediately=True)['CacheCluster']
    expected = [{'CacheSecurityGroupName': 'workers', 'Status': 'active'}]
    assert cluster['CacheSecurityGroups'] == expected
    assert cluster['CacheNodes'][0]['Endpoint'] == node
    api.delete_cache_security_group(CacheSecurityGroupName='applications')
    failure('InvalidCacheSecurityGroupState', api.delete_cache_security_group,
            CacheSecurityGroupName='workers')
    process.kill(); process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    assert describe(api)['CacheSecurityGroups'] == expected
    assert redis(node, 'GET', 'durable') == b'value'
    api.delete_cache_cluster(CacheClusterId='cache')
    api.delete_cache_security_group(CacheSecurityGroupName='workers')


def test_classic_membership_validation_does_not_change_cluster(emulator):
    _, endpoint, _ = emulator('--redis-server', str(runtime()),
                              executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api = client(endpoint, 'elasticache')
    api.create_cache_security_group(CacheSecurityGroupName='applications', Description='Applications')
    failure('CacheSecurityGroupNotFound', create, api=api,
            CacheSecurityGroupNames=['missing'])
    for other in [client(endpoint, 'elasticache', account='111222333444'),
                  client(endpoint, 'elasticache', region='eu-west-1')]:
        failure('CacheSecurityGroupNotFound', create, api=other,
                CacheSecurityGroupNames=['applications'])
    failure('InvalidParameterValue', create, api=api,
            CacheSecurityGroupNames=['applications', 'APPLICATIONS'])
    for fields in [{'CacheSubnetGroupName': 'vpc-subnets'},
                   {'SecurityGroupIds': ['sg-12345678']}]:
        failure('InvalidParameterCombination', create, api=api,
                CacheSecurityGroupNames=['applications'], **fields)
    assert api.describe_cache_clusters()['CacheClusters'] == []
    cluster = create(api, CacheSecurityGroupNames=['applications'])
    for groups, code in [(['applications', 'missing'], 'CacheSecurityGroupNotFound'),
                         (['applications', 'APPLICATIONS'], 'InvalidParameterValue')]:
        failure(code, api.modify_cache_cluster, CacheClusterId='cache',
                CacheSecurityGroupNames=groups, ApplyImmediately=True)
    failure('InvalidParameterCombination', api.modify_cache_cluster,
            CacheClusterId='cache', CacheSecurityGroupNames=['applications'],
            SecurityGroupIds=['sg-12345678'], ApplyImmediately=True)
    assert describe(api)['CacheSecurityGroups'] == cluster['CacheSecurityGroups']
    assert redis(cluster['CacheNodes'][0]['Endpoint'], 'PING') == b'PONG'
    api.delete_cache_cluster(CacheClusterId='cache')
    api.delete_cache_security_group(CacheSecurityGroupName='applications')


def test_classic_membership_on_replication_group_members(emulator):
    _, endpoint, _ = emulator('--redis-server', str(runtime()),
                              executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api = client(endpoint, 'elasticache')
    api.create_cache_security_group(CacheSecurityGroupName='applications', Description='Applications')
    replication(api, NumCacheClusters=2, CacheSecurityGroupNames=['applications'])
    group = ready(api)
    for name in group['MemberClusters']:
        cluster = describe(api, name)
        assert cluster['CacheSecurityGroups'] == [
            {'CacheSecurityGroupName': 'applications', 'Status': 'active'}]
        assert redis(cluster['CacheNodes'][0]['Endpoint'], 'PING') == b'PONG'
    failure('InvalidCacheSecurityGroupState', api.delete_cache_security_group,
            CacheSecurityGroupName='applications')
    api.modify_replication_group(ReplicationGroupId='replicated',
                                 CacheSecurityGroupNames=['default'], ApplyImmediately=True)
    for name in group['MemberClusters']:
        assert describe(api, name)['CacheSecurityGroups'] == [
            {'CacheSecurityGroupName': 'default', 'Status': 'active'}]
    api.delete_cache_security_group(CacheSecurityGroupName='applications')
    api.delete_replication_group(ReplicationGroupId='replicated')
