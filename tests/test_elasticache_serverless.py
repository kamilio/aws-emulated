import os
import time

import pytest
from test_elasticache import runtime
from test_elasticache_tls import connect, command, TOKEN
from test_elasticache_optional_auth import frame, reply
from test_ec2_acls import failure
from test_sns import client


def ready(api, name='serverless'):
    deadline=time.monotonic()+40
    while True:
        doc=api.describe_serverless_caches(ServerlessCacheName=name)['ServerlessCaches'][0]
        if doc['Status']=='available': return doc
        assert time.monotonic()<deadline,doc
        time.sleep(.1)


@pytest.mark.parametrize('engine',['redis','valkey'])
def test_native_serverless_lifecycle_limits_and_pubsub(emulator,engine):
    cryptfs=os.environ.get('AWS_MOCK_CACHE_CRYPTFS')
    if not cryptfs: pytest.skip('Set AWS_MOCK_CACHE_CRYPTFS')
    args=['--redis-server',str(runtime()),'--cache-cryptfs',cryptfs]
    if engine=='valkey':
        executable=os.environ.get('AWS_MOCK_VALKEY_SERVER')
        if not executable: pytest.skip('Set AWS_MOCK_VALKEY_SERVER')
        args+=['--cache-runtime',executable]
    process,endpoint,database=emulator(*args)
    api=client(endpoint,'elasticache')
    ec2=client(endpoint,'ec2')
    vpc=ec2.create_vpc(CidrBlock='10.61.0.0/16')['Vpc']['VpcId']
    subnet=ec2.create_subnet(VpcId=vpc,CidrBlock='10.61.1.0/24')['Subnet']['SubnetId']
    security=ec2.create_security_group(GroupName='cache',Description='Cache clients',VpcId=vpc)['GroupId']
    api.create_user(UserId='application',UserName='default',Engine=engine,Passwords=[TOKEN],AccessString='on ~* &* +@all')
    api.create_user_group(UserGroupId='applications',Engine=engine,UserIds=['application'])
    request=dict(ServerlessCacheName='serverless',Engine=engine,SubnetIds=[subnet],SecurityGroupIds=[security],UserGroupId='applications',CacheUsageLimits={'DataStorage':{'Maximum':1,'Unit':'GB'},'ECPUPerSecond':{'Maximum':1000}},Tags=[{'Key':'project','Value':'local'}])
    failure('InvalidParameterValue',api.create_serverless_cache,**{**request,'CacheUsageLimits':{'DataStorage':{'Minimum':2,'Maximum':1,'Unit':'GB'}}})
    assert api.describe_serverless_caches()['ServerlessCaches']==[]
    api.create_serverless_cache(**request)
    doc=ready(api)
    assert doc['Engine']==engine and doc['CacheUsageLimits']['DataStorage']['Maximum']==1
    assert api.describe_cache_clusters()['CacheClusters']==[]
    assert api.describe_replication_groups()['ReplicationGroups']==[]
    assert api.describe_cache_subnet_groups()['CacheSubnetGroups']==[]
    assert doc['SubnetIds']==[subnet] and doc['SecurityGroupIds']==[security]
    users=api.describe_user_groups(UserGroupId='applications')['UserGroups'][0]
    assert users['ReplicationGroups']==[] and users['ServerlessCaches']==['serverless']
    assert api.list_tags_for_resource(ResourceName=doc['ARN'])['TagList']==[{'Key':'project','Value':'local'}]
    ca=database.with_suffix('.elasticache')/'tls'/'ca.crt'
    writer=doc['Endpoint']
    with connect(writer,ca) as conn:
        assert command(conn,'AUTH',TOKEN)==b'+OK'
        assert command(conn,'SET','persistent','serverless-data')==b'+OK'
        assert command(conn,'WAIT','1','5000')==b':1'
        assert b'maxmemory:1073741824' in command(conn,'INFO','memory')
        assert command(conn,'CLUSTER','RESET').startswith(b'-NOPERM')
        with connect(doc['ReaderEndpoint'],ca) as reader:
            assert command(reader,'AUTH',TOKEN)==b'+OK'
            assert command(reader,'READONLY')==b'+OK'
            assert command(reader,'GET','persistent')==b'serverless-data'
        with connect(writer,ca) as sub, sub.makefile('rb') as stream:
            assert command(sub,'AUTH',TOKEN)==b'+OK'
            sub.sendall(frame('SSUBSCRIBE','channel'))
            assert reply(stream)==[b'ssubscribe',b'channel',b':1']
            assert command(conn,'SPUBLISH','channel','delivered')==b':1'
            assert reply(stream)==[b'smessage',b'channel',b'delivered']
        # A pipelined workload must encounter the shared cache throughput limit.
        with conn.makefile('rb') as stream:
            started=time.monotonic()
            conn.sendall(frame('PING')*3000)
            for _ in range(3000): assert reply(stream)==b'+PONG'
            assert time.monotonic()-started>=1.5
        api.modify_serverless_cache(ServerlessCacheName='serverless',CacheUsageLimits={'DataStorage':{'Maximum':2,'Unit':'GB'},'ECPUPerSecond':{'Maximum':100000}})
        ready(api)
        assert b'maxmemory:2147483648' in command(conn,'INFO','memory')
        assert command(conn,'GET','persistent')==b'serverless-data'
    failure('InvalidUserGroupState',api.delete_user_group,UserGroupId='applications')
    process.kill();process.wait(timeout=15);emulator()
    doc=ready(api)
    assert doc['Endpoint']==writer
    with connect(writer,ca) as conn:
        assert command(conn,'AUTH',TOKEN)==b'+OK'
        assert command(conn,'GET','persistent')==b'serverless-data'
    api.delete_serverless_cache(ServerlessCacheName='serverless')
    deadline=time.monotonic()+20
    while api.describe_serverless_caches()['ServerlessCaches']:
        assert time.monotonic()<deadline
        time.sleep(.1)
    api.delete_user_group(UserGroupId='applications')
    api.delete_user(UserId='application')
    assert api.describe_cache_clusters()['CacheClusters']==[]


def test_unconfigured_usage_limits_are_absent(emulator):
    cryptfs = os.environ.get('AWS_MOCK_CACHE_CRYPTFS')
    if not cryptfs:
        pytest.skip('Set AWS_MOCK_CACHE_CRYPTFS')
    _, endpoint, _ = emulator('--redis-server', str(runtime()), '--cache-cryptfs', cryptfs)
    api = client(endpoint, 'elasticache')
    response = api.create_serverless_cache(ServerlessCacheName='serverless', Engine='redis')
    assert 'CacheUsageLimits' not in response['ServerlessCache']
    assert 'CacheUsageLimits' not in ready(api)
    response = api.modify_serverless_cache(ServerlessCacheName='serverless', CacheUsageLimits={'ECPUPerSecond': {'Maximum': 1000}})
    assert response['ServerlessCache']['CacheUsageLimits'] == {'ECPUPerSecond': {'Maximum': 1000}}
    api.delete_serverless_cache(ServerlessCacheName='serverless')
