"""Native cross-region global datastore data, Streams, promotion and restart."""
import os
import time
from pathlib import Path

import pytest
import redis
from botocore.exceptions import ClientError
from test_sns import client
from test_elasticache_replication import create, ready
from test_elasticache import runtime


def wait(check):
    deadline=time.monotonic()+30
    while time.monotonic()<deadline:
        try:
            value=check()
            if value:return value
        except (redis.ConnectionError,redis.ResponseError,ClientError):pass
        time.sleep(.1)
    raise AssertionError('native global replication did not converge')


def connection(group):
    endpoint=group['NodeGroups'][0]['PrimaryEndpoint']
    return redis.Redis(host=endpoint['Address'],port=endpoint['Port'],socket_timeout=5)


@pytest.mark.parametrize('engine',['redis','valkey'])
def test_global_stream_replication_failover_restart_and_disassociation(emulator,engine):
    redis_server=runtime()
    configured=os.environ.get('AWS_MOCK_VALKEY_SERVER')
    if not configured:pytest.skip('Set AWS_MOCK_VALKEY_SERVER to an installed native Valkey runtime')
    valkey=Path(configured).resolve()
    process,endpoint,_=emulator('--redis-server',str(redis_server),'--cache-runtime',str(valkey))
    east=client(endpoint,'elasticache');west=client(endpoint,'elasticache',region='us-west-2');europe=client(endpoint,'elasticache',region='eu-west-1')
    version='7.0' if engine=='redis' else '8.1'
    create(east,'east',Engine=engine,EngineVersion=version,CacheNodeType='cache.m5.large',NumCacheClusters=1,AutomaticFailoverEnabled=False,MultiAZEnabled=False)
    source=ready(east,'east');a=connection(source)
    a.xgroup_create('jobs','workers',id='0',mkstream=True)
    entry=a.xadd('jobs',{'payload':b'\x00native\xff'})
    assert a.xreadgroup('workers','worker-a',{'jobs':'>'})
    global_=east.create_global_replication_group(GlobalReplicationGroupIdSuffix='native',PrimaryReplicationGroupId='east')['GlobalReplicationGroup']
    identifier=global_['GlobalReplicationGroupId']
    assert identifier=='ldgnf-native'
    with pytest.raises(ClientError,match='GlobalReplicationGroupAlreadyExists'):
        east.create_global_replication_group(GlobalReplicationGroupIdSuffix='native',PrimaryReplicationGroupId='east')
    assert global_['ARN']=='arn:aws:elasticache::000000000000:globalreplicationgroup:ldgnf-native'
    west.add_tags_to_resource(ResourceName=global_['ARN'],Tags=[{'Key':'owner','Value':'global'}])
    assert east.list_tags_for_resource(ResourceName=global_['ARN'])['TagList']==[{'Key':'owner','Value':'global'}]
    west.create_replication_group(ReplicationGroupId='west',ReplicationGroupDescription='Global secondary',GlobalReplicationGroupId=identifier,NumCacheClusters=1,SnapshotRetentionLimit=0)
    secondary=ready(west,'west');b=connection(secondary)
    assert wait(lambda:b.xpending('jobs','workers')['pending']==1)
    assert b.xrange('jobs')==[(entry,{b'payload':b'\x00native\xff'})]
    europe.create_replication_group(ReplicationGroupId='europe',ReplicationGroupDescription='Third region',GlobalReplicationGroupId=identifier,SnapshotRetentionLimit=0)
    c=connection(ready(europe,'europe'));assert wait(lambda:c.xlen('jobs')==1)
    with pytest.raises(redis.ReadOnlyError):b.set('forbidden','value')
    subscriber=b.pubsub();subscriber.subscribe('global-events')
    assert wait(lambda:subscriber.get_message(timeout=.1))
    a.publish('global-events','native-pubsub')
    assert wait(lambda:subscriber.get_message(ignore_subscribe_messages=True,timeout=.1))['data']==b'native-pubsub'
    subscriber.close()
    described=west.describe_global_replication_groups(GlobalReplicationGroupId=identifier,ShowMemberInfo=True)['GlobalReplicationGroups'][0]
    assert {m['ReplicationGroupRegion']:m['Role'] for m in described['Members']}=={'us-east-1':'PRIMARY','us-west-2':'SECONDARY','eu-west-1':'SECONDARY'}
    with pytest.raises(ClientError):east.delete_replication_group(ReplicationGroupId='east')
    assert wait(lambda:west.failover_global_replication_group(GlobalReplicationGroupId=identifier,PrimaryRegion='us-west-2',PrimaryReplicationGroupId='west'))
    ready(west,'west');ready(east,'east')
    second=b.xadd('jobs',{'payload':'after-failover'})
    assert wait(lambda:len(a.xrange('jobs'))==2)
    assert wait(lambda:c.xlen('jobs')==2)
    with pytest.raises(redis.ReadOnlyError):a.set('old-primary','value')
    assert b.xack('jobs','workers',entry)==1
    assert wait(lambda:a.xpending('jobs','workers')['pending']==0)
    before={region:api.describe_replication_groups(ReplicationGroupId=region)['ReplicationGroups'][0]['NodeGroups'][0]['PrimaryEndpoint'] for region,api in [('east',east),('west',west)]}
    a.close();b.close();c.close();process.kill();process.wait(timeout=10);emulator()
    source=ready(east,'east');secondary=ready(west,'west');a=connection(source);b=connection(secondary)
    assert source['NodeGroups'][0]['PrimaryEndpoint']==before['east']
    assert secondary['NodeGroups'][0]['PrimaryEndpoint']==before['west']
    assert wait(lambda:len(a.xrange('jobs'))==2)
    assert b.xrange('jobs')[-1][0]==second
    with pytest.raises(ClientError):
        west.failover_global_replication_group(GlobalReplicationGroupId=identifier,PrimaryRegion='us-west-2',PrimaryReplicationGroupId='west')
    west.modify_global_replication_group(GlobalReplicationGroupId=identifier,ApplyImmediately=True,CacheNodeType='cache.m5.xlarge')
    for api,member in [(east,'east'),(west,'west'),(europe,'europe')]:
        assert ready(api,member)['CacheNodeType']=='cache.m5.xlarge'
    if engine=='redis':
        west.modify_global_replication_group(GlobalReplicationGroupId=identifier,ApplyImmediately=True,Engine='valkey')
        for api,member in [(east,'east'),(west,'west'),(europe,'europe')]:
            assert ready(api,member)['Engine']=='valkey'
        assert wait(lambda:len(a.xrange('jobs'))==2)
        assert len(b.xrange('jobs'))==2
    europe.disassociate_global_replication_group(GlobalReplicationGroupId=identifier,ReplicationGroupId='europe',ReplicationGroupRegion='eu-west-1')
    east.disassociate_global_replication_group(GlobalReplicationGroupId=identifier,ReplicationGroupId='east',ReplicationGroupRegion='us-east-1')
    ready(east,'east');assert a.set('independent','east')
    b.set('independent','west');assert a.get('independent')==b'east'
    west.modify_global_replication_group(GlobalReplicationGroupId=identifier,ApplyImmediately=True,GlobalReplicationGroupDescription='promoted')
    west.delete_global_replication_group(GlobalReplicationGroupId=identifier,RetainPrimaryReplicationGroup=True)
    assert b.set('retained','yes')
    with pytest.raises(ClientError,match='GlobalReplicationGroupNotFound'):
        east.describe_global_replication_groups(GlobalReplicationGroupId=identifier)
