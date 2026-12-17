"""Global shard operations share the native, durable regional slot migration path."""
import os
import sqlite3
import time
from pathlib import Path

import pytest
import redis
from botocore.exceptions import ClientError
from test_elasticache import runtime
from test_elasticache_resharding import ready
from test_sns import client


@pytest.fixture(params=['redis','valkey'])
def global_shards(emulator,request):
    args=['--redis-server',str(runtime())]
    if request.param=='valkey':
        configured=os.environ.get('AWS_MOCK_VALKEY_SERVER')
        if not configured:pytest.skip('Set AWS_MOCK_VALKEY_SERVER')
        args+=['--cache-runtime',str(Path(configured).resolve())]
    process,endpoint,database=emulator(*args)
    api=client(endpoint,'elasticache')
    api.create_replication_group(ReplicationGroupId='streams',ReplicationGroupDescription='Global shard migration',Engine=request.param,CacheNodeType='cache.m5.large',NumNodeGroups=2,ReplicasPerNodeGroup=1,AutomaticFailoverEnabled=True,SnapshotRetentionLimit=0,NodeGroupConfiguration=[{'NodeGroupId':'0001','Slots':'0-100'},{'NodeGroupId':'0002','Slots':'101-16383'}])
    group=ready(api,2)
    identifier=api.create_global_replication_group(GlobalReplicationGroupIdSuffix='shards',PrimaryReplicationGroupId='streams')['GlobalReplicationGroup']['GlobalReplicationGroupId']
    return api,process,endpoint,database,identifier,group


def global_ready(api,identifier,count):
    group=ready(api,count)
    global_group=api.describe_global_replication_groups(GlobalReplicationGroupId=identifier,ShowMemberInfo=True)['GlobalReplicationGroups'][0]
    assert global_group['Status']=='available'
    assert global_group['ClusterEnabled']
    assert global_group['GlobalNodeGroups']==[{'GlobalNodeGroupId':node['NodeGroupId'],'Slots':node['Slots']} for node in group['NodeGroups']]
    return group


def connect(group):
    endpoint=group['ConfigurationEndpoint']
    return redis.RedisCluster(host=endpoint['Address'],port=endpoint['Port'],socket_timeout=10)


def assert_native_slots(group,saved):
    with connect(group) as connection:
        for key,entry in saved.items():
            assert connection.xrange(key)==[(entry,{b'payload':b'\x00durable\xff'})]
            assert connection.xpending(key,'workers')['pending']==1
        for shard in group['NodeGroups']:
            endpoint=shard['PrimaryEndpoint']
            with redis.Redis(host=endpoint['Address'],port=endpoint['Port'],socket_timeout=5) as native:
                start,end=map(int,shard['Slots'].split('-'))
                for key in saved:
                    slot=connection.keyslot(key)
                    if start<=slot<=end:
                        assert native.xlen(key)==1
                    else:
                        with pytest.raises(redis.exceptions.MovedError):native.xlen(key)
        ranges=sorted(connection.cluster_slots())
        assert ranges[0][0]==0 and ranges[-1][1]==16383
        assert all(a[1]+1==b[0] for a,b in zip(ranges,ranges[1:]))


def test_global_rebalance_scale_out_in_and_restart(global_shards,emulator):
    api,process,_,database,identifier,group=global_shards
    saved={}
    with connect(group) as connection:
        for index in range(80):
            key=f'jobs:{{queue:{index}}}'.encode()+b'\x00\xff'
            connection.xgroup_create(key,'workers','0',mkstream=True)
            saved[key]=connection.xadd(key,{'payload':b'\x00durable\xff'})
            connection.xreadgroup('workers','lost-worker',{key:'>'})
    api.rebalance_slots_in_global_replication_group(GlobalReplicationGroupId=identifier,ApplyImmediately=True)
    group=global_ready(api,identifier,2)
    assert [node['Slots'] for node in group['NodeGroups']]==['0-8191','8192-16383']
    assert_native_slots(group,saved)
    # Fail after the native migration but before its metadata checkpoint, then recover it.
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_global_reshard BEFORE UPDATE ON elasticache_resources WHEN NEW.kind='replicationgroup' AND json_extract(NEW.document,'$.Local.Resharding.Cursor')>0 BEGIN SELECT RAISE(FAIL,'global migration checkpoint'); END")
    api.increase_node_groups_in_global_replication_group(GlobalReplicationGroupId=identifier,NodeGroupCount=3,ApplyImmediately=True,RegionalConfigurations=[{'ReplicationGroupId':'streams','ReplicationGroupRegion':'us-east-1','ReshardingConfiguration':[{'NodeGroupId':'0003','PreferredAvailabilityZones':['us-east-1a','us-east-1b']}]}])
    deadline=time.monotonic()+90
    while 'global migration checkpoint' not in (database.parent/'server.log').read_text():
        assert time.monotonic()<deadline
        time.sleep(.1)
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_global_reshard')
    process,_,_=emulator()
    group=global_ready(api,identifier,3)
    assert_native_slots(group,saved)
    api.decrease_node_groups_in_global_replication_group(GlobalReplicationGroupId=identifier,NodeGroupCount=1,GlobalNodeGroupsToRetain=['0003'],ApplyImmediately=True)
    group=global_ready(api,identifier,1)
    assert group['NodeGroups'][0]['NodeGroupId']=='0003'
    assert_native_slots(group,saved)
    process.terminate();process.wait(timeout=30);emulator()
    group=global_ready(api,identifier,1)
    assert_native_slots(group,saved)
    with connect(group) as connection:
        for key,entry in saved.items():assert connection.xack(key,'workers',entry)==1


def test_global_resharding_rejects_invalid_and_unavailable_topologies_atomically(global_shards):
    api,_,endpoint,database,identifier,_=global_shards
    original=global_ready(api,identifier,2)
    request=dict(GlobalReplicationGroupId=identifier,NodeGroupCount=3,ApplyImmediately=True)
    for change in [dict(ApplyImmediately=False),dict(NodeGroupCount=0),dict(NodeGroupCount=2),dict(NodeGroupCount=1),dict(NodeGroupCount=91),dict(RegionalConfigurations=[{'ReplicationGroupId':'streams','ReplicationGroupRegion':'us-west-2','ReshardingConfiguration':[{'NodeGroupId':'0003'}]}]),dict(RegionalConfigurations=[{'ReplicationGroupId':'streams','ReplicationGroupRegion':'us-east-1','ReshardingConfiguration':[{'NodeGroupId':'0001'}]}])]:
        with pytest.raises(ClientError):api.increase_node_groups_in_global_replication_group(**(request|change))
    regional={'ReplicationGroupId':'streams','ReplicationGroupRegion':'us-east-1','ReshardingConfiguration':[{'NodeGroupId':'0003'}]}
    for configs in ([regional,regional],[regional,regional|{'ReplicationGroupId':'unrelated'}]):
        with pytest.raises(ClientError):api.increase_node_groups_in_global_replication_group(**(request|dict(RegionalConfigurations=configs)))
    for change in [dict(),dict(GlobalNodeGroupsToRemove=['9999']),dict(GlobalNodeGroupsToRemove=['0001','0001']),dict(GlobalNodeGroupsToRemove=['0001'],GlobalNodeGroupsToRetain=['0002'])]:
        with pytest.raises(ClientError):api.decrease_node_groups_in_global_replication_group(**(request|dict(NodeGroupCount=1)|change))
    with pytest.raises(ClientError):api.rebalance_slots_in_global_replication_group(GlobalReplicationGroupId=identifier,ApplyImmediately=False)
    with pytest.raises(ClientError,match='Manage or disassociate'):
        api.modify_replication_group_shard_configuration(ReplicationGroupId='streams',NodeGroupCount=3,ApplyImmediately=True)
    west=client(endpoint,'elasticache',region='us-west-2')
    with pytest.raises(ClientError,match='Cross-region native cluster-mode replication'):
        west.create_replication_group(ReplicationGroupId='secondary',ReplicationGroupDescription='Unsupported topology must not allocate nodes',GlobalReplicationGroupId=identifier)
    assert west.describe_replication_groups()['ReplicationGroups']==[]
    assert global_ready(api,identifier,2)==original
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT count(*) FROM elasticache_resources WHERE kind='cluster'").fetchone()[0]==4
