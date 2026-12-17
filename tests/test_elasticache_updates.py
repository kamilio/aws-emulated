"""Native maintenance action lifecycles never claim to replace engine binaries."""
import datetime as dt
import time

import pytest
from botocore.exceptions import ClientError
from test_elasticache import runtime, create as cluster, describe as cache, redis
from test_elasticache_replication import create, ready
from test_sns import client
from test_elasticache_streams import streams


def update(api, engine='redis'):
    return next(row for row in api.describe_service_updates()['ServiceUpdates'] if row['Engine']==engine)


def action(api, status=None, **filters):
    deadline=time.monotonic()+15
    while True:
        rows=api.describe_update_actions(**filters)['UpdateActions']
        if status is None or rows and all(row['UpdateActionStatus']==status for row in rows):
            return rows
        assert time.monotonic()<deadline, rows
        time.sleep(.05)


def test_native_update_apply_stop_restart_and_resource_filters(emulator):
    process, endpoint, _=emulator('--redis-server',str(runtime()))
    api=client(endpoint,'elasticache')
    create(api, NumCacheClusters=2)
    group=ready(api)
    group_versions={node:cache(api,node)['EngineVersion'] for node in group['MemberClusters']}
    cluster(api)
    single=cache(api)
    host=single['CacheNodes'][0]['Endpoint']
    assert redis(host,'SET','persisted','before')==b'OK'
    selected=update(api)
    name=selected['ServiceUpdateName']
    assert 'does not install' in selected['ServiceUpdateDescription']
    groups=action(api,ReplicationGroupIds=['replicated'],ServiceUpdateName=name,ShowNodeLevelUpdateStatus=True)
    singles=action(api,CacheClusterIds=['cache'],ServiceUpdateName=name,ShowNodeLevelUpdateStatus=True)
    assert len(groups)==len(singles)==1
    assert groups[0]['NodesUpdated']=='0/2'
    assert len(groups[0]['NodeGroupUpdateStatus'][0]['NodeGroupMemberUpdateStatus'])==2
    assert singles[0]['CacheNodeUpdateStatus'][0]['NodeUpdateStatus']=='not-applied'
    mixed=api.batch_apply_update_action(ServiceUpdateName=name,ReplicationGroupIds=['replicated','missing'],CacheClusterIds=['cache'])
    assert len(mixed['ProcessedUpdateActions'])==2
    assert mixed['UnprocessedUpdateActions'][0]['ReplicationGroupId']=='missing'
    assert mixed['UnprocessedUpdateActions'][0]['ErrorType']=='ReplicationGroupNotFoundFault'
    stopped=api.batch_stop_update_action(ServiceUpdateName=name,CacheClusterIds=['cache'])
    assert stopped['ProcessedUpdateActions'][0]['UpdateActionStatus']=='stopping'
    action(api,'stopped',CacheClusterIds=['cache'],ServiceUpdateName=name)
    process.kill(); process.wait(timeout=10); emulator('--redis-server',str(runtime()))
    action(api,'complete',ReplicationGroupIds=['replicated'],ServiceUpdateName=name)
    assert action(api,CacheClusterIds=['cache'],ServiceUpdateName=name)[0]['UpdateActionStatus']=='stopped'
    api.batch_apply_update_action(ServiceUpdateName=name,CacheClusterIds=['cache'])
    queued=action(api,CacheClusterIds=['cache'],ServiceUpdateName=name,ShowNodeLevelUpdateStatus=True)[0]
    assert queued['UpdateActionStatus']=='waiting-to-start'
    assert 'NodeUpdateStartDate' not in queued['CacheNodeUpdateStatus'][0]
    complete=action(api,'complete',CacheClusterIds=['cache'],ServiceUpdateName=name,ShowNodeLevelUpdateStatus=True)[0]
    assert complete['NodesUpdated']=='1/1' and complete['SlaMet']=='yes'
    assert complete['CacheNodeUpdateStatus'][0]['NodeUpdateStatus']=='complete'
    assert cache(api)['EngineVersion']==single['EngineVersion']
    assert {node:cache(api,node)['EngineVersion'] for node in ready(api)['MemberClusters']}==group_versions
    assert redis(cache(api)['CacheNodes'][0]['Endpoint'],'GET','persisted')==b'before'
    assert api.batch_apply_update_action(ServiceUpdateName=name,CacheClusterIds=['cache'])['ProcessedUpdateActions'][0]['UpdateActionStatus']=='complete'
    api.delete_cache_cluster(CacheClusterId='cache')
    api.delete_replication_group(ReplicationGroupId='replicated')


def test_update_filters_validation_per_resource_failure_and_scope(emulator):
    _, endpoint, _=emulator('--redis-server',str(runtime()))
    api=client(endpoint,'elasticache')
    create(api,NumCacheClusters=1,AutomaticFailoverEnabled=False,MultiAZEnabled=False)
    ready(api)
    cluster(api)
    name=update(api)['ServiceUpdateName']
    assert api.describe_service_updates(ServiceUpdateName=name,ServiceUpdateStatus=['available'])['ServiceUpdates'][0]['ServiceUpdateName']==name
    assert api.describe_service_updates(ServiceUpdateStatus=['expired'])['ServiceUpdates']==[]
    assert action(api,Engine='valkey')==[]
    assert action(api,ReplicationGroupIds=['missing'])==[]
    assert action(api,CacheClusterIds=['missing'])==[]
    assert action(api,ServiceUpdateTimeRange={'StartTime':dt.datetime.now(dt.timezone.utc)+dt.timedelta(days=1)})==[]
    assert len(action(api,UpdateActionStatus=['not-applied'],Engine='redis'))==2
    wrong=api.batch_apply_update_action(ServiceUpdateName=update(api,'valkey')['ServiceUpdateName'],CacheClusterIds=['cache'])
    assert wrong['ProcessedUpdateActions']==[] and wrong['UnprocessedUpdateActions'][0]['ErrorType']=='InvalidParameterValue'
    inactive=api.batch_stop_update_action(ServiceUpdateName=name,CacheClusterIds=['cache'])
    assert inactive['UnprocessedUpdateActions'][0]['ErrorType']=='InvalidParameterValue'
    for other in [client(endpoint,'elasticache',account='111111111111'),client(endpoint,'elasticache',region='us-west-2')]:
        assert other.describe_update_actions()['UpdateActions']==[]
        assert other.batch_apply_update_action(ServiceUpdateName=name,CacheClusterIds=['cache'])['UnprocessedUpdateActions']
    with pytest.raises(api.exceptions.ServiceUpdateNotFoundFault):
        api.batch_apply_update_action(ServiceUpdateName='missing',CacheClusterIds=['cache'])
    for fields in [{'UpdateActionStatus':['invalid']},{'ServiceUpdateStatus':['invalid']},
                   {'ReplicationGroupIds':['replicated']*2},{'MaxRecords':1},
                   {'ServiceUpdateTimeRange':{'StartTime':dt.datetime(2027,1,1,tzinfo=dt.timezone.utc),'EndTime':dt.datetime(2026,1,1,tzinfo=dt.timezone.utc)}}]:
        with pytest.raises(ClientError,match='InvalidParameterValue'):
            api.describe_update_actions(**fields)
    api.delete_cache_cluster(CacheClusterId='cache')
    api.delete_replication_group(ReplicationGroupId='replicated')


@pytest.mark.parametrize('streams', ['replicated'], indirect=True)
def test_valkey_update_preserves_native_stream_pending_work(streams):
    api=streams['api']
    connection=streams['connect']()
    key='{jobs}:maintenance'
    message=connection.xadd(key,{'payload':b'pending\x00\xff'})
    connection.xgroup_create(key,'workers',id='0')
    assert connection.xreadgroup('workers','original',{key:'>'})[0][1][0][0]==message
    versions={node:cache(api,node)['EngineVersion'] for node in streams['document']['MemberClusters']}
    name=update(api,'valkey')['ServiceUpdateName']
    api.batch_apply_update_action(ServiceUpdateName=name,ReplicationGroupIds=['streams'])
    action(api,'in-progress',ServiceUpdateName=name,ReplicationGroupIds=['streams'])
    api.batch_stop_update_action(ServiceUpdateName=name,ReplicationGroupIds=['streams'])
    action(api,'stopped',ServiceUpdateName=name,ReplicationGroupIds=['streams'])
    api.batch_apply_update_action(ServiceUpdateName=name,ReplicationGroupIds=['streams'])
    queued=action(api,ServiceUpdateName=name,ReplicationGroupIds=['streams'],ShowNodeLevelUpdateStatus=True)[0]
    assert queued['UpdateActionStatus']=='waiting-to-start'
    assert all('NodeUpdateStartDate' not in node for group in queued['NodeGroupUpdateStatus'] for node in group['NodeGroupMemberUpdateStatus'])
    complete=action(api,'complete',ServiceUpdateName=name,ReplicationGroupIds=['streams'],ShowNodeLevelUpdateStatus=True)[0]
    assert complete['NodesUpdated']=='2/2'
    assert connection.xpending(key,'workers')['pending']==1
    claimed=connection.xautoclaim(key,'workers','replacement',min_idle_time=0)
    assert claimed[1]==[(message,{b'payload':b'pending\x00\xff'})]
    assert connection.xack(key,'workers',message)==1
    assert connection.xpending(key,'workers')['pending']==0
    assert {node:cache(api,node)['EngineVersion'] for node in streams['document']['MemberClusters']}==versions
