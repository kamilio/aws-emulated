import os
import socket
import subprocess
from contextlib import ExitStack
from pathlib import Path

import pytest
from test_elasticache import runtime, redis
from test_elasticache_replication import ready, primary, kill_node
from test_elasticache_tls import connect, command, TOKEN
from test_elasticache_optional_auth import frame, reply
from test_sns import client


def cli(endpoint,*args,ca=None):
    cmd=[str(runtime().with_name('redis-cli')),'-c','--raw','-h',endpoint['Address'],'-p',str(endpoint['Port'])]
    if ca: cmd+=['--tls','--cacert',str(ca),'--no-auth-warning','-a',TOKEN]
    result=subprocess.run([*cmd,*args],capture_output=True,timeout=15)
    assert result.returncode==0,result.stderr+result.stdout
    return result.stdout.rstrip(b'\n')


@pytest.mark.parametrize('engine,tls',[('redis',False),('valkey',True)])
def test_native_hash_slots_pubsub_and_restart(emulator,engine,tls):
    args=['--redis-server',str(runtime())]
    if engine=='valkey':
        executable=os.environ.get('AWS_MOCK_VALKEY_SERVER')
        if not executable: pytest.skip('Set AWS_MOCK_VALKEY_SERVER')
        args+=['--cache-runtime',str(Path(executable).resolve())]
    process,endpoint,database=emulator(*args)
    api=client(endpoint,'elasticache')
    request=dict(ReplicationGroupId='replicated',ReplicationGroupDescription='Native shards',Engine=engine,CacheNodeType='cache.t3.micro',NumNodeGroups=3,ReplicasPerNodeGroup=1,AutomaticFailoverEnabled=True,SnapshotRetentionLimit=0,TransitEncryptionEnabled=tls)
    if tls:
        api.create_user(UserId='appuser',UserName='default',Engine=engine,AccessString='on ~* &* +@all',Passwords=[TOKEN])
        api.create_user_group(UserGroupId='appusers',Engine=engine,UserIds=['appuser'])
        request['UserGroupIds']=['appusers']
    api.create_replication_group(**request)
    group=ready(api)
    assert group['ClusterEnabled'] and len(group['NodeGroups'])==3
    endpoint=group['ConfigurationEndpoint']
    ca=database.with_suffix('.elasticache')/'tls'/'ca.crt' if tls else None
    for i in range(24): assert cli(endpoint,'SET',f'key:{i}',f'value:{i}',ca=ca)==b'OK'
    for shard in group['NodeGroups']:
        assert int(cli(shard['PrimaryEndpoint'],'DBSIZE',ca=ca))>0
    channel='events:sharded'
    slot=int(cli(endpoint,'CLUSTER','KEYSLOT',channel,ca=ca))
    owner=next(shard for shard in group['NodeGroups'] if int(shard['Slots'].split('-')[0])<=slot<=int(shard['Slots'].split('-')[1]))
    other=next(shard for shard in group['NodeGroups'] if shard is not owner)
    with ExitStack() as stack:
        streams=[]
        for node in [owner['PrimaryEndpoint'],other['PrimaryEndpoint']]:
            conn=stack.enter_context(connect(node,ca) if tls else socket.create_connection((node['Address'],node['Port']),timeout=5))
            if tls: assert command(conn,'AUTH',TOKEN)==b'+OK'
            streams.append((conn,stack.enter_context(conn.makefile('rb'))))
        sharded,global_sub=streams
        sharded[0].sendall(frame('SSUBSCRIBE',channel))
        assert reply(sharded[1])==[b'ssubscribe',channel.encode(),b':1']
        assert cli(endpoint,'SPUBLISH',channel,'sharded-payload',ca=ca)==b'1'
        assert reply(sharded[1])==[b'smessage',channel.encode(),b'sharded-payload']
        global_sub[0].sendall(frame('SUBSCRIBE','global'))
        assert reply(global_sub[1])==[b'subscribe',b'global',b':1']
        cli(owner['PrimaryEndpoint'],'PUBLISH','global','cross-shard',ca=ca)
        assert reply(global_sub[1])==[b'message',b'global',b'cross-shard']
    second=group['NodeGroups'][1]
    old=next(m['CacheClusterId'] for m in second['NodeGroupMembers'] if m['CurrentRole']=='primary')
    api.test_failover(ReplicationGroupId='replicated',NodeGroupId=second['NodeGroupId'])
    group=ready(api)
    assert next(m['CacheClusterId'] for m in group['NodeGroups'][1]['NodeGroupMembers'] if m['CurrentRole']=='primary')!=old
    old=primary(group)
    kill_node(database,old)
    group=ready(api,previous=old)
    for i in range(24): assert cli(endpoint,'GET',f'key:{i}',ca=ca)==f'value:{i}'.encode()
    process.kill();process.wait(timeout=15);emulator()
    group=ready(api)
    assert group['ConfigurationEndpoint']==endpoint
    for i in range(24): assert cli(endpoint,'GET',f'key:{i}',ca=ca)==f'value:{i}'.encode()
    api.delete_replication_group(ReplicationGroupId='replicated')
    assert api.describe_cache_clusters()['CacheClusters']==[]


def test_invalid_cluster_topology_is_atomic(emulator):
    from test_ec2_acls import failure
    _, endpoint, _ = emulator('--redis-server',str(runtime()))
    api=client(endpoint,'elasticache')
    base=dict(ReplicationGroupId='invalid',ReplicationGroupDescription='Invalid topology',Engine='redis',CacheNodeType='cache.t3.micro',SnapshotRetentionLimit=0)
    for topology in [dict(NumNodeGroups=0),dict(NumNodeGroups=2,NodeGroupConfiguration=[{'Slots':'0-100'},{'Slots':'100-16383'}]),dict(NumNodeGroups=2,NodeGroupConfiguration=[{'Slots':'0-100'},{'Slots':'102-16383'}]),dict(NumNodeGroups=2,ClusterMode='compatible')]:
        failure('InvalidParameterValue',api.create_replication_group,**base,**topology)
        assert api.describe_replication_groups()['ReplicationGroups']==[]
        assert api.describe_cache_clusters()['CacheClusters']==[]
