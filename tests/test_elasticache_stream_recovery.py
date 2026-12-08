"""Stream workers retain pending work through routing changes and native crashes."""
import json
import os
import signal
import sqlite3
from concurrent.futures import ThreadPoolExecutor

import pytest
import redis
from redis.backoff import NoBackoff
from redis.retry import Retry

from test_discovered_logs import until
from test_elasticache_streams import streams
from test_elasticache_iam import token
from test_elasticache_replication import primary
from test_elasticache_serverless import ready as serverless_ready
from test_elasticache_tls import TOKEN


def serverless_primary(state):
    with sqlite3.connect(state) as db:
        group=json.loads(db.execute("SELECT document FROM elasticache_resources WHERE kind='replicationgroup' AND json_extract(document,'$.Local.Serverless')='streams'").fetchone()[0])
        return json.loads(db.execute("SELECT document FROM elasticache_resources WHERE kind='cluster' AND name=?",[primary(group)]).fetchone()[0])


@pytest.mark.parametrize('streams',['serverless'],indirect=True)
def test_serverless_iam_stream_workers_recover_pending_work_after_primary_crash(streams):
    api=streams['api'];state=streams['state'];address=streams['document']['Endpoint'];user='iam-workers'
    api.create_user(UserId=user,UserName=user,Engine='valkey',AccessString='on ~{jobs}:* &{jobs}:* +@all',AuthenticationMode={'Type':'iam'})
    api.modify_user_group(UserGroupId='workers',UserIdsToAdd=[user])
    until(lambda:api.describe_user_groups(UserGroupId='workers')['UserGroups'][0]['Status']=='active')
    def connect(endpoint=address):
        return redis.Redis(host=endpoint['Address'],port=endpoint['Port'],username=user,
            password=token('streams',user=user,serverless=True),ssl=True,
            ssl_ca_certs=str(state.with_suffix('.elasticache')/'tls'/'ca.crt'),
            socket_connect_timeout=2,socket_timeout=5,retry=Retry(NoBackoff(),0))
    key='{jobs}:serverless-recovery'
    with connect() as source,connect() as blocked:
        source.xgroup_create(key,'workers',id='0',mkstream=True)
        message=source.xadd(key,{'idempotency-key':'turn-1','payload':b'pending\x00\xff'})
        assert source.xreadgroup('workers','lost-worker',{key:'>'})[0][1][0][0]==message
        assert source.wait(1,5000)==1
        previous=serverless_primary(state)
        with ThreadPoolExecutor(max_workers=1) as pool:
            waiting=pool.submit(blocked.xreadgroup,'workers','blocked-worker',{key:'>'},count=1,block=0)
            until(lambda:any(consumer['name']==b'blocked-worker' for consumer in source.xinfo_consumers(key,'workers')))
            path=state.with_suffix('.elasticache-secure')/previous['Local']['Id']/'redis.pid'
            os.kill(int(path.read_text()),signal.SIGKILL)
            with pytest.raises((redis.ConnectionError,redis.TimeoutError)):
                waiting.result(timeout=10)
    until(lambda:serverless_primary(state)['Local']['Id']!=previous['Local']['Id'])
    recovered=serverless_ready(api,'streams')
    assert recovered['Endpoint']==address and recovered['ReaderEndpoint']==streams['document']['ReaderEndpoint']
    with connect() as current:
        assert current.xpending(key,'workers')['pending']==1
        claimed=current.xautoclaim(key,'workers','replacement',min_idle_time=0)
        assert claimed[1]==[(message,{b'idempotency-key':b'turn-1',b'payload':b'pending\x00\xff'})]
        assert current.xack(key,'workers',message)==1
        assert current.wait(1,5000)==1
        with pytest.raises(redis.ResponseError,match='NOPERM|permissions'):
            current.xadd('forbidden:queue',{'payload':'must-not-write'})
    with connect(recovered['ReaderEndpoint']) as reader:
        reader.execute_command('READONLY')
        assert reader.xpending(key,'workers')['pending']==0
        assert reader.xrange(key)==[(message,{b'idempotency-key':b'turn-1',b'payload':b'pending\x00\xff'})]
    streams['process'].kill();streams['process'].wait(timeout=15);streams['restart']()
    serverless_ready(api,'streams')
    with connect() as current:
        assert current.xpending(key,'workers')['pending']==0
        assert current.xreadgroup('workers','replacement',{key:'>'},block=20)==[]
    api.modify_user_group(UserGroupId='workers',UserIdsToRemove=[user])
    until(lambda:api.describe_user_groups(UserGroupId='workers')['UserGroups'][0]['Status']=='active')
    api.delete_user(UserId=user)


@pytest.mark.parametrize('streams',['cluster'],indirect=True)
def test_blocked_consumers_and_atomic_acknowledgements_survive_resharding(streams):
    import threading
    import time
    from test_elasticache_resharding import ready
    connection=streams['connect']();api=streams['api']
    tag=next(f'workers-{i}' for i in range(1000) if 12000<=redis.crc.key_slot(f'workers-{i}'.encode())<12500)
    key=f'other:{{{tag}}}:queue';completed=f'other:{{{tag}}}:completed';group='workers'
    connection.xgroup_create(key,group,id='0',mkstream=True)
    address=connection.get_node_from_key(key)
    stopped=threading.Event();expected={}
    transient=(redis.ConnectionError,redis.TimeoutError,redis.exceptions.TryAgainError,redis.exceptions.ClusterDownError)
    script="""
        local first = redis.call('HSETNX', KEYS[2], ARGV[1], ARGV[2])
        redis.call('XACK', KEYS[1], ARGV[3], ARGV[1])
        return first
    """
    def worker(index):
        def connect(host,port):
            return redis.Redis(host=host,port=port,username='default',password=TOKEN,ssl=True,
                ssl_ca_certs=str(streams['state'].with_suffix('.elasticache')/'tls'/'ca.crt'),
                socket_connect_timeout=2,socket_timeout=3,single_connection_client=True,
                retry=Retry(NoBackoff(),0))
        client=connect(address.host,address.port)
        asking=False
        def request(method,*args,**kwargs):
            nonlocal client,asking
            while not stopped.is_set():
                try:
                    # ASKING applies to the next command on this same connection.
                    if asking:client.execute_command('ASKING')
                    result=getattr(client,method)(*args,**kwargs)
                    asking=False
                    return result
                except (redis.exceptions.MovedError,redis.exceptions.AskError) as error:
                    client.close();client=connect(error.host,error.port)
                    asking=isinstance(error,redis.exceptions.AskError)
                except transient:
                    asking=False;time.sleep(.02)
                except redis.ResponseError as error:
                    if not str(error).startswith('UNBLOCKED'):raise
                    asking=False;time.sleep(.02)
            return None
        try:
            while not stopped.is_set():
                # A connection can disappear after delivery but before its reply.
                # Claim abandoned entries as well as reading new work.
                claimed=request('xautoclaim',key,group,f'worker-{index}',min_idle_time=1000,count=10)
                if claimed is None:return
                entries=claimed[1]
                if not entries:
                    deliveries=request('xreadgroup',group,f'worker-{index}',{key:'>'},count=1,block=200)
                    if deliveries is None:return
                    entries=[entry for _,batch in deliveries for entry in batch]
                for message,payload in entries:
                    request('eval',script,2,key,completed,message,payload[b'payload'],group)
        finally:client.close()
    def emit(start):
        for index in range(start,start+100):
            payload=f'work-{index}'.encode()+b'\x00\xff'*256
            expected[connection.xadd(key,{'payload':payload})]=payload
    with ThreadPoolExecutor(max_workers=4) as pool:
        tasks=[pool.submit(worker,index) for index in range(4)]
        try:
            until(lambda:len(connection.xinfo_consumers(key,group))==4)
            api.modify_replication_group_shard_configuration(ReplicationGroupId='streams',NodeGroupCount=3,ApplyImmediately=True)
            emit(0);ready(api,3)
            # Keep the workers blocked while their shard is retired as well.
            api.modify_replication_group_shard_configuration(ReplicationGroupId='streams',NodeGroupCount=1,NodeGroupsToRetain=['0001'],ApplyImmediately=True)
            emit(100);ready(api,1);emit(200)
            def drained():
                for task in tasks:
                    if task.done():task.result()
                return connection.hlen(completed)==len(expected)
            until(drained,timeout=45)
            assert connection.hgetall(completed)==expected
            assert connection.xpending(key,group)['pending']==0
        finally:stopped.set()
        for task in tasks:task.result(timeout=10)
    assert connection.xlen(key)==len(expected)
