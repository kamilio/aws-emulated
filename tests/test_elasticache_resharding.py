"""Native online resharding preserves stream consumers and pending deliveries."""
import time
import json
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
import redis
from test_ec2_acls import failure
import pytest
from test_elasticache_streams import streams
from test_elasticache_tls import TOKEN


def ready(api, count, timeout=90):
    deadline=time.monotonic()+timeout
    while True:
        group=api.describe_replication_groups(ReplicationGroupId='streams')['ReplicationGroups'][0]
        if group['Status']=='available':
            assert len(group['NodeGroups'])==count,group
            return group
        assert time.monotonic()<deadline,group
        time.sleep(.1)


@pytest.mark.parametrize('streams',['cluster'],indirect=True)
@pytest.mark.parametrize('fault',[None,'progress','final'])
def test_scale_out_and_in_preserves_pending_streams(streams,fault):
    api=streams['api']; connection=streams['connect'](); saved={}
    for index in range(120):
        key=f'other:{{queue:{index}}}'.encode()+b'\x00\xff'
        connection.xgroup_create(key,'workers',id='0',mkstream=True)
        message=connection.xadd(key,{'payload':bytes([index,0,255])})
        connection.xreadgroup('workers','lost-worker',{key:'>'})
        saved[key]=message
    configuration=streams['document']['ConfigurationEndpoint']
    if fault=='progress':
        with sqlite3.connect(streams['state']) as db:
            db.execute("CREATE TRIGGER fail_reshard BEFORE UPDATE ON elasticache_resources WHEN NEW.kind='replicationgroup' AND json_extract(NEW.document,'$.Local.Resharding.Cursor')>0 BEGIN SELECT RAISE(FAIL,'resharding progress checkpoint'); END")
    api.modify_replication_group_shard_configuration(ReplicationGroupId='streams',NodeGroupCount=3,ApplyImmediately=True)
    if fault=='progress':
        recover_checkpoint(streams,'resharding progress checkpoint')
    group=ready(api,3)
    assert group['ConfigurationEndpoint']==configuration
    for key,message in saved.items():
        assert connection.xpending(key,'workers')['pending']==1
        assert connection.xrange(key)[0][0]==message
    if fault=='final':
        with sqlite3.connect(streams['state']) as db:
            db.execute("CREATE TRIGGER fail_reshard BEFORE UPDATE ON elasticache_resources WHEN NEW.kind='replicationgroup' AND json_type(OLD.document,'$.Local.Resharding') IS NOT NULL AND json_type(NEW.document,'$.Local.Resharding') IS NULL BEGIN SELECT RAISE(FAIL,'resharding final checkpoint'); END")
    api.modify_replication_group_shard_configuration(ReplicationGroupId='streams',NodeGroupCount=1,ApplyImmediately=True,NodeGroupsToRetain=['0003'])
    if fault=='final':
        recover_checkpoint(streams,'resharding final checkpoint')
    group=ready(api,1)
    assert group['ConfigurationEndpoint']==configuration
    assert group['NodeGroups'][0]['NodeGroupId']=='0003'
    with streams['connect']() as recovered:
        for key,message in saved.items():
            assert recovered.xautoclaim(key,'workers','new-owner',min_idle_time=0)[1][0][0]==message
            assert recovered.xack(key,'workers',message)==1
    if fault is None:
        api.test_failover(ReplicationGroupId='streams',NodeGroupId='0003')
        ready(api,1)
    streams['process'].kill();streams['process'].wait(timeout=15);streams['restart']()
    ready(api,1)
    with redis.RedisCluster(host=configuration['Address'],port=configuration['Port'],password=TOKEN,ssl=True,
                           ssl_ca_certs=str(streams['state'].with_suffix('.elasticache')/'tls'/'ca.crt'),ssl_check_hostname=True) as recovered:
        for key in saved:
            assert recovered.xpending(key,'workers')['pending']==0
            assert recovered.xlen(key)==1


def recover_checkpoint(streams, message):
    deadline=time.monotonic()+90
    while message not in (streams['state'].parent/'server.log').read_text():
        assert time.monotonic()<deadline
        time.sleep(.1)
    # Writes after native migration but before the metadata retry must survive.
    with streams['connect']() as connection:
        connection.set('other:{checkpoint-12}','retained')
    with sqlite3.connect(streams['state']) as db:
        assert db.execute("SELECT count(*) FROM elasticache_resources WHERE kind='cluster'").fetchone()[0]==6
    streams['process'].kill();streams['process'].wait(timeout=15)
    with sqlite3.connect(streams['state']) as db: db.execute('DROP TRIGGER fail_reshard')
    streams['process'],_,_=streams['restart']()
    ready(streams['api'],3 if 'progress' in message else 1)
    with streams['connect']() as connection:
        assert connection.get('other:{checkpoint-12}')==b'retained'


@pytest.mark.parametrize('streams',['cluster'],indirect=True)
def test_resharding_validation_and_admission_are_atomic(streams):
    api=streams['api'];original=api.describe_replication_groups()['ReplicationGroups'][0]
    request=dict(ReplicationGroupId='streams',NodeGroupCount=3,ApplyImmediately=True)
    for fields in [dict(ApplyImmediately=False),dict(NodeGroupCount=0),dict(NodeGroupCount=91),dict(NodeGroupCount=2),
                   dict(NodeGroupCount=1),dict(NodeGroupCount=1,NodeGroupsToRemove=['0001','0001']),
                   dict(NodeGroupCount=1,NodeGroupsToRemove=['0001'],NodeGroupsToRetain=['0002']),
                   dict(ReshardingConfiguration=[dict(NodeGroupId='0001')]),
                   dict(ReshardingConfiguration=[dict(NodeGroupId='0003',PreferredAvailabilityZones=['eu-west-1a','eu-west-1b'])])]:
        failure('InvalidParameterValue',api.modify_replication_group_shard_configuration,**dict(request,**fields))
    failure('NodeGroupNotFoundFault',api.modify_replication_group_shard_configuration,**dict(request,NodeGroupCount=1,NodeGroupsToRemove=['9999']))
    def sparse_configuration(params, **kwargs):
        body=params['body']
        body['ReshardingConfiguration.ReshardingConfiguration.7.NodeGroupId']=body.pop('ReshardingConfiguration.ReshardingConfiguration.1.NodeGroupId')
    event='before-call.elasticache.ModifyReplicationGroupShardConfiguration'
    api.meta.events.register(event,sparse_configuration)
    try:
        failure('InvalidParameterValue',api.modify_replication_group_shard_configuration,
                **dict(request,ReshardingConfiguration=[dict(NodeGroupId='0001')]))
    finally:
        api.meta.events.unregister(event,sparse_configuration)
    with sqlite3.connect(streams['state']) as db:
        db.execute("CREATE TRIGGER fail_admission BEFORE UPDATE ON elasticache_resources WHEN NEW.kind='replicationgroup' AND json_type(NEW.document,'$.Local.Resharding') IS NOT NULL BEGIN SELECT RAISE(FAIL,'resharding admission'); END")
    failure('InternalError',api.modify_replication_group_shard_configuration,**request)
    with sqlite3.connect(streams['state']) as db:
        db.execute('DROP TRIGGER fail_admission')
        assert db.execute("SELECT count(*) FROM elasticache_resources WHERE kind='cluster'").fetchone()[0]==4
    assert api.describe_replication_groups()['ReplicationGroups']==[original]


@pytest.mark.parametrize('streams',['cluster'],indirect=True)
def test_concurrent_writes_and_explicit_placement_during_resharding(streams):
    api=streams['api'];stopped=threading.Event()
    key=next(f'other:{{traffic-{i}}}' for i in range(1000) if 5461<=redis.crc.key_slot(f'traffic-{i}'.encode())<=8191)
    def write():
        count=0
        with streams['connect']() as connection:
            while not stopped.is_set():
                count+=1;connection.set(key,str(count));time.sleep(.005)
        return count
    with ThreadPoolExecutor() as pool:
        writer=pool.submit(write)
        try:
            api.modify_replication_group_shard_configuration(ReplicationGroupId='streams',NodeGroupCount=3,ApplyImmediately=True,
                ReshardingConfiguration=[dict(NodeGroupId='0042',PreferredAvailabilityZones=['us-east-1c','us-east-1a'])])
            api.add_tags_to_resource(ResourceName=streams['document']['ARN'],Tags=[dict(Key='during',Value='migration')])
            group=ready(api,3)
            added=next(shard for shard in group['NodeGroups'] if shard['NodeGroupId']=='0042')
            assert [member['PreferredAvailabilityZone'] for member in added['NodeGroupMembers']]==['us-east-1c','us-east-1a']
            api.modify_replication_group_shard_configuration(ReplicationGroupId='streams',NodeGroupCount=2,ApplyImmediately=True,NodeGroupsToRemove=['0001'])
            ready(api,2)
        finally:
            stopped.set()
        count=writer.result(timeout=10)
    assert count>10
    with streams['connect']() as connection:
        assert connection.get(key)==str(count).encode()
    assert api.list_tags_for_resource(ResourceName=streams['document']['ARN'])['TagList']==[dict(Key='during',Value='migration')]


def test_redis_without_replicas_reshards_and_restores_snapshot(emulator):
    from test_elasticache import runtime
    from test_elasticache_replication import ready as group_ready
    from test_elasticache_snapshots import snapshot
    from test_sns import client
    _,endpoint,_=emulator('--redis-server',str(runtime()))
    api=client(endpoint,'elasticache')
    api.create_replication_group(ReplicationGroupId='streams',ReplicationGroupDescription='Resharding without replicas',Engine='redis',
        CacheNodeType='cache.t3.micro',NumNodeGroups=1,ReplicasPerNodeGroup=0,AutomaticFailoverEnabled=False,SnapshotRetentionLimit=0)
    group=ready(api,1);address=group['ConfigurationEndpoint']
    with redis.RedisCluster(host=address['Address'],port=address['Port']) as connection:
        connection.xgroup_create('queue','workers',id='0',mkstream=True)
        message=connection.xadd('queue',{'payload':b'pending\x00\xff'})
        connection.xreadgroup('workers','owner',{'queue':'>'})
        connection.set('expiration','value',px=120000)
        api.modify_replication_group_shard_configuration(ReplicationGroupId='streams',NodeGroupCount=2,ApplyImmediately=True,
            ReshardingConfiguration=[dict(NodeGroupId='0002',PreferredAvailabilityZones=['us-east-1b'])])
        ready(api,2)
        api.modify_replication_group_shard_configuration(ReplicationGroupId='streams',NodeGroupCount=1,ApplyImmediately=True,NodeGroupsToRemove=['0001'])
        ready(api,1)
    # Open through the original configuration endpoint after its original shard is gone.
    with redis.RedisCluster(host=address['Address'],port=address['Port']) as connection:
        assert connection.xpending('queue','workers')['pending']==1
        assert 0<connection.pttl('expiration')<120000
    api.create_snapshot(SnapshotName='resharded',ReplicationGroupId='streams');snapshot(api,'resharded')
    api.create_replication_group(ReplicationGroupId='restored',ReplicationGroupDescription='Restored resharded streams',Engine='redis',
        CacheNodeType='cache.t3.micro',AutomaticFailoverEnabled=False,SnapshotRetentionLimit=0,SnapshotName='resharded')
    recovered=group_ready(api,'restored')['ConfigurationEndpoint']
    with redis.RedisCluster(host=recovered['Address'],port=recovered['Port']) as connection:
        assert connection.xautoclaim('queue','workers','replacement',min_idle_time=0)[1]==[(message,{b'payload':b'pending\x00\xff'})]
    api.delete_replication_group(ReplicationGroupId='streams')
    api.delete_replication_group(ReplicationGroupId='restored')
    api.delete_snapshot(SnapshotName='resharded')


@pytest.mark.parametrize('streams',['cluster'],indirect=True)
def test_native_destination_crash_during_large_slot_migration(streams):
    import os
    import signal
    api=streams['api'];connection=streams['connect']()
    tag=next(f'migration-{i}' for i in range(1000) if 12000<=redis.crc.key_slot(f'migration-{i}'.encode())<12500)
    keys=[f'other:{{{tag}}}:{i}'.encode()+b'\x00\xff' for i in range(5000)]
    payload=b'payload\x00\xff'*450
    with connection.pipeline(transaction=False) as pipeline:
        for key in keys: pipeline.set(key,payload)
        assert all(pipeline.execute())
    stream=f'other:{{{tag}}}:stream'
    connection.xgroup_create(stream,'workers',id='0',mkstream=True)
    message=connection.xadd(stream,{'payload':b'stream\x00\xff'})
    connection.xreadgroup('workers','lost-worker',{stream:'>'})
    api.modify_replication_group_shard_configuration(ReplicationGroupId='streams',NodeGroupCount=3,ApplyImmediately=True)
    with sqlite3.connect(streams['state']) as db:
        group=json.loads(db.execute("SELECT document FROM elasticache_resources WHERE kind='replicationgroup'").fetchone()[0])
        name=group['Local']['Shards']['0003']['Primary']
        node=json.loads(db.execute("SELECT document FROM elasticache_resources WHERE kind='cluster' AND name=?",[name]).fetchone()[0])
    directory=streams['state'].with_suffix('.elasticache')/node['Local']['Id']
    fd=os.open(directory,os.O_RDONLY)
    try:
        with redis.Redis(unix_socket_path=f'/proc/self/fd/{fd}/admin.sock',username='__aws_mock_control',password=node['Local']['Rbac']['ControlPassword']) as native:
            deadline=time.monotonic()+90
            while True:
                count=native.dbsize()
                if count:
                    assert count<len(keys), 'Destination must fail while this slot still has keys to migrate'
                    break
                assert time.monotonic()<deadline
                time.sleep(.01)
            pid=int((directory/'redis.pid').read_text())
            os.kill(pid,signal.SIGKILL)
    finally:
        os.close(fd)
    ready(api,3,timeout=120)
    assert int((directory/'redis.pid').read_text())!=pid
    assert connection.mget(keys)==[payload]*len(keys)
    assert connection.xautoclaim(stream,'workers','replacement',min_idle_time=0)[1]==[(message,{b'payload':b'stream\x00\xff'})]


@pytest.mark.parametrize('engine', ['redis', 'valkey'])
@pytest.mark.parametrize('protocol', [2, 3])
def test_native_stream_delivery_and_pubsub_during_resharding(emulator, engine, protocol):
    import os
    from contextlib import ExitStack
    from test_elasticache import runtime
    from test_sns import client

    args = ['--redis-server', str(runtime())]
    if engine == 'valkey':
        executable = os.environ.get('AWS_MOCK_VALKEY_SERVER')
        if not executable:
            pytest.skip('Set AWS_MOCK_VALKEY_SERVER to a native Valkey executable')
        args += ['--cache-runtime', executable]
    _, endpoint, _ = emulator(*args)
    api = client(endpoint, 'elasticache')
    api.create_replication_group(
        ReplicationGroupId='streams', ReplicationGroupDescription='Live stream and notification migration',
        Engine=engine, CacheNodeType='cache.t3.micro', NumNodeGroups=2,
        ReplicasPerNodeGroup=0, AutomaticFailoverEnabled=False, SnapshotRetentionLimit=0)
    group = ready(api, 2)
    address = group['ConfigurationEndpoint']
    subscriber = group['NodeGroups'][0]['PrimaryEndpoint']
    # This slot moves from 0002 to 0003 on scale-out, then to retained 0001.
    tag = next(f'live-{i}' for i in range(1000)
               if 12000 <= redis.crc.key_slot(f'live-{i}'.encode()) < 12500)
    key = f'{{{tag}}}:queue'
    channel = b'events:jobs\x00\xff'
    stopped = threading.Event()
    started = threading.Event()
    script = """
        local id = redis.call('XADD', KEYS[1], '*', 'payload', ARGV[1])
        redis.call('PUBLISH', ARGV[2], ARGV[1])
        return id
    """
    with redis.RedisCluster(host=address['Address'], port=address['Port'], protocol=protocol,
                            socket_timeout=10) as connection, \
            redis.Redis(host=subscriber['Address'], port=subscriber['Port'], protocol=protocol,
                        socket_timeout=10) as listener, listener.pubsub() as subscription, ExitStack() as sockets:
        connection.xgroup_create(key, 'workers', id='0', mkstream=True)
        deleted = connection.xadd(key, {'payload': 'deleted pending delivery'})
        connection.xreadgroup('workers', 'lost-worker', {key: '>'})
        connection.xdel(key, deleted)
        subscription.psubscribe(b'events:*')
        assert subscription.get_message(timeout=5)['type'] == 'psubscribe'

        # redis-py 7.4 cannot resolve ASK for a new shard outside its cached topology.
        # Start at the retained node and follow only explicit server redirects.
        nodes = {}

        def routed(command, *args, **kwargs):
            node = listener
            for _ in range(8):
                try:
                    return getattr(node, command)(*args, **kwargs)
                except redis.exceptions.AskError as redirect:
                    assert redirect.slot_id == redis.crc.key_slot(key.encode())
                    if redirect.node_addr not in nodes:
                        nodes[redirect.node_addr] = sockets.enter_context(redis.Redis(
                            host=redirect.host, port=redirect.port, protocol=protocol,
                            single_connection_client=True, socket_timeout=10))
                    node = nodes[redirect.node_addr]
                    if not isinstance(redirect, redis.exceptions.MovedError):
                        node.execute_command('ASKING')
            pytest.fail('Slot redirect loop')

        def deliver():
            delivered = []
            while not stopped.is_set():
                payload = str(len(delivered)).encode() + b'\x00\xff'
                message = routed("eval", script, 1, key, payload, channel)
                notification = subscription.get_message(ignore_subscribe_messages=True, timeout=5)
                assert notification is not None
                assert notification['type'] == 'pmessage'
                assert notification['channel'] == channel
                assert notification['data'] == payload
                result = routed('xreadgroup', 'workers', 'lost-worker', {key: '>'}, count=1)
                entries = list(result.values())[0][0] if protocol == 3 else result[0][1]
                assert entries == [(message, {b'payload': payload})]
                delivered.append((message, {b'payload': payload}))
                started.set()
                time.sleep(.01)
            return delivered

        with ThreadPoolExecutor(max_workers=1) as pool:
            worker = pool.submit(deliver)
            try:
                assert started.wait(10), 'Native stream worker did not start'
                api.modify_replication_group_shard_configuration(
                    ReplicationGroupId='streams', NodeGroupCount=3, ApplyImmediately=True)
                ready(api, 3)
                if worker.done():
                    worker.result()
                api.modify_replication_group_shard_configuration(
                    ReplicationGroupId='streams', NodeGroupCount=1, ApplyImmediately=True,
                    NodeGroupsToRetain=['0001'])
                final = ready(api, 1)
                assert final['ConfigurationEndpoint'] == address
            finally:
                stopped.set()
            delivered = worker.result(timeout=15)
        assert delivered
        # The original pattern subscription survives both topology changes.
        listener.publish(channel, b'after migration')
        assert subscription.get_message(ignore_subscribe_messages=True, timeout=5)['data'] == b'after migration'
        assert listener.xpending(key, 'workers')['pending'] == len(delivered) + 1
        claimed = listener.xautoclaim(key, 'workers', 'replacement', min_idle_time=0,
                                       count=len(delivered) + 1)
        assert claimed == [b'0-0', delivered, [deleted]]
        assert listener.xack(key, 'workers', *(message for message, _ in delivered)) == len(delivered)
        assert listener.xpending(key, 'workers')['pending'] == 0
        assert listener.xrange(key) == delivered
    api.delete_replication_group(ReplicationGroupId='streams')
