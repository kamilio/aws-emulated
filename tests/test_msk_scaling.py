import json
import os
import sqlite3
import time
import uuid

import pytest
import requests
from pathlib import Path
from urllib.parse import quote
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from test_msk_configuration_updates import broker_state, complete, send
from test_msk_lifecycle import assert_closed
from test_msk_tls import cluster, active, settings


def scale(api, arn, count):
    current = api.describe_cluster(ClusterArn=arn)['ClusterInfo']['CurrentVersion']
    return api.update_broker_count(ClusterArn=arn, CurrentVersion=current, TargetNumberOfBrokerNodes=count)['ClusterOperationArn']


def create_topic(admin, name, replication):
    admin.create_topics([NewTopic(name,num_partitions=2,replication_factor=replication)],request_timeout=30,operation_timeout=25)[name].result(timeout=35)


def test_live_scale_out_keeps_brokers_connections_data_and_offsets(emulator):
    process, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    api, arn, _, _, _ = cluster(endpoint, mode='TLS_PLAINTEXT')
    endpoints, original = active(api, arn)
    config = settings(endpoints['BootstrapBrokerStringTls'], database.with_suffix('.msk')/'ca.crt')
    brokers, pids = broker_state(database)
    admin = AdminClient(config); create_topic(admin,'durable',2)
    producer = send(config,'durable',b'committed')
    send(config,'durable',b'unread',producer=producer)
    consumer_config = dict(config, **{'group.id':uuid.uuid4().hex,'enable.auto.commit':False})
    consumer = Consumer(consumer_config)
    try:
        # Select partition explicitly for stable committed-offset verification.
        producer2 = Producer(dict(config, **{'acks':'all'}))
        producer2.produce('durable',partition=0,value=b'offset-check'); assert producer2.flush(10)==0
        consumer.assign([TopicPartition('durable',0,0)])
        message=consumer.poll(15);assert message is not None and not message.error()
        consumer.commit(message=message,asynchronous=False)
        committed=consumer.committed([TopicPartition('durable',0)],timeout=10)[0].offset
    finally:consumer.close()
    for count in [1,2,3,31]:
        with pytest.raises(ClientError): scale(api,arn,count)
    rejected=requests.put(endpoint+'/v1/clusters/'+quote(arn,safe='')+'/nodes/count',json={'currentVersion':original['CurrentVersion'],'targetNumberOfBrokerNodes':0},timeout=5)
    assert rejected.status_code==400
    assert api.list_cluster_operations(ClusterArn=arn)['ClusterOperationInfoList']==[]
    operation=scale(api,arn,4)
    operation_info=complete(api,operation)
    assert operation_info['OperationType']=='UPDATE_BROKER_COUNT'
    assert operation_info['SourceClusterInfo']['NumberOfBrokerNodes']==2
    assert operation_info['TargetClusterInfo']['NumberOfBrokerNodes']==4
    updated=active(api,arn)
    assert updated[1]['NumberOfBrokerNodes']==4 and updated[1]['CurrentVersion']!=original['CurrentVersion']
    assert broker_state(database)[0][:2]==brokers
    assert set(pids)<=set(broker_state(database)[1])
    for field,addresses in endpoints.items():
        if field=='ResponseMetadata':continue
        assert updated[0][field]==addresses
    nodes=api.list_nodes(ClusterArn=arn)['NodeInfoList'];assert len(nodes)==4
    assert sorted(node['BrokerNodeInfo']['BrokerId'] for node in nodes)==[0,1,2,3]
    assert len({node['BrokerNodeInfo']['ClientSubnet'] for node in nodes})==2
    with pytest.raises(ClientError):
        api.update_broker_count(ClusterArn=arn,CurrentVersion=original['CurrentVersion'],TargetNumberOfBrokerNodes=6)
    # This existing AdminClient can still reach an original proxy connection.
    create_topic(admin,'four-replicas',4)
    metadata=admin.list_topics('four-replicas',timeout=15)
    assert set(metadata.brokers)=={0,1,2,3}
    assert all(set(partition.replicas)=={0,1,2,3} for partition in metadata.topics['four-replicas'].partitions.values())
    send(config,'durable',b'after-growth',producer=producer)
    send(config,'four-replicas',b'all-four')
    # Added brokers also participate in the AWS topic-management control path.
    api.create_topic(ClusterArn=arn,TopicName='managed-four',PartitionCount=4,ReplicationFactor=4)
    assert api.describe_topic(ClusterArn=arn,TopicName='managed-four')['ReplicationFactor']==4
    send(config,'managed-four',b'created through AWS after growth')
    api.delete_topic(ClusterArn=arn,TopicName='managed-four')
    del producer,producer2,admin
    process.kill();process.wait(timeout=15);emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    restored=active(api,arn)
    assert {k:v for k,v in restored[0].items() if k!='ResponseMetadata'}=={k:v for k,v in updated[0].items() if k!='ResponseMetadata'}
    assert restored[1]['CurrentVersion']==updated[1]['CurrentVersion']
    consumer=Consumer(consumer_config)
    try:
        assert consumer.committed([TopicPartition('durable',0)],timeout=15)[0].offset==committed
        consumer.assign([TopicPartition('four-replicas',0,0),TopicPartition('four-replicas',1,0)])
        message=consumer.poll(15);assert message is not None and not message.error() and message.value()==b'all-four'
    finally:consumer.close()
    assert api.describe_cluster_operation(ClusterOperationArn=operation)['ClusterOperationInfo']==operation_info
    ports=[port for broker in broker_state(database)[0] for port in broker.values() if port is not None]
    api.delete_cluster(ClusterArn=arn);assert_closed(ports)
    assert not [p for p in database.with_suffix('.msk').iterdir() if p.is_dir()]


def gated_runtime(tmp_path, blocked_node, fail=False):
    import sys
    executable=os.environ.get('AWS_MOCK_REDPANDA',str(Path('.tools/redpanda/run').resolve()))
    gate=tmp_path/'broker-gate';gate.touch()
    wrapper=tmp_path/'redpanda-gated'
    wrapper.write_text(f'''#!{sys.executable}
import json,os,sys,time
from pathlib import Path
config=json.loads(Path(sys.argv[sys.argv.index('--redpanda-cfg')+1]).read_text())
if config['redpanda']['node_id']=={blocked_node}:
 while Path({str(gate)!r}).exists():
  if {fail!r}: raise SystemExit(23)
  time.sleep(.05)
os.execv({executable!r},[{executable!r},*sys.argv[1:]])
''')
    wrapper.chmod(0o755)
    return str(wrapper),gate


@pytest.mark.parametrize('outcome',['restart','delete'])
def test_partial_scale_out_recovers_or_deletes_joined_brokers(emulator,tmp_path,monkeypatch,outcome):
    executable,gate=gated_runtime(tmp_path,blocked_node=3)
    monkeypatch.setenv('AWS_MOCK_REDPANDA',executable)
    process,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    api,arn,_,_,_=cluster(endpoint,mode='PLAINTEXT')
    endpoints,original=active(api,arn)
    brokers,pids=broker_state(database)
    config=settings(endpoints['BootstrapBrokerString'])
    admin=AdminClient(config);create_topic(admin,'before-interruption',2)
    send(config,'before-interruption',b'keep-through-membership-change')
    operation=scale(api,arn,4)
    deadline=time.monotonic()+45
    while time.monotonic()<deadline:
        nodes=requests.get(f'http://127.0.0.1:{brokers[0]["admin"]}/v1/brokers',timeout=3).json()
        if len(nodes)==3:break
        time.sleep(.1)
    assert len(nodes)==3,nodes
    pending=api.describe_cluster(ClusterArn=arn)['ClusterInfo']
    assert pending['State']=='UPDATING' and pending['CurrentVersion']==original['CurrentVersion']
    assert pending['NumberOfBrokerNodes']==2 and pending['ActiveOperationArn']==operation
    assert api.get_bootstrap_brokers(ClusterArn=arn)['BootstrapBrokerString']==endpoints['BootstrapBrokerString']
    with pytest.raises(ClientError):scale(api,arn,6)
    allocated,_=broker_state(database);assert len(allocated)==4
    assert allocated[:2]==brokers
    if outcome=='restart':
        process.kill();process.wait(timeout=15);gate.unlink();emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
        assert complete(api,operation)['OperationState']=='UPDATE_COMPLETE'
        assert active(api,arn)[1]['NumberOfBrokerNodes']==4
        assert broker_state(database)[0]==allocated
        consumer=Consumer(dict(config,**{'group.id':uuid.uuid4().hex,'enable.auto.commit':False}))
        try:
            consumer.assign([TopicPartition('before-interruption',0,0),TopicPartition('before-interruption',1,0)])
            message=consumer.poll(15)
            assert message is not None and not message.error() and message.value()==b'keep-through-membership-change'
        finally:consumer.close()
    del admin
    api.delete_cluster(ClusterArn=arn)
    assert_closed([port for broker in allocated for port in broker.values() if port is not None])
    assert not [p for p in database.with_suffix('.msk').iterdir() if p.is_dir()]
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM msk_operations').fetchone()[0]==0


@pytest.mark.parametrize('restart',[False,True])
def test_failed_new_broker_retries_saved_identity_and_recovery_keeps_pending_intent(emulator,tmp_path,monkeypatch,restart):
    executable,gate=gated_runtime(tmp_path,blocked_node=2,fail=True)
    monkeypatch.setenv('AWS_MOCK_REDPANDA',executable)
    process,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    api,arn,_,_,_=cluster(endpoint,mode='PLAINTEXT')
    endpoints,original=active(api,arn)
    operation=scale(api,arn,4)
    deadline=time.monotonic()+20
    while time.monotonic()<deadline:
        info=api.describe_cluster(ClusterArn=arn)['ClusterInfo']
        if info.get('StateInfo',{}).get('Code')=='BROKER_SCALE_RETRY':break
        time.sleep(.05)
    assert info['StateInfo']['Code']=='BROKER_SCALE_RETRY'
    assert info['State']=='UPDATING' and info['CurrentVersion']==original['CurrentVersion']
    allocated,_=broker_state(database)
    if restart:
        process.kill();process.wait(timeout=15)
        with pytest.raises(AssertionError,match='Redpanda exited'):
            emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
        with sqlite3.connect(database) as db:
            saved=json.loads(db.execute('SELECT info FROM msk_clusters WHERE arn=?',[arn]).fetchone()[0])
            assert saved['state']=='UPDATING' and saved['activeOperationArn']==operation
    gate.unlink()
    if restart:emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    complete(api,operation)
    assert active(api,arn)[1]['NumberOfBrokerNodes']==4
    assert broker_state(database)[0]==allocated
    api.delete_cluster(ClusterArn=arn)


def test_scale_out_replicates_scram_users_and_rotates_credentials_on_new_nodes(emulator):
    from test_msk_scram import create, create_secret, authenticated, wait_access
    from test_msk_lifecycle import client
    process,endpoint,database=emulator()
    api,arn=create(endpoint)
    endpoints,_=active(api,arn)
    secret=create_secret(endpoint)
    assert api.batch_associate_scram_secret(ClusterArn=arn,SecretArnList=[secret])['UnprocessedScramSecrets']==[]
    original=authenticated(endpoints,database)
    admin=AdminClient(original);create_topic(admin,'before-scram-growth',2)
    producer=send(original,'before-scram-growth',b'before')
    complete(api,scale(api,arn,4))
    updated,_=active(api,arn)
    assert updated['BootstrapBrokerStringSaslScram']==endpoints['BootstrapBrokerStringSaslScram']
    all_addresses=[node['BrokerNodeInfo']['Endpoints'][0] for node in api.list_nodes(ClusterArn=arn)['NodeInfoList']]
    assert len(all_addresses)==4
    for address in all_addresses[2:]:
        config=authenticated({'BootstrapBrokerStringSaslScram':address},database)
        assert len(AdminClient(config).list_topics(timeout=10).brokers)==4
        wait_access(dict(config,**{'sasl.password':'incorrect'}),False)
    create_topic(admin,'scram-four-replicas',4)
    send(original,'before-scram-growth',b'after',producer=producer)
    send(original,'scram-four-replicas',b'all-four')
    client('secretsmanager',endpoint).put_secret_value(SecretId=secret,SecretString=json.dumps({'username':'developer','password':'after-scale-password'}))
    rotated=authenticated(updated,database,password='after-scale-password')
    wait_access(rotated);wait_access(original,False)
    for address in all_addresses:
        wait_access(dict(rotated,**{'bootstrap.servers':address}))
    del admin,producer
    process.kill();process.wait(timeout=15);emulator()
    assert active(api,arn)[1]['NumberOfBrokerNodes']==4
    wait_access(rotated)
    api.delete_cluster(ClusterArn=arn)
    client('secretsmanager',endpoint).delete_secret(SecretId=secret,ForceDeleteWithoutRecovery=True)


def test_scale_completion_write_failure_retries_without_restarting_joined_brokers(emulator):
    _,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    api,arn,_,_,_=cluster(endpoint,mode='PLAINTEXT')
    endpoints,original=active(api,arn)
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER fail_scale_completion BEFORE UPDATE OF info ON msk_clusters
            WHEN json_extract(OLD.info,'$.state')='UPDATING'
             AND json_extract(NEW.info,'$.state')='ACTIVE'
            BEGIN SELECT RAISE(FAIL,'injected scale completion write failure'); END""")
    operation=scale(api,arn,4)
    deadline=time.monotonic()+45
    while time.monotonic()<deadline:
        if 'injected scale completion write failure' in database.with_name('server.log').read_text():break
        time.sleep(.05)
    else:raise AssertionError('Scale completion did not reach injected database failure')
    allocated,pids=broker_state(database)
    assert len(pids)==4
    info=api.describe_cluster(ClusterArn=arn)['ClusterInfo']
    assert info['State']=='UPDATING' and info['CurrentVersion']==original['CurrentVersion']
    assert info['NumberOfBrokerNodes']==2
    # Existing connections already reach the joined membership while persistence retries.
    admin=AdminClient(settings(endpoints['BootstrapBrokerString']))
    create_topic(admin,'write-retry-four-replicas',4)
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_scale_completion')
    complete(api,operation)
    assert broker_state(database)==(allocated,pids)
    assert active(api,arn)[1]['NumberOfBrokerNodes']==4
    del admin
    api.delete_cluster(ClusterArn=arn)
