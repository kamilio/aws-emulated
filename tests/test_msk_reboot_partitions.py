import time

import boto3
from botocore.config import Config
import pytest
from botocore.exceptions import ClientError
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from test_msk_tls import cluster, active, settings
from test_msk_configuration_updates import complete
from test_msk_broker_type import messages
from test_rds import client


def pids(state):
    return {int(p.parent.parent.name):int(p.read_text()) for p in state.with_suffix('.msk').glob('*/[0-9]*/data/pid.lock')}


def failure(api, operation, **kwargs):
    with pytest.raises(ClientError) as caught:getattr(api,operation)(**kwargs)
    assert caught.value.response['Error']['Code']=='BadRequestException',caught.value


def test_native_partition_metadata_and_selected_broker_reboot(emulator):
    process,endpoint,state=emulator();api,arn,_,_,_=cluster(endpoint,'PLAINTEXT',False)
    api=boto3.client('kafka',endpoint_url=endpoint,region_name='us-east-1',aws_access_key_id='test',aws_secret_access_key='test',config=Config(retries={'max_attempts':0},parameter_validation=False))
    endpoints,original=active(api,arn);config=settings(endpoints['BootstrapBrokerString']);admin=AdminClient(config)
    admin.create_topics([NewTopic('partitions',num_partitions=3,replication_factor=2)],operation_timeout=20)['partitions'].result(timeout=25)
    producer=Producer(dict(config,**{'acks':'all','message.timeout.ms':15000}))
    producer.produce('partitions',partition=0,value=b'before-reboot');assert producer.flush(20)==0
    first=api.describe_topic_partitions(ClusterArn=arn,TopicName='partitions',MaxResults=1)
    rows=first['Partitions'];token=first['NextToken']
    while token:
        page=api.describe_topic_partitions(ClusterArn=arn,TopicName='partitions',MaxResults=1,NextToken=token)
        rows+=page['Partitions'];token=page.get('NextToken')
    native=admin.list_topics(timeout=15).topics['partitions'].partitions
    assert [p['Partition'] for p in rows]==[0,1,2]
    for p in rows:
        expected=native[p['Partition']]
        assert p['Leader']==expected.leader and p['Replicas']==expected.replicas and set(p['Isr'])==set(expected.isrs)
    failure(api,'describe_topic_partitions',ClusterArn=arn,TopicName='partitions',MaxResults=0)
    failure(api,'describe_topic_partitions',ClusterArn=arn,TopicName='partitions',NextToken='invalid')
    api.create_topic(ClusterArn=arn,TopicName='other',PartitionCount=1,ReplicationFactor=2)
    failure(api,'describe_topic_partitions',ClusterArn=arn,TopicName='other',NextToken=first['NextToken'])
    before=pids(state);target=0
    assert target in {int(n['BrokerNodeInfo']['BrokerId']) for n in api.list_nodes(ClusterArn=arn)['NodeInfoList']}
    operation=api.reboot_broker(ClusterArn=arn,BrokerIds=[str(target)])['ClusterOperationArn']
    result=complete(api,operation)
    assert result['OperationType']=='REBOOT_BROKER'
    after=pids(state);assert after[target]!=before[target]
    assert all(after[n]==pid for n,pid in before.items() if n!=target)
    current=api.describe_cluster(ClusterArn=arn)['ClusterInfo']
    assert current['State']=='ACTIVE' and current['CurrentBrokerSoftwareInfo']==original['CurrentBrokerSoftwareInfo']
    assert api.get_bootstrap_brokers(ClusterArn=arn)['BootstrapBrokerString']==endpoints['BootstrapBrokerString']
    rows=api.describe_topic_partitions(ClusterArn=arn,TopicName='partitions')['Partitions']
    assert all(p['Leader'] in p['Isr'] and len(p['Isr'])==2 for p in rows)
    producer.produce('partitions',partition=0,value=b'after-reboot');assert producer.flush(20)==0
    assert messages(config,'partitions',2)==[b'before-reboot',b'after-reboot']
    for ids in [[],['0','1'],['no-id'],['99'],['-1']]:failure(api,'reboot_broker',ClusterArn=arn,BrokerIds=ids)
    other=client(endpoint,'kafka',account='222222222222')
    with pytest.raises(ClientError) as caught:other.reboot_broker(ClusterArn=arn,BrokerIds=['0'])
    assert caught.value.response['Error']['Code']=='NotFoundException'
    process.terminate();process.wait(timeout=30);emulator()
    restored,_=active(api,arn)
    assert complete(api,operation)['OperationType']=='REBOOT_BROKER'
    assert messages(settings(restored['BootstrapBrokerString']),'partitions',2)==[b'before-reboot',b'after-reboot']
    api.delete_cluster(ClusterArn=arn)


def test_pending_reboot_completes_after_emulator_restart(emulator):
    process,endpoint,state=emulator();api,arn,_,_,_=cluster(endpoint,'PLAINTEXT',False)
    endpoints,_=active(api,arn);config=settings(endpoints['BootstrapBrokerString'])
    api.create_topic(ClusterArn=arn,TopicName='durable',PartitionCount=1,ReplicationFactor=2)
    producer=Producer(dict(config,**{'acks':'all','message.timeout.ms':15000}))
    producer.produce('durable',partition=0,value=b'durable');assert producer.flush(20)==0
    operation=api.reboot_broker(ClusterArn=arn,BrokerIds=['0'])['ClusterOperationArn']
    process.kill();process.wait(timeout=15);emulator()
    complete(api,operation)
    endpoints,_=active(api,arn)
    assert messages(settings(endpoints['BootstrapBrokerString']),'durable',1)==[b'durable']
    assert len(pids(state))==2
    api.delete_cluster(ClusterArn=arn)


def test_failed_native_reboot_reports_failure_and_stops_runtime(emulator):
    _,endpoint,state=emulator();api,arn,_,_,_=cluster(endpoint,'PLAINTEXT',False)
    endpoints,_=active(api,arn)
    root=next(state.with_suffix('.msk').glob('*/0/redpanda.yaml'))
    original=root.read_bytes()
    root.write_text('redpanda: invalid-local-test-config\n')
    try:
        operation=api.reboot_broker(ClusterArn=arn,BrokerIds=['0'])['ClusterOperationArn']
        result=complete(api,operation,'UPDATE_FAILED')
        assert result['OperationType']=='REBOOT_BROKER' and result['ErrorInfo']['ErrorCode']
        info=api.describe_cluster(ClusterArn=arn)['ClusterInfo']
        assert info['State']=='FAILED' and info['StateInfo']['Code']=='BROKER_REBOOT_FAILED'
        from test_msk_lifecycle import assert_closed
        assert_closed([int(v.rsplit(':',1)[1]) for v in endpoints['BootstrapBrokerString'].split(',')])
    finally:
        root.write_bytes(original)
        api.delete_cluster(ClusterArn=arn)
