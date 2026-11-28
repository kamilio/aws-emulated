import json
import os
import sqlite3

import pytest
from botocore.exceptions import ClientError, EventStreamError
from test_lambda_kinesis import SOURCE, setup, write, settled
from test_lambda_kinesis_bisection import setup_poison
from test_lambda_runtime import create as function
from test_lambda_sqs import runtime, receive
from test_kinesis_consumers import register, subscription, event
from test_sns_http import wait


def start(emulator):return emulator(executable=os.environ.get('AWS_MOCK_LAMBDA_EFO_BINARY'))
def mapping(api,name,consumer,**options):
    return api.create_event_source_mapping(FunctionName=name,EventSourceArn=consumer['ConsumerARN'],StartingPosition='TRIM_HORIZON',**options)
def ids(value):return [r['kinesis']['sequenceNumber'] for r in value['records']]
def owned(database,mid):
    with sqlite3.connect(database) as db:return db.execute('SELECT count(*) FROM kinesis_subscriptions WHERE token=?',['lambda:'+mid]).fetchone()[0]


def test_consumer_mapping_configuration_scope_validation_and_atomic_rollback(emulator,name):
    _,endpoint,database=start(emulator);api,kinesis,_,arn,_=setup(endpoint,name)
    consumer=register(kinesis,arn)
    result=mapping(api,name,consumer,Enabled=False);mid=result['UUID']
    assert result['EventSourceArn']==consumer['ConsumerARN']
    assert api.list_event_source_mappings(EventSourceArn=consumer['ConsumerARN'])['EventSourceMappings'][0]['UUID']==mid
    assert api.list_event_source_mappings(EventSourceArn=arn)['EventSourceMappings']==[]
    with pytest.raises(ClientError,match='ResourceConflictException'):mapping(api,name,consumer,Enabled=False)
    for source in [consumer['ConsumerARN']+'0',consumer['ConsumerARN'].replace('us-east-1','eu-west-1'),consumer['ConsumerARN'].replace('000000000000','111111111111')]:
        with pytest.raises(ClientError):mapping(api,name,{'ConsumerARN':source},Enabled=False)
    api.update_event_source_mapping(UUID=mid,BatchSize=2,MaximumBatchingWindowInSeconds=1)
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER refuse_mapping BEFORE INSERT ON lambda_stream_sources BEGIN SELECT RAISE(ABORT,'source checkpoint failure'); END")
    other=register(kinesis,arn,'other')
    with pytest.raises(ClientError):mapping(api,name,other,Enabled=False)
    assert len(api.list_event_source_mappings()['EventSourceMappings'])==1
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER refuse_mapping')
    api.delete_event_source_mapping(UUID=mid)
    assert kinesis.describe_stream_consumer(ConsumerARN=consumer['ConsumerARN'])['ConsumerDescription']['ConsumerStatus']=='ACTIVE'


def test_efo_native_filter_partial_retry_parent_order_and_restart(emulator,name,runtime):
    process,endpoint,database=start(emulator);api,kinesis,sqs,arn,audit=setup(endpoint,name,mode='partial',publish=True)
    api.create_alias(FunctionName=name,Name='live',FunctionVersion='1');consumer=register(kinesis,arn)
    m=mapping(api,name+':live',consumer,Enabled=False,BatchSize=3,MaximumBatchingWindowInSeconds=1,FunctionResponseTypes=['ReportBatchItemFailures'],FilterCriteria={'Filters':[{'Pattern':json.dumps({'partitionKey':['p']})}]})
    kinesis.put_record(StreamName=name,PartitionKey='ignored',Data=b'filtered')
    sequences=[write(kinesis,name,value) for value in [b'one',b'retry',b'\x00three\xff']]
    api.update_event_source_mapping(UUID=m['UUID'],Enabled=True)
    first,second=receive(sqs,audit),receive(sqs,audit)
    assert ids(first)==sequences and ids(second)==sequences[1:]
    assert all(r['eventSourceARN']==arn for r in first['records'])
    assert first['version']==second['version']=='1' and second['attempts']==[2,2]
    settled(database,m['UUID'],sequences[-1])
    shard=first['records'][0]['eventID'].split(':')[0]
    api.update_event_source_mapping(UUID=m['UUID'],Enabled=False);assert owned(database,m['UUID'])==0
    parent=write(kinesis,name,b'parent-tail')
    kinesis.split_shard(StreamARN=arn,ShardToSplit=shard,NewStartingHashKey=str(2**127))
    left=kinesis.put_record(StreamARN=arn,PartitionKey='p',ExplicitHashKey='0',Data=b'left')['SequenceNumber']
    right=kinesis.put_record(StreamARN=arn,PartitionKey='p',ExplicitHashKey=str(2**128-1),Data=b'right')['SequenceNumber']
    process.kill();process.wait(timeout=10);start(emulator)
    api.update_event_source_mapping(UUID=m['UUID'],Enabled=True)
    assert ids(receive(sqs,audit))==[parent]
    assert {tuple(ids(receive(sqs,audit))) for _ in range(2)}=={(left,),(right,)}
    settled(database,m['UUID'],right)
    with sqlite3.connect(database) as db:assert not db.execute('SELECT 1 FROM kinesis_subscriptions WHERE token=? AND shard=?',['lambda:'+m['UUID'],shard]).fetchone()
    api.delete_event_source_mapping(UUID=m['UUID']);assert owned(database,m['UUID'])==0
    api.delete_function(FunctionName=name)


def test_efo_native_failure_destination_reports_stream_not_consumer_arn(emulator,name,runtime):
    _,endpoint,database=start(emulator);api,kinesis,sqs,arn,audit=setup_poison(endpoint,name)
    consumer=register(kinesis,arn);dead=sqs.create_queue(QueueName=name+'-dead')['QueueUrl'];dead_arn=sqs.get_queue_attributes(QueueUrl=dead,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    m=mapping(api,name,consumer,Enabled=False,BatchSize=2,BisectBatchOnFunctionError=True,MaximumRetryAttempts=0,DestinationConfig={'OnFailure':{'Destination':dead_arn}})
    bad,good=[write(kinesis,name,value) for value in [b'poison',b'healthy']]
    api.update_event_source_mapping(UUID=m['UUID'],Enabled=True)
    for expected in [[bad,good],[bad],[good]]:assert ids(receive(sqs,audit))==expected
    failed=receive(sqs,dead);assert failed['KinesisBatchInfo']['streamArn']==arn
    assert failed['KinesisBatchInfo']['startSequenceNumber']==failed['KinesisBatchInfo']['endSequenceNumber']==bad
    settled(database,m['UUID'],good);api.delete_event_source_mapping(UUID=m['UUID']);api.delete_function(FunctionName=name)


def test_consumer_deletion_does_not_rebind_mapping_to_same_named_replacement(emulator,name,runtime):
    _,endpoint,database=start(emulator);api,kinesis,sqs,arn,audit=setup(endpoint,name)
    consumer=register(kinesis,arn);m=mapping(api,name,consumer,BatchSize=1)
    first=write(kinesis,name,b'first');assert ids(receive(sqs,audit))==[first];settled(database,m['UUID'],first)
    kinesis.deregister_stream_consumer(ConsumerARN=consumer['ConsumerARN']);replacement=register(kinesis,arn);assert replacement['ConsumerARN']!=consumer['ConsumerARN']
    second=write(kinesis,name,b'pending')
    wait(lambda:'registered consumer does not exist' in api.get_event_source_mapping(UUID=m['UUID'])['LastProcessingResult'])
    assert not sqs.receive_message(QueueUrl=audit,WaitTimeSeconds=1).get('Messages')
    with sqlite3.connect(database) as db:assert db.execute('SELECT checkpoint FROM lambda_stream_shards WHERE mapping=?',[m['UUID']]).fetchone()[0]==int(first)
    api.delete_event_source_mapping(UUID=m['UUID'])
    m=mapping(api,name,replacement,BatchSize=2)
    assert ids(receive(sqs,audit))==[first,second];settled(database,m['UUID'],second)
    api.delete_event_source_mapping(UUID=m['UUID']);api.delete_function(FunctionName=name)


def test_sdk_subscription_and_lambda_share_consumer_shard_ownership(emulator,name,runtime):
    _,endpoint,database=start(emulator);api,kinesis,sqs,arn,audit=setup(endpoint,name)
    consumer=register(kinesis,arn);shard=kinesis.list_shards(StreamARN=arn)['Shards'][0]['ShardId']
    stream,reader=subscription(kinesis,consumer,shard);assert event(reader)['Records']==[]
    m=mapping(api,name,consumer,BatchSize=1);seq=write(kinesis,name,b'after-takeover')
    wait(lambda:'already has a subscription' in api.get_event_source_mapping(UUID=m['UUID'])['LastProcessingResult'])
    assert ids(receive(sqs,audit))==[seq];settled(database,m['UUID'],seq)
    with pytest.raises(EventStreamError,match='ResourceInUseException'):
        for _ in range(15):event(reader)
    stream.close();assert owned(database,m['UUID'])==1
    api.update_event_source_mapping(UUID=m['UUID'],Enabled=False);assert owned(database,m['UUID'])==0
    stream,reader=subscription(kinesis,consumer,shard,'LATEST');assert event(reader)['Records']==[];stream.close()
    api.delete_event_source_mapping(UUID=m['UUID']);api.delete_function(FunctionName=name)


def test_consumer_mapping_recovers_after_lambda_module_removal(emulator,name,runtime):
    reduced=os.environ.get('AWS_MOCK_EFO_KINESIS_ONLY_BINARY')
    if not reduced:pytest.skip('Set AWS_MOCK_EFO_KINESIS_ONLY_BINARY')
    process,endpoint,database=start(emulator);api,kinesis,sqs,arn,audit=setup(endpoint,name)
    consumer=register(kinesis,arn);m=mapping(api,name,consumer,BatchSize=1)
    first=write(kinesis,name,b'first');assert ids(receive(sqs,audit))==[first];settled(database,m['UUID'],first)
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=reduced)
    second=write(kinesis,name,b'while-lambda-absent')
    assert kinesis.describe_stream_consumer(ConsumerARN=consumer['ConsumerARN'])['ConsumerDescription']['ConsumerStatus']=='ACTIVE'
    process.kill();process.wait(timeout=10);start(emulator)
    assert ids(receive(sqs,audit))==[second];settled(database,m['UUID'],second)
    api.delete_event_source_mapping(UUID=m['UUID']);api.delete_function(FunctionName=name)


def test_registered_consumers_have_independent_lambda_positions(emulator,name,runtime):
    _,endpoint,database=start(emulator);api,kinesis,sqs,arn,audit=setup(endpoint,name)
    history=write(kinesis,name,b'history');trim=register(kinesis,arn,'history');latest=register(kinesis,arn,'tail')
    tail_audit=sqs.create_queue(QueueName=name+'-tail')['QueueUrl']
    function(api,name+'-tail',SOURCE,Environment={'Variables':{'AUDIT':tail_audit}})
    first=mapping(api,name,trim,BatchSize=1)
    second=api.create_event_source_mapping(FunctionName=name+'-tail',EventSourceArn=latest['ConsumerARN'],StartingPosition='LATEST',BatchSize=1)
    assert ids(receive(sqs,audit))==[history];settled(database,first['UUID'],history)
    fresh=write(kinesis,name,b'new')
    assert ids(receive(sqs,audit))==ids(receive(sqs,tail_audit))==[fresh]
    for m in [first,second]:settled(database,m['UUID'],fresh);api.delete_event_source_mapping(UUID=m['UUID'])
    for f in [name,name+'-tail']:api.delete_function(FunctionName=f)


def test_consumer_subscription_failure_does_not_advance_lambda_checkpoint(emulator,name,runtime):
    _,endpoint,database=start(emulator);api,kinesis,sqs,arn,audit=setup(endpoint,name);consumer=register(kinesis,arn)
    m=mapping(api,name,consumer,Enabled=False,BatchSize=1);seq=write(kinesis,name,b'after-recovery')
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER refuse_subscription BEFORE INSERT ON kinesis_subscriptions BEGIN SELECT RAISE(ABORT,'consumer ownership failure'); END")
    api.update_event_source_mapping(UUID=m['UUID'],Enabled=True)
    wait(lambda:api.get_event_source_mapping(UUID=m['UUID'])['LastProcessingResult'].startswith('PROBLEM:'))
    assert owned(database,m['UUID'])==0
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT checkpoint FROM lambda_stream_shards WHERE mapping=?',[m['UUID']]).fetchone()[0]==0
        db.execute('DROP TRIGGER refuse_subscription')
    assert ids(receive(sqs,audit))==[seq];settled(database,m['UUID'],seq)
    api.delete_event_source_mapping(UUID=m['UUID']);api.delete_function(FunctionName=name)
