import datetime
import json
import os
import sqlite3
import time

import pytest
import requests
from test_lambda_kinesis import setup, write, settled
from test_lambda_kinesis_bisection import setup_poison
from test_lambda_sqs import runtime, receive
from test_sns import client as service, queue


def destination(endpoint,name,kind):
    sqs=service(endpoint,'sqs');url,arn=queue(sqs,name+'-dead')
    if kind=='sns':
        sns=service(endpoint,'sns');topic=sns.create_topic(Name=name+'-destination')['TopicArn']
        sns.subscribe(TopicArn=topic,Protocol='sqs',Endpoint=arn,Attributes={'RawMessageDelivery':'true'})
        arn=topic
    return url,arn


def pending(database,mid):
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        with sqlite3.connect(database) as db:
            row=db.execute('SELECT discard FROM lambda_stream_shards WHERE mapping=? AND discard IS NOT NULL',[mid]).fetchone()
        if row:return json.loads(row[0])
        time.sleep(.02)
    raise AssertionError('Failure record was not persisted')


def hold_checkpoint(database):
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER hold_stream_discard BEFORE UPDATE OF discard ON lambda_stream_shards WHEN OLD.discard IS NOT NULL AND NEW.discard IS NULL BEGIN SELECT RAISE(ABORT,'hold failure destination acknowledgment'); END")


def release_checkpoint(database):
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER hold_stream_discard')


def test_lambda_kinesis_destination_validation_and_removal(emulator,name):
    _,endpoint,_=emulator();api,_,_,source,_=setup(endpoint,name)
    _,arn=destination(endpoint,name,'sqs')
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=source,StartingPosition='TRIM_HORIZON',Enabled=False,DestinationConfig={'OnFailure':{'Destination':arn}})
    mid=mapping['UUID']
    for config in [None,[],{'OnFailure':None},{'OnFailure':{'Destination':123}},{'Unknown':{}},{'OnSuccess':{'Destination':arn}},{'OnFailure':{'Destination':arn.replace('000000000000','111111111111')}},{'OnFailure':{'Destination':arn+'-missing'}},{'OnFailure':{'Destination':arn+'.fifo'}}]:
        response=requests.put(endpoint+'/2015-03-31/event-source-mappings/'+mid,json={'DestinationConfig':config,'BatchSize':3},timeout=5)
        assert response.status_code in (400,501),response.text
        state=api.get_event_source_mapping(UUID=mid)
        assert state['BatchSize']==100 and state['DestinationConfig']['OnFailure']['Destination']==arn
    updated=api.update_event_source_mapping(UUID=mid,DestinationConfig={'OnFailure':{'Destination':''}})
    assert updated['DestinationConfig']['OnFailure']=={}
    _,topic=destination(endpoint,name+'-sns','sns')
    updated=api.update_event_source_mapping(UUID=mid,DestinationConfig={'OnFailure':{'Destination':topic}})
    assert updated['DestinationConfig']['OnFailure']['Destination']==topic


@pytest.mark.parametrize('kind',['sqs','sns'])
@pytest.mark.parametrize('mode',['poison','partial'])
def test_lambda_kinesis_failure_record_has_replayable_batch_metadata(emulator,name,runtime,kind,mode):
    process,endpoint,database=emulator()
    api,kinesis,sqs,source,audit=setup_poison(endpoint,name) if mode=='poison' else setup(endpoint,name,mode=mode)
    version=api.publish_version(FunctionName=name)['Version']
    api.create_alias(FunctionName=name,Name='live',FunctionVersion=version)
    dead,arn=destination(endpoint,name,kind)
    mapping=api.create_event_source_mapping(FunctionName=name+':live',EventSourceArn=source,StartingPosition='TRIM_HORIZON',Enabled=False,BatchSize=3,MaximumRetryAttempts=0,FunctionResponseTypes=['ReportBatchItemFailures'],DestinationConfig={'OnFailure':{'Destination':arn}})
    values=[b'good',b'poison' if mode=='poison' else b'retry',b'last']
    ids=[write(kinesis,name,value) for value in values]
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    receive(sqs,audit);record=receive(sqs,dead)
    context=record['requestContext'];info=record['KinesisBatchInfo']
    assert context['condition']=='RetryAttemptsExhausted' and context['approximateInvokeCount']==1
    assert context['functionArn'].endswith(':live') and context['requestId']
    assert record['responseContext']['executedVersion']==version and record['responseContext']['statusCode']==200
    assert record['responseContext'].get('functionError')==('Unhandled' if mode=='poison' else None)
    start=0 if mode=='poison' else 1
    assert info['startSequenceNumber']==ids[start] and info['endSequenceNumber']==ids[-1]
    assert info['batchSize']==3-start and info['streamArn']==source
    assert datetime.datetime.fromisoformat(info['approximateArrivalOfFirstRecord'])<=datetime.datetime.fromisoformat(info['approximateArrivalOfLastRecord'])
    assert not {'payload','requestPayload','responsePayload'} & record.keys()
    iterator=kinesis.get_shard_iterator(StreamName=name,ShardId=info['shardId'],ShardIteratorType='AT_SEQUENCE_NUMBER',StartingSequenceNumber=info['startSequenceNumber'])['ShardIterator']
    assert [r['Data'] for r in kinesis.get_records(ShardIterator=iterator,Limit=info['batchSize'])['Records']]==values[start:]
    settled(database,mapping['UUID'],ids[-1]);process.kill();process.wait(timeout=10);emulator()
    assert sqs.receive_message(QueueUrl=dead,WaitTimeSeconds=1).get('Messages',[])==[]
    assert sqs.receive_message(QueueUrl=audit).get('Messages',[])==[]
    api.delete_event_source_mapping(UUID=mapping['UUID'])


@pytest.mark.parametrize('kind',['sqs','sns'])
def test_lambda_kinesis_expired_batch_reaches_failure_destination_without_invocation(emulator,name,kind):
    _,endpoint,database=emulator();api,kinesis,sqs,source,audit=setup(endpoint,name)
    dead,arn=destination(endpoint,name,kind)
    ids=[write(kinesis,name,b'expired') for _ in range(2)]
    with sqlite3.connect(database) as db:db.execute('UPDATE kinesis_records SET arrival=?',[time.time()-61])
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=source,StartingPosition='TRIM_HORIZON',MaximumRecordAgeInSeconds=60,DestinationConfig={'OnFailure':{'Destination':arn}})
    record=receive(sqs,dead)
    assert record['requestContext']['condition']=='MaximumRecordAgeExceeded'
    assert record['requestContext']['approximateInvokeCount']==0 and 'responseContext' not in record
    assert record['KinesisBatchInfo']['batchSize']==2
    assert record['KinesisBatchInfo']['startSequenceNumber']==ids[0] and record['KinesisBatchInfo']['endSequenceNumber']==ids[-1]
    settled(database,mapping['UUID'],ids[-1])
    assert sqs.receive_message(QueueUrl=audit).get('Messages',[])==[]
    api.delete_event_source_mapping(UUID=mapping['UUID'])


@pytest.mark.parametrize('kind',['sqs','sns'])
def test_lambda_kinesis_destination_acknowledgment_is_atomic_and_retains_snapshot(emulator,name,runtime,kind):
    process,endpoint,database=emulator();api,kinesis,sqs,source,audit=setup_poison(endpoint,name)
    dead,arn=destination(endpoint,name,kind);new_dead,new_arn=destination(endpoint,name+'-new',kind)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=source,StartingPosition='TRIM_HORIZON',MaximumRetryAttempts=0,DestinationConfig={'OnFailure':{'Destination':arn}})
    hold_checkpoint(database)
    seq=write(kinesis,name,b'poison');receive(sqs,audit)
    saved=pending(database,mapping['UUID'])
    assert saved['record']['requestContext']['approximateInvokeCount']==1
    time.sleep(1.2)
    assert sqs.receive_message(QueueUrl=dead).get('Messages',[])==[]
    assert sqs.receive_message(QueueUrl=audit).get('Messages',[])==[]
    api.update_event_source_mapping(UUID=mapping['UUID'],DestinationConfig={'OnFailure':{'Destination':new_arn}})
    api.delete_function(FunctionName=name);kinesis.delete_stream(StreamName=name)
    process.kill();process.wait(timeout=10);release_checkpoint(database);emulator()
    assert receive(sqs,dead)==saved['record']
    settled(database,mapping['UUID'],seq)
    assert sqs.receive_message(QueueUrl=new_dead).get('Messages',[])==[]
    api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_kinesis_deleted_destination_reports_failure_and_moves_on(emulator,name,runtime):
    _,endpoint,database=emulator();api,kinesis,sqs,source,audit=setup_poison(endpoint,name)
    dead,arn=destination(endpoint,name,'sqs')
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=source,StartingPosition='TRIM_HORIZON',MaximumRetryAttempts=0,DestinationConfig={'OnFailure':{'Destination':arn}})
    sqs.delete_queue(QueueUrl=dead)
    seq=write(kinesis,name,b'poison');receive(sqs,audit);settled(database,mapping['UUID'],seq)
    assert 'Failure destination delivery failed' in api.get_event_source_mapping(UUID=mapping['UUID'])['LastProcessingResult']
    last=write(kinesis,name,b'healthy');receive(sqs,audit);settled(database,mapping['UUID'],last)
    api.delete_event_source_mapping(UUID=mapping['UUID'])


@pytest.mark.parametrize('kind',['sqs','sns'])
def test_lambda_kinesis_missing_destination_module_keeps_completed_failure(emulator,name,runtime,kind):
    binary=os.environ.get('AWS_MOCK_LAMBDA_KINESIS_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_LAMBDA_KINESIS_BINARY')
    process,endpoint,database=emulator();api,kinesis,sqs,source,audit=setup_poison(endpoint,name)
    dead,arn=destination(endpoint,name,kind)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=source,StartingPosition='TRIM_HORIZON',MaximumRetryAttempts=0,DestinationConfig={'OnFailure':{'Destination':arn}})
    hold_checkpoint(database)
    seq=write(kinesis,name,b'poison');receive(sqs,audit);saved=pending(database,mapping['UUID'])
    process.kill();process.wait(timeout=10);release_checkpoint(database)
    process,_,_=emulator(executable=binary)
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        if 'destination service is disabled' in api.get_event_source_mapping(UUID=mapping['UUID'])['LastProcessingResult']:break
        time.sleep(.05)
    else:raise AssertionError('Missing destination module was not reported')
    assert pending(database,mapping['UUID'])==saved
    process.terminate();process.wait(timeout=20);emulator()
    assert receive(sqs,dead)==saved['record'];settled(database,mapping['UUID'],seq)
    assert sqs.receive_message(QueueUrl=audit).get('Messages',[])==[]
    api.delete_event_source_mapping(UUID=mapping['UUID'])
