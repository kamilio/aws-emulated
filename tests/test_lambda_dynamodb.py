import base64
import datetime
import json
import os
import sqlite3
import time

import pytest
import requests
from botocore.exceptions import ClientError
from test_dynamodb_streams import setup as table_stream, records as stream_records
from test_lambda_runtime import client, create as function, invoke
from test_lambda_sqs import runtime, receive
from test_lambda_kinesis import settled
from test_lambda_kinesis_destinations import destination, hold_checkpoint, release_checkpoint, pending
from test_sns import client as service

SOURCE='''import boto3,json,os
history=[]
seen={}
def handler(event,context):
 if "Records" not in event:return history
 records=event["Records"]
 ids=[r["dynamodb"]["SequenceNumber"] for r in records]
 for seq in ids:seen[seq]=seen.get(seq,0)+1
 audit={"records":records,"version":context.function_version,"attempts":[seen[seq] for seq in ids]}
 history.append({"ids":ids,"bytes":len(json.dumps(event,separators=(",",":")).encode())})
 if os.getenv("AUDIT"):boto3.client("sqs").send_message(QueueUrl=os.environ["AUDIT"],MessageBody=json.dumps(history[-1] if os.getenv("SUMMARY") else audit))
 mode=os.getenv("MODE","success")
 if mode=="poison" and any(r["dynamodb"]["Keys"]["pk"]["S"]=="poison" for r in records):raise ValueError("poison record")
 if mode=="partial":return {"batchItemFailures":[{"itemIdentifier":r["dynamodb"]["SequenceNumber"]} for r in records if r["dynamodb"]["Keys"]["pk"]["S"]=="retry" and seen[r["dynamodb"]["SequenceNumber"]]==1]}
 return {"batchItemFailures":[]}
'''


def setup(endpoint,name,mode='success',publish=False,**environment):
    api,sqs=client(endpoint),service(endpoint,'sqs')
    audit=sqs.create_queue(QueueName=name+'-audit')['QueueUrl']
    ddb,streams,arn,shard=table_stream(endpoint,name)
    function(api,name,SOURCE,Publish=publish,Environment={'Variables':{'AUDIT':audit,'MODE':mode,**environment}})
    return api,ddb,streams,sqs,arn,shard,audit


def write(ddb,name,key,**attributes):
    ddb.put_item(TableName=name,Item={'pk':{'S':key},**attributes})


def test_lambda_dynamodb_mapping_configuration_and_scope(emulator,name):
    _,endpoint,database=emulator();api,ddb,_,_,arn,_,_=setup(endpoint,name,publish=True)
    for options in [dict(StartingPosition='AT_TIMESTAMP',StartingPositionTimestamp=datetime.datetime.now(datetime.timezone.utc)-datetime.timedelta(minutes=1)),dict(StartingPosition='TRIM_HORIZON',EventSourceArn=arn.split('/stream/')[0]),dict(StartingPosition='TRIM_HORIZON',EventSourceArn=arn.replace('000000000000','111111111111'))]:
        with pytest.raises(ClientError):api.create_event_source_mapping(**{'FunctionName':name,'EventSourceArn':arn,'Enabled':False,**options})
    mapping=api.create_event_source_mapping(FunctionName=name+':1',EventSourceArn=arn,StartingPosition='TRIM_HORIZON',Enabled=False,Tags={'owner':'stream'})
    mid=mapping['UUID'];assert mapping['BatchSize']==100 and mapping['FunctionArn'].endswith(':1')
    assert api.list_tags(Resource=mapping['EventSourceMappingArn'])['Tags']=={'owner':'stream'}
    for options in [dict(BatchSize=0),dict(BatchSize=10001),dict(MaximumRecordAgeInSeconds=59),dict(MaximumRetryAttempts=-2)]:
        response=requests.put(endpoint+'/2015-03-31/event-source-mappings/'+mid,json=options,timeout=5)
        assert response.status_code==400,response.text
    assert api.get_event_source_mapping(UUID=mid)['BatchSize']==100
    ddb.update_table(TableName=name,StreamSpecification={'StreamEnabled':False})
    with pytest.raises(ClientError):api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='LATEST')
    api.update_event_source_mapping(UUID=mid,BatchSize=3,Enabled=True)
    api.delete_event_source_mapping(UUID=mid)
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM lambda_stream_sources').fetchone()[0]==0


def test_lambda_dynamodb_real_images_alias_checkpoint_and_restart(emulator,name,runtime):
    process,endpoint,database=emulator();api,ddb,streams,sqs,arn,shard,audit=setup(endpoint,name,publish=True)
    api.create_alias(FunctionName=name,Name='live',FunctionVersion='1')
    mapping=api.create_event_source_mapping(FunctionName=name+':live',EventSourceArn=arn,StartingPosition='TRIM_HORIZON',Enabled=False,BatchSize=3)
    write(ddb,name,'binary',blob={'B':b'\x00\xff'})
    ddb.update_item(TableName=name,Key={'pk':{'S':'binary'}},UpdateExpression='SET n=:n',ExpressionAttributeValues={':n':{'N':'2'}})
    ddb.delete_item(TableName=name,Key={'pk':{'S':'binary'}})
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    result=receive(sqs,audit);assert result['version']=='1'
    events=result['records'];assert [r['eventName'] for r in events]==['INSERT','MODIFY','REMOVE']
    assert events[0]['dynamodb']['NewImage']['blob']=={'B':base64.b64encode(b'\x00\xff').decode()}
    assert events[1]['dynamodb']['OldImage']==events[0]['dynamodb']['NewImage']
    assert events[2]['dynamodb']['OldImage']==events[1]['dynamodb']['NewImage']
    assert 'NewImage' not in events[2]['dynamodb']
    for event in events:
        assert event['eventSource']=='aws:dynamodb' and event['eventSourceARN']==arn
        assert event['eventVersion']=='1.1' and event['awsRegion']=='us-east-1'
        assert 'invokeIdentityArn' not in event and 'userIdentity' not in event
    ids=[r['dynamodb']['SequenceNumber'] for r in events]
    assert ids==[r['dynamodb']['SequenceNumber'] for r in stream_records(streams,arn,shard)]
    settled(database,mapping['UUID'],ids[-1])
    process.kill();process.wait(timeout=10);emulator()
    write(ddb,name,'after-restart')
    assert receive(sqs,audit)['records'][0]['dynamodb']['Keys']=={'pk':{'S':'after-restart'}}
    assert sqs.receive_message(QueueUrl=audit).get('Messages',[])==[]
    api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_dynamodb_partial_failures_retry_lowest_sequence_and_suffix(emulator,name,runtime):
    _,endpoint,database=emulator();api,ddb,streams,sqs,arn,shard,audit=setup(endpoint,name,mode='partial')
    for key in ['first','retry','last']:write(ddb,name,key)
    ids=[r['dynamodb']['SequenceNumber'] for r in stream_records(streams,arn,shard)]
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',BatchSize=3,FunctionResponseTypes=['ReportBatchItemFailures'])
    assert [r['dynamodb']['SequenceNumber'] for r in receive(sqs,audit)['records']]==ids
    retried=receive(sqs,audit)
    assert [r['dynamodb']['SequenceNumber'] for r in retried['records']]==ids[1:]
    assert retried['attempts']==[2,2]
    settled(database,mapping['UUID'],ids[-1]);api.delete_event_source_mapping(UUID=mapping['UUID'])


@pytest.mark.parametrize('kind',['sqs','sns','s3'])
def test_lambda_dynamodb_bisection_failure_destination_and_recovery(emulator,name,runtime,kind):
    _,endpoint,database=emulator();api,ddb,streams,sqs,arn,shard,audit=setup(endpoint,name,mode='poison')
    if kind=='s3':
        s3=service(endpoint,'s3');bucket=name+'-failed';s3.create_bucket(Bucket=bucket);target='arn:aws:s3:::'+bucket
    else:dead,target=destination(endpoint,name,kind)
    for key in ['good','poison','last']:write(ddb,name,key)
    ids=[r['dynamodb']['SequenceNumber'] for r in stream_records(streams,arn,shard)]
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',BatchSize=3,BisectBatchOnFunctionError=True,MaximumRetryAttempts=0,DestinationConfig={'OnFailure':{'Destination':target}})
    settled(database,mapping['UUID'],ids[-1])
    if kind=='s3':
        objects=s3.list_objects_v2(Bucket=bucket)['Contents'];assert len(objects)==1
        record=json.loads(s3.get_object(Bucket=bucket,Key=objects[0]['Key'])['Body'].read())
        payload=json.loads(record['payload']);assert [r['dynamodb']['Keys']['pk']['S'] for r in payload['Records']]==['poison']
    else:record=receive(sqs,dead)
    assert 'KinesisBatchInfo' not in record
    info=record['DDBStreamBatchInfo'];assert info['streamArn']==arn and info['shardId']==shard
    assert info['startSequenceNumber']==ids[1] and info['endSequenceNumber']==ids[1] and info['batchSize']==1
    assert record['requestContext']['condition']=='RetryAttemptsExhausted' and record['requestContext']['approximateInvokeCount']==1
    batches=[receive(sqs,audit) for _ in range(5)]
    assert [[r['dynamodb']['Keys']['pk']['S'] for r in b['records']] for b in batches]==[['good','poison','last'],['good'],['poison','last'],['poison'],['last']]
    write(ddb,name,'recovered');assert receive(sqs,audit)['records'][0]['dynamodb']['Keys']['pk']['S']=='recovered'
    api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_dynamodb_age_expiry_and_atomic_destination_checkpoint(emulator,name):
    process,endpoint,database=emulator();api,ddb,streams,sqs,arn,shard,audit=setup(endpoint,name)
    dead,target=destination(endpoint,name,'sqs');write(ddb,name,'expired')
    seq=stream_records(streams,arn,shard)[0]['dynamodb']['SequenceNumber']
    with sqlite3.connect(database) as db:db.execute('UPDATE dynamodb_stream_records SET created=?',[time.time()-61])
    hold_checkpoint(database)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',MaximumRecordAgeInSeconds=60,DestinationConfig={'OnFailure':{'Destination':target}})
    saved=pending(database,mapping['UUID']);assert saved['record']['DDBStreamBatchInfo']['startSequenceNumber']==seq
    time.sleep(1.2);assert sqs.receive_message(QueueUrl=dead).get('Messages',[])==[]
    assert sqs.receive_message(QueueUrl=audit).get('Messages',[])==[]
    api.delete_function(FunctionName=name);ddb.delete_table(TableName=name)
    process.kill();process.wait(timeout=10);release_checkpoint(database);emulator()
    result=receive(sqs,dead);assert result==saved['record']
    assert result['requestContext']['condition']=='MaximumRecordAgeExceeded' and result['requestContext']['approximateInvokeCount']==0
    settled(database,mapping['UUID'],seq);api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_dynamodb_latest_and_closed_stream_do_not_follow_recreated_table(emulator,name,runtime):
    _,endpoint,database=emulator();api,ddb,streams,sqs,arn,shard,audit=setup(endpoint,name)
    write(ddb,name,'before')
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='LATEST',Enabled=False)
    write(ddb,name,'after');ddb.delete_table(TableName=name)
    _,_,new_arn,_=table_stream(endpoint,name);assert new_arn!=arn
    write(ddb,name,'replacement')
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    result=receive(sqs,audit);assert [r['dynamodb']['Keys']['pk']['S'] for r in result['records']]==['after']
    settled(database,mapping['UUID'],result['records'][-1]['dynamodb']['SequenceNumber'])
    assert sqs.receive_message(QueueUrl=audit,WaitTimeSeconds=1).get('Messages',[])==[]
    api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_dynamodb_batch_window_and_payload_limit_preserve_all_records(emulator,name,runtime):
    process,endpoint,database=emulator();api,ddb,streams,sqs,arn,shard,audit=setup(endpoint,name,SUMMARY='1')
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',BatchSize=100,MaximumBatchingWindowInSeconds=3)
    write(ddb,name,'first',blob={'B':b'x'*300000})
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        with sqlite3.connect(database) as db:row=db.execute('SELECT window_started FROM lambda_stream_shards WHERE mapping=?',[mapping['UUID']]).fetchone()
        if row and row[0]:break
        time.sleep(.05)
    assert row and row[0]
    process.kill();process.wait(timeout=10);emulator()
    for i in range(17):write(ddb,name,str(i),blob={'B':b'x'*300000})
    ids=[r['dynamodb']['SequenceNumber'] for r in stream_records(streams,arn,shard)]
    first=receive(sqs,audit);second=receive(sqs,audit)
    assert first['ids']+second['ids']==ids
    assert first['bytes']<=6*1024*1024 and second['bytes']<=6*1024*1024
    settled(database,mapping['UUID'],ids[-1]);api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_dynamodb_independent_build_and_source_module_switch(emulator,name,runtime):
    binary=os.environ.get('AWS_MOCK_LAMBDA_DYNAMODB_BINARY')
    other=os.environ.get('AWS_MOCK_LAMBDA_KINESIS_BINARY')
    if not binary or not other:pytest.skip('Set AWS_MOCK_LAMBDA_DYNAMODB_BINARY and AWS_MOCK_LAMBDA_KINESIS_BINARY')
    process,endpoint,database=emulator(executable=binary)
    api=client(endpoint);ddb,streams,arn,shard=table_stream(endpoint,name)
    function(api,name,SOURCE)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON')
    write(ddb,name,'independent')
    seq=stream_records(streams,arn,shard)[0]['dynamodb']['SequenceNumber']
    deadline=time.monotonic()+40
    while time.monotonic()<deadline:
        _,history=invoke(api,name)
        if history:break
        time.sleep(.1)
    assert history[0]['ids']==[seq];settled(database,mapping['UUID'],seq)
    with sqlite3.connect(database) as db:
        tables={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert not {'queues','s3_buckets','kinesis_streams'} & tables
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=False);write(ddb,name,'pending')
    next_seq=stream_records(streams,arn,shard)[-1]['dynamodb']['SequenceNumber']
    process.terminate();process.wait(timeout=20);process,_,_=emulator(executable=other)
    assert api.get_event_source_mapping(UUID=mapping['UUID'])['State']=='Disabled'
    with pytest.raises(ClientError):api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT checkpoint FROM lambda_stream_shards WHERE mapping=?',[mapping['UUID']]).fetchone()[0]==int(seq)
    process.terminate();process.wait(timeout=20);emulator(executable=binary)
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    deadline=time.monotonic()+40
    while time.monotonic()<deadline:
        _,history=invoke(api,name)
        if history:break
        time.sleep(.1)
    assert history[0]['ids']==[next_seq];settled(database,mapping['UUID'],next_seq)
    api.delete_event_source_mapping(UUID=mapping['UUID'])
