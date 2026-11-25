import base64
import datetime
import json
import os
import sqlite3
import time

import pytest
import requests
from botocore.exceptions import ClientError
from test_lambda_runtime import client, create as function, invoke
from test_lambda_sqs import runtime, receive
from test_kinesis import create as stream
from test_sns import client as service

SOURCE='''import base64, boto3, json, os, time
history=[]
seen={}
def handler(event, context):
 if "Records" not in event:return {"history":history}
 records=event["Records"]
 ids=[r["kinesis"]["sequenceNumber"] for r in records]
 for key in ids:seen[key]=seen.get(key,0)+1
 audit={"records":records,"version":context.function_version,"attempts":[seen[k] for k in ids]}
 summary={"ids":ids,"bytes":len(json.dumps(event,separators=(",",":")).encode()),"shard":records[0]["eventID"].split(":")[0]}
 history.append(summary)
 if os.getenv("AUDIT"):boto3.client("sqs").send_message(QueueUrl=os.environ["AUDIT"],MessageBody=json.dumps(summary if os.getenv("SUMMARY") else audit))
 if os.getenv("SLEEP"):time.sleep(float(os.environ["SLEEP"]))
 mode=os.getenv("MODE", "success")
 if mode=="fail-once" and len(history)==1:raise ValueError("retry this batch")
 if mode=="partial":return {"batchItemFailures":[{"itemIdentifier":r["kinesis"]["sequenceNumber"]} for r in records if base64.b64decode(r["kinesis"]["data"])==b"retry" and seen[r["kinesis"]["sequenceNumber"]]==1]}
 if mode=="invalid":return {"batchItemFailures":[{"itemIdentifier":"outside-this-batch"}]}
 return {"batchItemFailures":[]}
'''


def setup(endpoint,name,mode='success',publish=False,**environment):
    api,kinesis,sqs=client(endpoint),service(endpoint,'kinesis'),service(endpoint,'sqs')
    audit=sqs.create_queue(QueueName=name+'-audit')['QueueUrl']
    arn=stream(kinesis,name,count=1)['StreamARN']
    function(api,name,SOURCE,Publish=publish,Environment={'Variables':{'AUDIT':audit,'MODE':mode,**environment}})
    return api,kinesis,sqs,arn,audit


def write(kinesis,name,data,**kwargs):
    return kinesis.put_record(StreamName=name,PartitionKey='p',Data=data,**kwargs)['SequenceNumber']


def settled(database,mapping,sequence):
    deadline=time.monotonic()+20
    while time.monotonic()<deadline:
        with sqlite3.connect(database) as db:
            rows=db.execute('SELECT checkpoint,batch_end FROM lambda_stream_shards WHERE mapping=?',[mapping]).fetchall()
        if rows and max(r[0] for r in rows)>=int(sequence) and all(r[1] is None for r in rows):return
        time.sleep(.05)
    raise AssertionError(rows)


def test_lambda_kinesis_mapping_configuration_tags_isolation_and_rollback(emulator,name):
    _,endpoint,database=emulator();api,kinesis,_,arn,_=setup(endpoint,name,publish=True)
    mapping=api.create_event_source_mapping(FunctionName=name+':1',EventSourceArn=arn,StartingPosition='TRIM_HORIZON',Enabled=False,Tags={'owner':'stream'})
    mid=mapping['UUID']
    assert mapping['BatchSize']==100 and mapping['State']=='Disabled'
    assert mapping['FunctionArn'].endswith(':1') and mapping['StartingPosition']=='TRIM_HORIZON'
    assert api.list_tags(Resource=mapping['EventSourceMappingArn'])['Tags']=={'owner':'stream'}
    api.tag_resource(Resource=mapping['EventSourceMappingArn'],Tags={'owner':'updated'})
    assert api.list_tags(Resource=mapping['EventSourceMappingArn'])['Tags']=={'owner':'updated'}
    with pytest.raises(ClientError):api.create_event_source_mapping(FunctionName=name+':1',EventSourceArn=arn,StartingPosition='LATEST')
    for params in [dict(BatchSize=0),dict(BatchSize=10001),dict(MaximumBatchingWindowInSeconds=301),dict(FunctionResponseTypes=['unknown'])]:
        result=requests.put(endpoint+'/2015-03-31/event-source-mappings/'+mid,json=params,timeout=5)
        assert result.status_code==400,result.text
    assert api.get_event_source_mapping(UUID=mid)['BatchSize']==100
    changed=api.update_event_source_mapping(UUID=mid,BatchSize=1000,MaximumBatchingWindowInSeconds=2,FunctionResponseTypes=['ReportBatchItemFailures'])
    assert changed['BatchSize']==1000 and changed['StartingPosition']=='TRIM_HORIZON'
    for region,account in [('eu-west-1','test'),('us-east-1','111111111111')]:
        with pytest.raises(ClientError):service(endpoint,'lambda',region=region,account=account).get_event_source_mapping(UUID=mid)
    assert api.list_event_source_mappings(EventSourceArn=arn)['EventSourceMappings'][0]['UUID']==mid
    api.delete_event_source_mapping(UUID=mid)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM lambda_stream_sources').fetchone()[0]==0
        assert db.execute('SELECT count(*) FROM lambda_stream_shards').fetchone()[0]==0


def test_lambda_kinesis_real_envelope_checkpoint_and_restart(emulator,name,runtime):
    process,endpoint,database=emulator();api,kinesis,sqs,arn,audit=setup(endpoint,name,publish=True)
    api.create_alias(FunctionName=name,Name='live',FunctionVersion='1')
    mapping=api.create_event_source_mapping(FunctionName=name+':live',EventSourceArn=arn,StartingPosition='TRIM_HORIZON',Enabled=False,BatchSize=3)
    ids=[write(kinesis,name,data) for data in [b'one',b'\x00\xff',b'three']]
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    result=receive(sqs,audit);assert result['version']=='1'
    records=result['records'];assert [r['kinesis']['sequenceNumber'] for r in records]==ids
    assert [base64.b64decode(r['kinesis']['data']) for r in records]==[b'one',b'\x00\xff',b'three']
    for r in records:
        assert r['eventSource']=='aws:kinesis' and r['eventSourceARN']==arn
        assert r['eventName']=='aws:kinesis:record' and r['eventVersion']=='1.0'
        assert r['awsRegion']=='us-east-1' and r['invokeIdentityArn']=='arn:aws:iam::000000000000:role/test'
        assert r['kinesis']['kinesisSchemaVersion']=='1.0' and r['kinesis']['partitionKey']=='p'
        assert r['eventID'].endswith(':'+r['kinesis']['sequenceNumber'])
    settled(database,mapping['UUID'],ids[-1])
    process.kill();process.wait(timeout=10);emulator()
    last=write(kinesis,name,b'after-restart')
    result=receive(sqs,audit);assert [r['kinesis']['sequenceNumber'] for r in result['records']]==[last]
    settled(database,mapping['UUID'],last)
    api.delete_event_source_mapping(UUID=mapping['UUID']);api.delete_function(FunctionName=name)


@pytest.mark.parametrize('mode',['partial','fail-once'])
def test_lambda_kinesis_failed_batches_retry_from_checkpoint(emulator,name,runtime,mode):
    _,endpoint,database=emulator();api,kinesis,sqs,arn,audit=setup(endpoint,name,mode=mode)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',BatchSize=3,Enabled=False,FunctionResponseTypes=['ReportBatchItemFailures'])
    ids=[write(kinesis,name,data) for data in [b'one',b'retry',b'three']]
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    first=receive(sqs,audit);second=receive(sqs,audit)
    assert [r['kinesis']['sequenceNumber'] for r in first['records']]==ids
    expected=ids[1:] if mode=='partial' else ids
    assert [r['kinesis']['sequenceNumber'] for r in second['records']]==expected
    assert second['attempts']==[2]*len(expected)
    settled(database,mapping['UUID'],ids[-1]);api.delete_event_source_mapping(UUID=mapping['UUID'])


@pytest.mark.parametrize('position',['LATEST','AT_TIMESTAMP'])
def test_lambda_kinesis_starting_positions(emulator,name,runtime,position):
    _,endpoint,database=emulator();api,kinesis,sqs,arn,audit=setup(endpoint,name)
    write(kinesis,name,b'old')
    timestamp=datetime.datetime.now(datetime.timezone.utc);time.sleep(.005)
    if position=='AT_TIMESTAMP':expected=write(kinesis,name,b'new')
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition=position,Enabled=False,**({'StartingPositionTimestamp':timestamp} if position=='AT_TIMESTAMP' else {}))
    if position=='LATEST':expected=write(kinesis,name,b'new')
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    received=receive(sqs,audit)
    assert [r['kinesis']['sequenceNumber'] for r in received['records']]==[expected]
    settled(database,mapping['UUID'],expected);api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_kinesis_parent_shards_finish_before_children(emulator,name,runtime):
    _,endpoint,database=emulator();api,kinesis,sqs,arn,audit=setup(endpoint,name)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',Enabled=False,BatchSize=1)
    write(kinesis,name,b'parent');parent=kinesis.list_shards(StreamName=name)['Shards'][0]['ShardId']
    kinesis.split_shard(StreamName=name,ShardToSplit=parent,NewStartingHashKey=str(2**127))
    children=kinesis.list_shards(StreamName=name,ShardFilter={'Type':'AT_LATEST'})['Shards']
    for shard,value in zip(children,[b'left',b'right']):write(kinesis,name,value,ExplicitHashKey=shard['HashKeyRange']['StartingHashKey'])
    kinesis.merge_shards(StreamName=name,ShardToMerge=children[0]['ShardId'],AdjacentShardToMerge=children[1]['ShardId'])
    last=write(kinesis,name,b'merged')
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    received=[base64.b64decode(receive(sqs,audit)['records'][0]['kinesis']['data']) for _ in range(4)]
    assert received[0]==b'parent' and set(received[1:3])=={b'left',b'right'} and received[-1]==b'merged'
    settled(database,mapping['UUID'],last);api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_kinesis_batch_window_survives_restart(emulator,name,runtime):
    process,endpoint,database=emulator();api,kinesis,sqs,arn,audit=setup(endpoint,name)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',BatchSize=10,MaximumBatchingWindowInSeconds=3)
    first=write(kinesis,name,b'window-one');deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        with sqlite3.connect(database) as db:row=db.execute('SELECT window_started FROM lambda_stream_shards WHERE mapping=?',[mapping['UUID']]).fetchone()
        if row and row[0]:break
        time.sleep(.05)
    assert row and row[0];started=row[0]
    process.kill();process.wait(timeout=10);emulator()
    second=write(kinesis,name,b'window-two')
    result=receive(sqs,audit)
    assert [r['kinesis']['sequenceNumber'] for r in result['records']]==[first,second]
    assert time.time()-started>=3
    settled(database,mapping['UUID'],second);api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_kinesis_recreated_stream_does_not_reuse_old_checkpoint(emulator,name):
    _,endpoint,_=emulator();api,kinesis,_,arn,_=setup(endpoint,name)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',Enabled=False)
    kinesis.delete_stream(StreamName=name);stream(kinesis,name,count=1);write(kinesis,name,b'new-identity')
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    deadline=time.monotonic()+5
    while time.monotonic()<deadline:
        result=api.get_event_source_mapping(UUID=mapping['UUID'])
        if 'replaced' in result['LastProcessingResult']:break
        time.sleep(.05)
    assert 'replaced' in result['LastProcessingResult'];api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_kinesis_six_mib_batches_keep_overflow_records(emulator,name,runtime):
    _,endpoint,database=emulator();api,kinesis,sqs,arn,audit=setup(endpoint,name,SUMMARY='1')
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',Enabled=False,BatchSize=10)
    ids=[write(kinesis,name,b'x'*(1024*1024-1)) for _ in range(6)]
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    first=receive(sqs,audit);second=receive(sqs,audit)
    assert first['ids']+second['ids']==ids
    assert first['bytes']<=6*1024*1024 and second['bytes']<=6*1024*1024
    settled(database,mapping['UUID'],ids[-1]);api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_kinesis_oversized_record_does_not_block_other_shards(emulator,name,runtime):
    _,endpoint,database=emulator();api,kinesis,sqs,arn,audit=setup(endpoint,name)
    kinesis.update_shard_count(StreamName=name,TargetShardCount=2,ScalingType='UNIFORM_SCALING')
    kinesis.update_max_record_size(StreamARN=arn,MaxRecordSizeInKiB=10240)
    large=write(kinesis,name,b'x'*(5*1024*1024),ExplicitHashKey='0')
    small=write(kinesis,name,b'healthy',ExplicitHashKey=str(2**128-1))
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON')
    result=receive(sqs,audit);assert [r['kinesis']['sequenceNumber'] for r in result['records']]==[small]
    deadline=time.monotonic()+5
    while time.monotonic()<deadline:
        state=api.get_event_source_mapping(UUID=mapping['UUID'])
        if '6 MiB' in state['LastProcessingResult']:break
        time.sleep(.05)
    assert '6 MiB' in state['LastProcessingResult']
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT length(data) FROM kinesis_records WHERE seq=?',[int(large)]).fetchone()[0]==5*1024*1024
        assert db.execute('SELECT min(checkpoint) FROM lambda_stream_shards WHERE mapping=?',[mapping['UUID']]).fetchone()[0]==0
    api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_kinesis_interrupted_invocation_replays_saved_batch_before_new_records(emulator,name,runtime):
    process,endpoint,database=emulator();api,kinesis,sqs,arn,audit=setup(endpoint,name,SLEEP='6')
    api.update_function_configuration(FunctionName=name,Timeout=10)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',Enabled=False,BatchSize=10)
    ids=[write(kinesis,name,b'one'),write(kinesis,name,b'two')]
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    assert [r['kinesis']['sequenceNumber'] for r in receive(sqs,audit)['records']]==ids
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=False)
    later=write(kinesis,name,b'later')
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT checkpoint,batch_end FROM lambda_stream_shards WHERE mapping=?',[mapping['UUID']]).fetchone()==(0,int(ids[-1]))
    emulator()
    api.update_function_configuration(FunctionName=name,Environment={'Variables':{'AUDIT':audit}})
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    assert [r['kinesis']['sequenceNumber'] for r in receive(sqs,audit)['records']]==ids
    assert [r['kinesis']['sequenceNumber'] for r in receive(sqs,audit)['records']]==[later]
    settled(database,mapping['UUID'],later);api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_kinesis_independent_build_runs_without_sqs(emulator,name,runtime):
    binary=os.environ.get('AWS_MOCK_LAMBDA_KINESIS_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_LAMBDA_KINESIS_BINARY')
    _,endpoint,database=emulator(executable=binary);api,kinesis=client(endpoint),service(endpoint,'kinesis')
    arn=stream(kinesis,name,count=1)['StreamARN'];function(api,name,SOURCE)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON')
    seq=write(kinesis,name,b'embedded')
    deadline=time.monotonic()+40
    while time.monotonic()<deadline:
        _,result=invoke(api,name)
        if result['history']:break
        time.sleep(.1)
    assert result['history'][0]['ids']==[seq]
    settled(database,mapping['UUID'],seq)
    with sqlite3.connect(database) as db:
        tables={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert 'queues' not in tables and 's3_buckets' not in tables
    api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_kinesis_checkpoints_survive_removing_stream_module(emulator,name,runtime):
    binary=os.environ.get('AWS_MOCK_LAMBDA_SQS_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_LAMBDA_SQS_BINARY')
    process,endpoint,database=emulator();api,kinesis,sqs,arn,audit=setup(endpoint,name)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON')
    first=write(kinesis,name,b'first');receive(sqs,audit);settled(database,mapping['UUID'],first)
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=False)
    second=write(kinesis,name,b'pending');process.terminate();process.wait(timeout=20)
    process,_,_=emulator(executable=binary)
    assert api.get_event_source_mapping(UUID=mapping['UUID'])['State']=='Disabled'
    time.sleep(.3)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT checkpoint FROM lambda_stream_shards WHERE mapping=?',[mapping['UUID']]).fetchone()[0]==int(first)
    process.terminate();process.wait(timeout=20);emulator()
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    assert [r['kinesis']['sequenceNumber'] for r in receive(sqs,audit)['records']]==[second]
    settled(database,mapping['UUID'],second);api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_kinesis_checkpoint_failure_replays_unacknowledged_batch(emulator,name,runtime):
    _,endpoint,database=emulator();api,kinesis,sqs,arn,audit=setup(endpoint,name)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',Enabled=False)
    seq=write(kinesis,name,b'commit-must-succeed')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_stream_checkpoint BEFORE UPDATE OF checkpoint ON lambda_stream_shards WHEN NEW.checkpoint>OLD.checkpoint BEGIN SELECT RAISE(ABORT,'injected checkpoint failure'); END")
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    assert [r['kinesis']['sequenceNumber'] for r in receive(sqs,audit)['records']]==[seq]
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        state=api.get_event_source_mapping(UUID=mapping['UUID'])
        if 'Database operation failed' in state['LastProcessingResult']:break
        time.sleep(.05)
    assert 'Database operation failed' in state['LastProcessingResult']
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=False)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT checkpoint,batch_end FROM lambda_stream_shards WHERE mapping=?',[mapping['UUID']]).fetchone()==(0,int(seq))
        db.execute('DROP TRIGGER fail_stream_checkpoint')
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    assert [r['kinesis']['sequenceNumber'] for r in receive(sqs,audit)['records']]==[seq]
    settled(database,mapping['UUID'],seq);api.delete_event_source_mapping(UUID=mapping['UUID'])
