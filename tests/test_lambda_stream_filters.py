import base64
import json
import os
import sqlite3
import time

import pytest
from test_lambda_kinesis import setup as kinesis_setup, settled
from test_lambda_dynamodb import setup as dynamodb_setup
from test_lambda_runtime import deployment, invoke
from test_lambda_sqs import runtime, receive
from test_lambda_sqs_filters import criteria
from test_lambda_kinesis_failures import failed
from test_lambda_kinesis_s3 import objects, read
from test_sns import client as service

SOURCE='''import base64,boto3,json,os
seen={}
history=[]
def handler(event,context):
 if "Records" not in event:return history
 records=event["Records"]
 ids=[r["kinesis"]["sequenceNumber"] if "kinesis" in r else r["dynamodb"]["SequenceNumber"] for r in records]
 def label(r):
  if "dynamodb" in r:return r["dynamodb"]["Keys"]["pk"]["S"]
  try:return json.loads(base64.b64decode(r["kinesis"]["data"]))["id"]
  except Exception:return "binary"
 labels=[label(r) for r in records]
 for seq in ids:seen[seq]=seen.get(seq,0)+1
 result={"ids":ids,"labels":labels,"records":records}
 history.append(result)
 if os.getenv("AUDIT"):boto3.client("sqs").send_message(QueueUrl=os.environ["AUDIT"],MessageBody=json.dumps(result))
 mode=os.getenv("MODE", "success")
 if mode=="poison" and "poison" in labels:raise ValueError("poison")
 if mode=="partial":return {"batchItemFailures":[{"itemIdentifier":seq} for seq,label in zip(ids,labels) if label=="retry" and seen[seq]==1]}
 return {"batchItemFailures":[]}
'''


def setup(endpoint,name,kind,mode='success'):
    if kind=='kinesis':api,producer,sqs,arn,audit=kinesis_setup(endpoint,name,mode=mode)
    else:api,producer,_,sqs,arn,_,audit=dynamodb_setup(endpoint,name,mode=mode)
    api.update_function_code(FunctionName=name,ZipFile=deployment(SOURCE))
    return api,producer,sqs,arn,audit


def pattern(kind,value='keep'):
    return {'data':{'kind':[value]}} if kind=='kinesis' else {'dynamodb':{'NewImage':{'kind':{'S':[value]}}}}


def write(producer,database,name,kind,label,value='keep'):
    if kind=='kinesis':return producer.put_record(StreamName=name,PartitionKey='p',Data=json.dumps({'id':label,'kind':value}).encode())['SequenceNumber']
    producer.put_item(TableName=name,Item={'pk':{'S':label},'kind':{'S':value}})
    with sqlite3.connect(database) as db:return str(db.execute('SELECT max(seq) FROM dynamodb_stream_records').fetchone()[0]).zfill(21)


@pytest.mark.parametrize('kind',['kinesis','dynamodb'])
def test_lambda_stream_all_filtered_advances_without_invocation_or_source_deletion(emulator,name,kind):
    _,endpoint,database=emulator();api,producer,sqs,arn,audit=setup(endpoint,name,kind)
    ids=[write(producer,database,name,kind,str(i),'drop') for i in range(5)]
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',BatchSize=2,FilterCriteria=criteria(pattern(kind)))
    settled(database,mapping['UUID'],ids[-1])
    assert sqs.receive_message(QueueUrl=audit).get('Messages',[])==[]
    with sqlite3.connect(database) as db:
        source='kinesis_records' if kind=='kinesis' else 'dynamodb_stream_records'
        assert db.execute('SELECT count(*) FROM '+source).fetchone()[0]==5
    api.delete_event_source_mapping(UUID=mapping['UUID'])
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM lambda_stream_filtered').fetchone()[0]==0


@pytest.mark.parametrize('kind',['kinesis','dynamodb'])
def test_lambda_stream_filter_decisions_survive_partial_retry_config_change_and_restart(emulator,name,runtime,kind):
    process,endpoint,database=emulator();api,producer,sqs,arn,audit=setup(endpoint,name,kind,mode='partial')
    values=[('good','keep'),('before','drop'),('retry','keep'),('middle','drop'),('tail','keep'),('after','drop')]
    ids=[write(producer,database,name,kind,label,value) for label,value in values]
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',BatchSize=10,FilterCriteria=criteria(pattern(kind)),FunctionResponseTypes=['ReportBatchItemFailures'])
    assert receive(sqs,audit)['ids']==[ids[0],ids[2],ids[4]]
    failed(database,mapping['UUID'],1)
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=False,FilterCriteria=criteria(pattern(kind,'drop')))
    later=write(producer,database,name,kind,'future','drop')
    process.kill();process.wait(timeout=10);emulator()
    api.update_function_configuration(FunctionName=name,Environment={'Variables':{'AUDIT':audit,'MODE':'success'}})
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    assert receive(sqs,audit)['ids']==[ids[2],ids[4]]
    assert receive(sqs,audit)['ids']==[later]
    settled(database,mapping['UUID'],later)
    assert sqs.receive_message(QueueUrl=audit,WaitTimeSeconds=1).get('Messages',[])==[]
    api.delete_event_source_mapping(UUID=mapping['UUID'])


@pytest.mark.parametrize('kind',['kinesis','dynamodb'])
def test_lambda_stream_filtered_records_stay_out_of_bisection_and_s3_failure_payload(emulator,name,runtime,kind):
    _,endpoint,database=emulator();api,producer,sqs,arn,audit=setup(endpoint,name,kind,mode='poison')
    s3=service(endpoint,'s3');s3.create_bucket(Bucket=name)
    ids=[write(producer,database,name,kind,label,value) for label,value in [('before','drop'),('good','keep'),('poison','keep'),('between','drop'),('last','keep'),('after','drop')]]
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',BatchSize=10,FilterCriteria=criteria(pattern(kind)),MaximumRetryAttempts=0,BisectBatchOnFunctionError=True,DestinationConfig={'OnFailure':{'Destination':'arn:aws:s3:::'+name}})
    settled(database,mapping['UUID'],ids[-1])
    batches=[receive(sqs,audit)['labels'] for _ in range(5)]
    assert batches==[['good','poison','last'],['good'],['poison','last'],['poison'],['last']]
    failure,_=read(s3,name,objects(s3,name)[0]);payload=json.loads(failure['payload'])
    assert len(payload['Records'])==1
    info=failure['KinesisBatchInfo' if kind=='kinesis' else 'DDBStreamBatchInfo']
    assert info['startSequenceNumber']==ids[2] and info['endSequenceNumber']==ids[2] and info['batchSize']==1
    api.delete_event_source_mapping(UUID=mapping['UUID'])


@pytest.mark.parametrize('kind',['kinesis','dynamodb'])
def test_lambda_stream_filter_decision_and_checkpoint_failure_roll_back_together(emulator,name,runtime,kind):
    process,endpoint,database=emulator();api,producer,sqs,arn,audit=setup(endpoint,name,kind)
    ids=[write(producer,database,name,kind,label,value) for label,value in [('drop','drop'),('keep','keep')]]
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',Enabled=False,FilterCriteria=criteria(pattern(kind)))
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER fail_filter BEFORE UPDATE OF filter_checkpoint ON lambda_stream_shards BEGIN SELECT RAISE(ABORT,'injected stream filter failure'); END")
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    deadline=time.monotonic()+5;log=database.parent/'server.log'
    while time.monotonic()<deadline and 'injected stream filter failure' not in log.read_text():time.sleep(.02)
    assert 'injected stream filter failure' in log.read_text()
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM lambda_stream_filtered').fetchone()[0]==0
        assert db.execute('SELECT checkpoint,filter_checkpoint FROM lambda_stream_shards').fetchone()==(0,0)
    assert sqs.receive_message(QueueUrl=audit).get('Messages',[])==[]
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_filter')
    emulator();assert receive(sqs,audit)['ids']==ids[1:]
    settled(database,mapping['UUID'],ids[-1]);api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_kinesis_non_json_data_only_matches_metadata_branches(emulator,name,runtime):
    _,endpoint,database=emulator();api,producer,sqs,arn,audit=setup(endpoint,name,'kinesis')
    patterns=criteria({'$or':[{'data':{'absent':[{'exists':False}]}},{'partitionKey':['metadata']}]})
    ids=[producer.put_record(StreamName=name,PartitionKey=partition,Data=data)['SequenceNumber'] for partition,data in [('other',b'\xff'),('metadata',b'\xff'),('other',b'{}'),('other',b'{"absent":1}')]]
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',FilterCriteria=patterns)
    assert receive(sqs,audit)['ids']==ids[1:3]
    settled(database,mapping['UUID'],ids[-1]);api.delete_event_source_mapping(UUID=mapping['UUID'])


@pytest.mark.parametrize('kind',['kinesis','dynamodb'])
def test_lambda_stream_record_age_failure_precedes_filter_selection(emulator,name,kind):
    _,endpoint,database=emulator();api,producer,sqs,arn,audit=setup(endpoint,name,kind)
    expired=write(producer,database,name,kind,'expired','drop')
    table,column=('kinesis_records','arrival') if kind=='kinesis' else ('dynamodb_stream_records','created')
    with sqlite3.connect(database) as db:db.execute('UPDATE '+table+' SET '+column+'=?',[time.time()-61])
    last=write(producer,database,name,kind,'filtered','drop')
    s3=service(endpoint,'s3');s3.create_bucket(Bucket=name)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',FilterCriteria=criteria(pattern(kind)),MaximumRecordAgeInSeconds=60,DestinationConfig={'OnFailure':{'Destination':'arn:aws:s3:::'+name}})
    settled(database,mapping['UUID'],last)
    failure,_=read(s3,name,objects(s3,name)[0]);info=failure['KinesisBatchInfo' if kind=='kinesis' else 'DDBStreamBatchInfo']
    assert info['startSequenceNumber']==info['endSequenceNumber']==expired and info['batchSize']==1
    assert len(json.loads(failure['payload'])['Records'])==1
    assert failure['requestContext']['condition']=='MaximumRecordAgeExceeded' and failure['requestContext']['approximateInvokeCount']==0
    assert sqs.receive_message(QueueUrl=audit).get('Messages',[])==[]
    api.delete_event_source_mapping(UUID=mapping['UUID'])


@pytest.mark.parametrize('kind',['kinesis','dynamodb'])
def test_lambda_stream_filter_schema_migration_keeps_previously_selected_batch(emulator,name,runtime,kind):
    process,endpoint,database=emulator();api,producer,sqs,arn,audit=setup(endpoint,name,kind)
    ids=[write(producer,database,name,kind,str(i),'keep') for i in range(3)]
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',Enabled=False)
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('UPDATE lambda_stream_shards SET checkpoint=?,batch_end=?',[int(ids[0]),int(ids[-1])])
        db.execute('DROP TABLE lambda_stream_filtered')
        db.execute('ALTER TABLE lambda_stream_shards DROP COLUMN filter_checkpoint')
    emulator()
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True,FilterCriteria=criteria(pattern(kind,'drop')))
    assert receive(sqs,audit)['ids']==ids[1:]
    settled(database,mapping['UUID'],ids[-1]);api.delete_event_source_mapping(UUID=mapping['UUID'])


@pytest.mark.parametrize('kind',['kinesis','dynamodb'])
def test_lambda_stream_filtering_and_pending_selection_survive_module_switch(emulator,name,runtime,kind):
    from test_lambda_runtime import client, create
    from test_kinesis import create as stream
    from test_dynamodb_streams import setup as table_stream
    binary=os.environ.get('AWS_MOCK_LAMBDA_'+kind.upper()+'_BINARY')
    other=os.environ.get('AWS_MOCK_LAMBDA_'+('DYNAMODB' if kind=='kinesis' else 'KINESIS')+'_BINARY')
    if not binary or not other:pytest.skip('Set the Lambda Kinesis and DynamoDB binary paths')
    process,endpoint,database=emulator(executable=binary);api=client(endpoint)
    if kind=='kinesis':
        producer=service(endpoint,'kinesis');arn=stream(producer,name,count=1)['StreamARN']
    else:producer,_,arn,_=table_stream(endpoint,name)
    create(api,name,SOURCE)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',MaximumBatchingWindowInSeconds=5,FilterCriteria=criteria(pattern(kind)))
    first=write(producer,database,name,kind,'selected','keep');rejected=write(producer,database,name,kind,'rejected','drop')
    deadline=time.monotonic()+5
    while time.monotonic()<deadline:
        with sqlite3.connect(database) as db:row=db.execute('SELECT checkpoint,filter_checkpoint FROM lambda_stream_shards WHERE mapping=?',[mapping['UUID']]).fetchone()
        if row==(0,int(rejected)):break
        time.sleep(.02)
    assert row==(0,int(rejected))
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=False,FilterCriteria=criteria(pattern(kind,'drop')))
    later=write(producer,database,name,kind,'new-selection','drop')
    process.terminate();process.wait(timeout=20);process,_,_=emulator(executable=other)
    assert api.get_event_source_mapping(UUID=mapping['UUID'])['State']=='Disabled'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT seq FROM lambda_stream_filtered WHERE mapping=?',[mapping['UUID']]).fetchall()==[(int(rejected),)]
        tables={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert not {'queues','eventbridge_buses','s3_buckets'} & tables
    process.terminate();process.wait(timeout=20);emulator(executable=binary)
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    deadline=time.monotonic()+40
    while time.monotonic()<deadline:
        _,history=invoke(api,name)
        if history:break
        time.sleep(.1)
    assert history[0]['ids']==[first,later]
    settled(database,mapping['UUID'],later);api.delete_event_source_mapping(UUID=mapping['UUID'])
