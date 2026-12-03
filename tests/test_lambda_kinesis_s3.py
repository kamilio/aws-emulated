import base64
import json
import os
import re
import sqlite3
import time
from urllib.parse import unquote_plus

import pytest
from botocore.exceptions import ClientError
from test_lambda_runtime import client, create as function
from test_lambda_kinesis import setup, write, settled
from test_lambda_kinesis_bisection import setup_poison
from test_lambda_kinesis_destinations import hold_checkpoint, release_checkpoint, pending
from test_lambda_sqs import runtime, receive
from test_s3_notifications import configuration, records as notifications
from test_sns import client as service, queue
from test_kinesis import create as stream
from test_service_discovery import publish


def bucket(endpoint,name,**options):
    s3=service(endpoint,'s3',**options);s3.create_bucket(Bucket=name,**({'CreateBucketConfiguration':{'LocationConstraint':options['region']}} if options.get('region','us-east-1')!='us-east-1' else {}))
    return s3,'arn:aws:s3:::'+name


def objects(s3,name,count=1):
    deadline=time.monotonic()+30
    while time.monotonic()<deadline:
        result=s3.list_objects_v2(Bucket=name).get('Contents',[])
        if len(result)>=count:return result
        time.sleep(.05)
    raise AssertionError(result)


def read(s3,name,obj):
    response=s3.get_object(Bucket=name,Key=obj['Key'])
    assert response['ContentType']=='application/json'
    return json.loads(response['Body'].read()),response


def test_lambda_kinesis_s3_rejects_missing_foreign_and_other_region_buckets(emulator,name):
    _,endpoint,_=emulator();api,_,_,source,_=setup(endpoint,name)
    bucket(endpoint,name+'-foreign',account='111111111111');bucket(endpoint,name+'-region',region='eu-west-1')
    for suffix in ['-foreign','-region','-missing','/prefix']:
        with pytest.raises(ClientError):api.create_event_source_mapping(FunctionName=name,EventSourceArn=source,StartingPosition='TRIM_HORIZON',Enabled=False,DestinationConfig={'OnFailure':{'Destination':'arn:aws:s3:::'+name+suffix}})
    assert api.list_event_source_mappings()['EventSourceMappings']==[]


@pytest.mark.parametrize('mode',['poison','partial'])
def test_lambda_kinesis_s3_retains_original_event_as_escaped_json(emulator,name,runtime,mode):
    _,endpoint,database=emulator();api,kinesis,sqs,source,audit=setup_poison(endpoint,name) if mode=='poison' else setup(endpoint,name,mode=mode)
    s3,arn=bucket(endpoint,name)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=source,StartingPosition='TRIM_HORIZON',Enabled=False,BatchSize=3,MaximumRetryAttempts=0,FunctionResponseTypes=['ReportBatchItemFailures'],DestinationConfig={'OnFailure':{'Destination':arn}})
    data=[b'\x00\xff',b'poison' if mode=='poison' else b'retry',b'three'];ids=[write(kinesis,name,value) for value in data]
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    invoked=receive(sqs,audit);obj=objects(s3,name)[0];record,response=read(s3,name,obj)
    assert isinstance(record['payload'],str)
    assert json.loads(record['payload'])=={'Records':invoked['records']}
    assert [base64.b64decode(r['kinesis']['data']) for r in json.loads(record['payload'])['Records']]==data
    assert record['KinesisBatchInfo']['startSequenceNumber']==ids[0 if mode=='poison' else 1]
    assert record['KinesisBatchInfo']['endSequenceNumber']==ids[-1]
    assert re.fullmatch(r'aws/lambda/'+mapping['UUID']+r'/shardId-\d+/\d{4}/\d{2}/\d{2}/\d{4}-\d{2}-\d{2}T\d{2}\.\d{2}\.\d{2}-[0-9a-f-]+',obj['Key'])
    assert response['ServerSideEncryption']=='AES256'
    settled(database,mapping['UUID'],ids[-1]);api.delete_event_source_mapping(UUID=mapping['UUID'])


@pytest.mark.parametrize('discovery',[False,True])
def test_lambda_kinesis_s3_encryption_versioning_and_notification_commit_atomically(emulator,name,runtime,tmp_path,discovery):
    process,endpoint,database=emulator(*(['--service-endpoints',str(tmp_path/'endpoints.json')] if discovery else []))
    if discovery:publish(tmp_path,{'sqs':endpoint,'kms':'http://127.0.0.1:1'})
    api,kinesis,sqs,source,audit=setup_poison(endpoint,name)
    s3,arn=bucket(endpoint,name);kms=service(endpoint,'kms');key=kms.create_key()['KeyMetadata']['Arn']
    s3.put_bucket_encryption(Bucket=name,ServerSideEncryptionConfiguration={'Rules':[{'ApplyServerSideEncryptionByDefault':{'SSEAlgorithm':'aws:kms','KMSMasterKeyID':key}}]})
    s3.put_bucket_versioning(Bucket=name,VersioningConfiguration={'Status':'Enabled'})
    notice,notice_arn=queue(sqs,name+'-notices')
    s3.put_bucket_notification_configuration(Bucket=name,NotificationConfiguration={'QueueConfigurations':[configuration(notice_arn)]},SkipDestinationValidation=True)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=source,StartingPosition='TRIM_HORIZON',MaximumRetryAttempts=0,DestinationConfig={'OnFailure':{'Destination':arn}})
    hold_checkpoint(database);seq=write(kinesis,name,b'poison');receive(sqs,audit)
    saved=pending(database,mapping['UUID']);time.sleep(1.2)
    assert s3.list_objects_v2(Bucket=name).get('Contents',[])==[]
    assert s3.list_object_versions(Bucket=name).get('Versions',[])==[]
    assert sqs.receive_message(QueueUrl=notice).get('Messages',[])==[]
    process.kill();process.wait(timeout=10);release_checkpoint(database);emulator()
    obj=objects(s3,name)[0];record,response=read(s3,name,obj)
    assert obj['Key']==saved['key'] and record==saved['record']
    assert response['ServerSideEncryption']=='aws:kms' and response['SSEKMSKeyId']==key
    assert len(s3.list_object_versions(Bucket=name)['Versions'])==1
    notification=notifications(sqs,notice)[0]
    assert unquote_plus(notification['s3']['object']['key'])==obj['Key']
    assert notification['s3']['object']['versionId']==response['VersionId']
    with sqlite3.connect(database) as db:
        stored=db.execute('SELECT body FROM s3_objects WHERE bucket=?',[name]).fetchone()[0]
        assert b'"payload"' not in stored
    settled(database,mapping['UUID'],seq);api.delete_event_source_mapping(UUID=mapping['UUID'])


@pytest.mark.parametrize('large',[False,True])
def test_lambda_kinesis_s3_preserves_expired_payloads_without_invocation(emulator,name,large):
    _,endpoint,database=emulator();api,kinesis,sqs,source,audit=setup(endpoint,name)
    s3,arn=bucket(endpoint,name)
    if large:kinesis.update_max_record_size(StreamARN=source,MaxRecordSizeInKiB=10240)
    data=[b'x'*(6*1024*1024)] if large else [bytes([i])*(1024*1024-1) for i in range(6)]
    ids=[write(kinesis,name,value) for value in data]
    with sqlite3.connect(database) as db:db.execute('UPDATE kinesis_records SET arrival=?',[time.time()-61])
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=source,StartingPosition='TRIM_HORIZON',MaximumRecordAgeInSeconds=60,DestinationConfig={'OnFailure':{'Destination':arn}})
    saved=[read(s3,name,obj)[0] for obj in objects(s3,name,count=1 if large else 2)]
    saved.sort(key=lambda record:record['KinesisBatchInfo']['startSequenceNumber'])
    payloads=[r for record in saved for r in json.loads(record['payload'])['Records']]
    assert [r['kinesis']['sequenceNumber'] for r in payloads]==ids
    assert [base64.b64decode(r['kinesis']['data']) for r in payloads]==data
    assert all(record['requestContext']['approximateInvokeCount']==0 for record in saved)
    assert all(record['requestContext']['condition']=='MaximumRecordAgeExceeded' for record in saved)
    assert sqs.receive_message(QueueUrl=audit).get('Messages',[])==[]
    settled(database,mapping['UUID'],ids[-1]);api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_kinesis_s3_replaced_bucket_cannot_receive_another_accounts_failure(emulator,name,runtime):
    _,endpoint,database=emulator();api,kinesis,sqs,source,audit=setup_poison(endpoint,name)
    s3,arn=bucket(endpoint,name)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=source,StartingPosition='TRIM_HORIZON',MaximumRetryAttempts=0,DestinationConfig={'OnFailure':{'Destination':arn}})
    s3.delete_bucket(Bucket=name);other,_=bucket(endpoint,name,account='111111111111')
    seq=write(kinesis,name,b'poison');receive(sqs,audit);settled(database,mapping['UUID'],seq)
    assert other.list_objects_v2(Bucket=name).get('Contents',[])==[]
    assert 'Failure destination delivery failed' in api.get_event_source_mapping(UUID=mapping['UUID'])['LastProcessingResult']
    api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_kinesis_s3_without_sqs_or_sns_runs_real_failure_delivery(emulator,name,runtime):
    binary=os.environ.get('AWS_MOCK_LAMBDA_KINESIS_S3_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_LAMBDA_KINESIS_S3_BINARY')
    _,endpoint,database=emulator(executable=binary);api,kinesis=client(endpoint),service(endpoint,'kinesis')
    source=stream(kinesis,name,count=1)['StreamARN'];s3,arn=bucket(endpoint,name)
    function(api,name,'def handler(event,context):\n raise ValueError("failed")\n')
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=source,StartingPosition='TRIM_HORIZON',MaximumRetryAttempts=0,DestinationConfig={'OnFailure':{'Destination':arn}})
    seq=write(kinesis,name,b'only-three-services')
    record,_=read(s3,name,objects(s3,name)[0])
    assert json.loads(record['payload'])['Records'][0]['kinesis']['sequenceNumber']==seq
    with sqlite3.connect(database) as db:
        tables={row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert not {'queues','sns_topics'} & tables
    settled(database,mapping['UUID'],seq);api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_kinesis_s3_pending_payload_survives_removing_bucket_module(emulator,name,runtime):
    binary=os.environ.get('AWS_MOCK_LAMBDA_KINESIS_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_LAMBDA_KINESIS_BINARY')
    process,endpoint,database=emulator();api,kinesis,sqs,source,audit=setup_poison(endpoint,name);s3,arn=bucket(endpoint,name)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=source,StartingPosition='TRIM_HORIZON',MaximumRetryAttempts=0,DestinationConfig={'OnFailure':{'Destination':arn}})
    hold_checkpoint(database);seq=write(kinesis,name,b'poison');receive(sqs,audit);saved=pending(database,mapping['UUID'])
    process.kill();process.wait(timeout=10);release_checkpoint(database);process,_,_=emulator(executable=binary)
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        if 'destination service is disabled' in api.get_event_source_mapping(UUID=mapping['UUID'])['LastProcessingResult']:break
        time.sleep(.05)
    else:raise AssertionError('Missing S3 module was not reported')
    assert pending(database,mapping['UUID'])==saved
    process.terminate();process.wait(timeout=20);emulator()
    obj=objects(s3,name)[0];record,_=read(s3,name,obj)
    assert obj['Key']==saved['key'] and record==saved['record']
    settled(database,mapping['UUID'],seq);api.delete_event_source_mapping(UUID=mapping['UUID'])
