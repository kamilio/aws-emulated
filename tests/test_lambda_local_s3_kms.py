"""Local Lambda failure objects and checkpoints commit together with independent KMS."""
import base64
import json
import os

import pytest
from test_discovered_logs import services,until
from test_s3_discovered_kms import independent,delayed_kms
from test_lambda_s3 import client
from test_lambda_native import native_create
from test_lambda_kinesis import settled
from test_lambda_kinesis_destinations import pending,hold_checkpoint,release_checkpoint
from test_lambda_kinesis_s3 import objects,read
from test_kinesis import create as stream
from test_dynamodb import table
from test_scheduler import records
from test_service_discovery import publish


@pytest.fixture(params=['kinesis','dynamodb'])
def failure(request,independent,services):
    s=independent;s.kind=request.param;s.lam=client(s.endpoint,'lambda');s.source=client(s.endpoint,s.kind)
    native_create(s.lam,'failed-worker','def handler(event,context):\n print("original failure")\n raise ValueError("failed batch")\n',Publish=True)
    if s.kind=='kinesis':s.arn=stream(s.source,count=1)['StreamARN']
    else:s.arn=table(s.source,'events',StreamSpecification={'StreamEnabled':True,'StreamViewType':'NEW_AND_OLD_IMAGES'})['LatestStreamArn']
    s.api.put_bucket_versioning(Bucket=s.bucket,VersioningConfiguration={'Status':'Enabled'})
    s.mapping=s.lam.create_event_source_mapping(FunctionName='failed-worker:1',EventSourceArn=s.arn,StartingPosition='TRIM_HORIZON',MaximumRetryAttempts=0,DestinationConfig={'OnFailure':{'Destination':'arn:aws:s3:::'+s.bucket}})['UUID']
    def write(value):
        if s.kind=='kinesis':return int(s.source.put_record(StreamName='events',PartitionKey='same',Data=value)['SequenceNumber'])
        s.source.put_item(TableName='events',Item={'pk':{'S':value.decode()},'blob':{'B':b'\x00\xff'}})
        return records(s.database,'SELECT max(seq) FROM dynamodb_stream_records')[0][0]
    s.write=write
    # S3 ownership stays local even if discovery advertises an unusable S3 owner.
    services.endpoints['s3']='http://127.0.0.1:1';publish(s.root,services.endpoints)
    return s


def check(s,seq,saved=None,encrypted=True):
    item,=objects(s.api,s.bucket);document,response=read(s.api,s.bucket,item)
    if saved:assert document==saved['record'] and item['Key']==saved['key']
    payload=json.loads(document['payload'])['Records'];assert len(payload)==1
    if s.kind=='kinesis':assert base64.b64decode(payload[0]['kinesis']['data'])==b'original'
    else:assert payload[0]['dynamodb']['NewImage']['blob']['B']=='AP8='
    assert document['requestContext']['condition']=='RetryAttemptsExhausted'
    assert document['requestContext']['approximateInvokeCount']==1
    assert document['responseContext']['executedVersion']=='1'
    if encrypted:
        assert response['SSEKMSKeyId']==s.key['Arn']
        body=records(s.database,'SELECT body FROM s3_objects')[0][0]
        assert body.startswith(b'S3K1') and b'"payload"' not in body
    else:assert response['ServerSideEncryption']=='AES256'
    settled(s.database,s.mapping,seq)
    assert len(s.api.list_object_versions(Bucket=s.bucket)['Versions'])==1
    assert records(s.database,'SELECT remote_destination FROM lambda_stream_sources')[0][0]==0
    return item


@pytest.mark.parametrize('change',['checkpoint','mapping-update','mapping-delete','bucket-recreate','bucket-encryption','bucket-tags'])
def test_preparation_rechecks_pending_failure_and_preserves_atomicity(failure,services,change):
    s=failure
    with delayed_kms(s,services,'GenerateDataKey') as (entered,resume,_):
        seq=s.write(b'original');assert entered.wait(15);saved=pending(s.database,s.mapping)
        if change=='checkpoint':
            s.api.put_bucket_notification_configuration(Bucket=s.bucket,NotificationConfiguration={'EventBridgeConfiguration':{}})
            hold_checkpoint(s.database)
        elif change=='mapping-update':
            s.api.create_bucket(Bucket='next-destination')
            s.lam.update_event_source_mapping(UUID=s.mapping,BatchSize=2,DestinationConfig={'OnFailure':{'Destination':'arn:aws:s3:::next-destination'}})
        elif change=='mapping-delete':s.lam.delete_event_source_mapping(UUID=s.mapping)
        elif change=='bucket-recreate':
            s.api.delete_bucket(Bucket=s.bucket);s.api.create_bucket(Bucket=s.bucket)
            s.api.put_bucket_versioning(Bucket=s.bucket,VersioningConfiguration={'Status':'Enabled'})
        elif change=='bucket-encryption':s.api.delete_bucket_encryption(Bucket=s.bucket)
        else:s.api.put_bucket_tagging(Bucket=s.bucket,Tagging={'TagSet':[{'Key':'concurrent','Value':'preserved'}]})
        resume.set()
        if change=='checkpoint':
            until(lambda:'hold failure destination acknowledgment' in (s.root/'server.log').read_text())
            assert s.api.list_objects_v2(Bucket=s.bucket)['KeyCount']==0
            assert records(s.database,'SELECT count(*) FROM s3_notifications')[0][0]==0
            assert records(s.database,'SELECT checkpoint FROM lambda_stream_shards')[0][0]==0
            assert pending(s.database,s.mapping)==saved
            s.process.kill();s.process.wait(timeout=10);release_checkpoint(s.database);s.restart()
        if change!='mapping-delete':check(s,seq,saved,encrypted=change not in ['bucket-recreate','bucket-encryption'])
    if change=='mapping-delete':
        s.restart();assert s.api.list_objects_v2(Bucket=s.bucket)['KeyCount']==0
    elif change=='checkpoint':
        assert records(s.database,'SELECT count(*) FROM s3_notifications')[0][0]==1
    elif change=='mapping-update':
        assert s.api.list_objects_v2(Bucket='next-destination')['KeyCount']==0
        assert s.lam.get_event_source_mapping(UUID=s.mapping)['BatchSize']==2
    elif change=='bucket-tags':assert s.api.get_bucket_tagging(Bucket=s.bucket)['TagSet']==[{'Key':'concurrent','Value':'preserved'}]


def test_crash_outage_missing_discovery_and_added_kms_preserve_failure(failure,services):
    s=failure
    with delayed_kms(s,services,'GenerateDataKey') as (entered,resume,_):
        seq=s.write(b'original');assert entered.wait(15);saved=pending(s.database,s.mapping)
        s.process.kill();s.process.wait(timeout=10);resume.set()
    s.kms_process.kill();s.kms_process.wait(timeout=10);s.restart()
    until(lambda:'PROBLEM' in s.lam.get_event_source_mapping(UUID=s.mapping)['LastProcessingResult'])
    assert pending(s.database,s.mapping)==saved and s.api.list_objects_v2(Bucket=s.bucket)['KeyCount']==0
    s.restart(discovery=False);s.restart_kms()
    until(lambda:'discovery' in s.lam.get_event_source_mapping(UUID=s.mapping)['LastProcessingResult'])
    assert pending(s.database,s.mapping)==saved
    assert records(s.database,'SELECT checkpoint FROM lambda_stream_shards')[0][0]==0
    s.restart(executable=os.environ['AWS_MOCK_LAMBDA_S3_KMS_FULL_BINARY']);item=check(s,seq,saved)
    assert records(s.database,'SELECT count(*) FROM kms_keys')[0][0]==0
    s.restart();s.restart_kms();assert read(s.api,s.bucket,item)[0]==saved['record']
