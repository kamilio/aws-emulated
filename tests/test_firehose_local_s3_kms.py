"""Colocated Firehose/S3 keeps atomic checkpoints while KMS runs independently."""
import os

import pytest

from test_discovered_logs import services,until
from test_firehose import create,decode,objects,update
from test_lambda_s3 import client
from test_s3_discovered_kms import independent,delayed_kms
from test_scheduler import execute,records
from test_service_discovery import publish


@pytest.mark.parametrize('compression',['UNCOMPRESSED','GZIP','ZIP','Snappy','HADOOP_SNAPPY'])
def test_compression_explicit_keys_and_local_bucket_authority(independent,services,compression):
    s=independent;api=client(s.endpoint,'firehose');key=s.kms.create_key()['KeyMetadata']['Arn']
    # An unrelated discovered S3 endpoint must never receive this local write.
    services.endpoints['s3']='http://127.0.0.1:1';publish(s.root,services.endpoints)
    create(api,s.bucket,CompressionFormat=compression,BufferingHints={'SizeInMBs':1,'IntervalInSeconds':0},EncryptionConfiguration={'KMSEncryptionConfig':{'AWSKMSKeyARN':key}})
    body=bytes(range(256))*128;api.put_record(DeliveryStreamName='events',Record={'Data':body})
    item,=objects(s.api,s.bucket)
    result=s.api.get_object(Bucket=s.bucket,Key=item['Key'],ChecksumMode='ENABLED')
    assert result['SSEKMSKeyId']==key and decode(result['Body'].read(),compression)==body
    until(lambda:records(s.database,'SELECT count(*) FROM firehose_records')[0][0]==0)
    assert records(s.database,"SELECT count(*) FROM sqlite_master WHERE name LIKE 'kms_%'")[0][0]==0
    assert records(s.database,'SELECT count(*) FROM firehose_s3_deliveries')[0][0]==0
    s.restart();s.restart_kms()
    assert decode(s.api.get_object(Bucket=s.bucket,Key=item['Key'])['Body'].read(),compression)==body


@pytest.mark.parametrize('change',['tags','append','destination','delete-recreate','bucket-recreate','bucket-encryption','checkpoint'])
def test_pending_delivery_rechecks_state_and_commits_atomically(independent,services,change):
    s=independent;api=client(s.endpoint,'firehose');create(api,s.bucket,BufferingHints={'SizeInMBs':1,'IntervalInSeconds':0})
    s.api.put_bucket_versioning(Bucket=s.bucket,VersioningConfiguration={'Status':'Enabled'})
    with delayed_kms(s,services,'GenerateDataKey') as (entered,resume,_):
        api.put_record(DeliveryStreamName='events',Record={'Data':b'original'});assert entered.wait(10)
        if change=='tags':api.tag_delivery_stream(DeliveryStreamName='events',Tags=[{'Key':'concurrent','Value':'retained'}])
        elif change=='append':api.put_record(DeliveryStreamName='events',Record={'Data':b'later'})
        elif change=='destination':update(api,Prefix='changed/')
        elif change=='delete-recreate':
            api.delete_delivery_stream(DeliveryStreamName='events');create(api,s.bucket,BufferingHints={'SizeInMBs':1,'IntervalInSeconds':0});api.put_record(DeliveryStreamName='events',Record={'Data':b'replacement'})
        elif change=='bucket-recreate':s.api.delete_bucket(Bucket=s.bucket);s.api.create_bucket(Bucket=s.bucket)
        elif change=='bucket-encryption':s.api.delete_bucket_encryption(Bucket=s.bucket)
        else:execute(s.database,"CREATE TRIGGER fail_ack BEFORE DELETE ON firehose_records BEGIN SELECT RAISE(ABORT,'source checkpoint failed'); END")
        resume.set()
        if change=='checkpoint':
            until(lambda:'source checkpoint failed' in (s.root/'server.log').read_text())
            assert s.api.list_objects_v2(Bucket=s.bucket)['KeyCount']==0
            assert records(s.database,'SELECT count(*) FROM firehose_records')[0][0]==1
            execute(s.database,'DROP TRIGGER fail_ack')
        until(lambda:records(s.database,'SELECT count(*) FROM firehose_records')[0][0]==0)
    items=objects(s.api,s.bucket,count=2 if change=='append' else 1)
    bodies=[s.api.get_object(Bucket=s.bucket,Key=item['Key'])['Body'].read() for item in items]
    assert sorted(bodies)==sorted([b'original',b'later'] if change=='append' else [b'replacement'] if change=='delete-recreate' else [b'original'])
    if change=='destination':assert all(item['Key'].startswith('changed/') for item in items)
    if change=='tags':assert api.list_tags_for_delivery_stream(DeliveryStreamName='events')['Tags']==[{'Key':'concurrent','Value':'retained'}]
    if change!='bucket-recreate':assert len(s.api.list_object_versions(Bucket=s.bucket)['Versions'])==len(items)


def test_crash_key_outage_discovery_and_module_changes_preserve_buffer(independent,services):
    s=independent;api=client(s.endpoint,'firehose');create(api,s.bucket,BufferingHints={'SizeInMBs':1,'IntervalInSeconds':0})
    with delayed_kms(s,services,'GenerateDataKey') as (entered,resume,_):
        api.put_record(DeliveryStreamName='events',Record={'Data':b'crash-survivor'});assert entered.wait(10)
        s.process.kill();s.process.wait(timeout=10)
        assert records(s.database,'SELECT count(*) FROM firehose_records')[0][0]==1
        assert records(s.database,'SELECT count(*) FROM s3_objects')[0][0]==0
        s.kms.disable_key(KeyId=s.key['KeyId']);resume.set()
    s.restart();until(lambda:any('Disabled' in (error or '') for (error,) in records(s.database,'SELECT last_error FROM firehose_streams')))
    assert s.api.list_objects_v2(Bucket=s.bucket)['KeyCount']==0
    s.restart(discovery=False);s.kms.enable_key(KeyId=s.key['KeyId'])
    until(lambda:any('discovery' in (error or '') for (error,) in records(s.database,'SELECT last_error FROM firehose_streams')))
    s.restart(executable=os.environ['AWS_MOCK_FIREHOSE_S3_KMS_FULL_BINARY'])
    item,=objects(s.api,s.bucket)
    assert s.api.get_object(Bucket=s.bucket,Key=item['Key'])['Body'].read()==b'crash-survivor'
    assert records(s.database,'SELECT count(*) FROM kms_keys')[0][0]==0
    assert records(s.database,'SELECT count(*) FROM firehose_records')[0][0]==0
