import base64
import ctypes
import ctypes.util
import datetime
import gzip
import io
import os
import sqlite3
import struct
import time
import zipfile
import zlib

import pytest
import requests
from botocore.exceptions import ClientError
from test_sns import client

ROLE = 'arn:aws:iam::000000000000:role/firehose'


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_FIREHOSE_BINARY'))


def create(api, bucket, name='events', **config):
    destination = dict(RoleARN=ROLE, BucketARN='arn:aws:s3:::'+bucket, BufferingHints={'IntervalInSeconds':1,'SizeInMBs':1})
    destination.update(config)
    return api.create_delivery_stream(DeliveryStreamName=name, ExtendedS3DestinationConfiguration=destination)


def description(api, name='events'):
    return api.describe_delivery_stream(DeliveryStreamName=name)['DeliveryStreamDescription']


def update(api, name='events', **config):
    current = description(api, name)
    return api.update_destination(DeliveryStreamName=name, CurrentDeliveryStreamVersionId=current['VersionId'], DestinationId=current['Destinations'][0]['DestinationId'], ExtendedS3DestinationUpdate=config)


def objects(s3, bucket, count=1):
    deadline = time.monotonic()+15
    while time.monotonic()<deadline:
        values=s3.list_objects_v2(Bucket=bucket).get('Contents',[])
        if len(values)>=count:return values
        time.sleep(.1)
    raise AssertionError(values)


def decode(data, compression):
    if compression=='UNCOMPRESSED':return data
    if compression=='GZIP':return gzip.decompress(data)
    if compression=='ZIP':
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            assert len(archive.namelist())==1
            return archive.read(archive.namelist()[0])
    library=ctypes.util.find_library('snappy')
    if not library:pytest.skip('libsnappy is needed to independently decode Snappy delivery')
    snappy=ctypes.CDLL(library)
    snappy.snappy_uncompress.argtypes=[ctypes.c_char_p,ctypes.c_size_t,ctypes.c_void_p,ctypes.POINTER(ctypes.c_size_t)]
    snappy.snappy_uncompress.restype=ctypes.c_int
    result=bytearray();position=0
    if compression=='Snappy':
        assert data[:16]==b'\x82SNAPPY\0\0\0\0\1\0\0\0\1'
        position=16
    while position<len(data):
        expected=None
        if compression=='HADOOP_SNAPPY':expected=struct.unpack_from('>I',data,position)[0];position+=4
        size=struct.unpack_from('>I',data,position)[0];position+=4
        chunk=data[position:position+size];assert len(chunk)==size;position+=size
        capacity=ctypes.c_size_t(256*1024);output=ctypes.create_string_buffer(capacity.value)
        assert snappy.snappy_uncompress(chunk,len(chunk),output,ctypes.byref(capacity))==0
        if expected is not None:assert capacity.value==expected
        result.extend(output.raw[:capacity.value])
    return bytes(result)


@pytest.mark.parametrize('compression,encoding,extension', [('UNCOMPRESSED',None,''),('GZIP','gzip','.gz'),('ZIP','zip','.zip'),('Snappy','snappy-java','.snappy'),('HADOOP_SNAPPY','hadoop-snappy','.snappy')])
def test_binary_size_trigger_compression_and_stored_checksum(emulator, compression, encoding, extension):
    _,endpoint,_=start(emulator);s3=client(endpoint,'s3');api=client(endpoint,'firehose')
    bucket='firehose-compression';s3.create_bucket(Bucket=bucket)
    create(api,bucket,CompressionFormat=compression,BufferingHints={'IntervalInSeconds':900,'SizeInMBs':1},Prefix='events/')
    parts=[bytes(range(256))*2800,b'\x00second\xff'*90000]
    result=api.put_record_batch(DeliveryStreamName='events',Records=[{'Data':v} for v in parts])
    assert result['FailedPutCount']==0 and len({v['RecordId'] for v in result['RequestResponses']})==2 and not result['Encrypted']
    item,=objects(s3,bucket)
    assert item['Key'].startswith('events/') and item['Key'].endswith(extension)
    value=s3.get_object(Bucket=bucket,Key=item['Key'],ChecksumMode='ENABLED');data=value['Body'].read()
    assert value.get('ContentEncoding')==encoding
    assert decode(data,compression)==b''.join(parts)
    assert value['ChecksumCRC32']==base64.b64encode(struct.pack('>I',zlib.crc32(data))).decode()
    assert item['ChecksumAlgorithm']==['CRC32'] and item['ChecksumType']=='FULL_OBJECT'
    api.delete_delivery_stream(DeliveryStreamName='events')
    s3.delete_object(Bucket=bucket,Key=item['Key']);s3.delete_bucket(Bucket=bucket)


def test_timer_includes_later_arrivals_restart_and_oldest_record_prefix(emulator):
    process,endpoint,database=start(emulator);s3=client(endpoint,'s3');api=client(endpoint,'firehose')
    bucket='firehose-timer';s3.create_bucket(Bucket=bucket)
    create(api,bucket,BufferingHints={'IntervalInSeconds':3,'SizeInMBs':1},Prefix="year=!{timestamp:yyyy}/month=!{timestamp:MM}/day=!{timestamp:dd}/hour=!{timestamp:HH}/",CustomTimeZone='America/Los_Angeles',FileExtension='.records')
    first=api.put_record(DeliveryStreamName='events',Record={'Data':b'first\n'})
    assert first['RecordId'] and not first['Encrypted']
    assert s3.list_objects_v2(Bucket=bucket).get('Contents',[])==[]
    time.sleep(.3);api.put_record(DeliveryStreamName='events',Record={'Data':b'second\x00\xff'})
    process.kill();process.wait(timeout=15)
    stamp=datetime.datetime(2025,2,3,3,4,5,tzinfo=datetime.timezone.utc).timestamp()
    with sqlite3.connect(database) as db:db.execute('UPDATE firehose_records SET arrived=?',[stamp])
    start(emulator)
    item,=objects(s3,bucket)
    assert item['Key'].startswith('year=2025/month=02/day=02/hour=19/events-1-2025-02-02-19-04-05-') and item['Key'].endswith('.records')
    assert s3.get_object(Bucket=bucket,Key=item['Key'])['Body'].read()==b'first\nsecond\x00\xff'
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM firehose_records').fetchone()[0]==0


def test_delivery_failure_rolls_back_objects_and_preserves_queue_without_blocking_other_streams(emulator):
    process,endpoint,database=start(emulator);s3=client(endpoint,'s3');api=client(endpoint,'firehose')
    bucket='firehose-atomic';s3.create_bucket(Bucket=bucket)
    s3.put_bucket_versioning(Bucket=bucket,VersioningConfiguration={'Status':'Enabled'})
    create(api,bucket,Prefix='blocked/',BufferingHints={'IntervalInSeconds':0,'SizeInMBs':1})
    create(api,bucket,name='healthy',Prefix='healthy/',BufferingHints={'IntervalInSeconds':0,'SizeInMBs':1})
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_firehose_checkpoint BEFORE DELETE ON firehose_records WHEN OLD.stream=(SELECT id FROM firehose_streams WHERE name='events') BEGIN SELECT RAISE(ABORT,'injected checkpoint failure'); END")
    api.put_record(DeliveryStreamName='events',Record={'Data':b'committed once'})
    api.put_record(DeliveryStreamName='healthy',Record={'Data':b'unblocked'})
    values=objects(s3,bucket);assert len(values)==1 and values[0]['Key'].startswith('healthy/')
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        with sqlite3.connect(database) as db:
            error=db.execute("SELECT last_error FROM firehose_streams WHERE name='events'").fetchone()[0]
        if error and 'Database operation failed' in error:break
        time.sleep(.1)
    else:raise AssertionError(error)
    assert s3.list_object_versions(Bucket=bucket,Prefix='blocked/').get('Versions',[])==[]
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM firehose_records').fetchone()[0]==1
        db.execute('DROP TRIGGER reject_firehose_checkpoint')
    start(emulator)
    values=objects(s3,bucket,count=2);blocked,=[v for v in values if v['Key'].startswith('blocked/')]
    assert s3.get_object(Bucket=bucket,Key=blocked['Key'])['Body'].read()==b'committed once'
    assert len(s3.list_object_versions(Bucket=bucket,Prefix='blocked/')['Versions'])==1


def test_control_pagination_updates_scoping_and_atomic_validation(emulator):
    process,endpoint,database=start(emulator);s3=client(endpoint,'s3');api=client(endpoint,'firehose')
    bucket='firehose-control';s3.create_bucket(Bucket=bucket)
    for name in ['a','b','c']:create(api,bucket,name=name,BufferingHints={'IntervalInSeconds':900,'SizeInMBs':1})
    page=api.list_delivery_streams(Limit=2);assert page['DeliveryStreamNames']==['a','b'] and page['HasMoreDeliveryStreams']
    assert api.list_delivery_streams(ExclusiveStartDeliveryStreamName='b')['DeliveryStreamNames']==['c']
    assert api.list_delivery_streams(DeliveryStreamType='KinesisStreamAsSource')['DeliveryStreamNames']==[]
    for other in [client(endpoint,'firehose',account='111111111111'),client(endpoint,'firehose',region='eu-west-1')]:
        assert other.list_delivery_streams()['DeliveryStreamNames']==[]
        with pytest.raises(ClientError):description(other,'a')
    api.tag_delivery_stream(DeliveryStreamName='a',Tags=[{'Key':'z','Value':'last'},{'Key':'a'}])
    assert api.list_tags_for_delivery_stream(DeliveryStreamName='a',Limit=1)['Tags']==[{'Key':'a','Value':''}]
    assert api.list_tags_for_delivery_stream(DeliveryStreamName='a',ExclusiveStartTagKey='a')['Tags']==[{'Key':'z','Value':'last'}]
    api.untag_delivery_stream(DeliveryStreamName='a',TagKeys=['z'])
    before=description(api,'a');before.pop('ResponseMetadata',None)
    for patch in [{'CompressionFormat':'wrong'},{'BucketARN':'arn:aws:s3:::missing-bucket'},{'ProcessingConfiguration':{'Enabled':True}},{'Prefix':'bad/!{timestamp:qqq}'},{'Prefix':'!{partitionKeyFromQuery:id}'},{'CustomTimeZone':'invalid'}]:
        with pytest.raises(ClientError):update(api,'a',**patch)
        assert description(api,'a')==before
    response=requests.post(endpoint,headers={'x-amz-target':'Firehose_20150804.UpdateDestination'},json={'DeliveryStreamName':'a','CurrentDeliveryStreamVersionId':'1','DestinationId':before['Destinations'][0]['DestinationId'],'ExtendedS3DestinationUpdate':{'BufferingHints':{'SizeInMBs':0}}},timeout=5)
    assert response.status_code==400 and description(api,'a')==before
    invalid_create={'DeliveryStreamName':'invalid-type','DeliveryStreamType':False,'ExtendedS3DestinationConfiguration':{'RoleARN':ROLE,'BucketARN':'arn:aws:s3:::'+bucket}}
    response=requests.post(endpoint,headers={'x-amz-target':'Firehose_20150804.CreateDeliveryStream'},json=invalid_create,timeout=5)
    assert response.status_code==400 and 'invalid-type' not in api.list_delivery_streams()['DeliveryStreamNames']
    response=requests.post(endpoint,headers={'x-amz-target':'Firehose_20150804.DeleteDeliveryStream'},json={'DeliveryStreamName':'a','AllowForceDelete':'false'},timeout=5)
    assert response.status_code==400 and description(api,'a')==before
    # Batch validation must not acknowledge or persist a valid prefix of an invalid batch.
    response=requests.post(endpoint,headers={'x-amz-target':'Firehose_20150804.PutRecordBatch'},json={'DeliveryStreamName':'a','Records':[{'Data':base64.b64encode(b'valid').decode()},{'Data':'***'}]},timeout=5)
    assert response.status_code==400
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM firehose_records').fetchone()[0]==0
    update(api,'a',Prefix='updated/',CompressionFormat='GZIP',BufferingHints={'IntervalInSeconds':0})
    current=description(api,'a');assert current['VersionId']=='2' and current['Destinations'][0]['ExtendedS3DestinationDescription']['BufferingHints']['SizeInMBs']==1
    with pytest.raises(ClientError,match='ConcurrentModificationException'):
        api.update_destination(DeliveryStreamName='a',CurrentDeliveryStreamVersionId='1',DestinationId=before['Destinations'][0]['DestinationId'],ExtendedS3DestinationUpdate={'Prefix':'stale/'})
    api.put_record(DeliveryStreamName='a',Record={'Data':b'new configuration'})
    item,=objects(s3,bucket);assert item['Key'].startswith('updated/') and item['Key'].endswith('.gz')
    assert gzip.decompress(s3.get_object(Bucket=bucket,Key=item['Key'])['Body'].read())==b'new configuration'
    process.kill();process.wait(timeout=15);start(emulator)
    assert description(api,'a')==current and api.list_tags_for_delivery_stream(DeliveryStreamName='a')['Tags']==[{'Key':'a','Value':''}]
    for name in ['a','b','c']:api.delete_delivery_stream(DeliveryStreamName=name)
    assert api.list_delivery_streams()['DeliveryStreamNames']==[]


def test_pending_records_survive_s3_module_removal_and_bucket_recreation(emulator):
    reduced=os.environ.get('AWS_MOCK_FIREHOSE_ONLY_BINARY')
    if not reduced:pytest.skip('Requires a Firehose build without S3')
    process,endpoint,database=start(emulator);s3=client(endpoint,'s3');api=client(endpoint,'firehose')
    bucket='firehose-modules';s3.create_bucket(Bucket=bucket)
    create(api,bucket,BufferingHints={'IntervalInSeconds':900,'SizeInMBs':1})
    api.put_record(DeliveryStreamName='events',Record={'Data':b'before module change'})
    process.kill();process.wait(timeout=15);process,_,_=emulator(executable=reduced)
    api.put_record(DeliveryStreamName='events',Record={'Data':b'after module change'})
    update(api,BufferingHints={'IntervalInSeconds':0})
    time.sleep(1)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM firehose_records').fetchone()[0]==2
        assert 'S3 module' in db.execute('SELECT last_error FROM firehose_streams').fetchone()[0]
    process.kill();process.wait(timeout=15)
    process,_,_=start(emulator)
    item,=objects(s3,bucket)
    assert s3.get_object(Bucket=bucket,Key=item['Key'])['Body'].read()==b'before module changeafter module change'
    s3.delete_object(Bucket=bucket,Key=item['Key']);s3.delete_bucket(Bucket=bucket)
    api.put_record(DeliveryStreamName='events',Record={'Data':b'after bucket recreation'})
    time.sleep(1)
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM firehose_records').fetchone()[0]==1
    s3.create_bucket(Bucket=bucket)
    item,=objects(s3,bucket)
    assert s3.get_object(Bucket=bucket,Key=item['Key'])['Body'].read()==b'after bucket recreation'


def test_timer_waits_for_oldest_record_and_includes_new_arrivals(emulator):
    _,endpoint,_=start(emulator);s3=client(endpoint,'s3');api=client(endpoint,'firehose')
    bucket='firehose-live-timer';s3.create_bucket(Bucket=bucket)
    create(api,bucket,BufferingHints={'IntervalInSeconds':3,'SizeInMBs':1})
    api.put_record(DeliveryStreamName='events',Record={'Data':b'first'})
    began=time.monotonic();time.sleep(.6)
    api.put_record(DeliveryStreamName='events',Record={'Data':b'second'})
    assert s3.list_objects_v2(Bucket=bucket).get('Contents',[])==[]
    item,=objects(s3,bucket)
    assert time.monotonic()-began>=2.5
    assert s3.get_object(Bucket=bucket,Key=item['Key'])['Body'].read()==b'firstsecond'


def test_kms_destination_retries_until_key_enabled_and_publishes_s3_event(emulator):
    _,endpoint,database=emulator();s3=client(endpoint,'s3');api=client(endpoint,'firehose')
    kms,sqs=client(endpoint,'kms'),client(endpoint,'sqs')
    bucket='firehose-encrypted';s3.create_bucket(Bucket=bucket)
    key=kms.create_key()['KeyMetadata']['Arn']
    queue=sqs.create_queue(QueueName='delivered')['QueueUrl']
    arn=sqs.get_queue_attributes(QueueUrl=queue,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    s3.put_bucket_notification_configuration(Bucket=bucket,NotificationConfiguration={'QueueConfigurations':[{'QueueArn':arn,'Events':['s3:ObjectCreated:Put']}]})
    create(api,bucket,EncryptionConfiguration={'KMSEncryptionConfig':{'AWSKMSKeyARN':key}},BufferingHints={'IntervalInSeconds':0,'SizeInMBs':1})
    kms.disable_key(KeyId=key)
    body=b'private Firehose delivery'
    api.put_record(DeliveryStreamName='events',Record={'Data':body})
    time.sleep(.5)
    assert s3.list_objects_v2(Bucket=bucket).get('Contents',[])==[]
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM firehose_records').fetchone()[0]==1
    kms.enable_key(KeyId=key)
    item,=objects(s3,bucket)
    result=s3.get_object(Bucket=bucket,Key=item['Key'])
    assert result['ServerSideEncryption']=='aws:kms' and result['SSEKMSKeyId']==key and result['Body'].read()==body
    with sqlite3.connect(database) as db:
        assert body not in db.execute('SELECT body FROM s3_objects WHERE bucket=?',[bucket]).fetchone()[0]
    import json
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        messages=sqs.receive_message(QueueUrl=queue,WaitTimeSeconds=1).get('Messages',[])
        if any(json.loads(m['Body']).get('Records',[{}])[0].get('eventName')=='ObjectCreated:Put' for m in messages):break
    else:raise AssertionError('No S3 creation event for the delivery')
