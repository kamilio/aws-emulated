"""Real Firehose provisioning and object delivery across independent databases."""
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
import sqlite3
import struct
import threading
import zlib

import pytest
import requests
from botocore.exceptions import ClientError

from test_discovered_logs import services, until
from test_firehose import create, decode, description, objects, update
from test_service_discovery import publish
from test_sns import client


def rows(database, query, params=()):
    with sqlite3.connect(database) as db:
        return db.execute(query, params).fetchall()


def drained(database):
    return rows(database, 'SELECT count(*) FROM firehose_records')[0][0] == 0


@contextmanager
def delayed_s3(services, tmp_path, endpoint, method):
    accepted, release = threading.Event(), threading.Event()
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args): pass
        def forward(self):
            data = self.rfile.read(int(self.headers.get('Content-Length', 0)))
            delay = self.command == method and not accepted.is_set()
            response = requests.request(self.command, endpoint + self.path, data=data,
                headers={k:v for k,v in self.headers.items() if k.lower() not in ['host','content-length']}, timeout=10)
            if delay:
                accepted.set(); assert release.wait(15)
            try:
                self.send_response(response.status_code)
                for k,v in response.headers.items():
                    if k.lower() not in ['content-length','transfer-encoding','connection']:
                        self.send_header(k,v)
                self.send_header('Content-Length', str(len(response.content)))
                self.end_headers()
                if self.command != 'HEAD': self.wfile.write(response.content)
            except (BrokenPipeError, ConnectionResetError): pass
        do_HEAD = forward
        do_PUT = forward
    server = ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread = threading.Thread(target=server.serve_forever,daemon=True); thread.start()
    services.endpoints['s3'] = f'http://127.0.0.1:{server.server_port}'
    publish(tmp_path,services.endpoints)
    try: yield accepted,release
    finally:
        release.set()
        services.endpoints['s3'] = endpoint; publish(tmp_path,services.endpoints)
        server.shutdown(); server.server_close(); thread.join(timeout=5)


def setup(services, bucket='independent-firehose', **config):
    target, endpoint, _ = services('s3')
    s3 = client(endpoint, 's3'); s3.create_bucket(Bucket=bucket)
    source, endpoint, database = services('firehose')
    api = client(endpoint,'firehose'); create(api,bucket,**config)
    assert not rows(database, "SELECT 1 FROM sqlite_master WHERE name='s3_buckets'")
    return source,target,api,s3,database


@pytest.mark.parametrize('compression,encoding,extension', [
    ('UNCOMPRESSED',None,''),('GZIP','gzip','.gz'),('ZIP','zip','.zip'),
    ('Snappy','snappy-java','.snappy'),('HADOOP_SNAPPY','hadoop-snappy','.snappy')])
def test_fresh_stream_binary_compression_checksums_and_restart(services,compression,encoding,extension):
    source,target,api,s3,database=setup(services,CompressionFormat=compression,
        Prefix='literal space/.././percent%/☁/',BufferingHints={'SizeInMBs':1,'IntervalInSeconds':900})
    data=[bytes(range(256))*2800,b'\0second\xff'*90000]
    api.put_record_batch(DeliveryStreamName='events',Records=[{'Data':part} for part in data])
    item,=objects(s3,'independent-firehose')
    assert item['Key'].startswith('literal space/.././percent%/☁/') and item['Key'].endswith(extension)
    value=s3.get_object(Bucket='independent-firehose',Key=item['Key'],ChecksumMode='ENABLED')
    payload=value['Body'].read()
    assert decode(payload,compression)==b''.join(data)
    assert value.get('ContentEncoding')==encoding
    assert value['ChecksumCRC32']==base64.b64encode(struct.pack('>I',zlib.crc32(payload))).decode()
    until(lambda:drained(database))
    source.kill(); source.wait(timeout=10); target.kill(); target.wait(timeout=10)
    services('s3'); services('firehose')
    assert description(api)['VersionId']=='1'
    assert decode(s3.get_object(Bucket='independent-firehose',Key=item['Key'])['Body'].read(),compression)==b''.join(data)
    update(api,CompressionFormat='UNCOMPRESSED',Prefix='updated/',BufferingHints={'IntervalInSeconds':0})
    api.put_record(DeliveryStreamName='events',Record={'Data':b''})
    item,=until(lambda:s3.list_objects_v2(Bucket='independent-firehose',Prefix='updated/').get('Contents'))
    assert s3.get_object(Bucket='independent-firehose',Key=item['Key'])['Body'].read()==b''
    until(lambda:drained(database))


def test_destination_validation_scope_missing_endpoint_and_atomic_updates(services,tmp_path):
    _,_,api,s3,database=setup(services)
    before=description(api)
    for config in [{'BucketARN':'arn:aws:s3:::absent'}, {'BucketARN':'arn:aws-cn:s3:::independent-firehose'},
                   {'CompressionFormat':'invalid'}, {'ProcessingConfiguration':{'Enabled':True}}]:
        with pytest.raises(ClientError): update(api,**config)
        assert description(api)==before
    for account,region in [('111122223333','us-east-1'),('000000000000','eu-west-1')]:
        other=client(api.meta.endpoint_url,'firehose',account=account,region=region)
        with pytest.raises(ClientError):create(other,'independent-firehose',RoleARN=f'arn:aws:iam::{account}:role/firehose')
        assert other.list_delivery_streams()['DeliveryStreamNames']==[]
    services.endpoints.pop('s3');publish(tmp_path,services.endpoints)
    with pytest.raises(ClientError):create(api,'independent-firehose',name='missing-service')
    with pytest.raises(ClientError):update(api,Prefix='never/')
    assert description(api)==before
    assert api.list_delivery_streams()['DeliveryStreamNames']==['events']
    services.endpoints['s3']=s3.meta.endpoint_url;publish(tmp_path,services.endpoints)
    cn_s3=client(s3.meta.endpoint_url,'s3',account='111122223333',region='cn-north-1')
    cn_s3.create_bucket(Bucket='china-stream',CreateBucketConfiguration={'LocationConstraint':'cn-north-1'})
    cn_api=client(api.meta.endpoint_url,'firehose',account='111122223333',region='cn-north-1')
    cn_api.create_delivery_stream(DeliveryStreamName='china',ExtendedS3DestinationConfiguration={
        'BucketARN':'arn:aws-cn:s3:::china-stream','RoleARN':'arn:aws-cn:iam::111122223333:role/firehose',
        'BufferingHints':{'SizeInMBs':1,'IntervalInSeconds':0}})
    cn_api.put_record(DeliveryStreamName='china',Record={'Data':b'scoped'})
    item,=objects(cn_s3,'china-stream')
    assert cn_s3.get_object(Bucket='china-stream',Key=item['Key'])['Body'].read()==b'scoped'


@pytest.mark.parametrize('change',['tags','version','replace'])
def test_update_validation_releases_lock_and_rechecks_identity_and_version(services,tmp_path,change):
    _,_,api,s3,_=setup(services)
    with delayed_s3(services,tmp_path,s3.meta.endpoint_url,'HEAD') as (accepted,release):
        with ThreadPoolExecutor() as pool:
            future=pool.submit(update,api,Prefix='delayed/')
            try:
                assert accepted.wait(5)
                if change=='tags':
                    api.tag_delivery_stream(DeliveryStreamName='events',Tags=[{'Key':'concurrent','Value':'preserved'}])
                    api.put_record(DeliveryStreamName='events',Record={'Data':b'concurrent'})
                elif change=='version': update(api,Prefix='newer/')
                else:
                    api.delete_delivery_stream(DeliveryStreamName='events')
                    create(api,'independent-firehose',Prefix='replacement/')
            finally: release.set()
            if change=='tags':
                future.result(timeout=10)
                assert api.list_tags_for_delivery_stream(DeliveryStreamName='events')['Tags']==[{'Key':'concurrent','Value':'preserved'}]
                assert description(api)['Destinations'][0]['ExtendedS3DestinationDescription']['Prefix']=='delayed/'
            else:
                with pytest.raises(ClientError) as error: future.result(timeout=10)
                assert error.value.response['Error']['Code']==('ConcurrentModificationException' if change=='version' else 'ResourceNotFoundException')
                expected='newer/' if change=='version' else 'replacement/'
                assert description(api)['Destinations'][0]['ExtendedS3DestinationDescription']['Prefix']==expected


def test_lost_ack_reuses_batch_key_and_bytes_across_updates_and_crash(services,tmp_path):
    source,_,api,s3,database=setup(services,CompressionFormat='GZIP',Prefix='original/',BufferingHints={'SizeInMBs':1,'IntervalInSeconds':0})
    s3.put_bucket_versioning(Bucket='independent-firehose',VersioningConfiguration={'Status':'Enabled'})
    s3.create_bucket(Bucket='replacement-destination')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_checkpoint BEFORE DELETE ON firehose_records BEGIN SELECT RAISE(ABORT,'lost ack'); END")
    api.put_record(DeliveryStreamName='events',Record={'Data':b'original bytes'})
    original,=objects(s3,'independent-firehose')
    until(lambda:rows(database,'SELECT last_error FROM firehose_streams')[0][0])
    saved=rows(database,'SELECT last_record,destination,object_key,data,encoding FROM firehose_s3_deliveries')
    assert len(saved)==1 and saved[0][2]==original['Key']
    update(api,BucketARN='arn:aws:s3:::replacement-destination',CompressionFormat='UNCOMPRESSED',Prefix='new/')
    api.put_record(DeliveryStreamName='events',Record={'Data':b'new bytes'})
    source.kill();source.wait(timeout=10)
    assert rows(database,'SELECT last_record,destination,object_key,data,encoding FROM firehose_s3_deliveries')==saved
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_checkpoint')
    services('firehose'); until(lambda:drained(database))
    versions=s3.list_object_versions(Bucket='independent-firehose')['Versions']
    assert len(versions)>=2 and {v['Key'] for v in versions}=={original['Key']}
    assert all(s3.get_object(Bucket='independent-firehose',Key=v['Key'],VersionId=v['VersionId'])['Body'].read()==saved[0][3] for v in versions)
    new,=objects(s3,'replacement-destination')
    assert s3.get_object(Bucket='replacement-destination',Key=new['Key'])['Body'].read()==b'new bytes'
    assert not rows(database,'SELECT 1 FROM firehose_s3_deliveries')


def test_outage_delete_recreate_bucket_scope_and_recovery(services,tmp_path):
    source,target,api,s3,database=setup(services,BufferingHints={'SizeInMBs':1,'IntervalInSeconds':0})
    target.kill();target.wait(timeout=10)
    api.put_record(DeliveryStreamName='events',Record={'Data':b'persist through outage'})
    until(lambda:rows(database,'SELECT last_error FROM firehose_streams')[0][0])
    key=rows(database,'SELECT object_key FROM firehose_s3_deliveries')[0][0]
    source.kill();source.wait(timeout=10)
    services('s3');s3.delete_bucket(Bucket='independent-firehose')
    foreign=client(s3.meta.endpoint_url,'s3',region='eu-west-1')
    foreign.create_bucket(Bucket='independent-firehose',CreateBucketConfiguration={'LocationConstraint':'eu-west-1'})
    services('firehose')
    until(lambda:'source region' in (rows(database,'SELECT last_error FROM firehose_streams')[0][0] or ''))
    assert not foreign.list_objects_v2(Bucket='independent-firehose').get('Contents')
    foreign.delete_bucket(Bucket='independent-firehose');s3.create_bucket(Bucket='independent-firehose')
    item,=objects(s3,'independent-firehose');assert item['Key']==key
    assert s3.get_object(Bucket='independent-firehose',Key=key)['Body'].read()==b'persist through outage'
    until(lambda:drained(database))


def test_inflight_write_preserves_stream_replacement(services,tmp_path):
    _,_,api,s3,database=setup(services,BufferingHints={'SizeInMBs':1,'IntervalInSeconds':0})
    with delayed_s3(services,tmp_path,s3.meta.endpoint_url,'PUT') as (accepted,release):
        api.put_record(DeliveryStreamName='events',Record={'Data':b'in flight'})
        assert accepted.wait(5)
        original_id=rows(database,'SELECT id FROM firehose_streams')[0][0]
        api.delete_delivery_stream(DeliveryStreamName='events')
        create(api,'independent-firehose',Prefix='replacement/',BufferingHints={'SizeInMBs':1,'IntervalInSeconds':0})
        assert rows(database,'SELECT id FROM firehose_streams')[0][0]!=original_id
        api.put_record(DeliveryStreamName='events',Record={'Data':b'replacement'})
        assert drained(database) is False
        release.set()
    values=objects(s3,'independent-firehose',count=2)
    assert {s3.get_object(Bucket='independent-firehose',Key=v['Key'])['Body'].read() for v in values}=={b'in flight',b'replacement'}
    until(lambda:drained(database))


def test_create_validation_does_not_overwrite_concurrent_stream(services,tmp_path):
    _,_,api,s3,_=setup(services)
    with delayed_s3(services,tmp_path,s3.meta.endpoint_url,'HEAD') as (accepted,release):
        with ThreadPoolExecutor() as pool:
            future=pool.submit(create,api,'independent-firehose',name='racing',Prefix='old/')
            try:
                assert accepted.wait(5)
                create(api,'independent-firehose',name='racing',Prefix='winner/')
            finally: release.set()
            with pytest.raises(ClientError) as error: future.result(timeout=10)
            assert error.value.response['Error']['Code']=='ResourceInUseException'
    assert description(api,'racing')['Destinations'][0]['ExtendedS3DestinationDescription']['Prefix']=='winner/'


def test_network_response_lost_after_s3_commit_replays_same_key(services,tmp_path):
    source,_,api,s3,database=setup(services,BufferingHints={'SizeInMBs':1,'IntervalInSeconds':0})
    s3.put_bucket_versioning(Bucket='independent-firehose',VersioningConfiguration={'Status':'Enabled'})
    with delayed_s3(services,tmp_path,s3.meta.endpoint_url,'PUT') as (accepted,release):
        api.put_record(DeliveryStreamName='events',Record={'Data':b'accepted before crash'})
        assert accepted.wait(5)
        item,=objects(s3,'independent-firehose')
        source.kill();source.wait(timeout=10)
        assert not drained(database)
        release.set()
    services('firehose');until(lambda:drained(database))
    versions=s3.list_object_versions(Bucket='independent-firehose')['Versions']
    assert len(versions)==2 and {v['Key'] for v in versions}=={item['Key']}


def test_maximum_buffer_splits_under_http_limit_without_losing_records(services):
    _,_,api,s3,database=setup(services,CompressionFormat='GZIP',BufferingHints={'SizeInMBs':128,'IntervalInSeconds':900})
    part=os.urandom(1_000_000)
    for _ in range(35):
        result=api.put_record_batch(DeliveryStreamName='events',Records=[{'Data':part}]*4)
        assert result['FailedPutCount']==0
    until(lambda:s3.list_objects_v2(Bucket='independent-firehose').get('Contents'),timeout=60)
    update(api,BufferingHints={'IntervalInSeconds':0})
    until(lambda:drained(database),timeout=60)
    values=s3.list_objects_v2(Bucket='independent-firehose')['Contents']
    assert len(values)==2 and all(v['Size']<128*1024*1024 for v in values)
    count=0
    for value in values:
        data=decode(s3.get_object(Bucket='independent-firehose',Key=value['Key'])['Body'].read(),'GZIP')
        assert len(data)%len(part)==0
        for offset in range(0,len(data),len(part)):assert data[offset:offset+len(part)]==part
        count+=len(data)//len(part)
    assert count==140


def test_remote_s3_kms_encryption_and_failed_write_recovery(services,emulator):
    full=os.environ.get('AWS_MOCK_FIREHOSE_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_FIREHOSE_FULL_BINARY to a full executable')
    _,endpoint,_=emulator(executable=full)
    s3,kms=client(endpoint,'s3'),client(endpoint,'kms')
    s3.create_bucket(Bucket='encrypted-firehose')
    key=kms.create_key()['KeyMetadata']['Arn']
    _,endpoint,database=services('firehose')
    services.endpoints['s3']=s3.meta.endpoint_url
    # The fixture republishes its endpoint mapping when any child starts.
    publish(database.parent.parent,services.endpoints)
    api=client(endpoint,'firehose')
    create(api,'encrypted-firehose',EncryptionConfiguration={'KMSEncryptionConfig':{'AWSKMSKeyARN':key}},
        BufferingHints={'SizeInMBs':1,'IntervalInSeconds':0})
    kms.disable_key(KeyId=key)
    api.put_record(DeliveryStreamName='events',Record={'Data':b'encrypt remotely'})
    until(lambda:rows(database,'SELECT last_error FROM firehose_streams')[0][0])
    assert not s3.list_objects_v2(Bucket='encrypted-firehose').get('Contents')
    assert not drained(database)
    kms.enable_key(KeyId=key)
    item,=objects(s3,'encrypted-firehose')
    value=s3.get_object(Bucket='encrypted-firehose',Key=item['Key'])
    assert value['ServerSideEncryption']=='aws:kms' and value['SSEKMSKeyId']==key
    assert value['Body'].read()==b'encrypt remotely'
    until(lambda:drained(database))


def test_compiled_s3_is_authoritative_even_when_discovery_is_configured(services,emulator,tmp_path):
    full=os.environ.get('AWS_MOCK_FIREHOSE_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_FIREHOSE_FULL_BINARY to a full executable')
    _,endpoint,_=services('s3');remote=client(endpoint,'s3')
    remote.create_bucket(Bucket='same-bucket')
    _,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=full)
    api,s3=client(endpoint,'firehose'),client(endpoint,'s3')
    with pytest.raises(ClientError):create(api,'same-bucket')
    s3.create_bucket(Bucket='same-bucket');create(api,'same-bucket',BufferingHints={'SizeInMBs':1,'IntervalInSeconds':0})
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_checkpoint BEFORE DELETE ON firehose_records BEGIN SELECT RAISE(ABORT,'checkpoint'); END")
    api.put_record(DeliveryStreamName='events',Record={'Data':b'local atomic write'})
    until(lambda:rows(database,'SELECT last_error FROM firehose_streams')[0][0])
    assert not s3.list_objects_v2(Bucket='same-bucket').get('Contents')
    assert not remote.list_objects_v2(Bucket='same-bucket').get('Contents')
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_checkpoint')
    item,=objects(s3,'same-bucket')
    assert s3.get_object(Bucket='same-bucket',Key=item['Key'])['Body'].read()==b'local atomic write'
    until(lambda:drained(database))
    assert not rows(database,'SELECT 1 FROM firehose_s3_deliveries')


def test_existing_firehose_database_upgrades_and_retains_buffered_records(services,emulator,tmp_path):
    old=os.environ.get('AWS_MOCK_FIREHOSE_OLD_BINARY')
    new=os.environ.get('AWS_MOCK_FIREHOSE_BINARY')
    if not old or not new:pytest.skip('Set old/full and new standalone Firehose executables')
    process,endpoint,database=emulator(executable=old)
    api,s3=client(endpoint,'firehose'),client(endpoint,'s3')
    s3.create_bucket(Bucket='upgraded-bucket')
    create(api,'upgraded-bucket',BufferingHints={'SizeInMBs':1,'IntervalInSeconds':900})
    api.tag_delivery_stream(DeliveryStreamName='events',Tags=[{'Key':'keep','Value':'yes'}])
    api.put_record(DeliveryStreamName='events',Record={'Data':b'buffered before upgrade'})
    before=description(api)
    assert not rows(database,"SELECT 1 FROM sqlite_master WHERE name='firehose_s3_deliveries'")
    process.kill();process.wait(timeout=10)
    _,target,_=services('s3');remote=client(target,'s3');remote.create_bucket(Bucket='upgraded-bucket')
    emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=new)
    assert description(api)==before
    assert api.list_tags_for_delivery_stream(DeliveryStreamName='events')['Tags']==[{'Key':'keep','Value':'yes'}]
    update(api,BufferingHints={'IntervalInSeconds':0})
    item,=objects(remote,'upgraded-bucket')
    assert remote.get_object(Bucket='upgraded-bucket',Key=item['Key'])['Body'].read()==b'buffered before upgrade'
    until(lambda:drained(database))
    # Existing colocated S3 state remains present, but must not receive delivery.
    assert not rows(database,'SELECT 1 FROM s3_objects')


def test_colocated_kinesis_source_delivers_to_independent_s3(services,emulator,tmp_path):
    from test_firehose_kinesis import sourced
    from test_kinesis import create as create_kinesis
    binary=os.environ.get('AWS_MOCK_FIREHOSE_KINESIS_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_FIREHOSE_KINESIS_BINARY with cli,firehose,kinesis')
    _,endpoint,_=services('s3');s3=client(endpoint,'s3');s3.create_bucket(Bucket='source-bucket')
    process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=binary)
    api,kinesis=client(endpoint,'firehose'),client(endpoint,'kinesis')
    arn=create_kinesis(kinesis,'source')['StreamARN']
    sourced(api,'source-bucket',arn,interval=0)
    data=b'kinesis through separate s3'
    kinesis.put_record(StreamName='source',PartitionKey='one',Data=data)
    item,=objects(s3,'source-bucket')
    assert s3.get_object(Bucket='source-bucket',Key=item['Key'])['Body'].read()==data
    until(lambda:drained(database))
    assert not rows(database,"SELECT 1 FROM sqlite_master WHERE name='s3_buckets'")
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    assert description(api)['Source']['KinesisStreamSourceDescription']['KinesisStreamARN']==arn
    kinesis.put_record(StreamName='source',PartitionKey='one',Data=b'after restart')
    values=objects(s3,'source-bucket',count=2)
    assert sorted(s3.get_object(Bucket='source-bucket',Key=v['Key'])['Body'].read() for v in values)==[b'after restart',data]


def test_saved_remote_batch_survives_adding_colocated_s3(services,emulator,tmp_path):
    standalone=os.environ.get('AWS_MOCK_FIREHOSE_BINARY')
    full=os.environ.get('AWS_MOCK_FIREHOSE_FULL_BINARY')
    if not standalone or not full:pytest.skip('Set standalone and full Firehose binaries')
    target,endpoint,_=services('s3');remote=client(endpoint,'s3');remote.create_bucket(Bucket='retained-destination')
    process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=standalone)
    api=client(endpoint,'firehose');create(api,'retained-destination',Prefix='saved/',BufferingHints={'SizeInMBs':1,'IntervalInSeconds':0})
    target.kill();target.wait(timeout=10)
    api.put_record(DeliveryStreamName='events',Record={'Data':b'saved before feature change'})
    until(lambda:rows(database,'SELECT last_error FROM firehose_streams')[0][0])
    key=rows(database,'SELECT object_key FROM firehose_s3_deliveries')[0][0]
    process.kill();process.wait(timeout=10)
    emulator(executable=full)
    local=client(endpoint,'s3');local.create_bucket(Bucket='retained-destination')
    update(api,Prefix='new-config/')
    item,=objects(local,'retained-destination')
    assert item['Key']==key and item['Key'].startswith('saved/')
    assert local.get_object(Bucket='retained-destination',Key=key)['Body'].read()==b'saved before feature change'
    until(lambda:drained(database))
    assert not rows(database,'SELECT 1 FROM firehose_s3_deliveries')
