import hashlib
import os
import sqlite3
import time

import pytest
import requests
from botocore.exceptions import ClientError
from test_firehose import ROLE, create, description, objects, start, update
from test_kinesis import create as create_kinesis
from test_sns import client


def sourced(api, bucket, arn, name='events', interval=900):
    return api.create_delivery_stream(
        DeliveryStreamName=name, DeliveryStreamType='KinesisStreamAsSource',
        KinesisStreamSourceConfiguration={'KinesisStreamARN':arn,'RoleARN':ROLE},
        ExtendedS3DestinationConfiguration={'RoleARN':ROLE,'BucketARN':'arn:aws:s3:::'+bucket,
            'Prefix':name+'/', 'BufferingHints':{'IntervalInSeconds':interval,'SizeInMBs':1}})


def wait_sql(database, query, expected, parameters=()):
    deadline=time.monotonic()+15
    while time.monotonic()<deadline:
        with sqlite3.connect(database) as db:value=db.execute(query,parameters).fetchone()[0]
        if value==expected:return
        time.sleep(.1)
    raise AssertionError((query,value,expected))


def send(api, data, **kwargs):
    return api.put_record(StreamName='source',PartitionKey='key',Data=data,**kwargs)


def contents(s3,bucket):
    return [s3.get_object(Bucket=bucket,Key=v['Key'])['Body'].read() for v in objects(s3,bucket)]


def test_latest_independent_consumers_scope_and_source_validation(emulator):
    _,endpoint,database=start(emulator)
    s3,api,kinesis=[client(endpoint,v) for v in ['s3','firehose','kinesis']]
    bucket='firehose-source-latest';s3.create_bucket(Bucket=bucket)
    source=create_kinesis(kinesis,'source',count=1)['StreamARN']
    send(kinesis,b'history')
    sourced(api,bucket,source)
    first=description(api)
    assert first['DeliveryStreamType']=='KinesisStreamAsSource'
    config=first['Source']['KinesisStreamSourceDescription']
    assert config['KinesisStreamARN']==source and config['RoleARN']==ROLE
    assert config['DeliveryStartTimestamp']==first['CreateTimestamp']
    send(kinesis,b'first')
    sourced(api,bucket,source,name='later')
    send(kinesis,b'second')
    for other in [client(endpoint,'kinesis',account='111111111111'),client(endpoint,'kinesis',region='eu-west-1')]:
        create_kinesis(other,'source',count=1);send(other,b'foreign')
    wait_sql(database,'SELECT count(*) FROM firehose_records',3)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT f.name,r.data FROM firehose_records r JOIN firehose_streams f ON f.id=r.stream ORDER BY f.name,r.id').fetchall()==[('events',b'first'),('events',b'second'),('later',b'second')]
    assert api.list_delivery_streams(DeliveryStreamType='KinesisStreamAsSource')['DeliveryStreamNames']==['events','later']
    assert api.list_delivery_streams(DeliveryStreamType='DirectPut')['DeliveryStreamNames']==[]
    for operation,values in [('put_record',{'Record':{'Data':b'wrong'}}),('put_record_batch',{'Records':[{'Data':b'wrong'}]})]:
        with pytest.raises(ClientError,match='InvalidArgumentException'):
            getattr(api,operation)(DeliveryStreamName='events',**values)
    base={'DeliveryStreamName':'invalid','DeliveryStreamType':'KinesisStreamAsSource',
          'KinesisStreamSourceConfiguration':{'KinesisStreamARN':source,'RoleARN':ROLE},
          'ExtendedS3DestinationConfiguration':{'RoleARN':ROLE,'BucketARN':'arn:aws:s3:::'+bucket}}
    invalid=[{}, {'KinesisStreamARN':source}, {'KinesisStreamARN':source,'RoleARN':ROLE.replace('000000000000','111111111111')},
             {'KinesisStreamARN':source.replace('us-east-1','eu-west-1'),'RoleARN':ROLE},
             {'KinesisStreamARN':source.replace('000000000000','111111111111'),'RoleARN':ROLE},
             {'KinesisStreamARN':source+'missing','RoleARN':ROLE}]
    for config in invalid:
        response=requests.post(endpoint,headers={'x-amz-target':'Firehose_20150804.CreateDeliveryStream'},json={**base,'KinesisStreamSourceConfiguration':config},timeout=5)
        assert response.status_code==400,response.text
        assert 'invalid' not in api.list_delivery_streams()['DeliveryStreamNames']
    response=requests.post(endpoint,headers={'x-amz-target':'Firehose_20150804.CreateDeliveryStream'},json={**base,'DeliveryStreamType':'DirectPut'},timeout=5)
    assert response.status_code==400
    sourced(api,bucket,source,name='invalid')  # Failed creates must release the name.
    for name in ['events','later']:update(api,name,BufferingHints={'IntervalInSeconds':0})
    values=objects(s3,bucket,count=2)
    assert {v['Key'].split('/')[0]:s3.get_object(Bucket=bucket,Key=v['Key'])['Body'].read() for v in values}=={'events':b'firstsecond','later':b'second'}
    for name in ['events','later','invalid']:api.delete_delivery_stream(DeliveryStreamName=name)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM firehose_kinesis_sources').fetchone()[0]==0
        assert db.execute('SELECT count(*) FROM firehose_records').fetchone()[0]==0


def varint(value):
    output=bytearray()
    while value>127:output.append((value&127)|128);value>>=7
    output.append(value)
    return bytes(output)


def field(tag,data):
    return varint((tag<<3)|2)+varint(len(data))+data


def kpl(parts):
    # KPL's protobuf wire format: key tables, records and trailing MD5.
    message=field(1,b'partition')+field(2,b'0')
    for part in parts:message+=field(3,b'\x08\x00\x10\x00'+field(3,part))
    return b'\xf3\x89\x9a\xc2'+message+hashlib.md5(message).digest()


def test_kpl_deaggregation_binary_empty_subrecords_and_plain_record_fallback(emulator):
    _,endpoint,database=start(emulator)
    s3,api,kinesis=[client(endpoint,v) for v in ['s3','firehose','kinesis']]
    bucket='firehose-source-aggregate';s3.create_bucket(Bucket=bucket)
    source=create_kinesis(kinesis,'source',count=1)['StreamARN'];sourced(api,bucket,source)
    parts=[b'\x00\xffbinary',b'',b'long'*200,b'end\n']
    send(kinesis,kpl(parts));plain=b'\xf3\x89\x9a\xc2not a valid aggregate checksum';send(kinesis,plain)
    # A matching checksum does not make malformed protobuf a KPL aggregate.
    malformed=[]
    for message in [b'\xff',field(1,b'key')+field(3,b'\x08\x00')]:
        malformed.append(b'\xf3\x89\x9a\xc2'+message+hashlib.md5(message).digest())
        send(kinesis,malformed[-1])
    send(kinesis,b'ordinary')
    wait_sql(database,'SELECT count(*) FROM firehose_records',8)
    with sqlite3.connect(database) as db:
        assert [r[0] for r in db.execute('SELECT data FROM firehose_records ORDER BY id')]==parts+[plain]+malformed+[b'ordinary']
    update(api,BufferingHints={'IntervalInSeconds':0})
    assert contents(s3,bucket)==[b''.join(parts)+plain+b''.join(malformed)+b'ordinary']


@pytest.mark.parametrize('checkpoint',[False,True])
def test_source_ingestion_and_cursor_rollback_restart_exactly_once(emulator,checkpoint):
    process,endpoint,database=start(emulator)
    s3,api,kinesis=[client(endpoint,v) for v in ['s3','firehose','kinesis']]
    bucket='firehose-source-atomic';s3.create_bucket(Bucket=bucket)
    s3.put_bucket_versioning(Bucket=bucket,VersioningConfiguration={'Status':'Enabled'})
    source=create_kinesis(kinesis,'source',count=1)['StreamARN'];sourced(api,bucket,source,interval=0)
    create(api,bucket,name='healthy',Prefix='healthy/',BufferingHints={'IntervalInSeconds':0,'SizeInMBs':1})
    with sqlite3.connect(database) as db:
        if checkpoint:
            db.execute("CREATE TRIGGER reject_source BEFORE UPDATE OF after_seq ON firehose_kinesis_sources BEGIN SELECT RAISE(ABORT,'checkpoint failure'); END")
        else:
            db.execute("CREATE TRIGGER reject_source BEFORE INSERT ON firehose_records WHEN NEW.data=x'7365636f6e64' BEGIN SELECT RAISE(ABORT,'partial aggregate failure'); END")
    result=send(kinesis,kpl([b'first',b'second']))
    wait_sql(database,"SELECT last_error LIKE '%Database operation failed%' FROM firehose_kinesis_sources",1)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT after_seq FROM firehose_kinesis_sources').fetchone()[0]==0
        assert db.execute('SELECT count(*) FROM firehose_records').fetchone()[0]==0
    api.put_record(DeliveryStreamName='healthy',Record={'Data':b'healthy'})
    assert contents(s3,bucket)==[b'healthy']
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_source')
    start(emulator)
    values=objects(s3,bucket,count=2)
    item,=[v for v in values if v['Key'].startswith('events/')]
    assert s3.get_object(Bucket=bucket,Key=item['Key'])['Body'].read()==b'firstsecond'
    assert len(s3.list_object_versions(Bucket=bucket,Prefix='events/')['Versions'])==1
    wait_sql(database,'SELECT after_seq FROM firehose_kinesis_sources',int(result['SequenceNumber']))
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM firehose_records').fetchone()[0]==0


def test_source_retention_and_buffer_survive_deleted_recreated_stream(emulator):
    process,endpoint,database=start(emulator)
    s3,api,kinesis=[client(endpoint,v) for v in ['s3','firehose','kinesis']]
    bucket='firehose-source-retention';s3.create_bucket(Bucket=bucket)
    source=create_kinesis(kinesis,'source',count=1)['StreamARN'];sourced(api,bucket,source)
    send(kinesis,b'buffered')
    wait_sql(database,'SELECT count(*) FROM firehose_records',1)
    # Stop polling long enough to set up source-retention boundaries deterministically.
    with sqlite3.connect(database) as db:db.execute('UPDATE firehose_kinesis_sources SET next_poll=?',[time.time()+900])
    send(kinesis,b'expired')
    with sqlite3.connect(database) as db:db.execute('UPDATE kinesis_records SET arrival=arrival-90000')
    send(kinesis,b'fresh')
    with sqlite3.connect(database) as db:db.execute('UPDATE firehose_kinesis_sources SET next_poll=0')
    wait_sql(database,'SELECT count(*) FROM firehose_records',2)
    # Destination failure cannot erase the durable buffer, including expired source data.
    with sqlite3.connect(database) as db:db.execute('UPDATE firehose_streams SET retry_at=?',[time.time()+900])
    update(api,BufferingHints={'IntervalInSeconds':0})
    s3.delete_bucket(Bucket=bucket)
    with sqlite3.connect(database) as db:db.execute('UPDATE firehose_streams SET retry_at=0')
    wait_sql(database,'SELECT last_error IS NOT NULL FROM firehose_streams',1)
    kinesis.delete_stream(StreamName='source');create_kinesis(kinesis,'source',count=1)
    send(kinesis,b'replacement must not be read')
    wait_sql(database,"SELECT last_error LIKE '%deleted or replaced%' FROM firehose_kinesis_sources",1)
    process.kill();process.wait(timeout=15);start(emulator)
    s3.create_bucket(Bucket=bucket)
    assert contents(s3,bucket)==[b'bufferedfresh']
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM firehose_records').fetchone()[0]==0
        assert db.execute('SELECT source FROM firehose_kinesis_sources').fetchone()[0]!=db.execute("SELECT id FROM kinesis_streams WHERE name='source'").fetchone()[0]


def test_source_follows_split_merge_and_shard_count_updates(emulator):
    _,endpoint,database=start(emulator)
    s3,api,kinesis=[client(endpoint,v) for v in ['s3','firehose','kinesis']]
    bucket='firehose-source-shards';s3.create_bucket(Bucket=bucket)
    source=create_kinesis(kinesis,'source',count=1)['StreamARN'];sourced(api,bucket,source)
    with sqlite3.connect(database) as db:db.execute('UPDATE firehose_kinesis_sources SET next_poll=?',[time.time()+900])
    send(kinesis,b'parent;')
    parent=kinesis.list_shards(StreamName='source')['Shards'][0]['ShardId']
    kinesis.split_shard(StreamName='source',ShardToSplit=parent,NewStartingHashKey=str(2**127))
    send(kinesis,b'left;',ExplicitHashKey='0');send(kinesis,b'right;',ExplicitHashKey=str(2**127))
    children=[v for v in kinesis.list_shards(StreamName='source')['Shards'] if 'EndingSequenceNumber' not in v['SequenceNumberRange']]
    kinesis.merge_shards(StreamName='source',ShardToMerge=children[0]['ShardId'],AdjacentShardToMerge=children[1]['ShardId'])
    send(kinesis,b'merged;')
    kinesis.update_shard_count(StreamName='source',TargetShardCount=2,ScalingType='UNIFORM_SCALING')
    for i in range(2):send(kinesis,str(i).encode(),ExplicitHashKey=str(i*2**127))
    with sqlite3.connect(database) as db:db.execute('UPDATE firehose_kinesis_sources SET next_poll=0')
    wait_sql(database,'SELECT count(*) FROM firehose_records',6)
    update(api,BufferingHints={'IntervalInSeconds':0})
    assert contents(s3,bucket)==[b'parent;left;right;merged;01']


@pytest.mark.parametrize('removed',['kinesis','firehose','s3'])
def test_source_recovers_after_removing_independent_module(emulator,removed):
    binary=os.environ.get('AWS_MOCK_FIREHOSE_WITHOUT_'+removed.upper())
    if not binary:pytest.skip('Set reduced binary to test removing '+removed)
    process,endpoint,database=start(emulator)
    s3,api,kinesis=[client(endpoint,v) for v in ['s3','firehose','kinesis']]
    bucket='firehose-source-modules';s3.create_bucket(Bucket=bucket)
    source=create_kinesis(kinesis,'source',count=1)['StreamARN'];sourced(api,bucket,source)
    send(kinesis,b'buffered')
    wait_sql(database,'SELECT count(*) FROM firehose_records',1)
    with sqlite3.connect(database) as db:db.execute('UPDATE firehose_kinesis_sources SET next_poll=?',[time.time()+900])
    send(kinesis,b'pending')
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(database) as db:db.execute('UPDATE firehose_kinesis_sources SET next_poll=0')
    process,_,_=emulator(executable=binary)
    if removed=='kinesis':
        assert description(api)['Source']['KinesisStreamSourceDescription']['KinesisStreamARN']==source
        with pytest.raises(ClientError,match='Kinesis module'):sourced(api,bucket,source,name='unavailable')
        update(api,BufferingHints={'IntervalInSeconds':0})
        assert contents(s3,bucket)==[b'buffered']
        wait_sql(database,"SELECT last_error LIKE '%Kinesis module%' FROM firehose_kinesis_sources",1)
    else:
        send(kinesis,b'during')
        if removed=='s3':
            update(api,BufferingHints={'IntervalInSeconds':0})
            wait_sql(database,'SELECT count(*) FROM firehose_records',3)
            wait_sql(database,"SELECT last_error LIKE '%S3 module%' FROM firehose_streams",1)
        else:
            with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM firehose_records').fetchone()[0]==1
    process.kill();process.wait(timeout=15);start(emulator)
    update(api,BufferingHints={'IntervalInSeconds':0})
    values=objects(s3,bucket,count=2 if removed=='kinesis' else 1)
    bodies=[s3.get_object(Bucket=bucket,Key=v['Key'])['Body'].read() for v in values]
    assert sorted(bodies)==([b'buffered',b'pending'] if removed=='kinesis' else [b'bufferedpendingduring'])
    wait_sql(database,'SELECT count(*) FROM firehose_records',0)


def test_source_catches_up_across_poll_pages_without_duplicates(emulator):
    _,endpoint,database=start(emulator)
    s3,api,kinesis=[client(endpoint,v) for v in ['s3','firehose','kinesis']]
    bucket='firehose-source-pages';s3.create_bucket(Bucket=bucket)
    source=create_kinesis(kinesis,'source',count=2)['StreamARN'];sourced(api,bucket,source)
    with sqlite3.connect(database) as db:db.execute('UPDATE firehose_kinesis_sources SET next_poll=?',[time.time()+900])
    parts=[str(i).encode()+b';' for i in range(1001)]
    for offset in range(0,len(parts),500):
        assert kinesis.put_records(StreamName='source',Records=[{'PartitionKey':str(i),'Data':v} for i,v in enumerate(parts[offset:offset+500])])['FailedRecordCount']==0
    with sqlite3.connect(database) as db:db.execute('UPDATE firehose_kinesis_sources SET next_poll=0')
    wait_sql(database,'SELECT count(*) FROM firehose_records',len(parts))
    update(api,BufferingHints={'IntervalInSeconds':0})
    assert contents(s3,bucket)==[b''.join(parts)]
    wait_sql(database,'SELECT count(*) FROM firehose_records',0)
