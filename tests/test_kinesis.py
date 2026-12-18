import concurrent.futures
import datetime
import hashlib
import json
import os
import sqlite3

import pytest
from botocore.exceptions import ClientError
from test_sns import client


def create(api, name='events', count=2, **kwargs):
    api.create_stream(StreamName=name, ShardCount=count, **kwargs)
    return api.describe_stream_summary(StreamName=name)['StreamDescriptionSummary']


def iterator(api, shard, kind='TRIM_HORIZON', name='events', **kwargs):
    return api.get_shard_iterator(StreamName=name, ShardId=shard, ShardIteratorType=kind, **kwargs)['ShardIterator']


def test_kinesis_records_hash_ranges_iterators_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint, 'kinesis')
    stream = create(api, count=3)
    assert stream['StreamCreationTimestamp'].microsecond % 1000 == 0
    shards = api.list_shards(StreamARN=stream['StreamARN'], StreamCreationTimestamp=stream['StreamCreationTimestamp'])['Shards']
    bounds = [(int(s['HashKeyRange']['StartingHashKey']), int(s['HashKeyRange']['EndingHashKey'])) for s in shards]
    assert bounds[0][0] == 0 and bounds[-1][1] == 2**128-1
    assert all(a[1]+1 == b[0] for a, b in zip(bounds, bounds[1:]))
    for index, (shard, bound) in enumerate(zip(shards, bounds)):
        sid = shard['ShardId']
        latest = iterator(api, sid, 'LATEST')
        response = api.put_record(StreamARN=stream['StreamARN'], PartitionKey='same', ExplicitHashKey=str(bound[0]), Data=bytes([index, 0, 255]))
        assert response['ShardId'] == sid
        seq = response['SequenceNumber']
        page = api.get_records(ShardIterator=latest, Limit=1)
        assert page['Records'][0]['Data'] == bytes([index, 0, 255])
        assert page['Records'][0]['SequenceNumber'] == seq
        assert api.get_records(ShardIterator=page['NextShardIterator'])['Records'] == []
        assert api.get_records(ShardIterator=iterator(api, sid, 'AT_SEQUENCE_NUMBER', StartingSequenceNumber=seq))['Records'][0]['SequenceNumber'] == seq
        assert api.get_records(ShardIterator=iterator(api, sid, 'AFTER_SEQUENCE_NUMBER', StartingSequenceNumber=seq))['Records'] == []
        assert api.get_records(ShardIterator=iterator(api, sid, 'AT_TIMESTAMP', Timestamp=datetime.datetime(2000,1,1,tzinfo=datetime.timezone.utc)))['Records'][0]['SequenceNumber'] == seq
    key='partition-🦀'; hashed=int.from_bytes(hashlib.md5(key.encode()).digest(), 'big')
    expected=next(s['ShardId'] for s,(start,end) in zip(shards,bounds) if start<=hashed<=end)
    saved=iterator(api,expected)
    assert api.put_record(StreamName='events', PartitionKey=key, Data=b'keyed')['ShardId']==expected
    process.kill();process.wait(timeout=10);emulator()
    records=api.get_records(ShardIterator=saved)['Records']
    assert records[-1]['Data']==b'keyed'
    assert api.describe_stream_summary(StreamName='events')['StreamDescriptionSummary']==stream
    api.delete_stream(StreamName='events')
    create(api,count=3)
    with pytest.raises(ClientError,match='replaced'):
        api.get_records(ShardIterator=saved)


def test_kinesis_batches_concurrent_order_and_validation_rollback(emulator):
    _, endpoint, _ = emulator()
    api=client(endpoint,'kinesis');create(api,count=1)
    shard=api.list_shards(StreamName='events')['Shards'][0]['ShardId']
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        results=list(pool.map(lambda i:api.put_record(StreamName='events',PartitionKey='pk',Data=str(i).encode()),range(32)))
    seqs=[r['SequenceNumber'] for r in results]
    assert len(set(seqs))==32
    response=api.put_records(StreamName='events',Records=[{'PartitionKey':'pk','Data':b'one'},{'PartitionKey':'pk','Data':b'two'}])
    assert response['FailedRecordCount']==0
    records=api.get_records(ShardIterator=iterator(api,shard))['Records']
    assert len(records)==34
    assert [int(r['SequenceNumber']) for r in records]==sorted(int(r['SequenceNumber']) for r in records)
    assert records[-2]['Data']==b'one' and records[-1]['Data']==b'two'
    ordered=api.put_record(StreamName='events',PartitionKey='pk',Data=b'ordered',SequenceNumberForOrdering=records[-1]['SequenceNumber'])
    assert int(ordered['SequenceNumber'])>int(records[-1]['SequenceNumber'])
    for bad in [dict(Data=b'x'*(1024*1024),PartitionKey='p'),dict(Data=b'x',PartitionKey='p',ExplicitHashKey=str(2**128))]:
        with pytest.raises(ClientError,match='InvalidArgumentException'):
            api.put_records(StreamName='events',Records=[{'Data':b'rollback','PartitionKey':'p'},bad])
    payload=b'x'*(1024*1024-1)
    with pytest.raises(ClientError,match='10 MiB'):
        api.put_records(StreamName='events',Records=[{'Data':payload,'PartitionKey':'p'}]*11)
    assert len(api.get_records(ShardIterator=iterator(api,shard))['Records'])==35
    api.put_record(StreamName='events',Data=payload,PartitionKey='p')
    assert len(api.get_records(ShardIterator=iterator(api,shard))['Records'])==36


def test_kinesis_control_pagination_tags_modes_and_scope(emulator):
    _,endpoint,_=emulator();api=client(endpoint,'kinesis')
    first=create(api,'a',count=3,Tags={f'key{i:02}':str(i) for i in range(12)})
    create(api,'b',count=1)
    api.create_stream(StreamName='c',StreamModeDetails={'StreamMode':'ON_DEMAND'})
    assert api.describe_stream_summary(StreamName='c')['StreamDescriptionSummary']['OpenShardCount']==4
    page=api.list_streams(Limit=1)
    assert page['StreamNames']==['a'] and page['HasMoreStreams']
    assert api.list_streams(NextToken=page['NextToken'])['StreamNames']==['b','c']
    assert api.list_streams(ExclusiveStartStreamName='a')['StreamNames']==['b','c']
    for foreign in [client(endpoint,'kinesis',region='eu-west-1'),client(endpoint,'kinesis',account='111111111111')]:
        assert foreign.list_streams()['StreamNames']==[]
        with pytest.raises(ClientError):foreign.list_streams(NextToken=page['NextToken'])
        with pytest.raises(ClientError,match='ResourceNotFoundException'):foreign.describe_stream_summary(StreamARN=first['StreamARN'])
    page=api.list_shards(StreamName='a',MaxResults=1)
    assert len(page['Shards'])==1
    assert len(api.list_shards(NextToken=page['NextToken'])['Shards'])==2
    description=api.describe_stream(StreamName='a',Limit=1)['StreamDescription']
    assert description['HasMoreShards']
    assert len(api.describe_stream(StreamName='a',ExclusiveStartShardId=description['Shards'][0]['ShardId'])['StreamDescription']['Shards'])==2
    tags=api.list_tags_for_stream(StreamName='a')
    assert len(tags['Tags'])==10 and tags['HasMoreTags']
    assert len(api.list_tags_for_stream(StreamName='a',ExclusiveStartTagKey=tags['Tags'][-1]['Key'])['Tags'])==2
    api.tag_resource(ResourceARN=first['StreamARN'],Tags={'extra':'new'})
    assert {t['Key']:t['Value'] for t in api.list_tags_for_resource(ResourceARN=first['StreamARN'])['Tags']}['extra']=='new'
    api.untag_resource(ResourceARN=first['StreamARN'],TagKeys=['extra'])
    api.increase_stream_retention_period(StreamName='a',RetentionPeriodHours=48)
    api.decrease_stream_retention_period(StreamName='a',RetentionPeriodHours=24)
    with pytest.raises(ClientError):api.increase_stream_retention_period(StreamName='a',RetentionPeriodHours=23)
    api.update_stream_mode(StreamARN=first['StreamARN'],StreamModeDetails={'StreamMode':'ON_DEMAND'})
    assert api.describe_stream_summary(StreamName='a')['StreamDescriptionSummary']['StreamModeDetails']['StreamMode']=='ON_DEMAND'
    assert api.describe_stream_summary(StreamName='a')['StreamDescriptionSummary']['EncryptionType']=='NONE'


def test_kinesis_retention_and_expired_iterators(emulator):
    _,endpoint,database=emulator();api=client(endpoint,'kinesis');create(api,count=1)
    shard=api.list_shards(StreamName='events')['Shards'][0]['ShardId']
    api.put_record(StreamName='events',PartitionKey='p',Data=b'expired')
    saved=iterator(api,shard)
    with sqlite3.connect(database) as db:db.execute('UPDATE kinesis_records SET arrival=arrival-90000')
    assert api.get_records(ShardIterator=saved)['Records']==[]
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM kinesis_records').fetchone()[0]==0
        db.execute('UPDATE kinesis_tokens SET expires=expires-400 WHERE token=?',[saved])
    with pytest.raises(ClientError,match='ExpiredIteratorException'):api.get_records(ShardIterator=saved)
    api.put_record(StreamName='events',PartitionKey='p',Data=b'new')
    saved=iterator(api,shard)
    other=client(endpoint,'kinesis',account='111111111111')
    with pytest.raises(ClientError):other.get_records(ShardIterator=saved)
    assert api.get_records(ShardIterator=saved)['Records'][0]['Data']==b'new'


def test_kinesis_independent_module_and_database_preservation(emulator):
    binary=os.environ.get('AWS_MOCK_TEST_KINESIS_ONLY');s3_binary=os.environ.get('AWS_MOCK_TEST_S3_BINARY')
    if not binary or not s3_binary:pytest.skip('Set Kinesis and S3 test binaries')
    process,endpoint,database=emulator(executable=binary);api=client(endpoint,'kinesis')
    create(api,count=1);shard=api.list_shards(StreamName='events')['Shards'][0]['ShardId']
    api.put_record(StreamName='events',PartitionKey='p',Data=b'preserved');saved=iterator(api,shard)
    with sqlite3.connect(database) as db:
        tables=[r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")]
        # Shared source ownership, discovery, and metric delivery are part of the standalone service.
        assert all(t.startswith(('kinesis_','sqlite_')) or t in {'stream_source_pins','discovered_credentials','service_metric_owners','service_metric_pending'} for t in tables), tables
    process.terminate();process.wait(timeout=10)
    process,_,_=emulator(executable=s3_binary)
    s3=client(endpoint,'s3');s3.create_bucket(Bucket='kinesis-module-switch')
    s3.put_object(Bucket='kinesis-module-switch',Key='k',Body=b'object')
    process.terminate();process.wait(timeout=10);emulator()
    assert api.get_records(ShardIterator=saved)['Records'][0]['Data']==b'preserved'
    assert s3.get_object(Bucket='kinesis-module-switch',Key='k')['Body'].read()==b'object'


def test_kinesis_large_record_configuration_and_read_byte_pages(emulator):
    process,endpoint,_=emulator();api=client(endpoint,'kinesis');stream=create(api,count=1,MaxRecordSizeInKiB=2048)
    shard=api.list_shards(StreamName='events')['Shards'][0]['ShardId']
    payload=b'v'*(2*1024*1024-1)
    api.put_records(StreamName='events',Records=[{'Data':payload,'PartitionKey':'p'}]*5)
    api.put_record(StreamName='events',Data=payload,PartitionKey='p')
    page=api.get_records(ShardIterator=iterator(api,shard))
    assert len(page['Records'])==5
    assert all(r['Data']==payload for r in page['Records'])
    assert len(api.get_records(ShardIterator=page['NextShardIterator'])['Records'])==1
    api.update_max_record_size(StreamARN=stream['StreamARN'],MaxRecordSizeInKiB=1024)
    with pytest.raises(ClientError):api.put_record(StreamName='events',Data=payload,PartitionKey='p')
    process.terminate();process.wait(timeout=10);emulator()
    assert api.describe_stream_summary(StreamName='events')['StreamDescriptionSummary']['MaxRecordSizeInKiB']==1024
    assert api.get_records(ShardIterator=iterator(api,shard))['Records'][0]['Data']==payload


def test_stream_and_resource_tags_share_state_across_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint, 'kinesis')
    arn = create(api, Tags={'team': 'initial'})['StreamARN']
    api.add_tags_to_stream(StreamName='events', Tags={'team': 'orders', 'stage': 'test'})
    api.tag_resource(ResourceARN=arn, Tags={'stage': 'local', 'job': 'cleanup'})
    process.terminate()
    process.wait(timeout=20)
    emulator()

    def tags():
        by_arn = api.list_tags_for_resource(ResourceARN=arn)['Tags']
        by_name = api.list_tags_for_stream(StreamName='events')['Tags']
        assert by_arn == by_name
        return {item['Key']: item['Value'] for item in by_arn}

    assert tags() == {'team': 'orders', 'stage': 'local', 'job': 'cleanup'}
    api.remove_tags_from_stream(StreamName='events', TagKeys=['job', 'absent'])
    assert tags() == {'team': 'orders', 'stage': 'local'}
    api.untag_resource(ResourceARN=arn, TagKeys=['stage', 'team'])
    assert tags() == {}
