import concurrent.futures
import datetime
import json
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_sns import client
from test_kinesis import create, iterator


def active(api):
    return api.list_shards(StreamName='events',ShardFilter={'Type':'AT_LATEST'})['Shards']


def assert_ranges(shards,count):
    bounds=sorted((int(s['HashKeyRange']['StartingHashKey']),int(s['HashKeyRange']['EndingHashKey'])) for s in shards)
    assert len(bounds)==count and bounds[0][0]==0 and bounds[-1][1]==2**128-1
    assert all(left[1]+1==right[0] for left,right in zip(bounds,bounds[1:]))


def test_kinesis_split_merge_preserves_parent_reads_and_child_lineage(emulator):
    process,endpoint,_=emulator();api=client(endpoint,'kinesis');create(api,count=1)
    parent=active(api)[0]['ShardId']
    for value in [b'before-one',b'before-two']:api.put_record(StreamName='events',Data=value,PartitionKey='p')
    saved=iterator(api,parent)
    before=datetime.datetime.now(datetime.timezone.utc);time.sleep(.005)
    api.split_shard(StreamName='events',ShardToSplit=parent,NewStartingHashKey=str(2**127))
    children=active(api);assert_ranges(children,2)
    assert all(s['ParentShardId']==parent for s in children)
    assert api.list_shards(StreamName='events',ShardFilter={'Type':'AT_TIMESTAMP','Timestamp':before})['Shards'][0]['ShardId']==parent
    first=api.get_records(ShardIterator=saved,Limit=1)
    assert first['Records'][0]['Data']==b'before-one' and first.get('NextShardIterator')
    last=api.get_records(ShardIterator=first['NextShardIterator'])
    assert last['Records'][0]['Data']==b'before-two' and last.get('NextShardIterator') is None
    assert {s['ShardId'] for s in last['ChildShards']}=={s['ShardId'] for s in children}
    assert all(s['ParentShards']==[parent] for s in last['ChildShards'])
    for child in children:
        response=api.put_record(StreamName='events',PartitionKey='p',ExplicitHashKey=child['HashKeyRange']['StartingHashKey'],Data=b'child')
        assert response['ShardId']==child['ShardId']
    # Reverse argument order must still merge adjacent ranges.
    api.merge_shards(StreamName='events',ShardToMerge=children[1]['ShardId'],AdjacentShardToMerge=children[0]['ShardId'])
    merged=active(api);assert_ranges(merged,1)
    assert {merged[0]['ParentShardId'],merged[0]['AdjacentParentShardId']}=={s['ShardId'] for s in children}
    for child in children:
        page=api.get_records(ShardIterator=iterator(api,child['ShardId']))
        assert page['Records'][0]['Data']==b'child' and page.get('NextShardIterator') is None
        assert page['ChildShards'][0]['ShardId']==merged[0]['ShardId']
    api.put_record(StreamName='events',PartitionKey='p',Data=b'merged')
    process.kill();process.wait(timeout=10);emulator()
    assert active(api)==merged
    assert api.get_records(ShardIterator=iterator(api,merged[0]['ShardId']))['Records'][0]['Data']==b'merged'
    assert len(api.describe_stream(StreamName='events')['StreamDescription']['Shards'])==4
    assert api.describe_limits()['OpenShardCount']==1


def test_kinesis_uniform_scaling_and_invalid_changes_are_atomic(emulator):
    _,endpoint,database=emulator();api=client(endpoint,'kinesis');create(api,count=3)
    initial=api.describe_stream(StreamName='events')['StreamDescription']
    for request in [dict(TargetShardCount=7,ScalingType='UNIFORM_SCALING'),dict(TargetShardCount=1,ScalingType='UNIFORM_SCALING')]:
        with pytest.raises(ClientError):api.update_shard_count(StreamName='events',**request)
    with pytest.raises(ClientError):api.merge_shards(StreamName='events',ShardToMerge=initial['Shards'][0]['ShardId'],AdjacentShardToMerge=initial['Shards'][2]['ShardId'])
    with pytest.raises(ClientError):api.split_shard(StreamName='events',ShardToSplit=initial['Shards'][0]['ShardId'],NewStartingHashKey='0')
    assert api.describe_stream(StreamName='events')['StreamDescription']==initial
    for count in (5,3,6,4,2,1):
        response=api.update_shard_count(StreamName='events',TargetShardCount=count,ScalingType='UNIFORM_SCALING')
        assert response['TargetShardCount']==count
        shards=active(api);assert_ranges(shards,count)
        assert api.describe_stream_summary(StreamName='events')['StreamDescriptionSummary']['OpenShardCount']==count
        for shard in shards:
            assert api.put_record(StreamName='events',PartitionKey='p',Data=b'boundary',ExplicitHashKey=shard['HashKeyRange']['StartingHashKey'])['ShardId']==shard['ShardId']
    # A storage failure after the parent closes must roll back the entire topology.
    before=api.describe_stream(StreamName='events')['StreamDescription']
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER reject_kinesis_child BEFORE INSERT ON kinesis_shards BEGIN SELECT RAISE(ABORT,'injected shard failure'); END")
    try:
        with pytest.raises(ClientError):api.update_shard_count(StreamName='events',TargetShardCount=2,ScalingType='UNIFORM_SCALING')
        assert api.describe_stream(StreamName='events')['StreamDescription']==before
    finally:
        with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_kinesis_child')


def test_kinesis_writes_during_resharding_and_filtered_pagination(emulator):
    _,endpoint,_=emulator();api=client(endpoint,'kinesis');create(api,count=2)
    def write(i):return api.put_record(StreamName='events',PartitionKey=str(i),Data=str(i).encode())
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        pending=[pool.submit(write,i) for i in range(80)]
        api.update_shard_count(StreamName='events',TargetShardCount=4,ScalingType='UNIFORM_SCALING')
        for future in pending:future.result()
    all_shards=api.list_shards(StreamName='events')['Shards']
    values=[]
    for shard in all_shards:values += [r['Data'] for r in api.get_records(ShardIterator=iterator(api,shard['ShardId']))['Records']]
    assert sorted(values)==sorted(str(i).encode() for i in range(80))
    page=api.list_shards(StreamName='events',ShardFilter={'Type':'AT_LATEST'},MaxResults=1)
    seen=page['Shards']
    while 'NextToken' in page:
        page=api.list_shards(NextToken=page['NextToken'],MaxResults=1);seen+=page['Shards']
    assert_ranges(seen,4)
    assert all('EndingSequenceNumber' not in s['SequenceNumberRange'] for s in seen)


def test_kinesis_empty_parent_and_starting_sequence_marker(emulator):
    _,endpoint,_=emulator();api=client(endpoint,'kinesis');create(api,count=1)
    parent=active(api)[0]
    saved=iterator(api,parent['ShardId'],'AT_SEQUENCE_NUMBER',StartingSequenceNumber=parent['SequenceNumberRange']['StartingSequenceNumber'])
    api.split_shard(StreamName='events',ShardToSplit=parent['ShardId'],NewStartingHashKey='1')
    page=api.get_records(ShardIterator=saved)
    assert page['Records']==[] and page.get('NextShardIterator') is None and len(page['ChildShards'])==2
    for child in active(api):
        saved=iterator(api,child['ShardId'],'AT_SEQUENCE_NUMBER',StartingSequenceNumber=child['SequenceNumberRange']['StartingSequenceNumber'])
        assert api.get_records(ShardIterator=saved)['Records']==[]
        api.put_record(StreamName='events',Data=b'new',PartitionKey='p',ExplicitHashKey=child['HashKeyRange']['StartingHashKey'])
        assert api.get_records(ShardIterator=saved)['Records'][0]['Data']==b'new'


def test_kinesis_existing_database_migrates_without_losing_records_or_iterators(emulator):
    process,endpoint,database=emulator();api=client(endpoint,'kinesis');stream=create(api,count=1)
    shard=active(api)[0];api.put_record(StreamName='events',PartitionKey='p',Data=b'old-database')
    saved=iterator(api,shard['ShardId'])
    process.terminate();process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('ALTER TABLE kinesis_shards DROP COLUMN created')
        db.execute('ALTER TABLE kinesis_shards DROP COLUMN closed')
    emulator()
    assert api.get_records(ShardIterator=saved)['Records'][0]['Data']==b'old-database'
    assert api.list_shards(StreamName='events',ShardFilter={'Type':'AT_TIMESTAMP','Timestamp':stream['StreamCreationTimestamp']})['Shards']==[shard]
    api.update_shard_count(StreamName='events',TargetShardCount=2,ScalingType='UNIFORM_SCALING')
    assert_ranges(active(api),2)
