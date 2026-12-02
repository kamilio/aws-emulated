"""Kinesis -> Firehose -> S3, each with its own executable and database."""
from concurrent.futures import ThreadPoolExecutor
import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError

from test_discovered_logs import services, until
from test_firehose import create, description, objects, update
from test_firehose_discovered_s3 import rows, drained
from test_firehose_kinesis import sourced, send, kpl
from test_kinesis import create as create_kinesis
from test_secretsmanager_discovered_writes import delayed_kms
from test_service_discovery import publish
from test_sns import client


def setup(services, interval=900):
    target,endpoint,kdb=services('kinesis');kinesis=client(endpoint,'kinesis')
    arn=create_kinesis(kinesis,'source',count=1)['StreamARN']
    send(kinesis,b'old history')
    _,endpoint,_=services('s3');s3=client(endpoint,'s3');s3.create_bucket(Bucket='source-output')
    process,endpoint,database=services('firehose');api=client(endpoint,'firehose')
    sourced(api,'source-output',arn,interval=interval)
    assert not rows(database,"SELECT 1 FROM sqlite_master WHERE name IN ('kinesis_streams','s3_buckets')")
    return process,target,api,kinesis,s3,database,kdb,arn


def buffered(database,name='events'):
    return [r[0] for r in rows(database,'SELECT r.data FROM firehose_records r JOIN firehose_streams f ON f.id=r.stream WHERE f.name=? ORDER BY r.id',[name])]


def pause(database):
    with sqlite3.connect(database) as db:db.execute('UPDATE firehose_kinesis_sources SET next_poll=?',[time.time()+900])


def resume(database):
    with sqlite3.connect(database) as db:db.execute('UPDATE firehose_kinesis_sources SET next_poll=0')


def test_latest_independent_readers_scope_and_restarts(services):
    process,target,api,kinesis,s3,database,kdb,arn=setup(services)
    send(kinesis,b'first')
    sourced(api,'source-output',arn,name='later')
    send(kinesis,b'second')
    until(lambda:buffered(database)==[b'first',b'second'] and buffered(database,'later')==[b'second'])
    for account,region in [('111122223333','us-east-1'),('000000000000','eu-west-1')]:
        other=client(kinesis.meta.endpoint_url,'kinesis',account=account,region=region)
        create_kinesis(other,'source');send(other,b'foreign')
        with pytest.raises(ClientError):sourced(api,'source-output',arn.replace('000000000000',account).replace('us-east-1',region),name='wrong-scope')
    source_identity=rows(kdb,'SELECT identity FROM kinesis_source_identities')[0][0]
    process.kill();process.wait(timeout=10);target.kill();target.wait(timeout=10)
    services('kinesis');services('firehose')
    assert rows(kdb,'SELECT identity FROM kinesis_source_identities')[0][0]==source_identity
    send(kinesis,b'after restart')
    until(lambda:buffered(database)==[b'first',b'second',b'after restart'])
    until(lambda:buffered(database,'later')==[b'second',b'after restart'])
    for name in ['events','later']:
        with pytest.raises(ClientError):api.put_record(DeliveryStreamName=name,Record={'Data':b'not DirectPut'})
        update(api,name,BufferingHints={'IntervalInSeconds':0})
    values=objects(s3,'source-output',count=2)
    assert {v['Key'].split('/')[0]:s3.get_object(Bucket='source-output',Key=v['Key'])['Body'].read() for v in values}=={'events':b'firstsecondafter restart','later':b'secondafter restart'}
    until(lambda:drained(database))


def test_kpl_and_pages_preserve_bytes_through_split_merge_and_resharding(services):
    _,_,api,kinesis,s3,database,_,_=setup(services)
    pause(database)
    parts=[b'\x00\xff',b'',b'KPL aggregate']
    send(kinesis,kpl(parts))
    malformed=kpl([b'corrupt checksum'])[:-1]+b'\x80'
    send(kinesis,malformed)
    expected=parts+[malformed]
    parent=kinesis.list_shards(StreamName='source')['Shards'][0]['ShardId']
    kinesis.split_shard(StreamName='source',ShardToSplit=parent,NewStartingHashKey=str(2**127))
    send(kinesis,b'left',ExplicitHashKey='0');send(kinesis,b'right',ExplicitHashKey=str(2**127));expected += [b'left',b'right']
    children=[v for v in kinesis.list_shards(StreamName='source')['Shards'] if 'EndingSequenceNumber' not in v['SequenceNumberRange']]
    kinesis.merge_shards(StreamName='source',ShardToMerge=children[0]['ShardId'],AdjacentShardToMerge=children[1]['ShardId'])
    send(kinesis,b'merged');expected.append(b'merged')
    for count in [2,3]:kinesis.update_shard_count(StreamName='source',TargetShardCount=count,ScalingType='UNIFORM_SCALING')
    pages=[f'record-{i};'.encode() for i in range(1001)]
    for offset in range(0,len(pages),500):
        kinesis.put_records(StreamName='source',Records=[{'PartitionKey':str(i),'Data':v} for i,v in enumerate(pages[offset:offset+500])])
    expected+=pages;resume(database)
    until(lambda:len(buffered(database))==len(expected))
    assert buffered(database)==expected
    update(api,BufferingHints={'IntervalInSeconds':0})
    item,=objects(s3,'source-output')
    assert s3.get_object(Bucket='source-output',Key=item['Key'])['Body'].read()==b''.join(expected)
    until(lambda:drained(database))


@pytest.mark.parametrize('checkpoint',[True,False])
def test_failed_ingestion_is_atomic_and_replays_without_duplicates(services,checkpoint):
    process,_,api,kinesis,s3,database,_,_=setup(services)
    after=rows(database,'SELECT after_seq FROM firehose_kinesis_sources')[0][0]
    with sqlite3.connect(database) as db:
        if checkpoint:db.execute("CREATE TRIGGER fail_source BEFORE UPDATE OF after_seq ON firehose_kinesis_sources BEGIN SELECT RAISE(ABORT,'source checkpoint'); END")
        else:db.execute("CREATE TRIGGER fail_source BEFORE INSERT ON firehose_records WHEN NEW.data=x'7365636f6e64' BEGIN SELECT RAISE(ABORT,'partial KPL'); END")
    send(kinesis,kpl([b'first',b'second']))
    until(lambda:rows(database,'SELECT last_error FROM firehose_kinesis_sources')[0][0])
    assert rows(database,'SELECT after_seq FROM firehose_kinesis_sources')[0][0]==after
    assert buffered(database)==[]
    create(api,'source-output',name='healthy',Prefix='healthy/',BufferingHints={'SizeInMBs':1,'IntervalInSeconds':0})
    api.put_record(DeliveryStreamName='healthy',Record={'Data':b'healthy'})
    item,=objects(s3,'source-output');assert item['Key'].startswith('healthy/')
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_source')
    services('firehose');until(lambda:buffered(database)==[b'first',b'second'])
    update(api,BufferingHints={'IntervalInSeconds':0})
    item,=[v for v in objects(s3,'source-output',count=2) if v['Key'].startswith('events/')]
    assert s3.get_object(Bucket='source-output',Key=item['Key'])['Body'].read()==b'firstsecond'
    until(lambda:drained(database))


@pytest.mark.parametrize('change',['crash','replace','update'])
def test_read_response_loss_and_concurrent_mutations(services,tmp_path,change):
    process,_,api,kinesis,_,database,_,arn=setup(services)
    pause(database);send(kinesis,b'accepted before response')
    with delayed_kms(services,tmp_path,kinesis.meta.endpoint_url,action='ReadSource',service='kinesis') as (accepted,release):
        resume(database);assert accepted.wait(5)
        if change=='crash':
            process.kill();process.wait(timeout=10)
            assert buffered(database)==[]
        elif change=='replace':
            api.delete_delivery_stream(DeliveryStreamName='events')
            sourced(api,'source-output',arn)
            send(kinesis,b'new incarnation')
        else:
            api.tag_delivery_stream(DeliveryStreamName='events',Tags=[{'Key':'parallel','Value':'saved'}])
            update(api,Prefix='updated/')
        release.set()
    if change=='crash':services('firehose')
    expected=[b'new incarnation'] if change=='replace' else [b'accepted before response']
    until(lambda:buffered(database)==expected)
    if change=='update':
        assert api.list_tags_for_delivery_stream(DeliveryStreamName='events')['Tags']==[{'Key':'parallel','Value':'saved'}]
        assert description(api)['Destinations'][0]['ExtendedS3DestinationDescription']['Prefix']=='updated/'


@pytest.mark.parametrize('replacement',['same_name','different_database'])
def test_replacement_source_never_rebinds_even_with_identical_creation_timestamp(services,emulator,tmp_path,replacement):
    _,target,api,kinesis,_,database,kdb,arn=setup(services)
    send(kinesis,b'kept');until(lambda:buffered(database)==[b'kept']);pause(database)
    old_time=kinesis.describe_stream_summary(StreamName='source')['StreamDescriptionSummary']['StreamCreationTimestamp'].timestamp()
    old_identity=rows(database,'SELECT remote_source FROM firehose_kinesis_sources')[0][0]
    if replacement=='same_name':kinesis.delete_stream(StreamName='source')
    else:
        target.kill();target.wait(timeout=10)
        _,endpoint,kdb=emulator(executable=os.environ['AWS_MOCK_KINESIS_BINARY'])
        services.endpoints['kinesis']=endpoint;publish(tmp_path,services.endpoints)
        kinesis=client(endpoint,'kinesis')
    create_kinesis(kinesis,'source',count=1)
    with sqlite3.connect(kdb) as db:db.execute("UPDATE kinesis_streams SET document=json_set(document,'$.StreamCreationTimestamp',?)",[old_time])
    send(kinesis,b'must not read replacement');resume(database)
    until(lambda:'deleted or replaced' in (rows(database,'SELECT last_error FROM firehose_kinesis_sources')[0][0] or ''))
    assert buffered(database)==[b'kept']
    sourced(api,'source-output',arn,name='new-binding')
    assert rows(database,"SELECT remote_source FROM firehose_kinesis_sources WHERE delivery=(SELECT id FROM firehose_streams WHERE name='new-binding')")[0][0]!=old_identity
    send(kinesis,b'new binding reads this');until(lambda:buffered(database,'new-binding')==[b'new binding reads this'])
    assert buffered(database)==[b'kept']


def test_retention_outage_and_missing_discovery_preserve_pending_work(services,tmp_path):
    process,target,api,kinesis,s3,database,kdb,_=setup(services)
    send(kinesis,b'buffered');until(lambda:buffered(database)==[b'buffered']);pause(database)
    send(kinesis,b'expired')
    with sqlite3.connect(kdb) as db:db.execute('UPDATE kinesis_records SET arrival=arrival-90000')
    send(kinesis,b'fresh');resume(database)
    until(lambda:buffered(database)==[b'buffered',b'fresh'])
    target.kill();target.wait(timeout=10)
    until(lambda:rows(database,'SELECT last_error FROM firehose_kinesis_sources')[0][0])
    process.kill();process.wait(timeout=10);services('kinesis')
    send(kinesis,b'while firehose stopped')
    # Discovery removal pauses a pinned remote source even if no local module exists.
    source,_,_=services('firehose',discovery=False)
    assert description(api)['DeliveryStreamType']=='KinesisStreamAsSource'
    source.kill();source.wait(timeout=10);services('firehose')
    until(lambda:buffered(database)==[b'buffered',b'fresh',b'while firehose stopped'])
    kinesis.delete_stream(StreamName='source')
    update(api,BufferingHints={'IntervalInSeconds':0})
    item,=objects(s3,'source-output')
    assert s3.get_object(Bucket='source-output',Key=item['Key'])['Body'].read()==b'bufferedfreshwhile firehose stopped'
    until(lambda:drained(database))


def test_encrypted_source_decrypts_in_kinesis_and_recovers_without_skips(services,emulator,tmp_path):
    full=os.environ.get('AWS_MOCK_FIREHOSE_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_FIREHOSE_FULL_BINARY')
    _,endpoint,kdb=emulator(executable=full)
    kinesis,kms=client(endpoint,'kinesis'),client(endpoint,'kms')
    arn=create_kinesis(kinesis,'source',count=1)['StreamARN']
    key=kms.create_key()['KeyMetadata']['Arn']
    kinesis.start_stream_encryption(StreamName='source',EncryptionType='KMS',KeyId=key)
    services.endpoints['kinesis']=endpoint
    _,endpoint,_=services('s3');s3=client(endpoint,'s3');s3.create_bucket(Bucket='source-output')
    _,endpoint,database=services('firehose');api=client(endpoint,'firehose')
    sourced(api,'source-output',arn)
    pause(database);send(kinesis,kpl([b'secret one',b'secret two']))
    kms.disable_key(KeyId=key);resume(database)
    until(lambda:rows(database,'SELECT last_error FROM firehose_kinesis_sources')[0][0])
    assert buffered(database)==[] and rows(database,'SELECT after_seq FROM firehose_kinesis_sources')[0][0]==0
    assert all(b'secret one' not in value[0] for value in rows(kdb,'SELECT data FROM kinesis_records'))
    kms.enable_key(KeyId=key)
    until(lambda:buffered(database)==[b'secret one',b'secret two'])
    update(api,BufferingHints={'IntervalInSeconds':0})
    item,=objects(s3,'source-output')
    assert s3.get_object(Bucket='source-output',Key=item['Key'])['Body'].read()==b'secret onesecret two'


def test_new_local_binding_is_authoritative_over_advertised_remote_source(services,emulator,tmp_path):
    full=os.environ.get('AWS_MOCK_FIREHOSE_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_FIREHOSE_FULL_BINARY')
    _,endpoint,_=services('kinesis');remote=client(endpoint,'kinesis')
    arn=create_kinesis(remote,'source',count=1)['StreamARN']
    _,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=full)
    api,kinesis,s3=[client(endpoint,v) for v in ['firehose','kinesis','s3']]
    s3.create_bucket(Bucket='source-output')
    with pytest.raises(ClientError):sourced(api,'source-output',arn)
    assert api.list_delivery_streams()['DeliveryStreamNames']==[]
    create_kinesis(kinesis,'source',count=1);sourced(api,'source-output',arn)
    send(remote,b'remote must not be read');send(kinesis,b'local')
    until(lambda:buffered(database)==[b'local'])
    assert rows(database,'SELECT remote_source FROM firehose_kinesis_sources')==[(None,)]
    update(api,BufferingHints={'IntervalInSeconds':0})
    item,=objects(s3,'source-output')
    assert s3.get_object(Bucket='source-output',Key=item['Key'])['Body'].read()==b'local'


def test_remote_binding_with_local_s3_survives_adding_kinesis_module(services,emulator,tmp_path):
    reduced=os.environ.get('AWS_MOCK_FIREHOSE_S3_SOURCE_BINARY')
    full=os.environ.get('AWS_MOCK_FIREHOSE_FULL_BINARY')
    if not reduced or not full:pytest.skip('Set Firehose/S3 and full source-test binaries')
    _,endpoint,_=services('kinesis');remote=client(endpoint,'kinesis')
    arn=create_kinesis(remote,'source',count=1)['StreamARN']
    process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=reduced)
    api,s3=client(endpoint,'firehose'),client(endpoint,'s3');s3.create_bucket(Bucket='source-output')
    sourced(api,'source-output',arn);send(remote,b'before')
    until(lambda:buffered(database)==[b'before'])
    identity=rows(database,'SELECT remote_source FROM firehose_kinesis_sources')[0][0]
    process.kill();process.wait(timeout=10);emulator(executable=full)
    local=client(endpoint,'kinesis');create_kinesis(local,'source',count=1)
    send(local,b'local collision');send(remote,b'after')
    until(lambda:buffered(database)==[b'before',b'after'])
    assert rows(database,'SELECT remote_source FROM firehose_kinesis_sources')[0][0]==identity
    update(api,BufferingHints={'IntervalInSeconds':0})
    item,=objects(s3,'source-output')
    assert s3.get_object(Bucket='source-output',Key=item['Key'])['Body'].read()==b'beforeafter'


def test_old_colocated_source_and_records_upgrade_without_rebinding(services,emulator,tmp_path):
    old=os.environ.get('AWS_MOCK_FIREHOSE_OLD_BINARY')
    full=os.environ.get('AWS_MOCK_FIREHOSE_FULL_BINARY')
    if not old or not full:pytest.skip('Set pre-source-discovery and current full binaries')
    process,endpoint,database=emulator(executable=old)
    api,kinesis,s3=[client(endpoint,v) for v in ['firehose','kinesis','s3']]
    s3.create_bucket(Bucket='source-output');arn=create_kinesis(kinesis,'source',count=1)['StreamARN']
    send(kinesis,b'old history');sourced(api,'source-output',arn)
    send(kinesis,b'buffered before upgrade');until(lambda:buffered(database)==[b'buffered before upgrade'])
    pause(database);send(kinesis,b'pending before upgrade')
    old_id=rows(database,'SELECT source FROM firehose_kinesis_sources')[0][0]
    assert 'remote_source' not in {r[1] for r in rows(database,"PRAGMA table_info('firehose_kinesis_sources')")}
    process.kill();process.wait(timeout=10)
    _,remote_endpoint,_=services('kinesis');remote=client(remote_endpoint,'kinesis');create_kinesis(remote,'source',count=1)
    send(remote,b'foreign state');resume(database)
    emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=full)
    until(lambda:buffered(database)==[b'buffered before upgrade',b'pending before upgrade'])
    assert rows(database,'SELECT source,remote_source FROM firehose_kinesis_sources')==[(old_id,None)]
    assert kinesis.get_records(ShardIterator=kinesis.get_shard_iterator(StreamName='source',ShardId='shardId-000000000000',ShardIteratorType='TRIM_HORIZON')['ShardIterator'])['Records'][0]['Data']==b'old history'
    update(api,BufferingHints={'IntervalInSeconds':0})
    item,=objects(s3,'source-output')
    assert s3.get_object(Bucket='source-output',Key=item['Key'])['Body'].read()==b'buffered before upgradepending before upgrade'


def test_delayed_source_creation_preserves_scope_and_concurrent_name_winner(services,tmp_path):
    _,_,api,kinesis,_,database,_,arn=setup(services)
    with delayed_kms(services,tmp_path,kinesis.meta.endpoint_url,action='GetSource',service='kinesis') as (accepted,release):
        with ThreadPoolExecutor() as pool:
            future=pool.submit(sourced,api,'source-output',arn,name='race')
            try:
                assert accepted.wait(5)
                sourced(api,'source-output',arn,name='race')
                api.tag_delivery_stream(DeliveryStreamName='race',Tags=[{'Key':'winner','Value':'kept'}])
            finally:release.set()
            with pytest.raises(ClientError) as error:future.result(timeout=10)
            assert error.value.response['Error']['Code']=='ResourceInUseException'
    assert api.list_tags_for_delivery_stream(DeliveryStreamName='race')['Tags']==[{'Key':'winner','Value':'kept'}]
    for bad in [arn+'missing',arn.replace('us-east-1','eu-west-1'),arn.replace('000000000000','111122223333')]:
        with pytest.raises(ClientError):sourced(api,'source-output',bad,name='invalid')
    assert 'invalid' not in api.list_delivery_streams()['DeliveryStreamNames']
    assert rows(database,'SELECT count(*) FROM firehose_kinesis_sources')[0][0]==2


def test_attachment_timestamp_matches_source_snapshot_before_delayed_creation_reply(services,tmp_path):
    _,_,api,kinesis,_,database,_,arn=setup(services)
    with delayed_kms(services,tmp_path,kinesis.meta.endpoint_url,action='GetSource',service='kinesis') as (accepted,release):
        with ThreadPoolExecutor() as pool:
            future=pool.submit(sourced,api,'source-output',arn,name='delayed-create')
            try:
                assert accepted.wait(5)
                send(kinesis,b'during creation')
                record=kinesis.get_records(ShardIterator=kinesis.get_shard_iterator(StreamName='source',ShardId='shardId-000000000000',ShardIteratorType='TRIM_HORIZON')['ShardIterator'])['Records'][-1]
            finally:release.set()
            future.result(timeout=10)
    until(lambda:buffered(database,'delayed-create')==[b'during creation'])
    doc=description(api,'delayed-create')
    assert doc['Source']['KinesisStreamSourceDescription']['DeliveryStartTimestamp'] <= record['ApproximateArrivalTimestamp'] <= doc['CreateTimestamp']


def test_standalone_kinesis_database_upgrade_retains_records_and_can_bind_firehose(services,emulator):
    old=os.environ.get('AWS_MOCK_KINESIS_OLD_BINARY')
    new=os.environ.get('AWS_MOCK_KINESIS_BINARY')
    if not old or not new:pytest.skip('Set old and current Kinesis standalone executables')
    process,endpoint,kdb=emulator(executable=old);kinesis=client(endpoint,'kinesis')
    arn=create_kinesis(kinesis,'source',count=1)['StreamARN'];send(kinesis,b'history remains')
    assert not rows(kdb,"SELECT 1 FROM sqlite_master WHERE name='kinesis_source_identities'")
    process.kill();process.wait(timeout=10);emulator(executable=new)
    services.endpoints['kinesis']=endpoint
    _,endpoint,_=services('s3');s3=client(endpoint,'s3');s3.create_bucket(Bucket='source-output')
    _,endpoint,database=services('firehose');api=client(endpoint,'firehose');sourced(api,'source-output',arn)
    send(kinesis,b'newly attached')
    until(lambda:buffered(database)==[b'newly attached'])
    records=kinesis.get_records(ShardIterator=kinesis.get_shard_iterator(StreamName='source',ShardId='shardId-000000000000',ShardIteratorType='TRIM_HORIZON')['ShardIterator'])['Records']
    assert [r['Data'] for r in records]==[b'history remains',b'newly attached']
    assert rows(kdb,'SELECT count(*) FROM kinesis_source_identities')[0][0]==1


def test_source_byte_limit_pages_without_loss_or_duplicate_records(services):
    _,_,api,kinesis,s3,database,_,_=setup(services)
    update(api,BufferingHints={'SizeInMBs':128,'IntervalInSeconds':900});pause(database)
    parts=[bytes([i])*1_000_000 for i in range(15)]
    last=None
    for offset in [0,10]:
        result=kinesis.put_records(StreamName='source',Records=[{'PartitionKey':'page','Data':v} for v in parts[offset:offset+10]])
        assert result['FailedRecordCount']==0;last=int(result['Records'][-1]['SequenceNumber'])
    resume(database)
    until(lambda:rows(database,'SELECT after_seq FROM firehose_kinesis_sources')[0][0]==last)
    assert buffered(database)==parts
    update(api,BufferingHints={'IntervalInSeconds':0})
    item,=objects(s3,'source-output')
    assert s3.get_object(Bucket='source-output',Key=item['Key'])['Body'].read()==b''.join(parts)
    until(lambda:drained(database))
