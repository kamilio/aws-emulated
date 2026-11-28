import datetime
import json
import os
import sqlite3
import socket
from urllib.parse import urlsplit

import h2.connection
import h2.events
import time

import pytest
import requests
from botocore.exceptions import ClientError, EventStreamError
from botocore.eventstream import EventStreamBuffer
from botocore.serialize import CBORSerializer
import botocore.session
from test_sns import client
from test_kinesis import create
from test_kinesis_cbor import call, decode
from test_sns_http import wait


def start(emulator):return emulator(executable=os.environ.get('AWS_MOCK_TEST_KINESIS_ONLY'))
def register(api,arn,name='reader',**kw):return api.register_stream_consumer(StreamARN=arn,ConsumerName=name,**kw)['Consumer']
def subscription(api,consumer,shard,kind='TRIM_HORIZON',**position):
    stream=api.subscribe_to_shard(ConsumerARN=consumer['ConsumerARN'],ShardId=shard,StartingPosition={'Type':kind,**position})['EventStream']
    return stream,iter(stream)
def event(reader):return next(reader)['SubscribeToShardEvent']
def data(reader):
    for _ in range(12):
        value=event(reader)
        if value['Records']:return value
    raise AssertionError('No records delivered')


def test_consumer_catalog_scope_tags_pagination_and_restart(emulator):
    process,endpoint,database=start(emulator);api=client(endpoint,'kinesis')
    arn=create(api,'events',count=1)['StreamARN'];other=create(api,'other',count=1)['StreamARN']
    consumers=[register(api,arn,'reader-'+str(i),Tags={'Environment':'local'}) for i in range(4)]
    first=api.list_stream_consumers(StreamARN=arn,MaxResults=2)
    created=api.describe_stream_summary(StreamARN=arn)['StreamDescriptionSummary']['StreamCreationTimestamp']
    scoped=api.list_stream_consumers(StreamARN=arn,MaxResults=1,StreamCreationTimestamp=created)
    assert api.list_stream_consumers(StreamARN=arn,NextToken=scoped['NextToken'],StreamCreationTimestamp=created)['Consumers']==consumers[1:]
    with pytest.raises(ClientError,match='InvalidArgumentException'):api.list_stream_consumers(StreamARN=arn,NextToken=scoped['NextToken'])
    with pytest.raises(ClientError,match='ResourceNotFoundException'):api.list_stream_consumers(StreamARN=arn,StreamCreationTimestamp=created-datetime.timedelta(seconds=1))
    assert first['Consumers']==consumers[:2]
    for params in [{'ConsumerARN':consumers[0]['ConsumerARN']},{'StreamARN':arn,'ConsumerName':'reader-0'}]:
        assert api.describe_stream_consumer(**params)['ConsumerDescription']=={**consumers[0],'StreamARN':arn}
    for foreign in [client(endpoint,'kinesis',region='eu-west-1'),client(endpoint,'kinesis',account='111111111111')]:
        with pytest.raises(ClientError,match='ResourceNotFoundException'):foreign.describe_stream_consumer(ConsumerARN=consumers[0]['ConsumerARN'])
        with pytest.raises(ClientError,match='ResourceNotFoundException'):foreign.register_stream_consumer(StreamARN=arn,ConsumerName='foreign')
    with pytest.raises(ClientError,match='InvalidArgumentException'):api.describe_stream_consumer(ConsumerARN=consumers[0]['ConsumerARN'],StreamARN=other)
    with pytest.raises(ClientError,match='InvalidArgumentException'):api.list_stream_consumers(StreamARN=other,NextToken=first['NextToken'])
    api.deregister_stream_consumer(ConsumerARN=consumers[0]['ConsumerARN'])
    process.kill();process.wait(timeout=10);start(emulator)
    assert api.list_stream_consumers(StreamARN=arn,NextToken=first['NextToken'])['Consumers']==consumers[2:]
    replacement=register(api,arn,'reader-0');assert replacement['ConsumerARN']!=consumers[0]['ConsumerARN']
    with pytest.raises(ClientError,match='ResourceNotFoundException'):api.describe_stream_consumer(ConsumerARN=consumers[0]['ConsumerARN'])
    assert api.describe_stream_summary(StreamARN=arn)['StreamDescriptionSummary']['ConsumerCount']==4
    resource=consumers[1]['ConsumerARN'];api.tag_resource(ResourceARN=resource,Tags={'Added':'yes'});api.untag_resource(ResourceARN=resource,TagKeys=['Environment'])
    assert api.list_tags_for_resource(ResourceARN=resource)['Tags']==[{'Key':'Added','Value':'yes'}]
    with pytest.raises(ClientError,match='InvalidArgumentException'):api.tag_resource(ResourceARN=resource,Tags={'aws:invalid':'yes'})
    assert api.list_tags_for_resource(ResourceARN=resource)['Tags']==[{'Key':'Added','Value':'yes'}]
    status,response=call(endpoint,'DescribeStreamConsumer',ConsumerARN=resource)
    assert status==200 and response['ConsumerDescription']['ConsumerCreationTimestamp']==consumers[1]['ConsumerCreationTimestamp']
    with pytest.raises(ClientError,match='ResourceInUseException'):api.delete_stream(StreamARN=arn)
    api.delete_stream(StreamARN=arn,EnforceConsumerDeletion=True)
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM kinesis_consumers').fetchone()[0]==0
    create(api,'events',count=1)
    with pytest.raises(ClientError,match='InvalidArgumentException'):api.list_stream_consumers(StreamARN=arn,NextToken=first['NextToken'])


def test_consumer_limits_and_failed_registration_roll_back(emulator):
    _,endpoint,database=start(emulator);api=client(endpoint,'kinesis');arn=create(api,'events',count=1)['StreamARN']
    for name in ['bad/name','bad:name']:
        with pytest.raises(ClientError,match='InvalidArgumentException'):register(api,arn,name)
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER refuse_consumer BEFORE INSERT ON kinesis_consumers BEGIN SELECT RAISE(ABORT,'registration failure'); END")
    with pytest.raises(ClientError):register(api,arn)
    assert api.describe_stream_summary(StreamARN=arn)['StreamDescriptionSummary']['ConsumerCount']==0
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER refuse_consumer')
    consumers=[register(api,arn,str(i)) for i in range(20)]
    with pytest.raises(ClientError,match='ResourceInUseException'):register(api,arn,'0')
    with pytest.raises(ClientError,match='LimitExceededException'):register(api,arn,'overflow')
    api.deregister_stream_consumer(StreamARN=arn,ConsumerName='0');register(api,arn,'overflow')
    assert len(api.list_stream_consumers(StreamARN=arn)['Consumers'])==20


def test_subscriptions_deliver_new_binary_records_independently_and_resume_after_restart(emulator):
    process,endpoint,database=start(emulator);api=client(endpoint,'kinesis');arn=create(api,'events',count=1)['StreamARN']
    written=api.put_record(StreamARN=arn,PartitionKey='key',Data=b'\x00old\xff');shard=written['ShardId']
    first=register(api,arn,'first');second=register(api,arn,'second')
    stream,reader=subscription(api,first,shard)
    latest,tail=subscription(api,second,shard,'LATEST')
    assert data(reader)['Records'][0]['Data']==b'\x00old\xff'
    empty=event(tail);assert empty['Records']==[] and empty['ContinuationSequenceNumber']==written['SequenceNumber']
    fresh=api.put_record(StreamARN=arn,PartitionKey='key',Data=b'\x80new')
    page=data(reader);assert page['Records'][0]['Data']==b'\x80new' and page['ContinuationSequenceNumber']==fresh['SequenceNumber']
    assert data(tail)['Records']==page['Records']
    process.kill();process.wait(timeout=10);stream.close();latest.close();start(emulator)
    stream,reader=subscription(api,first,shard,'AFTER_SEQUENCE_NUMBER',SequenceNumber=page['ContinuationSequenceNumber'])
    assert event(reader)['Records']==[]
    api.put_record(StreamARN=arn,PartitionKey='key',Data=b'after restart')
    assert data(reader)['Records'][0]['Data']==b'after restart'
    stream.close()
    wait(lambda:lease_count(database)==0)


def lease_count(database):
    with sqlite3.connect(database) as db:return db.execute('SELECT count(*) FROM kinesis_subscriptions').fetchone()[0]


def test_subscription_takeover_deregistration_and_closed_shard(emulator):
    _,endpoint,database=start(emulator);api=client(endpoint,'kinesis');arn=create(api,'events',count=1)['StreamARN']
    consumer=register(api,arn);record=api.put_record(StreamARN=arn,PartitionKey='key',Data=b'record');shard=record['ShardId']
    first,reader=subscription(api,consumer,shard);assert data(reader)['Records'][0]['Data']==b'record'
    with pytest.raises(ClientError,match='ResourceInUseException'):subscription(api,consumer,shard)
    time.sleep(5.1)
    second,replacement=subscription(api,consumer,shard,'AFTER_SEQUENCE_NUMBER',SequenceNumber=record['SequenceNumber'])
    with pytest.raises(EventStreamError,match='ResourceInUseException'):
        for _ in range(10):event(reader)
    first.close();assert event(replacement)['Records']==[]
    api.split_shard(StreamARN=arn,ShardToSplit=shard,NewStartingHashKey=str(2**127))
    final=event(replacement)
    while 'ChildShards' not in final:final=event(replacement)
    assert len(final['ChildShards'])==2 and 'ContinuationSequenceNumber' not in final
    with pytest.raises(StopIteration):next(replacement)
    second.close();wait(lambda:lease_count(database)==0)
    child=api.put_record(StreamARN=arn,PartitionKey='key',Data=b'child')['ShardId']
    third,reader=subscription(api,consumer,child);assert data(reader)['Records'][0]['Data']==b'child'
    api.deregister_stream_consumer(ConsumerARN=consumer['ConsumerARN'])
    with pytest.raises(EventStreamError,match='ResourceNotFoundException'):
        for _ in range(10):event(reader)
    third.close()


@pytest.mark.parametrize('kind',['TRIM_HORIZON','AT_SEQUENCE_NUMBER','AFTER_SEQUENCE_NUMBER','AT_TIMESTAMP'])
def test_subscription_positions_retention_and_event_size(emulator,kind):
    _,endpoint,database=start(emulator);api=client(endpoint,'kinesis');arn=create(api,'events',count=1)['StreamARN']
    consumer=register(api,arn);first=api.put_record(StreamARN=arn,PartitionKey='key',Data=b'a'*700000)
    middle=datetime.datetime.now(datetime.timezone.utc)
    second=api.put_record(StreamARN=arn,PartitionKey='key',Data=b'b'*700000)
    args={'SequenceNumber':second['SequenceNumber']} if kind=='AT_SEQUENCE_NUMBER' else {'SequenceNumber':first['SequenceNumber']} if kind=='AFTER_SEQUENCE_NUMBER' else {'Timestamp':middle} if kind=='AT_TIMESTAMP' else {}
    stream,reader=subscription(api,consumer,first['ShardId'],kind,**args)
    page=data(reader)
    assert len(page['Records'])==1 and page['Records'][0]['SequenceNumber']==(first if kind=='TRIM_HORIZON' else second)['SequenceNumber']
    if kind=='TRIM_HORIZON':assert data(reader)['Records'][0]['SequenceNumber']==second['SequenceNumber']
    stream.close();wait(lambda:lease_count(database)==0)
    with sqlite3.connect(database) as db:db.execute('UPDATE kinesis_records SET arrival=0')
    stream,reader=subscription(api,consumer,first['ShardId'])
    assert event(reader)['Records']==[]
    stream.close()


def test_cbor_eventstream_has_valid_crc_binary_data_and_timestamps(emulator):
    _,endpoint,_=start(emulator);api=client(endpoint,'kinesis');arn=create(api,'events',count=1)['StreamARN'];consumer=register(api,arn)
    record=api.put_record(StreamARN=arn,PartitionKey='key',Data=b'\x00CBOR\xff')
    values={'ConsumerARN':consumer['ConsumerARN'],'ShardId':record['ShardId'],'StartingPosition':{'Type':'TRIM_HORIZON'}}
    serializer=CBORSerializer();serializer.TIMESTAMP_FORMAT='unixtimestamp';body=bytearray()
    serializer._serialize_data_item(body,values,botocore.session.get_session().get_service_model('kinesis').operation_model('SubscribeToShard').input_shape)
    response=requests.post(endpoint,data=bytes(body),headers={'content-type':'application/x-amz-cbor-1.1','x-amz-target':'Kinesis_20131202.SubscribeToShard'},stream=True,timeout=10)
    assert response.status_code==200 and response.headers['content-type']=='application/vnd.amazon.eventstream'
    buffer=EventStreamBuffer();frames=[]
    for chunk in response.iter_content(chunk_size=None):
        buffer.add_data(chunk);frames.extend(buffer)
        if len(frames)>=2:break
    response.close()
    assert frames[0].headers[':event-type']=='initial-response' and decode(frames[0].payload)=={}
    assert frames[1].headers[':content-type']=='application/cbor'
    result=decode(frames[1].payload)
    assert result['Records'][0]['Data']==b'\x00CBOR\xff' and isinstance(result['Records'][0]['ApproximateArrivalTimestamp'],datetime.datetime)


def test_subscription_validation_releases_no_lease(emulator):
    _,endpoint,database=start(emulator);api=client(endpoint,'kinesis');arn=create(api,'events',count=1)['StreamARN'];consumer=register(api,arn)
    shard=api.list_shards(StreamARN=arn)['Shards'][0]['ShardId']
    for kind,position in [('LATEST',{'SequenceNumber':'1'}),('AT_TIMESTAMP',{}),('AT_SEQUENCE_NUMBER',{}),('AT_TIMESTAMP',{'Timestamp':datetime.datetime.now(datetime.timezone.utc)+datetime.timedelta(days=1)})]:
        with pytest.raises(ClientError,match='InvalidArgumentException'):subscription(api,consumer,shard,kind,**position)
    with pytest.raises(ClientError,match='ResourceNotFoundException'):subscription(api,consumer,'missing')
    assert lease_count(database)==0


@pytest.mark.skipif(os.environ.get('AWS_MOCK_KINESIS_EXPIRY')!='1',reason='Five-minute live subscription expiry check')
def test_subscription_expires_after_five_minutes_and_releases_lease(emulator):
    _,endpoint,database=start(emulator);api=client(endpoint,'kinesis');arn=create(api,'events',count=1)['StreamARN'];consumer=register(api,arn)
    shard=api.list_shards(StreamARN=arn)['Shards'][0]['ShardId'];began=time.monotonic();stream,reader=subscription(api,consumer,shard)
    assert all(not value['SubscribeToShardEvent']['Records'] for value in reader)
    assert 299<=time.monotonic()-began<320
    stream.close();wait(lambda:lease_count(database)==0)


def test_http2_stream_pushes_after_headers_and_cancels_on_reset(emulator):
    _,endpoint,database=start(emulator);api=client(endpoint,'kinesis');arn=create(api,'events',count=1)['StreamARN'];consumer=register(api,arn)
    shard=api.list_shards(StreamARN=arn)['Shards'][0]['ShardId'];url=urlsplit(endpoint)
    connection=h2.connection.H2Connection();connection.initiate_connection()
    body=json.dumps({'ConsumerARN':consumer['ConsumerARN'],'ShardId':shard,'StartingPosition':{'Type':'LATEST'}}).encode()
    connection.send_headers(1,[(':method','POST'),(':scheme','http'),(':authority',url.netloc),(':path','/'),('content-type','application/x-amz-json-1.1'),('x-amz-target','Kinesis_20131202.SubscribeToShard')])
    connection.send_data(1,body,end_stream=True);buffer=EventStreamBuffer();frames=[];headers=[]
    with socket.create_connection((url.hostname,url.port),timeout=10) as transport:
        transport.sendall(connection.data_to_send())
        def receive_until(count):
            while len(frames)<count:
                chunk=transport.recv(65536);assert chunk
                for item in connection.receive_data(chunk):
                    if isinstance(item,h2.events.ResponseReceived):headers.extend(item.headers)
                    if isinstance(item,h2.events.DataReceived):
                        buffer.add_data(item.data);frames.extend(buffer)
                        connection.acknowledge_received_data(item.flow_controlled_length,item.stream_id)
                transport.sendall(connection.data_to_send())
        receive_until(2)
        assert (b':status',b'200') in headers and frames[0].headers[':event-type']=='initial-response'
        assert json.loads(frames[1].payload)['Records']==[]
        api.put_record(StreamARN=arn,PartitionKey='key',Data=b'written after headers')
        for count in range(3,10):
            receive_until(count)
            value=json.loads(frames[-1].payload)
            if value['Records']:break
        assert value['Records'][0]['Data']=='d3JpdHRlbiBhZnRlciBoZWFkZXJz'
        connection.reset_stream(1);transport.sendall(connection.data_to_send())
    wait(lambda:lease_count(database)==0)


def test_empty_child_checkpoint_resumes_without_skipping_first_record(emulator):
    _,endpoint,database=start(emulator);api=client(endpoint,'kinesis');arn=create(api,'events',count=1)['StreamARN'];consumer=register(api,arn)
    parent=api.put_record(StreamARN=arn,PartitionKey='key',Data=b'parent')['ShardId']
    api.split_shard(StreamARN=arn,ShardToSplit=parent,NewStartingHashKey=str(2**127))
    child=api.list_shards(StreamARN=arn,ShardFilter={'Type':'AT_LATEST'})['Shards'][0]['ShardId']
    stream,reader=subscription(api,consumer,child);checkpoint=event(reader)['ContinuationSequenceNumber'];stream.close();wait(lambda:lease_count(database)==0)
    stream,reader=subscription(api,consumer,child,'AFTER_SEQUENCE_NUMBER',SequenceNumber=checkpoint)
    api.put_record(StreamARN=arn,PartitionKey='key',ExplicitHashKey='0',Data=b'first child')
    assert data(reader)['Records'][0]['Data']==b'first child'
    stream.close()


def test_consumer_state_survives_removing_and_restoring_kinesis(emulator):
    reduced=os.environ.get('AWS_MOCK_KINESIS_WITHOUT_MODULE_BINARY')
    if not reduced:pytest.skip('Set AWS_MOCK_KINESIS_WITHOUT_MODULE_BINARY')
    process,endpoint,database=start(emulator);api=client(endpoint,'kinesis');arn=create(api,'events',count=1)['StreamARN'];consumer=register(api,arn)
    record=api.put_record(StreamARN=arn,PartitionKey='key',Data=b'persisted')
    stream,reader=subscription(api,consumer,record['ShardId']);assert data(reader)['Records'][0]['Data']==b'persisted'
    process.kill();process.wait(timeout=10);stream.close();process,_,_=emulator(executable=reduced)
    with sqlite3.connect(database) as db:assert db.execute('SELECT arn FROM kinesis_consumers').fetchone()[0]==consumer['ConsumerARN']
    assert client(endpoint,'s3').list_buckets()['Buckets']==[]
    process.kill();process.wait(timeout=10);start(emulator)
    stream,reader=subscription(api,consumer,record['ShardId']);assert data(reader)['Records'][0]['Data']==b'persisted'
    stream.close()


def test_graceful_shutdown_closes_active_subscription_promptly(emulator):
    process,endpoint,_=start(emulator);api=client(endpoint,'kinesis');arn=create(api,'events',count=1)['StreamARN'];consumer=register(api,arn)
    shard=api.list_shards(StreamARN=arn)['Shards'][0]['ShardId'];stream,reader=subscription(api,consumer,shard)
    assert event(reader)['Records']==[]
    process.terminate()
    try:assert process.wait(timeout=8)==0
    finally:stream.close()
    start(emulator);stream,reader=subscription(api,consumer,shard);assert event(reader)["Records"]==[];stream.close()


def test_shutdown_is_bounded_when_http2_consumer_stops_reading(emulator):
    import h2.settings
    process,endpoint,_=start(emulator);api=client(endpoint,'kinesis');arn=create(api,'events',count=1)['StreamARN'];consumer=register(api,arn)
    shard=api.list_shards(StreamARN=arn)['Shards'][0]['ShardId'];url=urlsplit(endpoint)
    connection=h2.connection.H2Connection();connection.initiate_connection()
    connection.update_settings({h2.settings.SettingCodes.INITIAL_WINDOW_SIZE:0})
    connection.send_headers(1,[(':method','POST'),(':scheme','http'),(':authority',url.netloc),(':path','/'),('content-type','application/x-amz-json-1.1'),('x-amz-target','Kinesis_20131202.SubscribeToShard')])
    connection.send_data(1,json.dumps({'ConsumerARN':consumer['ConsumerARN'],'ShardId':shard,'StartingPosition':{'Type':'LATEST'}}).encode(),end_stream=True)
    with socket.create_connection((url.hostname,url.port),timeout=10) as transport:
        transport.sendall(connection.data_to_send())
        while True:
            events=connection.receive_data(transport.recv(65536));transport.sendall(connection.data_to_send())
            if any(isinstance(e,h2.events.ResponseReceived) for e in events):break
        process.terminate();assert process.wait(timeout=8)==0
    start(emulator);stream,reader=subscription(api,consumer,shard);assert event(reader)["Records"]==[];stream.close()
