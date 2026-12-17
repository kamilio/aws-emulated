"""Native DynamoDB Kinesis CDC (AWS kds.html and kds_gettingstarted examples)."""
import base64
import json
import sqlite3
import time

from test_dynamodb import client, table
from test_dynamodb_partiql import fail, statement
from test_discovered_logs import until
from test_kinesis import create
from test_sns import client as service


def destination(ddb, name='records', status='ACTIVE'):
    def ready():
        values=ddb.describe_kinesis_streaming_destination(TableName=name)['KinesisDataStreamDestinations']
        return values[0] if values and values[0]['DestinationStatus']==status else None
    return until(ready)


def setup(emulator, *, name='records', stream='events', **options):
    process,endpoint,state=emulator();ddb=client(endpoint);kds=service(endpoint,'kinesis')
    description=table(ddb,name,**options);arn=create(kds,stream,count=1)['StreamARN']
    response=ddb.enable_kinesis_streaming_destination(TableName=description['TableArn'],StreamArn=arn)
    assert response['DestinationStatus']=='ENABLING'
    destination(ddb,name)
    return process,ddb,kds,state,arn


def records(kds, name='events'):
    result=[]
    for shard in kds.list_shards(StreamName=name)['Shards']:
        token=kds.get_shard_iterator(StreamName=name,ShardId=shard['ShardId'],ShardIteratorType='TRIM_HORIZON')['ShardIterator']
        while token:
            page=kds.get_records(ShardIterator=token);result.extend(page['Records'])
            if not page['Records']:break
            token=page.get('NextShardIterator')
    return result


def delivered(kds,count,name='events'):
    def ready():
        values=records(kds,name)
        return values if len(values)>=count else None
    return until(ready)


def scalar(state,sql,parameters=()):
    with sqlite3.connect(state) as db:return db.execute(sql,parameters).fetchone()[0]


def blocked(state, stream='events', *, ack=False):
    with sqlite3.connect(state) as db:
        stream_id=db.execute('SELECT id FROM kinesis_streams WHERE name=?',[stream]).fetchone()[0]
        if ack:
            db.execute(f"CREATE TRIGGER fail_cdc_ack BEFORE DELETE ON dynamodb_kinesis_records WHEN OLD.stream_id={stream_id} BEGIN SELECT RAISE(ABORT,'temporary acknowledgement failure'); END")
        else:
            db.execute(f"CREATE TRIGGER fail_cdc_append BEFORE INSERT ON kinesis_records WHEN NEW.stream={stream_id} BEGIN SELECT RAISE(ABORT,'temporary append failure'); END")


def unblock(state, *, ack=False):
    with sqlite3.connect(state) as db:db.execute('DROP TRIGGER '+('fail_cdc_ack' if ack else 'fail_cdc_append'))


def test_cdc_envelope_binary_precision_noops_and_independence_from_dynamodb_streams(emulator):
    _,ddb,kds,state,arn=setup(emulator,kind='B')
    assert ddb.describe_table(TableName='records')['Table'].get('StreamSpecification') is None
    before=time.time_ns()//1000000
    key={'pk':{'B':b'\0\xff'}}
    item={**key,'data':{'M':{'list':{'L':[{'B':b'payload'},{'BS':[b'a',b'b']}]}}}}
    ddb.put_item(TableName='records',Item=item);ddb.put_item(TableName='records',Item=item)
    ddb.update_item(TableName='records',Key=key,UpdateExpression='SET n=:n',ExpressionAttributeValues={':n':{'N':'1'}})
    ddb.delete_item(TableName='records',Key=key);ddb.delete_item(TableName='records',Key=key)
    values=delivered(kds,3);events=[json.loads(v['Data']) for v in values]
    assert len(values)==3 and len({v['PartitionKey'] for v in values})==1
    assert [v['eventName'] for v in events]==['INSERT','MODIFY','REMOVE']
    assert len({v['eventID'] for v in events})==3
    for event in events:
        assert event['eventSource']=='aws:dynamodb' and event['eventVersion']=='1.1'
        assert event['awsRegion']=='us-east-1' and event['tableName']=='records'
        data=event['dynamodb'];assert 'SequenceNumber' not in data and 'StreamViewType' not in data
        assert data['ApproximateCreationDateTimePrecision']=='MILLISECOND'
        assert before<=data['ApproximateCreationDateTime']<=time.time_ns()//1000000
        assert base64.b64decode(base64.b64decode(data['Keys']['pk']['B']))==b'\0\xff'
    nested=events[0]['dynamodb']['NewImage']['data']['M']['list']['L']
    assert base64.b64decode(base64.b64decode(nested[0]['B']))==b'payload'
    assert [base64.b64decode(base64.b64decode(v)) for v in nested[1]['BS']]==[b'a',b'b']
    assert events[1]['dynamodb']['OldImage']==events[0]['dynamodb']['NewImage']
    assert events[2]['dynamodb']['OldImage']==events[1]['dynamodb']['NewImage']
    assert 'OldImage' not in events[0]['dynamodb'] and 'NewImage' not in events[2]['dynamodb']
    result=ddb.update_kinesis_streaming_destination(TableName='records',StreamArn=arn,UpdateKinesisStreamingConfiguration={'ApproximateCreationDateTimePrecision':'MICROSECOND'})
    assert result['DestinationStatus']=='UPDATING'
    assert destination(ddb)['ApproximateCreationDateTimePrecision']=='MICROSECOND'
    before=time.time_ns()//1000;ddb.put_item(TableName='records',Item=key)
    event=json.loads(delivered(kds,4)[-1]['Data'])['dynamodb']
    assert event['ApproximateCreationDateTimePrecision']=='MICROSECOND'
    assert before<=event['ApproximateCreationDateTime']<=time.time_ns()//1000
    assert scalar(state,'SELECT count(*) FROM dynamodb_kinesis_records')==0


def test_delivery_ack_rollback_restart_transactions_partiql_and_replay(emulator):
    process,ddb,kds,state,arn=setup(emulator)
    blocked(state,ack=True)
    ddb.execute_statement(Statement="INSERT INTO records VALUE {'pk':'one','n':1}")
    ddb.execute_transaction(TransactStatements=[statement("INSERT INTO records VALUE {'pk':'two'}")],ClientRequestToken='once')
    ddb.execute_transaction(TransactStatements=[statement("INSERT INTO records VALUE {'pk':'two'}")],ClientRequestToken='once')
    fail('TransactionCanceledException',ddb.transact_write_items,TransactItems=[{'Put':{'TableName':'records','Item':{'pk':{'S':'rolled-back'}}}},{'ConditionCheck':{'TableName':'records','Key':{'pk':{'S':'absent'}},'ConditionExpression':'attribute_exists(pk)'}}])
    ddb.batch_execute_statement(Statements=[statement("INSERT INTO records VALUE {'pk':'one'}"),statement("INSERT INTO records VALUE {'pk':'three'}")])
    until(lambda:'retry' in destination(ddb)['DestinationStatusDescription'])
    assert records(kds)==[] and scalar(state,'SELECT count(*) FROM dynamodb_kinesis_records')==3
    with sqlite3.connect(state) as db: queued=[json.loads(row[0]) for row in db.execute('SELECT document FROM dynamodb_kinesis_records ORDER BY seq')]
    process.kill();process.wait(timeout=10);emulator()
    assert records(kds)==[]
    unblock(state,ack=True)
    events=[json.loads(row['Data']) for row in delivered(kds,3)]
    assert events==queued and len({v['eventID'] for v in events})==3
    assert scalar(state,'SELECT count(*) FROM dynamodb_kinesis_records')==0


def test_disable_drains_accepted_records_and_reenable_changes_target(emulator):
    _,ddb,kds,state,arn=setup(emulator)
    blocked(state)
    ddb.put_item(TableName='records',Item={'pk':{'S':'accepted'}})
    until(lambda:'retry' in destination(ddb)['DestinationStatusDescription'])
    assert ddb.disable_kinesis_streaming_destination(TableName='records',StreamArn=arn)['DestinationStatus']=='DISABLING'
    ddb.put_item(TableName='records',Item={'pk':{'S':'after-disable'}})
    assert scalar(state,'SELECT count(*) FROM dynamodb_kinesis_records')==1
    fail('ResourceInUseException',ddb.enable_kinesis_streaming_destination,TableName='records',StreamArn=arn)
    unblock(state);destination(ddb,status='DISABLED')
    assert len(records(kds))==1
    other=create(kds,'other',count=1)['StreamARN']
    ddb.enable_kinesis_streaming_destination(TableName='records',StreamArn=other)
    destination(ddb)
    ddb.put_item(TableName='records',Item={'pk':{'S':'new-destination'}})
    assert json.loads(delivered(kds,1,'other')[0]['Data'])['dynamodb']['Keys']=={'pk':{'S':'new-destination'}}
    assert len(records(kds))==1
    ddb.disable_kinesis_streaming_destination(TableName='records',StreamArn=other);destination(ddb,status='DISABLED')
    ddb.enable_kinesis_streaming_destination(TableName='records',StreamArn=other);destination(ddb)
    ddb.put_item(TableName='records',Item={'pk':{'S':'same-generation'}})
    assert len(delivered(kds,2,'other'))==2


def test_deleted_recreated_target_never_receives_old_generation_events(emulator):
    process,ddb,kds,state,arn=setup(emulator)
    blocked(state);ddb.put_item(TableName='records',Item={'pk':{'S':'original-generation'}})
    until(lambda:'retry' in destination(ddb)['DestinationStatusDescription'])
    kds.delete_stream(StreamName='events');create(kds,'events',count=1)
    assert 'recreated' in destination(ddb,status='DISABLED')['DestinationStatusDescription']
    assert records(kds)==[] and scalar(state,'SELECT count(*) FROM dynamodb_kinesis_records')==1
    unblock(state)
    ddb.enable_kinesis_streaming_destination(TableName='records',StreamArn=arn);destination(ddb)
    ddb.put_item(TableName='records',Item={'pk':{'S':'new-generation'}})
    assert json.loads(delivered(kds,1)[0]['Data'])['dynamodb']['Keys']=={'pk':{'S':'new-generation'}}
    assert scalar(state,'SELECT count(*) FROM dynamodb_kinesis_records')==1
    process.kill();process.wait(timeout=10);emulator()
    assert len(records(kds))==1
    ddb.delete_table(TableName='records')
    assert scalar(state,'SELECT count(*) FROM dynamodb_kinesis_records')==0
    assert scalar(state,'SELECT count(*) FROM dynamodb_kinesis_destinations')==0


def test_unavailable_destination_does_not_starve_later_sources(emulator):
    _,endpoint,state=emulator();ddb=client(endpoint);kds=service(endpoint,'kinesis')
    for i in range(12):
        name=f'source-{i:02}';table(ddb,name);arn=create(kds,name,count=1)['StreamARN']
        ddb.enable_kinesis_streaming_destination(TableName=name,StreamArn=arn)
    for i in range(12):destination(ddb,f'source-{i:02}')
    blocked(state,'source-00')
    for i in range(12):ddb.put_item(TableName=f'source-{i:02}',Item={'pk':{'S':'written'}})
    until(lambda:scalar(state,'SELECT count(*) FROM kinesis_records')==11)
    assert records(kds,'source-00')==[]
    for i in range(1,12):assert len(records(kds,f'source-{i:02}'))==1
    unblock(state)
    assert len(delivered(kds,1,'source-00'))==1


def test_scope_validation_ttl_batch_and_existing_streams_remain_independent(emulator):
    from test_dynamodb_streams import records as stream_records
    _,ddb,kds,state,arn=setup(emulator,StreamSpecification={'StreamEnabled':True,'StreamViewType':'KEYS_ONLY'})
    assert len(ddb.describe_kinesis_streaming_destination(TableName='records')['KinesisDataStreamDestinations'])==1
    fail('ResourceInUseException',ddb.enable_kinesis_streaming_destination,TableName='records',StreamArn=arn)
    for wrong in [arn.replace('us-east-1','eu-west-1'),arn.replace('000000000000','111122223333'),arn.replace(':kinesis:',':sqs:')]:
        fail('ValidationException',ddb.update_kinesis_streaming_destination,TableName='records',StreamArn=wrong,UpdateKinesisStreamingConfiguration={'ApproximateCreationDateTimePrecision':'MICROSECOND'})
    fail('ValidationException',ddb.update_kinesis_streaming_destination,TableName='records',StreamArn=arn,UpdateKinesisStreamingConfiguration={'ApproximateCreationDateTimePrecision':'SECOND'})
    ddb.batch_write_item(RequestItems={'records':[{'PutRequest':{'Item':{'pk':{'S':'first'}}}},{'PutRequest':{'Item':{'pk':{'S':'second'}}}}]})
    ddb.update_time_to_live(TableName='records',TimeToLiveSpecification={'Enabled':True,'AttributeName':'expires'})
    ddb.put_item(TableName='records',Item={'pk':{'S':'expired'},'expires':{'N':str(int(time.time())-1)}})
    events=[json.loads(row['Data']) for row in delivered(kds,4)]
    assert [v['eventName'] for v in events]==['INSERT','INSERT','INSERT','REMOVE']
    assert events[-1]['userIdentity']=={'type':'Service','principalId':'dynamodb.amazonaws.com'}
    # Native DynamoDB Streams continue to use their separately configured view.
    endpoint=ddb.meta.endpoint_url;streams=service(endpoint,'dynamodbstreams')
    stream_arn=ddb.describe_table(TableName='records')['Table']['LatestStreamArn']
    shard=streams.describe_stream(StreamArn=stream_arn)['StreamDescription']['Shards'][0]['ShardId']
    native=stream_records(streams,stream_arn,shard)
    assert len(native)==4 and all(v['dynamodb']['StreamViewType']=='KEYS_ONLY' for v in native)
    assert all('NewImage' not in v['dynamodb'] for v in native)


def test_oversized_binary_update_is_skipped_without_blocking_later_records(emulator):
    _,ddb,kds,state,arn=setup(emulator)
    original={'pk':{'S':'large'},'data':{'B':b'a'*350000}}
    ddb.put_item(TableName='records',Item=original)
    assert len(delivered(kds,1))==1
    blocked(state)
    ddb.put_item(TableName='records',Item={'pk':{'S':'large'},'data':{'B':b'b'*350000}})
    ddb.put_item(TableName='records',Item={'pk':{'S':'small'}})
    until(lambda:scalar(state,'SELECT count(*) FROM dynamodb_kinesis_records')<=1)
    unblock(state)
    result=delivered(kds,2)
    assert len(result)==2
    assert [json.loads(v['Data'])['dynamodb']['Keys']['pk']['S'] for v in result]==['large','small']
    assert ddb.get_item(TableName='records',Key={'pk':{'S':'large'}},ConsistentRead=True)['Item']['data']['B']==b'b'*350000
    assert scalar(state,'SELECT count(*) FROM dynamodb_kinesis_records')==0


def test_168_hour_backlog_disables_replication_and_reenable_starts_fresh(emulator):
    _,ddb,kds,state,arn=setup(emulator)
    blocked(state);ddb.put_item(TableName='records',Item={'pk':{'S':'expired-backlog'}})
    until(lambda:'retry' in destination(ddb)['DestinationStatusDescription'])
    with sqlite3.connect(state) as db:db.execute('UPDATE dynamodb_kinesis_records SET created=?',[time.time()-168*3600-1])
    assert '168 hours' in destination(ddb,status='DISABLED')['DestinationStatusDescription']
    ddb.put_item(TableName='records',Item={'pk':{'S':'after-expiry'}})
    assert scalar(state,'SELECT count(*) FROM dynamodb_kinesis_records')==1 and records(kds)==[]
    unblock(state)
    ddb.enable_kinesis_streaming_destination(TableName='records',StreamArn=arn);destination(ddb)
    assert scalar(state,'SELECT count(*) FROM dynamodb_kinesis_records')==0
    ddb.put_item(TableName='records',Item={'pk':{'S':'fresh'}})
    assert json.loads(delivered(kds,1)[0]['Data'])['dynamodb']['Keys']=={'pk':{'S':'fresh'}}


def test_disable_drains_a_thousand_accepted_batch_writes(emulator):
    _, ddb, kds, state, arn = setup(emulator)
    expected = {f'item-{index:04}' for index in range(1000)}
    for batch in range(40):
        response = ddb.batch_write_item(RequestItems={'records': [
            {'PutRequest': {'Item': {'pk': {'S': f'item-{index:04}'}}}}
            for index in range(batch * 25, (batch + 1) * 25)
        ]})
        assert response['UnprocessedItems'] == {}
    ddb.disable_kinesis_streaming_destination(TableName='records', StreamArn=arn)
    destination(ddb, status='DISABLED')
    events = [json.loads(record['Data']) for record in delivered(kds, 1000)]
    assert len(events) == 1000
    assert len({event['eventID'] for event in events}) == 1000
    assert {event['dynamodb']['Keys']['pk']['S'] for event in events} == expected
    assert all(event['eventName'] == 'INSERT' for event in events)
    assert scalar(state, 'SELECT count(*) FROM dynamodb_kinesis_records') == 0


def test_thousand_changes_fan_out_to_queue_and_gzip_s3_after_restart(emulator):
    import gzip
    from test_kinesis_queues_channels import stream, queue, channel, receive

    process, endpoint, state = emulator()
    ddb, kds, s3 = client(endpoint), service(endpoint, 'kinesis'), service(endpoint, 's3')
    description = table(ddb)
    source = stream(kds)
    s3.create_bucket(Bucket='archive-records')
    work = queue(kds, source)
    channel(kds, source, compression='GZIP', kind='JSON')
    ddb.enable_kinesis_streaming_destination(TableName=description['TableArn'], StreamArn=source)
    destination(ddb)
    expected = {f'item-{index:04}' for index in range(1000)}
    for batch in range(40):
        result = ddb.batch_write_item(RequestItems={'records': [
            {'PutRequest': {'Item': {'pk': {'S': f'item-{index:04}'}}}}
            for index in range(batch * 25, (batch + 1) * 25)
        ]})
        assert result['UnprocessedItems'] == {}
    process.kill(); process.wait(timeout=10); emulator()

    queued, record_ids = [], []
    deadline = time.monotonic() + 30
    while len(queued) < 1000:
        assert time.monotonic() < deadline, len(queued)
        batch = receive(kds, work, Limit=10)
        if not batch:
            continue
        queued.extend(json.loads(record['Data']) for record in batch)
        record_ids.extend(record['RecordId'] for record in batch)
        result = kds.acknowledge_queue_records(QueueARN=work, Entries=[
            {'ReceiptHandle': record['ReceiptHandle']} for record in batch
        ])
        assert result['Failed'] == [] and len(result['Successful']) == len(batch)
    assert len(queued) == len(set(record_ids)) == 1000
    assert receive(kds, work) == []

    def archived():
        events = []
        for page in s3.get_paginator('list_objects_v2').paginate(Bucket='archive-records'):
            for obj in page.get('Contents', []):
                assert not obj['Key'].startswith('errors/'), obj['Key']
                body = s3.get_object(Bucket='archive-records', Key=obj['Key'])['Body'].read()
                events.extend(json.loads(line) for line in gzip.decompress(body).splitlines())
        return events if len(events) >= 1000 else None

    stored = until(archived)
    source_events = [json.loads(record['Data']) for record in delivered(kds, 1000)]
    for events in [source_events, queued, stored]:
        assert len(events) == len({event['eventID'] for event in events}) == 1000
        assert {event['dynamodb']['Keys']['pk']['S'] for event in events} == expected
        assert all(event['eventName'] == 'INSERT' for event in events)
    assert {event['eventID'] for event in source_events} == {event['eventID'] for event in queued} == {event['eventID'] for event in stored}
    assert scalar(state, 'SELECT count(*) FROM dynamodb_kinesis_records') == 0
