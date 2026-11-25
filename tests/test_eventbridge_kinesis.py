import hashlib
import json
import os
import sqlite3
import time

import pytest
from test_eventbridge import client, rule, event, pending
from test_kinesis import create, iterator
from test_sns import client as service, queue, messages


def records(api,name='events'):
    result=[]
    for shard in api.list_shards(StreamName=name)['Shards']:
        page=api.get_records(ShardIterator=iterator(api,shard['ShardId'],name=name))
        result += [dict(record,ShardId=shard['ShardId']) for record in page['Records']]
    return result


def wait_records(api,count,name='events'):
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        result=records(api,name)
        if len(result)>=count:return result
        time.sleep(.05)
    raise AssertionError(result)


def test_eventbridge_kinesis_original_partition_paths_transformed_data_and_hash_routing(emulator):
    _,endpoint,_=emulator();api,kinesis=client(endpoint),service(endpoint,'kinesis')
    arn=create(kinesis,count=4)['StreamARN'];rule(api)
    transform={'InputPathsMap':{'order':'$.detail.items[0].id'},'InputTemplate':'{"transformed":<order>}'}
    result=api.put_targets(Rule='orders',Targets=[
        {'Id':'default','Arn':arn},
        {'Id':'detail','Arn':arn,'KinesisParameters':{'PartitionKeyPath':'$.detail.items[0].id'},'InputPath':'$.detail'},
        {'Id':'transformed','Arn':arn,'KinesisParameters':{'PartitionKeyPath':'$.detail.number'},'InputTransformer':transform},
    ])
    assert result['FailedEntryCount']==0
    eid=event(api,detail={'items':[{'id':'order-🦀'}],'number':7})
    received=wait_records(kinesis,3);assert len(received)==3
    by_key={r['PartitionKey']:r for r in received}
    assert json.loads(by_key[eid]['Data'])['id']==eid
    assert json.loads(by_key['"order-🦀"']['Data'])=={'items':[{'id':'order-🦀'}],'number':7}
    assert json.loads(by_key['7']['Data'])=={'transformed':'order-🦀'}
    shards=kinesis.list_shards(StreamName='events')['Shards']
    for record in received:
        hashed=int.from_bytes(hashlib.md5(record['PartitionKey'].encode()).digest(),'big')
        expected=next(s['ShardId'] for s in shards if int(s['HashKeyRange']['StartingHashKey'])<=hashed<=int(s['HashKeyRange']['EndingHashKey']))
        assert record['ShardId']==expected


def test_eventbridge_kinesis_partition_values_and_validation_preserve_targets(emulator):
    _,endpoint,_=emulator();api,kinesis=client(endpoint),service(endpoint,'kinesis')
    arn=create(kinesis,count=1)['StreamARN'];rule(api)
    target={'Id':'stream','Arn':arn,'KinesisParameters':{'PartitionKeyPath':'$.detail.key'},'InputPath':'$.detail'}
    assert api.put_targets(Rule='orders',Targets=[target])['FailedEntryCount']==0
    cases=[('string','"string"'),(7,'7'),(True,'true'),(None,'null'),([1,2],'[1,2]'),({'a':2},'{"a":2}')]
    for value,_ in cases:event(api,detail={'key':value})
    event(api,detail={'missing':True})
    received=wait_records(kinesis,7)
    assert sorted(r['PartitionKey'] for r in received)==sorted([expected for _,expected in cases]+['{}'])
    for parameters in [{},{'PartitionKeyPath':4},{'PartitionKeyPath':'x'*257}]:
        result=api.put_targets(Rule='orders',Targets=[dict(target,KinesisParameters=parameters)])
        assert result['FailedEntryCount']==1
        assert api.list_targets_by_rule(Rule='orders')['Targets']==[target]
    for bad in [dict(target,Arn='arn:aws:kinesis:us-east-1:000000000000:consumer/no'),dict(target,Arn=arn.replace('us-east-1','eu-west-1')),dict(target,Arn='arn:aws:sqs:us-east-1:000000000000:queue')]:
        assert api.put_targets(Rule='orders',Targets=[bad])['FailedEntryCount']==1
    assert api.put_targets(Rule='orders',Targets=[dict(target,KinesisParameters={'PartitionKeyPath':''})])['FailedEntryCount']==0
    event(api);assert wait_records(kinesis,8)[-1]['PartitionKey']=='{}'
    assert api.put_targets(Rule='orders',Targets=[dict(target,KinesisParameters={'PartitionKeyPath':'$.detail.key/name'})])['FailedEntryCount']==0
    event(api,detail={'key/name':10});assert wait_records(kinesis,9)[-1]['PartitionKey']=='10'


def test_eventbridge_kinesis_retries_snapshot_after_rule_removal_and_restart(emulator):
    process,endpoint,database=emulator();api,kinesis=client(endpoint),service(endpoint,'kinesis')
    arn=create(kinesis,count=1)['StreamARN'];rule(api)
    target={'Id':'stream','Arn':arn,'Input':'{"snapshot":1}','KinesisParameters':{'PartitionKeyPath':'$.detail.order'}}
    api.put_targets(Rule='orders',Targets=[target])
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER transient_record BEFORE INSERT ON kinesis_records BEGIN SELECT RAISE(ABORT,'temporary stream failure'); END")
    event(api,detail={'order':42});pending(database,lambda rows:rows and rows[0][1]>0)
    api.put_targets(Rule='orders',Targets=[dict(target,Input='{"snapshot":2}',KinesisParameters={'PartitionKeyPath':'$.detail.other'})])
    api.remove_targets(Rule='orders',Ids=['stream']);api.delete_rule(Name='orders')
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM kinesis_records').fetchone()[0]==0
        db.execute('DROP TRIGGER transient_record');db.execute('UPDATE eventbridge_deliveries SET available=0')
    emulator();received=wait_records(kinesis,1)
    assert len(received)==1 and received[0]['PartitionKey']=='42' and json.loads(received[0]['Data'])=={'snapshot':1}
    pending(database,lambda rows:not rows)


def test_eventbridge_kinesis_record_and_acknowledgement_are_atomic(emulator):
    process,endpoint,database=emulator();api,kinesis=client(endpoint),service(endpoint,'kinesis')
    arn=create(kinesis,count=1)['StreamARN'];rule(api);api.put_targets(Rule='orders',Targets=[{'Id':'stream','Arn':arn}])
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER reject_stream_ack BEFORE DELETE ON eventbridge_deliveries BEGIN SELECT RAISE(ABORT,'stream acknowledgement failure'); END")
    eid=event(api);deadline=time.monotonic()+5;log=database.parent/'server.log'
    while 'stream acknowledgement failure' not in log.read_text() and time.monotonic()<deadline:time.sleep(.05)
    assert 'stream acknowledgement failure' in log.read_text()
    assert records(kinesis)==[]
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM kinesis_records').fetchone()[0]==0
        assert db.execute('SELECT count(*) FROM eventbridge_deliveries').fetchone()[0]==1
        db.execute('DROP TRIGGER reject_stream_ack')
    emulator();received=wait_records(kinesis,1)
    assert len(received)==1 and received[0]['PartitionKey']==eid
    pending(database,lambda rows:not rows)


def test_eventbridge_kinesis_dead_letters_preserve_original_events(emulator):
    _,endpoint,_=emulator();api,kinesis,sqs=client(endpoint),service(endpoint,'kinesis'),service(endpoint,'sqs')
    arn=create(kinesis,count=1)['StreamARN'];rule_arn=rule(api);url,dlq=queue(sqs,'stream-dead')
    for target,detail,error in [({'Arn':arn,'KinesisParameters':{'PartitionKeyPath':'$.detail.key'}},{'key':'x'*255},'INVALID_PARAMETER'),({'Arn':arn.replace('stream/events','stream/missing')},{'key':'valid'},'NO_RESOURCE')]:
        target.update(Id='stream',Input='{"transformed":true}',DeadLetterConfig={'Arn':dlq})
        assert api.put_targets(Rule='orders',Targets=[target])['FailedEntryCount']==0
        eid=event(api,detail=detail);received=messages(sqs,url,wait=5);assert len(received)==1
        assert json.loads(received[0]['Body'])['id']==eid and json.loads(received[0]['Body'])['detail']==detail
        attrs={k:v['StringValue'] for k,v in received[0]['MessageAttributes'].items()}
        assert attrs['ERROR_CODE']==error and attrs['RULE_ARN']==rule_arn
    assert records(kinesis)==[]


def test_eventbridge_kinesis_pending_delivery_survives_module_switching(emulator):
    event_binary=os.environ.get('AWS_MOCK_EVENTBRIDGE_ONLY_BINARY');stream_binary=os.environ.get('AWS_MOCK_TEST_KINESIS_ONLY')
    if not event_binary or not stream_binary:pytest.skip('Set EventBridge-only and Kinesis-only binaries')
    process,endpoint,database=emulator();api,kinesis=client(endpoint),service(endpoint,'kinesis')
    arn=create(kinesis,count=1)['StreamARN'];process.terminate();process.wait(timeout=10)
    process,_,_=emulator(executable=event_binary);rule(api)
    assert api.put_targets(Rule='orders',Targets=[{'Id':'stream','Arn':arn}])['FailedEntryCount']==0
    eid=event(api)
    rows=pending(database,lambda rows:rows and rows[0][2] and 'ServiceDisabled' in rows[0][2]);assert rows[0][1]==0
    process.terminate();process.wait(timeout=10);process,_,_=emulator(executable=stream_binary)
    assert records(kinesis)==[]
    process.terminate();process.wait(timeout=10);emulator()
    received=wait_records(kinesis,1);assert len(received)==1 and received[0]['PartitionKey']==eid
    pending(database,lambda rows:not rows)


def test_s3_object_events_reach_kinesis_through_eventbridge(emulator):
    _,endpoint,database=emulator();api,kinesis,s3=client(endpoint),service(endpoint,'kinesis'),service(endpoint,'s3')
    arn=create(kinesis,count=2)['StreamARN'];bucket='object-stream-source'
    s3.create_bucket(Bucket=bucket)
    s3.put_bucket_notification_configuration(Bucket=bucket,NotificationConfiguration={'EventBridgeConfiguration':{}})
    rule(api,pattern={'source':['aws.s3'],'detail-type':['Object Created'],'detail':{'bucket':{'name':[bucket]}}})
    target={'Id':'objects','Arn':arn,'KinesisParameters':{'PartitionKeyPath':'$.detail.bucket.name'},'InputTransformer':{'InputPathsMap':{'bucket':'$.detail.bucket.name','key':'$.detail.object.key','size':'$.detail.object.size'},'InputTemplate':'{"bucket":<bucket>,"key":<key>,"size":<size>}'}}
    assert api.put_targets(Rule='orders',Targets=[target])['FailedEntryCount']==0
    s3.put_object(Bucket=bucket,Key='orders/with space+🦀.json',Body=b'{"order":42}')
    received=wait_records(kinesis,1);assert len(received)==1
    assert received[0]['PartitionKey']=='"'+bucket+'"'
    assert json.loads(received[0]['Data'])=={'bucket':bucket,'key':'orders/with space+🦀.json','size':12}
    pending(database,lambda rows:not rows)
    s3.delete_object(Bucket=bucket,Key='orders/with space+🦀.json')
    s3.delete_bucket(Bucket=bucket)
