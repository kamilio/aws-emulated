import gzip
import json
import os
import random
import sqlite3
import string
import time

import pytest
from botocore.exceptions import ClientError
from test_sns import client
from test_logs import setup
from test_kinesis import create as create_stream, iterator
from test_firehose import create as create_firehose, objects
from test_firehose_kinesis import wait_sql

ROLE='arn:aws:iam::000000000000:role/logs'


def start(emulator):return emulator(executable=os.environ.get('AWS_MOCK_LOGS_BINARY'))


def subscribe(logs,arn,name='filtered',pattern='',**options):
    return logs.put_subscription_filter(logGroupName='application',filterName=name,filterPattern=pattern,destinationArn=arn,roleArn=ROLE,**options)


def put(logs,*messages,stream='app'):
    stamp=int(time.time()*1000)
    logs.put_log_events(logGroupName='application',logStreamName=stream,logEvents=[{'timestamp':stamp+i,'message':v} for i,v in enumerate(messages)])


def records(kinesis,name='destination',count=1):
    deadline=time.monotonic()+15
    while time.monotonic()<deadline:
        result=[]
        for shard in kinesis.list_shards(StreamName=name)['Shards']:
            token=iterator(kinesis,shard['ShardId'],name=name)
            while token:
                page=kinesis.get_records(ShardIterator=token,Limit=10000)
                result+=page['Records']
                if not page['Records']:break
                token=page.get('NextShardIterator')
        if len(result)>=count:return sorted(result,key=lambda r:int(r['SequenceNumber']))
        time.sleep(.1)
    raise AssertionError(result)


def test_subscriptions_filtered_gzip_payload_ids_and_partition_distribution(emulator):
    _,endpoint,_=start(emulator);logs,kinesis=[client(endpoint,v) for v in ['logs','kinesis']]
    setup(logs,'application',('app','other'))
    arn=create_stream(kinesis,'destination',count=3)['StreamARN']
    put(logs,'history must not be delivered')
    subscribe(logs,arn,pattern='{ $.level = "ERROR" }')
    messages=['{"level":"INFO","message":"skip"}','{"level":"ERROR","message":"界\\n\\\""}','{"level":"ERROR","message":"second"}']
    put(logs,*messages)
    item,=records(kinesis);payload=json.loads(gzip.decompress(item['Data']))
    assert payload['owner']=='000000000000' and payload['logGroup']=='application' and payload['logStream']=='app'
    assert payload['messageType']=='DATA_MESSAGE' and payload['subscriptionFilters']==['filtered']
    assert [v['message'] for v in payload['logEvents']]==messages[1:]
    stored=logs.filter_log_events(logGroupName='application',filterPattern='{ $.level = "ERROR" }')['events']
    assert payload['logEvents']==[{'id':v['eventId'],'timestamp':v['timestamp'],'message':v['message']} for v in stored]
    put(logs,messages[1]);put(logs,messages[1],stream='other')
    items=records(kinesis,count=3)
    assert items[0]['PartitionKey']==items[1]['PartitionKey']!=items[2]['PartitionKey']
    subscribe(logs,arn,distribution='Random')
    put(logs,'one');put(logs,'two')
    items=records(kinesis,count=5)
    assert items[3]['PartitionKey']!=items[4]['PartitionKey']
    assert all(len(v['PartitionKey'])<=256 for v in items)


def test_subscription_control_quota_pagination_scope_updates_and_restart(emulator):
    process,endpoint,database=start(emulator);logs,kinesis=[client(endpoint,v) for v in ['logs','kinesis']]
    setup(logs,'application');arn=create_stream(kinesis,'destination',count=1)['StreamARN']
    for i in range(5):subscribe(logs,arn,name='filter'+str(i),pattern='ERROR')
    values=list(logs.get_paginator('describe_subscription_filters').paginate(logGroupName='application',PaginationConfig={'PageSize':2}))
    saved=[v for page in values for v in page['subscriptionFilters']]
    assert [v['filterName'] for v in saved]==['filter'+str(i) for i in range(5)]
    with pytest.raises(ClientError,match='LimitExceededException'):subscribe(logs,arn,name='sixth')
    with pytest.raises(ClientError):logs.describe_subscription_filters(logGroupName='application',filterNamePrefix='different',nextToken=values[0]['nextToken'])
    for other in [client(endpoint,'logs',account='111111111111'),client(endpoint,'logs',region='eu-west-1')]:
        with pytest.raises(ClientError,match='ResourceNotFoundException'):other.describe_subscription_filters(logGroupName='application')
    before=saved[0]
    for changes in [{'distribution':'invalid'},{'applyOnTransformedLogs':True},{'emitSystemFields':['@aws.region']},{'fieldSelectionCriteria':'@aws.account = "000000000000"'}]:
        with pytest.raises(ClientError):subscribe(logs,arn,name='filter0',**changes)
    for bad in [arn+'missing',arn.replace('us-east-1','eu-west-1'),arn.replace('000000000000','111111111111')]:
        with pytest.raises(ClientError):subscribe(logs,bad,name='filter0')
    assert logs.describe_subscription_filters(logGroupName='application',filterNamePrefix='filter0')['subscriptionFilters']==[before]
    subscribe(logs,arn,name='filter0',pattern='WARN')
    updated=logs.describe_subscription_filters(logGroupName='application',filterNamePrefix='filter0')['subscriptionFilters'][0]
    assert updated['creationTime']==before['creationTime'] and updated['filterPattern']=='WARN'
    process.kill();process.wait(timeout=15);start(emulator)
    assert logs.describe_subscription_filters(logGroupName='application',filterNamePrefix='filter0')['subscriptionFilters']==[updated]
    logs.delete_subscription_filter(logGroupName='application',filterName='filter1')
    with pytest.raises(ClientError,match='ResourceNotFoundException'):logs.delete_subscription_filter(logGroupName='application',filterName='filter1')
    subscribe(logs,arn,name='replacement')
    logs.delete_log_group(logGroupName='application')
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM logs_subscription_filters').fetchone()[0]==0


@pytest.mark.parametrize('checkpoint',[False,True])
def test_subscription_admission_and_acknowledgement_are_atomic(emulator,checkpoint):
    process,endpoint,database=start(emulator);logs,kinesis=[client(endpoint,v) for v in ['logs','kinesis']]
    setup(logs,'application');arn=create_stream(kinesis,'destination',count=1)['StreamARN'];subscribe(logs,arn)
    with sqlite3.connect(database) as db:
        if checkpoint:db.execute("CREATE TRIGGER fail_subscription BEFORE DELETE ON logs_subscription_pending BEGIN SELECT RAISE(ABORT,'failed checkpoint'); END")
        else:db.execute("CREATE TRIGGER fail_subscription BEFORE INSERT ON logs_subscription_pending BEGIN SELECT RAISE(ABORT,'failed ingestion'); END")
    if checkpoint:
        put(logs,'one');put(logs,'two')
        wait_sql(database,'SELECT attempts>0 FROM logs_subscription_pending ORDER BY id LIMIT 1',1)
        with sqlite3.connect(database) as db:
            assert db.execute('SELECT count(*) FROM kinesis_records').fetchone()[0]==0
            assert db.execute('SELECT count(*) FROM logs_subscription_pending').fetchone()[0]==2
    else:
        with pytest.raises(ClientError,match='InternalError'):put(logs,'must roll back')
        assert logs.filter_log_events(logGroupName='application')['events']==[]
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER fail_subscription');db.execute('UPDATE logs_subscription_pending SET available=0')
    start(emulator)
    if not checkpoint:put(logs,'one');put(logs,'two')
    result=records(kinesis,count=2)
    assert [json.loads(gzip.decompress(v['Data']))['logEvents'][0]['message'] for v in result]==['one','two']
    wait_sql(database,'SELECT count(*) FROM logs_subscription_pending',0)


def test_subscription_nonretryable_failure_suspends_then_resumes_new_records(emulator):
    _,endpoint,database=start(emulator);logs,kinesis=[client(endpoint,v) for v in ['logs','kinesis']]
    setup(logs,'application');arn=create_stream(kinesis,'destination',count=1)['StreamARN'];subscribe(logs,arn)
    kinesis.delete_stream(StreamName='destination');put(logs,'failed')
    wait_sql(database,'SELECT disabled_until>0 FROM logs_subscription_filters',1)
    put(logs,'skipped during suspension')
    create_stream(kinesis,'destination',count=1)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM logs_subscription_pending').fetchone()[0]==0
        assert 'ResourceNotFoundException' in db.execute('SELECT last_error FROM logs_subscription_filters').fetchone()[0]
        db.execute('UPDATE logs_subscription_filters SET disabled_until=0')
    put(logs,'resumed')
    item,=records(kinesis)
    assert [v['message'] for v in json.loads(gzip.decompress(item['Data']))['logEvents']]==['resumed']
    assert len(logs.filter_log_events(logGroupName='application')['events'])==3


def test_subscription_large_batches_split_and_filter_only_accepted_events(emulator):
    _,endpoint,_=start(emulator);logs,kinesis=[client(endpoint,v) for v in ['logs','kinesis']]
    setup(logs,'application');arn=create_stream(kinesis,'destination',count=1)['StreamARN'];subscribe(logs,arn)
    generator=random.Random(7451)
    messages=[''.join(generator.choices(string.printable[:-6],k=250000)) for _ in range(4)]
    put(logs,*messages)
    items=records(kinesis,count=2)
    payloads=[json.loads(gzip.decompress(v['Data'])) for v in items]
    assert [v['message'] for p in payloads for v in p['logEvents']]==messages
    assert all(len(v['Data'])<=750*1024 for v in items)
    stamp=int(time.time()*1000)
    logs.put_log_events(logGroupName='application',logStreamName='app',logEvents=[{'timestamp':stamp-15*86400000,'message':'expired'},{'timestamp':stamp,'message':'valid'},{'timestamp':stamp+3*3600000,'message':'future'}])
    items=records(kinesis,count=3)
    assert [v['message'] for v in json.loads(gzip.decompress(items[-1]['Data']))['logEvents']]==['valid']


def test_subscription_firehose_s3_delivery_uses_gzip_members(emulator):
    process,endpoint,_=start(emulator);logs,firehose,s3=[client(endpoint,v) for v in ['logs','firehose','s3']]
    setup(logs,'application');s3.create_bucket(Bucket='subscription-delivery')
    arn=create_firehose(firehose,'subscription-delivery',BufferingHints={'IntervalInSeconds':1,'SizeInMBs':1})['DeliveryStreamARN']
    subscribe(logs,arn);put(logs,'through firehose 界')
    item,=objects(s3,'subscription-delivery')
    data=json.loads(gzip.decompress(s3.get_object(Bucket='subscription-delivery',Key=item['Key'])['Body'].read()))
    assert data['logEvents'][0]['message']=='through firehose 界'
    process.kill();process.wait(timeout=15);start(emulator)
    put(logs,'after restart')
    values=objects(s3,'subscription-delivery',count=2)
    newest=next(v for v in values if v['Key']!=item['Key'])
    assert json.loads(gzip.decompress(s3.get_object(Bucket='subscription-delivery',Key=newest['Key'])['Body'].read()))['logEvents'][0]['message']=='after restart'


def test_regex_filter_quota_is_shared_with_metric_filters(emulator):
    _,endpoint,_=start(emulator);logs,kinesis=[client(endpoint,v) for v in ['logs','kinesis']]
    setup(logs,'application');arn=create_stream(kinesis,'destination',count=1)['StreamARN']
    for i in range(4):logs.put_metric_filter(logGroupName='application',filterName=str(i),filterPattern='%ERROR%',metricTransformations=[{'metricNamespace':'App','metricName':'Errors','metricValue':'1'}])
    subscribe(logs,arn,pattern='%WARN%')
    with pytest.raises(ClientError,match='LimitExceededException'):subscribe(logs,arn,name='extra',pattern='%INFO%')
    with pytest.raises(ClientError,match='LimitExceededException'):logs.put_metric_filter(logGroupName='application',filterName='extra',filterPattern='%INFO%',metricTransformations=[{'metricNamespace':'App','metricName':'Info','metricValue':'1'}])
    subscribe(logs,arn,pattern='%ERROR%')  # Replacing a filter does not consume another quota slot.


def test_subscription_updates_preserve_queued_destination_without_blocking_new_target(emulator):
    _,endpoint,database=start(emulator);logs,kinesis=[client(endpoint,v) for v in ['logs','kinesis']]
    setup(logs,'application');old=create_stream(kinesis,'destination',count=1)['StreamARN']
    new=create_stream(kinesis,'new-destination',count=1)['StreamARN'];subscribe(logs,old)
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER fail_old BEFORE INSERT ON kinesis_records WHEN NEW.stream=(SELECT id FROM kinesis_streams WHERE name='destination') BEGIN SELECT RAISE(ABORT,'old unavailable'); END")
    put(logs,'before update')
    wait_sql(database,'SELECT attempts>0 FROM logs_subscription_pending',1)
    subscribe(logs,new);put(logs,'after update')
    item,=records(kinesis,'new-destination')
    assert json.loads(gzip.decompress(item['Data']))['logEvents'][0]['message']=='after update'
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER fail_old');db.execute('UPDATE logs_subscription_pending SET available=0')
    item,=records(kinesis)
    assert json.loads(gzip.decompress(item['Data']))['logEvents'][0]['message']=='before update'
    wait_sql(database,'SELECT count(*) FROM logs_subscription_pending',0)


def test_subscription_retry_expiry_and_filter_deletion_preserve_source_logs(emulator):
    _,endpoint,database=start(emulator);logs,kinesis=[client(endpoint,v) for v in ['logs','kinesis']]
    setup(logs,'application');arn=create_stream(kinesis,'destination',count=1)['StreamARN'];subscribe(logs,arn)
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER fail_destination BEFORE INSERT ON kinesis_records BEGIN SELECT RAISE(ABORT,'temporary failure'); END")
    put(logs,'expire pending')
    wait_sql(database,'SELECT attempts>0 FROM logs_subscription_pending',1)
    with sqlite3.connect(database) as db:db.execute('UPDATE logs_subscription_pending SET created=created-86400001')
    wait_sql(database,'SELECT count(*) FROM logs_subscription_pending',0)
    put(logs,'discard on delete')
    wait_sql(database,'SELECT count(*) FROM logs_subscription_pending',1)
    logs.delete_subscription_filter(logGroupName='application',filterName='filtered')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM logs_subscription_pending').fetchone()[0]==0
        assert db.execute('SELECT count(*) FROM kinesis_records').fetchone()[0]==0
        db.execute('DROP TRIGGER fail_destination')
    subscribe(logs,arn);put(logs,'new')
    item,=records(kinesis)
    assert [v['message'] for v in json.loads(gzip.decompress(item['Data']))['logEvents']]==['new']
    assert len(logs.filter_log_events(logGroupName='application')['events'])==3


@pytest.mark.parametrize('removed',['kinesis','logs'])
def test_subscriptions_survive_module_removal_and_restart(emulator,removed):
    binary=os.environ.get('AWS_MOCK_LOGS_WITHOUT_'+removed.upper())
    if not binary:pytest.skip('Set a binary without '+removed)
    process,endpoint,database=start(emulator);logs,kinesis=[client(endpoint,v) for v in ['logs','kinesis']]
    setup(logs,'application');arn=create_stream(kinesis,'destination',count=1)['StreamARN'];subscribe(logs,arn)
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER fail_checkpoint BEFORE DELETE ON logs_subscription_pending BEGIN SELECT RAISE(ABORT,'stop before acknowledgement'); END")
    put(logs,'before removal');wait_sql(database,'SELECT attempts>0 FROM logs_subscription_pending',1)
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER fail_checkpoint');db.execute('UPDATE logs_subscription_pending SET available=0')
    process,_,_=emulator(executable=binary)
    if removed=='kinesis':
        put(logs,'during removal')
        wait_sql(database,"SELECT last_error LIKE '%kinesis module%' FROM logs_subscription_pending ORDER BY id LIMIT 1",1)
        with pytest.raises(ClientError,match='kinesis module'):subscribe(logs,arn,name='unavailable')
    else:create_stream(kinesis,'independent',count=1)
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM kinesis_records').fetchone()[0]==0
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(database) as db:db.execute('UPDATE logs_subscription_pending SET available=0')
    start(emulator)
    values=records(kinesis,count=2 if removed=='kinesis' else 1)
    assert [v['message'] for item in values for v in json.loads(gzip.decompress(item['Data']))['logEvents']]==(['before removal','during removal'] if removed=='kinesis' else ['before removal'])
    wait_sql(database,'SELECT count(*) FROM logs_subscription_pending',0)
