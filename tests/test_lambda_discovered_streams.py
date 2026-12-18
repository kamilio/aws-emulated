"""Lambda stream checkpoints operate across independent source databases."""
import json
import os
import sqlite3
from types import SimpleNamespace

import pytest
from botocore.exceptions import ClientError

from test_discovered_logs import services, until, events
from test_iam_service_linked import client
from test_kinesis import create as create_stream
from test_dynamodb import table
from test_lambda_native import native_create
from test_lambda_kinesis import SOURCE as KINESIS, settled
from test_lambda_dynamodb import SOURCE as DYNAMODB
from test_lambda_sqs import receive
from test_service_discovery import publish


@pytest.fixture(params=['kinesis','dynamodb'])
def stream_source(request, services, emulator, tmp_path):
    kind=request.param
    process,endpoint,database=services(kind)
    _,qe,_=services('sqs');_,le,_=services('logs')
    api=client(endpoint,kind);sqs=client(qe,'sqs')
    if kind=='kinesis':
        arn=create_stream(api,'events',count=1)['StreamARN']
    else:
        arn=table(api,'events',StreamSpecification={'StreamEnabled':True,'StreamViewType':'NEW_AND_OLD_IMAGES'})['LatestStreamArn']
    binary=os.environ.get('AWS_MOCK_LAMBDA_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_LAMBDA_BINARY')
    def restart(executable=binary,discovery=True):
        return emulator('--docker','/usr/bin/false','--service-endpoints',str(tmp_path/('endpoints.json' if discovery else 'missing.json')),executable=executable)
    lp,endpoint,ld=restart()
    services.endpoints['lambda']=endpoint;publish(tmp_path,services.endpoints)
    lam=client(endpoint,'lambda');audit=sqs.create_queue(QueueName='audit')['QueueUrl']
    env={'AUDIT':audit,'AWS_ENDPOINT_URL_SQS':qe,'MODE':'partial'}
    native_create(lam,'worker',KINESIS if kind=='kinesis' else DYNAMODB,Publish=True,Environment={'Variables':env})
    def write(value):
        if kind=='kinesis':return api.put_record(StreamName='events',PartitionKey='same',Data=value.encode())['SequenceNumber']
        api.put_item(TableName='events',Item={'pk':{'S':value},'blob':{'B':b'\x00\xff'}})
        with sqlite3.connect(database) as db:return str(db.execute('SELECT max(seq) FROM dynamodb_stream_records').fetchone()[0])
    return SimpleNamespace(kind=kind,process=process,api=api,database=database,arn=arn,lp=lp,lam=lam,ld=ld,restart=restart,
        sqs=sqs,audit=audit,logs=client(le,'logs'),env=env,write=write,root=tmp_path)


def mapping(s,**options):
    return s.lam.create_event_source_mapping(**dict({'FunctionName':'worker:1','EventSourceArn':s.arn,'StartingPosition':'TRIM_HORIZON'},**options))


def sequences(s,records):
    return [int(r['kinesis']['sequenceNumber'] if s.kind=='kinesis' else r['dynamodb']['SequenceNumber']) for r in records]


def test_partial_failure_native_envelopes_checkpoints_and_independent_restart(stream_source, services):
    s=stream_source
    m=mapping(s,Enabled=False,BatchSize=3,FunctionResponseTypes=['ReportBatchItemFailures'])
    sent=[int(s.write(v)) for v in ['first','retry','last']]
    s.lam.update_event_source_mapping(UUID=m['UUID'],Enabled=True)
    first=receive(s.sqs,s.audit);retry=receive(s.sqs,s.audit)
    assert sequences(s,first['records'])==sent and sequences(s,retry['records'])==sent[1:]
    assert first['version']=='1' and retry['attempts']==[2,2]
    assert all(r['eventSourceARN']==s.arn for r in first['records'])
    settled(s.ld,m['UUID'],sent[-1])
    with sqlite3.connect(s.ld) as db:
        assert db.execute('SELECT remote_source FROM lambda_stream_sources').fetchone()[0]
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('kinesis_streams','kinesis_records','dynamodb_streams','dynamodb_stream_records')").fetchall()
    s.process.kill();s.process.wait(timeout=10);services(s.kind)
    s.lp.kill();s.lp.wait(timeout=10);s.restart()
    seq=int(s.write('after restart'))
    assert sequences(s,receive(s.sqs,s.audit)['records'])==[seq]
    settled(s.ld,m['UUID'],seq)
    until(lambda:any('REPORT' in e['message'] for e in events(s.logs,'/aws/lambda/worker')))


def test_scope_and_missing_source_validation(stream_source):
    s=stream_source
    for arn in [s.arn.replace('000000000000','111111111111'),s.arn.replace('us-east-1','eu-west-1'),s.arn+'missing']:
        with pytest.raises(ClientError):s.lam.create_event_source_mapping(FunctionName='worker',EventSourceArn=arn,StartingPosition='TRIM_HORIZON')
    assert s.lam.list_event_source_mappings()['EventSourceMappings']==[]


def test_filter_decisions_survive_retry_and_configuration_update(stream_source):
    s=stream_source
    pattern={'partitionKey':['keep']} if s.kind=='kinesis' else {'dynamodb':{'NewImage':{'selected':{'BOOL':[True]}}}}
    m=mapping(s,Enabled=False,BatchSize=3,FunctionResponseTypes=['ReportBatchItemFailures'],FilterCriteria={'Filters':[{'Pattern':json.dumps(pattern)}]})
    ids=[]
    for value,selected in [('drop',False),('retry',True),('tail',True)]:
        if s.kind=='kinesis':
            seq=s.api.put_record(StreamName='events',PartitionKey='keep' if selected else 'drop',Data=value.encode())['SequenceNumber']
        else:
            s.api.put_item(TableName='events',Item={'pk':{'S':value},'selected':{'BOOL':selected}})
            with sqlite3.connect(s.database) as db:seq=db.execute('SELECT max(seq) FROM dynamodb_stream_records').fetchone()[0]
        ids.append(int(seq))
    s.lam.update_event_source_mapping(UUID=m['UUID'],Enabled=True)
    assert sequences(s,receive(s.sqs,s.audit)['records'])==ids[1:]
    s.lam.update_event_source_mapping(UUID=m['UUID'],FilterCriteria={'Filters':[{'Pattern':'{"eventName":["never"]}'}]})
    assert sequences(s,receive(s.sqs,s.audit)['records'])==ids[1:]
    settled(s.ld,m['UUID'],ids[-1])
    assert not s.sqs.receive_message(QueueUrl=s.audit,WaitTimeSeconds=1).get('Messages')


def test_pending_window_source_outage_discovery_removal_and_remote_owner_upgrade(stream_source,services):
    s=stream_source
    full=os.environ.get('AWS_MOCK_STREAM_FULL_BINARY')
    assert full,'Set AWS_MOCK_STREAM_FULL_BINARY'
    m=mapping(s,BatchSize=10,MaximumBatchingWindowInSeconds=300)
    seq=int(s.write('sensitive-source-record'))
    def buffered():
        with sqlite3.connect(s.ld) as db:
            return db.execute('SELECT window_started FROM lambda_stream_shards WHERE mapping=?',[m['UUID']]).fetchone()[0]
    until(buffered)
    s.process.kill();s.process.wait(timeout=10)
    s.lp.kill();s.lp.wait(timeout=10);s.lp,_,_=s.restart(discovery=False)
    assert buffered()
    assert not s.sqs.receive_message(QueueUrl=s.audit,WaitTimeSeconds=1).get('Messages')
    s.lp.kill();s.lp.wait(timeout=10)
    assert b'sensitive-source-record' not in s.ld.read_bytes()
    services(s.kind)
    s.restart(executable=full)
    s.lam.update_event_source_mapping(UUID=m['UUID'],MaximumBatchingWindowInSeconds=0)
    assert sequences(s,receive(s.sqs,s.audit)['records'])==[seq]
    settled(s.ld,m['UUID'],seq)
    with sqlite3.connect(s.ld) as db:
        assert db.execute('SELECT remote_source FROM lambda_stream_sources').fetchone()[0]
        assert db.execute('SELECT count(*) FROM '+('kinesis_streams' if s.kind=='kinesis' else 'dynamodb_streams')).fetchone()[0]==0


def test_pending_checkpoint_failure_invokes_nothing_then_retries(stream_source):
    s=stream_source;m=mapping(s,BatchSize=1)
    with sqlite3.connect(s.ld) as db:
        db.execute("CREATE TRIGGER fail_stream_batch BEFORE UPDATE OF batch_end ON lambda_stream_shards BEGIN SELECT RAISE(ABORT,'stream checkpoint failure'); END")
    seq=int(s.write('atomic checkpoint'))
    until(lambda:'Database operation failed' in s.lam.get_event_source_mapping(UUID=m['UUID']).get('LastProcessingResult',''))
    assert not s.sqs.receive_message(QueueUrl=s.audit,WaitTimeSeconds=1).get('Messages')
    with sqlite3.connect(s.ld) as db:
        assert db.execute('SELECT checkpoint FROM lambda_stream_shards').fetchone()[0]==0
        db.execute('DROP TRIGGER fail_stream_batch')
    assert sequences(s,receive(s.sqs,s.audit)['records'])==[seq]
    settled(s.ld,m['UUID'],seq)


def test_mapping_deletion_during_remote_read_does_not_invoke(stream_source,services):
    from test_autoscaling_discovered_tracking import cw_delay
    s=stream_source
    s.write('delete while reading')
    with cw_delay(s,services,'ReadLambdaSource',service=s.kind) as (entered,release,_):
        m=mapping(s,BatchSize=1)
        assert entered.wait(10)
        s.lam.delete_event_source_mapping(UUID=m['UUID'])
        assert s.lam.list_event_source_mappings()['EventSourceMappings']==[]
        release.set()
    assert not s.sqs.receive_message(QueueUrl=s.audit,WaitTimeSeconds=2).get('Messages')
    with sqlite3.connect(s.ld) as db:
        assert db.execute('SELECT count(*) FROM lambda_stream_sources').fetchone()[0]==0


def test_replaced_source_is_not_consumed_by_existing_mapping(stream_source):
    s=stream_source;m=mapping(s,BatchSize=1)
    if s.kind=='kinesis':
        s.api.delete_stream(StreamName='events');create_stream(s.api,'events',count=1)
    else:
        s.api.delete_table(TableName='events');table(s.api,'events',StreamSpecification={'StreamEnabled':True,'StreamViewType':'NEW_AND_OLD_IMAGES'})
    s.write('belongs to replacement')
    if s.kind=='kinesis':
        until(lambda:'PROBLEM:' in s.lam.get_event_source_mapping(UUID=m['UUID']).get('LastProcessingResult',''))
    else:
        def drained():
            with sqlite3.connect(s.ld) as db:return db.execute('SELECT done FROM lambda_stream_shards').fetchone()[0]
        until(drained)
    assert not s.sqs.receive_message(QueueUrl=s.audit,WaitTimeSeconds=1).get('Messages')
    with sqlite3.connect(s.ld) as db:assert db.execute('SELECT checkpoint FROM lambda_stream_shards').fetchone()[0]==0


@pytest.mark.parametrize('destination',['sqs','sns','s3'])
def test_independent_failure_destination_outage_restart_and_retained_owner(stream_source,services,destination):
    from test_lambda_kinesis_destinations import pending
    s=stream_source
    full=os.environ.get('AWS_MOCK_STREAM_FULL_BINARY');assert full
    dead=s.sqs.create_queue(QueueName='dead')['QueueUrl']
    target=s.sqs.get_queue_attributes(QueueUrl=dead,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    if destination=='sqs':
        endpoint=services.endpoints['sqs']
    else:
        _,endpoint,_=services(destination)
    if destination=='sns':
        api=client(endpoint,'sns');target=api.create_topic(Name='failures')['TopicArn']
        queue_arn=s.sqs.get_queue_attributes(QueueUrl=dead,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
        api.subscribe(TopicArn=target,Protocol='sqs',Endpoint=queue_arn,Attributes={'RawMessageDelivery':'true'})
    elif destination=='s3':
        api=client(endpoint,'s3');api.create_bucket(Bucket='stream-failures');target='arn:aws:s3:::stream-failures'
    m=mapping(s,BatchSize=1,MaximumRetryAttempts=0,FunctionResponseTypes=['ReportBatchItemFailures'],DestinationConfig={'OnFailure':{'Destination':target}})
    endpoints=dict(services.endpoints);endpoints.pop(destination)
    publish(s.root,endpoints)
    seq=int(s.write('retry'))
    invoked=receive(s.sqs,s.audit)
    saved=pending(s.ld,m['UUID']);assert saved['remote'] is True
    with sqlite3.connect(s.ld) as db:
        assert db.execute('SELECT checkpoint FROM lambda_stream_shards').fetchone()[0] < seq
    s.lp.kill();s.lp.wait(timeout=10)
    s.restart(executable=full)
    publish(s.root,services.endpoints)
    if destination=='s3':
        from test_lambda_kinesis_s3 import objects,read
        obj=objects(api,'stream-failures')[0];record,response=read(api,'stream-failures',obj)
        assert json.loads(record['payload'])=={'Records':invoked['records']}
        assert obj['Key']==saved['key']
    else:
        record=receive(s.sqs,dead)
    assert record==saved['record']
    info=record['KinesisBatchInfo' if s.kind=='kinesis' else 'DDBStreamBatchInfo']
    assert int(info['startSequenceNumber'])==seq and info['batchSize']==1
    settled(s.ld,m['UUID'],seq)
    assert not s.sqs.receive_message(QueueUrl=s.audit,WaitTimeSeconds=1).get('Messages')
    with sqlite3.connect(s.ld) as db:
        assert db.execute('SELECT remote_destination FROM lambda_stream_sources').fetchone()[0]==1


@pytest.mark.parametrize('stream_source',['kinesis'],indirect=True)
def test_registered_consumer_parent_shards_drain_before_children(stream_source):
    s=stream_source
    consumer=s.api.register_stream_consumer(StreamARN=s.arn,ConsumerName='lambda')['Consumer']['ConsumerARN']
    m=mapping(s,EventSourceArn=consumer,Enabled=False,BatchSize=1)
    first=int(s.write('parent'))
    parent=s.api.list_shards(StreamARN=s.arn)['Shards'][0]['ShardId']
    s.api.split_shard(StreamName='events',ShardToSplit=parent,NewStartingHashKey=str(2**127))
    child=int(s.write('child'))
    s.lam.update_event_source_mapping(UUID=m['UUID'],Enabled=True)
    one=receive(s.sqs,s.audit)['records'];two=receive(s.sqs,s.audit)['records']
    assert sequences(s,one)==[first] and sequences(s,two)==[child]
    assert one[0]['eventID'].split(':')[0]==parent and two[0]['eventID'].split(':')[0]!=parent
    assert one[0]['eventSourceARN']==two[0]['eventSourceARN']==s.arn
    settled(s.ld,m['UUID'],child)
    with sqlite3.connect(s.database) as db:
        assert db.execute('SELECT count(*) FROM kinesis_subscriptions WHERE consumer=?',[consumer]).fetchone()[0]>0


def test_large_stream_batches_respect_six_mib_and_do_not_skip_records(stream_source):
    s=stream_source
    s.lam.update_function_configuration(FunctionName='worker',Environment={'Variables':dict(s.env,MODE='success',SUMMARY='1')})
    m=mapping(s,FunctionName='worker',Enabled=False,BatchSize=10000,MaximumBatchingWindowInSeconds=1)
    ids=[]
    for index in range(20):
        if s.kind=='kinesis':
            seq=s.api.put_record(StreamName='events',PartitionKey='same',Data=b'x'*600000)['SequenceNumber']
        else:
            s.api.put_item(TableName='events',Item={'pk':{'S':str(index)},'data':{'S':'x'*300000}})
            with sqlite3.connect(s.database) as db:seq=db.execute('SELECT max(seq) FROM dynamodb_stream_records').fetchone()[0]
        ids.append(int(seq))
    s.lam.update_event_source_mapping(UUID=m['UUID'],Enabled=True)
    observed=[]
    while len(observed)<len(ids):
        batch=receive(s.sqs,s.audit)
        assert batch['bytes']<=6*1024*1024
        observed.extend(map(int,batch['ids']))
    assert observed==ids
    settled(s.ld,m['UUID'],ids[-1])


@pytest.mark.parametrize('stream_source',['kinesis'],indirect=True)
def test_many_filtered_records_keep_bounded_admission_and_survive_retention(stream_source):
    s=stream_source
    s.lam.update_function_configuration(FunctionName='worker',Environment={'Variables':dict(s.env,MODE='success')})
    m=mapping(s,FunctionName='worker',Enabled=False,BatchSize=1000,MaximumBatchingWindowInSeconds=300,
        FilterCriteria={'Filters':[{'Pattern':'{"partitionKey":["keep"]}'}]})
    first=s.api.put_record(StreamName='events',PartitionKey='keep',Data=b'old admitted record')['SequenceNumber']
    for _ in range(10):
        result=s.api.put_records(StreamName='events',Records=[{'PartitionKey':'drop','Data':b'ignored'} for _ in range(500)])
        assert result['FailedRecordCount']==0
    last=s.api.put_record(StreamName='events',PartitionKey='keep',Data=b'retained')['SequenceNumber']
    s.lam.update_event_source_mapping(UUID=m['UUID'],Enabled=True)
    def screened():
        with sqlite3.connect(s.ld) as db:
            row=db.execute('SELECT filter_checkpoint,admitted FROM lambda_stream_shards').fetchone()
            return row if row[0]>=int(last) else None
    row=until(screened,timeout=90)
    assert json.loads(row[1])==[int(first),int(last)]
    with sqlite3.connect(s.ld) as db:assert db.execute('SELECT count(*) FROM lambda_stream_filtered').fetchone()[0]==5000
    # Retention can remove an admitted record while the window is still open.
    with sqlite3.connect(s.database) as db:db.execute('UPDATE kinesis_records SET arrival=arrival-90000 WHERE seq=?',[int(first)])
    s.lam.update_event_source_mapping(UUID=m['UUID'],MaximumBatchingWindowInSeconds=1)
    assert sequences(s,receive(s.sqs,s.audit)['records'])==[int(last)]
    settled(s.ld,m['UUID'],last)


@pytest.mark.parametrize('stream_source',['kinesis'],indirect=True)
def test_ten_thousand_records_arrive_in_one_native_batch(stream_source):
    s=stream_source
    s.lam.update_function_configuration(FunctionName='worker',Environment={'Variables':dict(s.env,MODE='success',SUMMARY='1')})
    m=mapping(s,FunctionName='worker',Enabled=False,BatchSize=10000,MaximumBatchingWindowInSeconds=1)
    ids=[]
    for _ in range(20):
        result=s.api.put_records(StreamName='events',Records=[{'PartitionKey':'same','Data':b'x'} for _ in range(500)])
        assert result['FailedRecordCount']==0
        ids.extend(int(r['SequenceNumber']) for r in result['Records'])
    s.lam.update_event_source_mapping(UUID=m['UUID'],Enabled=True)
    batch=receive(s.sqs,s.audit)
    assert list(map(int,batch['ids']))==ids and len(ids)==10000
    assert batch['bytes']<=6*1024*1024
    settled(s.ld,m['UUID'],ids[-1])


def test_encrypted_source_blocks_on_disabled_key_without_copying_plaintext(services,emulator,tmp_path):
    import base64
    binary=os.environ.get('AWS_MOCK_ENCRYPTED_KINESIS_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_ENCRYPTED_KINESIS_BINARY to cli,kinesis,kms')
    _,endpoint,_=emulator(executable=binary)
    services.endpoints['kinesis']=endpoint;publish(tmp_path,services.endpoints)
    api=client(endpoint,'kinesis');kms=client(endpoint,'kms')
    key=kms.create_key()['KeyMetadata']['Arn']
    arn=create_stream(api,'encrypted-events',count=1)['StreamARN']
    api.start_stream_encryption(StreamName='encrypted-events',EncryptionType='KMS',KeyId=key)
    secret=b'independent-encrypted-source-payload'
    seq=api.put_record(StreamName='encrypted-events',PartitionKey='same',Data=secret)['SequenceNumber']
    _,qe,_=services('sqs');sqs=client(qe,'sqs');audit=sqs.create_queue(QueueName='audit')['QueueUrl']
    lp,le,ld=services('lambda','--docker','/usr/bin/false');lam=client(le,'lambda')
    native_create(lam,'worker',KINESIS,Environment={'Variables':{'AUDIT':audit,'AWS_ENDPOINT_URL_SQS':qe}})
    m=lam.create_event_source_mapping(FunctionName='worker',EventSourceArn=arn,StartingPosition='TRIM_HORIZON',Enabled=False)
    kms.disable_key(KeyId=key)
    lam.update_event_source_mapping(UUID=m['UUID'],Enabled=True)
    until(lambda:'PROBLEM:' in lam.get_event_source_mapping(UUID=m['UUID']).get('LastProcessingResult',''))
    assert not sqs.receive_message(QueueUrl=audit,WaitTimeSeconds=1).get('Messages')
    with sqlite3.connect(ld) as db:
        assert db.execute('SELECT checkpoint,batch_end FROM lambda_stream_shards').fetchone()==(0,None)
    kms.enable_key(KeyId=key)
    record=receive(sqs,audit)['records'][0]
    assert base64.b64decode(record['kinesis']['data'])==secret
    settled(ld,m['UUID'],seq)
    lp.terminate();lp.wait(timeout=20)
    assert secret not in ld.read_bytes() and base64.b64encode(secret) not in ld.read_bytes()


@pytest.mark.parametrize('change',['update','delete'])
def test_configuration_observation_cannot_overwrite_a_concurrent_change(stream_source,services,change):
    from concurrent.futures import ThreadPoolExecutor
    from test_autoscaling_discovered_tracking import cw_delay
    s=stream_source;m=mapping(s,Enabled=False,BatchSize=1)
    with cw_delay(s,services,'GetLambdaSource',service=s.kind,first_only=True) as (entered,release,_):
        with ThreadPoolExecutor(max_workers=1) as pool:
            stale=pool.submit(s.lam.update_event_source_mapping,UUID=m['UUID'],BatchSize=10)
            assert entered.wait(10)
            if change=='update':s.lam.update_event_source_mapping(UUID=m['UUID'],BatchSize=2)
            else:s.lam.delete_event_source_mapping(UUID=m['UUID'])
            release.set()
            with pytest.raises(ClientError):stale.result(timeout=10)
    if change=='update':assert s.lam.get_event_source_mapping(UUID=m['UUID'])['BatchSize']==2
    else:assert s.lam.list_event_source_mappings()['EventSourceMappings']==[]


@pytest.mark.parametrize('failure',['lost-reply','checkpoint'])
def test_failure_destination_retry_does_not_reinvoke_function(stream_source,services,failure):
    from test_autoscaling_discovered_tracking import cw_delay
    s=stream_source
    dead=s.sqs.create_queue(QueueName='dead')['QueueUrl']
    arn=s.sqs.get_queue_attributes(QueueUrl=dead,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    m=mapping(s,Enabled=False,BatchSize=1,MaximumRetryAttempts=0,FunctionResponseTypes=['ReportBatchItemFailures'],
        DestinationConfig={'OnFailure':{'Destination':arn}})
    seq=int(s.write('retry'))
    if failure=='checkpoint':
        with sqlite3.connect(s.ld) as db:
            db.execute("CREATE TRIGGER fail_ack BEFORE UPDATE OF checkpoint ON lambda_stream_shards WHEN NEW.checkpoint>OLD.checkpoint BEGIN SELECT RAISE(ABORT,'failure acknowledgement'); END")
    with cw_delay(s,services,'SendMessage',service='sqs',first_only=True,lose=failure=='lost-reply') as (entered,release,_):
        s.lam.update_event_source_mapping(UUID=m['UUID'],Enabled=True)
        assert entered.wait(10)
        assert sequences(s,receive(s.sqs,s.audit)['records'])==[seq]
        first=receive(s.sqs,dead)
        with sqlite3.connect(s.ld) as db:
            assert db.execute('SELECT checkpoint,discard IS NOT NULL FROM lambda_stream_shards').fetchone()==(0,1)
        release.set()
        if failure=='checkpoint':
            until(lambda:'Database operation failed' in s.lam.get_event_source_mapping(UUID=m['UUID']).get('LastProcessingResult',''))
            with sqlite3.connect(s.ld) as db:db.execute('DROP TRIGGER fail_ack')
        assert receive(s.sqs,dead)==first
        settled(s.ld,m['UUID'],seq)
    assert not s.sqs.receive_message(QueueUrl=s.audit,WaitTimeSeconds=1).get('Messages')


@pytest.mark.parametrize('stream_source',['kinesis'],indirect=True)
def test_sdk_subscription_competes_with_independent_lambda_and_reclaims_deleted_mapping(stream_source):
    from botocore.exceptions import EventStreamError
    from test_kinesis_consumers import register,subscription,event
    s=stream_source;consumer=register(s.api,s.arn)
    shard=s.api.list_shards(StreamARN=s.arn)['Shards'][0]['ShardId']
    stream,reader=subscription(s.api,consumer,shard)
    try:
        assert event(reader)['Records']==[]
        m=mapping(s,EventSourceArn=consumer['ConsumerARN'],BatchSize=1)
        seq=int(s.write('after takeover'))
        until(lambda:'already has a subscription' in s.lam.get_event_source_mapping(UUID=m['UUID'])['LastProcessingResult'])
        assert sequences(s,receive(s.sqs,s.audit)['records'])==[seq]
        settled(s.ld,m['UUID'],seq)
        with pytest.raises(EventStreamError,match='ResourceInUseException'):
            for _ in range(15):event(reader)
    finally:stream.close()
    s.lam.delete_event_source_mapping(UUID=m['UUID'])
    def reclaimed():
        try:
            stream,reader=subscription(s.api,consumer,shard,'LATEST')
            try:assert event(reader)['Records']==[]
            finally:stream.close()
            return True
        except ClientError as error:
            assert error.response['Error']['Code']=='ResourceInUseException'
    until(reclaimed,timeout=10)


def test_legacy_local_stream_does_not_rebind_to_discovered_same_name(services,emulator,tmp_path):
    local=os.environ.get('AWS_MOCK_LAMBDA_KINESIS_BINARY')
    if not local:pytest.skip('Set AWS_MOCK_LAMBDA_KINESIS_BINARY to cli,lambda,kinesis')
    _,qe,_=services('sqs');sqs=client(qe,'sqs');audit=sqs.create_queue(QueueName='audit')['QueueUrl']
    _,ke,_=services('kinesis');remote=client(ke,'kinesis');create_stream(remote,'events',count=1)
    remote.put_record(StreamName='events',PartitionKey='same',Data=b'remote payload')
    process,endpoint,database=emulator('--docker','/usr/bin/false','--service-endpoints',str(tmp_path/'endpoints.json'),executable=local)
    api=client(endpoint,'kinesis');arn=create_stream(api,'events',count=1)['StreamARN'];lam=client(endpoint,'lambda')
    native_create(lam,'worker',KINESIS,Environment={'Variables':{'AUDIT':audit,'AWS_ENDPOINT_URL_SQS':qe}})
    m=lam.create_event_source_mapping(FunctionName='worker',EventSourceArn=arn,StartingPosition='TRIM_HORIZON',Enabled=False)
    seq=api.put_record(StreamName='events',PartitionKey='same',Data=b'local payload')['SequenceNumber']
    process.terminate();process.wait(timeout=20)
    with sqlite3.connect(database) as db:
        db.execute('ALTER TABLE lambda_stream_sources DROP COLUMN remote_source')
        db.execute('ALTER TABLE lambda_stream_sources DROP COLUMN remote_destination')
        if any(r[1]=='admitted' for r in db.execute('PRAGMA table_info(lambda_stream_shards)')):
            db.execute('ALTER TABLE lambda_stream_shards DROP COLUMN admitted')
    process,_,_=emulator(executable=os.environ['AWS_MOCK_LAMBDA_BINARY'])
    with pytest.raises(ClientError):lam.update_event_source_mapping(UUID=m['UUID'],Enabled=True)
    with pytest.raises(ClientError):lam.create_event_source_mapping(FunctionName='worker',EventSourceArn=arn,StartingPosition='LATEST')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT remote_source FROM lambda_stream_sources').fetchone()==(None,)
        assert db.execute('SELECT checkpoint FROM lambda_stream_shards').fetchone()==(0,)
    process.terminate();process.wait(timeout=20)
    emulator(executable=os.environ['AWS_MOCK_STREAM_FULL_BINARY'])
    lam.update_event_source_mapping(UUID=m['UUID'],Enabled=True)
    import base64
    assert base64.b64decode(receive(sqs,audit)['records'][0]['kinesis']['data'])==b'local payload'
    settled(database,m['UUID'],seq)
    assert not sqs.receive_message(QueueUrl=audit,WaitTimeSeconds=1).get('Messages')


def test_stream_metrics_follow_saved_failure_through_destination_restart(stream_source, services):
    from test_lambda_kinesis_destinations import pending
    from test_lambda_sqs_metrics import points
    s = stream_source
    cw = client(services('cloudwatch')[1], 'cloudwatch')
    dead = s.sqs.create_queue(QueueName='dead')['QueueUrl']
    arn = s.sqs.get_queue_attributes(QueueUrl=dead, AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    item = mapping(s, BatchSize=1, MaximumRetryAttempts=0,
                   FunctionResponseTypes=['ReportBatchItemFailures'], MetricsConfig={'Metrics': ['EventCount']},
                   DestinationConfig={'OnFailure': {'Destination': arn}})
    uuid = item['UUID']
    endpoints = dict(services.endpoints)
    endpoints.pop('sqs')
    publish(s.root, endpoints)
    seq = int(s.write('retry'))
    assert sequences(s, receive(s.sqs, s.audit)['records']) == [seq]
    saved = pending(s.ld, uuid)
    metric = 'OnFailureDestinationDeliveredEventCount'
    assert not points(cw, uuid, metric)
    s.lp.kill()
    s.lp.wait(timeout=10)
    s.restart()
    publish(s.root, services.endpoints)
    assert receive(s.sqs, dead) == saved['record']
    settled(s.ld, uuid, seq)
    for key in ['PolledEventCount', 'InvokedEventCount', 'FailedInvokeEventCount', metric]:
        until(lambda: sum(p['Sum'] for p in points(cw, uuid, key)) == 1)
    assert not points(cw, uuid, 'DroppedEventCount')
    assert not points(cw, uuid, 'DestinationDeliveryFailures')
    assert not s.sqs.receive_message(QueueUrl=s.audit, WaitTimeSeconds=1).get('Messages')
