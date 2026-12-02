"""Kinesis owns ciphertext and sequencing while KMS runs independently."""
import base64
import json
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest
from botocore.exceptions import ClientError, EventStreamError

from test_discovered_logs import services,until
from test_sns import client
from test_kinesis import create,iterator
from test_kinesis_consumers import register,subscription,event
from test_autoscaling_discovered_tracking import cw_delay


@pytest.fixture
def encrypted(services,tmp_path):
    kp,ke,kd=services('kms');kms=client(ke,'kms')
    sp,se,sd=services('kinesis');api=client(se,'kinesis')
    key=kms.create_key()['KeyMetadata']['Arn']
    arn=create(api,count=1)['StreamARN']
    api.start_stream_encryption(StreamName='events',EncryptionType='KMS',KeyId=key)
    return SimpleNamespace(kp=kp,kms=kms,kd=kd,sp=sp,api=api,sd=sd,key=key,arn=arn,root=tmp_path)


def put(s,value=b'secret',**kwargs):
    return s.api.put_record(StreamName='events',PartitionKey='same',Data=value,**kwargs)


def records(s):
    shard=s.api.list_shards(StreamName='events')['Shards'][0]['ShardId']
    return s.api.get_records(ShardIterator=iterator(s.api,shard))['Records']


def test_keys_aliases_plaintext_transition_and_independent_restarts(encrypted,services):
    s=encrypted
    s.kms.create_alias(AliasName='alias/events',TargetKeyId=s.key)
    s.api.start_stream_encryption(StreamName='events',EncryptionType='KMS',KeyId='alias/events')
    put(s,b'first-private-record')
    second=s.kms.create_key()['KeyMetadata']['Arn']
    s.kms.update_alias(AliasName='alias/events',TargetKeyId=second)
    put(s,b'second-private-record')
    s.api.stop_stream_encryption(StreamName='events',EncryptionType='KMS',KeyId=second)
    put(s,b'plain')
    s.api.start_stream_encryption(StreamName='events',EncryptionType='KMS',KeyId='alias/aws/kinesis')
    put(s,b'managed')
    assert [r['Data'] for r in records(s)]==[b'first-private-record',b'second-private-record',b'plain',b'managed']
    with sqlite3.connect(s.sd) as db:
        saved=db.execute('SELECT kms_key,kms_remote,data FROM kinesis_records ORDER BY seq').fetchall()
        assert [r[0] for r in saved[:3]]==[s.key,second,None]
        assert [r[1] for r in saved]==[1,1,0,1]
        assert saved[0][2].startswith(b'AMK2') and saved[0][2]!=b'first-private-record'
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='kms_keys'").fetchall()
    s.sp.kill();s.sp.wait(timeout=10);services('kinesis')
    s.kp.kill();s.kp.wait(timeout=10);services('kms')
    assert [r['Data'] for r in records(s)]==[b'first-private-record',b'second-private-record',b'plain',b'managed']
    assert b'first-private-record' not in s.sd.read_bytes()
    assert base64.b64encode(b'first-private-record') not in s.sd.read_bytes()


def test_disabled_keys_context_binding_and_stop_without_decryption(encrypted):
    s=encrypted;put(s)
    s.kms.disable_key(KeyId=s.key)
    with pytest.raises(ClientError,match='KMSDisabledException'):put(s,b'refused')
    with pytest.raises(ClientError,match='KMSDisabledException'):records(s)
    s.api.stop_stream_encryption(StreamName='events',EncryptionType='KMS',KeyId=s.key)
    put(s,b'plain')
    s.kms.enable_key(KeyId=s.key)
    assert [r['Data'] for r in records(s)]==[b'secret',b'plain']
    with sqlite3.connect(s.sd) as db:db.execute("UPDATE kinesis_records SET partition_key='changed' WHERE kms_key IS NOT NULL")
    with pytest.raises(ClientError,match='KMSInvalidStateException'):records(s)


def test_encrypted_batch_is_atomic_and_never_reserves_visible_sequences(encrypted):
    s=encrypted
    with sqlite3.connect(s.sd) as db:
        db.execute("CREATE TRIGGER refuse_record BEFORE INSERT ON kinesis_records WHEN NEW.seq=2 BEGIN SELECT RAISE(ABORT,'record failure'); END")
    batch=[{'PartitionKey':'same','Data':v} for v in [b'first',b'second',b'third']]
    with pytest.raises(ClientError):s.api.put_records(StreamName='events',Records=batch)
    with sqlite3.connect(s.sd) as db:
        assert db.execute('SELECT count(*) FROM kinesis_records').fetchone()[0]==0
        db.execute('DROP TRIGGER refuse_record')
    result=s.api.put_records(StreamName='events',Records=batch)
    assert [int(v['SequenceNumber']) for v in result['Records']]==[1,2,3]
    assert [r['Data'] for r in records(s)]==[b'first',b'second',b'third']


def test_delayed_encryption_keeps_database_available_and_rechecks_order(encrypted,services):
    s=encrypted
    with cw_delay(s,services,'EncryptKinesisRecords',service='kms',first_only=True) as (entered,release,_):
        with ThreadPoolExecutor(max_workers=1) as pool:
            delayed=pool.submit(put,s,b'delayed')
            assert entered.wait(10)
            assert s.api.describe_stream_summary(StreamName='events')['StreamDescriptionSummary']['StreamStatus']=='ACTIVE'
            first=put(s,b'concurrent')
            assert records(s)[0]['Data']==b'concurrent'
            release.set();second=delayed.result(timeout=15)
    assert int(first['SequenceNumber'])<int(second['SequenceNumber'])
    assert [r['Data'] for r in records(s)]==[b'concurrent',b'delayed']


def test_delayed_encryption_rechecks_resharding_key_and_stream_identity(encrypted,services):
    s=encrypted
    other=s.kms.create_key()['KeyMetadata']['Arn']
    parent=s.api.list_shards(StreamName='events')['Shards'][0]['ShardId']
    with cw_delay(s,services,'EncryptKinesisRecords',service='kms',first_only=True) as (entered,release,_):
        with ThreadPoolExecutor(max_workers=1) as pool:
            delayed=pool.submit(put,s,b'resharded')
            assert entered.wait(10)
            s.api.start_stream_encryption(StreamName='events',EncryptionType='KMS',KeyId=other)
            s.api.split_shard(StreamName='events',ShardToSplit=parent,NewStartingHashKey=str(2**127))
            release.set();result=delayed.result(timeout=15)
    assert result['ShardId']!=parent
    with sqlite3.connect(s.sd) as db:
        assert db.execute('SELECT kms_key FROM kinesis_records').fetchone()[0]==other
    with cw_delay(s,services,'EncryptKinesisRecords',service='kms',first_only=True) as (entered,release,_):
        with ThreadPoolExecutor(max_workers=1) as pool:
            delayed=pool.submit(put,s,b'old stream')
            assert entered.wait(10)
            s.api.delete_stream(StreamName='events');create(s.api,count=1)
            release.set()
            with pytest.raises(ClientError):delayed.result(timeout=15)
    assert records(s)==[]


def test_enhanced_fan_out_decrypts_with_separate_kms(encrypted):
    s=encrypted;consumer=register(s.api,s.arn)
    first=put(s,b'enhanced')
    stream,reader=subscription(s.api,consumer,first['ShardId'])
    try:
        assert event(reader)['Records'][0]['Data']==b'enhanced'
        s.kms.disable_key(KeyId=s.key)
    finally:stream.close()
    stream,reader=subscription(s.api,consumer,first['ShardId'])
    try:
        with pytest.raises(EventStreamError,match='KMSDisabledException'):event(reader)
    finally:stream.close()


def test_independent_lambda_waits_for_key_then_delivers_native_event(encrypted,services):
    from test_lambda_native import native_create
    from test_lambda_kinesis import SOURCE,settled
    from test_lambda_sqs import receive
    s=encrypted
    _,qe,_=services('sqs');sqs=client(qe,'sqs');audit=sqs.create_queue(QueueName='audit')['QueueUrl']
    services('logs')
    _,le,ld=services('lambda','--docker','/usr/bin/false');lam=client(le,'lambda')
    native_create(lam,'worker',SOURCE,Environment={'Variables':{'AUDIT':audit,'AWS_ENDPOINT_URL_SQS':qe}})
    mapping=lam.create_event_source_mapping(FunctionName='worker',EventSourceArn=s.arn,StartingPosition='TRIM_HORIZON',Enabled=False)
    seq=put(s,b'native separate key')['SequenceNumber']
    s.kms.disable_key(KeyId=s.key)
    lam.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    until(lambda:'PROBLEM:' in lam.get_event_source_mapping(UUID=mapping['UUID'])['LastProcessingResult'])
    assert not sqs.receive_message(QueueUrl=audit,WaitTimeSeconds=1).get('Messages')
    s.kms.enable_key(KeyId=s.key)
    record=receive(sqs,audit)['records'][0]
    assert base64.b64decode(record['kinesis']['data'])==b'native separate key'
    settled(ld,mapping['UUID'],seq)


def test_independent_firehose_delivers_decrypted_records_to_s3(encrypted,services):
    from test_firehose_kinesis import sourced
    from test_firehose import objects
    s=encrypted
    _,se,_=services('s3');s3=client(se,'s3');s3.create_bucket(Bucket='encrypted-output')
    _,fe,_=services('firehose');firehose=client(fe,'firehose')
    sourced(firehose,'encrypted-output',s.arn,interval=0)
    put(s,b'firehose separate key')
    obj,=objects(s3,'encrypted-output')
    assert s3.get_object(Bucket='encrypted-output',Key=obj['Key'])['Body'].read()==b'firehose separate key'


@pytest.fixture
def colocated(services,emulator,tmp_path):
    binary=os.environ.get('AWS_MOCK_KINESIS_CONSUMERS_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_KINESIS_CONSUMERS_BINARY to a combined executable without KMS')
    kp,ke,kd=services('kms');kms=client(ke,'kms')
    sp,se,sd=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),'--docker','/usr/bin/false',executable=binary)
    api=client(se,'kinesis');arn=create(api,count=1)['StreamARN']
    key=kms.create_key()['KeyMetadata']['Arn']
    api.start_stream_encryption(StreamName='events',EncryptionType='KMS',KeyId=key)
    return SimpleNamespace(kp=kp,kms=kms,kd=kd,sp=sp,api=api,sd=sd,key=key,arn=arn,root=tmp_path,endpoint=se)


@pytest.mark.parametrize('producer',['events','logs','scheduler'])
def test_colocated_producer_retries_sequence_conflict_and_atomic_ack(colocated,services,producer):
    import gzip
    from test_eventbridge import rule,event as emit_event
    from test_logs_subscriptions import setup,subscribe,put as emit_logs
    from test_scheduler import config
    s=colocated;api=client(s.endpoint,producer)
    table={'events':'eventbridge_deliveries','logs':'logs_subscription_pending','scheduler':'scheduler_deliveries'}[producer]
    if producer=='events':
        rule(api)
        api.put_targets(Rule='orders',Targets=[{'Id':'encrypted','Arn':s.arn,'Input':'"producer-private-record"'}])
        emit=lambda:emit_event(api)
    elif producer=='logs':
        setup(api,'application',('app',));subscribe(api,s.arn)
        emit=lambda:emit_logs(api,'producer-private-record')
    else:
        request=config(target=s.arn)
        request['Target'].update(Input='"producer-private-record"',KinesisParameters={'PartitionKey':'same'})
        api.create_schedule(**request)
        def emit():
            with sqlite3.connect(s.sd) as db:db.execute('UPDATE scheduler_schedules SET due=0')
    # Force another writer to consume the sequence after encryption preparation.
    with cw_delay(s,services,'EncryptKinesisRecords',service='kms',first_only=True) as (entered,release,_):
        emit();assert entered.wait(10)
        put(s,b'concurrent-direct-write')
        release.set()
    delivered=until(lambda: values if len(values:=records(s))==2 else None)
    assert delivered[0]['Data']==b'concurrent-direct-write'
    payload=delivered[1]['Data']
    if producer=='logs':assert json.loads(gzip.decompress(payload))['logEvents'][0]['message']=='producer-private-record'
    else:assert payload==b'"producer-private-record"'
    with sqlite3.connect(s.sd) as db:
        assert db.execute(f'SELECT count(*) FROM {table}').fetchone()[0]==0
        db.execute(f"CREATE TRIGGER refuse_ack BEFORE DELETE ON {table} BEGIN SELECT RAISE(ABORT,'encrypted producer ack failure'); END")
    with cw_delay(s,services,'EncryptKinesisRecords',service='kms',first_only=True) as (entered,release,_):
        emit();assert entered.wait(10);release.set()
    # Observe the failed transaction, not merely a window before delivery starts.
    def attempted():
        with sqlite3.connect(s.sd) as db:
            return db.execute(f'SELECT count(*) FROM {table} WHERE attempts>0').fetchone()[0] or 'encrypted producer ack failure' in (s.root/'server.log').read_text()
    until(attempted)
    assert len(records(s))==2
    with sqlite3.connect(s.sd) as db:
        db.execute('DROP TRIGGER refuse_ack')
        db.execute(f'UPDATE {table} SET available=0')
    assert len(until(lambda: values if len(values:=records(s))==3 else None))==3
    with sqlite3.connect(s.sd) as db:
        assert db.execute(f'SELECT count(*) FROM {table}').fetchone()[0]==0
        assert db.execute('SELECT count(*) FROM kinesis_records WHERE kms_remote=1').fetchone()[0]==3
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='kms_keys'").fetchall()


def test_colocated_firehose_reads_remote_encryption_after_key_recovery(colocated):
    from test_firehose_kinesis import sourced,wait_sql
    from test_firehose import objects
    s=colocated;s3=client(s.endpoint,'s3');firehose=client(s.endpoint,'firehose')
    s3.create_bucket(Bucket='encrypted-output');sourced(firehose,'encrypted-output',s.arn,interval=0)
    with sqlite3.connect(s.sd) as db:db.execute('UPDATE firehose_kinesis_sources SET next_poll=9999999999')
    seq=put(s,b'colocated-firehose-private-record')['SequenceNumber']
    s.kms.disable_key(KeyId=s.key)
    with sqlite3.connect(s.sd) as db:db.execute('UPDATE firehose_kinesis_sources SET next_poll=0')
    wait_sql(s.sd,"SELECT count(*) FROM firehose_kinesis_sources WHERE last_error LIKE '%disabled%'",1)
    with sqlite3.connect(s.sd) as db:assert db.execute('SELECT after_seq FROM firehose_kinesis_sources').fetchone()[0]==0
    s.kms.enable_key(KeyId=s.key)
    obj,=objects(s3,'encrypted-output')
    assert s3.get_object(Bucket='encrypted-output',Key=obj['Key'])['Body'].read()==b'colocated-firehose-private-record'
    wait_sql(s.sd,'SELECT after_seq FROM firehose_kinesis_sources',int(seq))


@pytest.mark.parametrize('enhanced',[False,True])
def test_colocated_lambda_reads_remote_encryption_before_filter(colocated,enhanced):
    from test_lambda_native import native_create
    from test_lambda_kinesis import SOURCE,settled
    from test_lambda_sqs import receive
    s=colocated;sqs=client(s.endpoint,'sqs');lam=client(s.endpoint,'lambda')
    audit=sqs.create_queue(QueueName='audit')['QueueUrl']
    native_create(lam,'worker',SOURCE,Environment={'Variables':{'AUDIT':audit,'AWS_ENDPOINT_URL_SQS':s.endpoint}})
    source=register(s.api,s.arn)['ConsumerARN'] if enhanced else s.arn
    mapping=lam.create_event_source_mapping(FunctionName='worker',EventSourceArn=source,StartingPosition='TRIM_HORIZON',Enabled=False,
        FilterCriteria={'Filters':[{'Pattern':json.dumps({'data':{'route':['keep']}})}]})['UUID']
    put(s,b'{"route":"skip"}')
    payload=b'{"route":"keep","secret":"colocated-lambda"}';seq=put(s,payload)['SequenceNumber']
    s.kms.disable_key(KeyId=s.key);lam.update_event_source_mapping(UUID=mapping,Enabled=True)
    until(lambda:'disabled' in lam.get_event_source_mapping(UUID=mapping)['LastProcessingResult'].lower())
    with sqlite3.connect(s.sd) as db:assert db.execute('SELECT checkpoint,filter_checkpoint FROM lambda_stream_shards WHERE mapping=?',[mapping]).fetchall()==[(0,0)]
    s.kms.enable_key(KeyId=s.key)
    batch=receive(sqs,audit)['records'];assert len(batch)==1
    assert base64.b64decode(batch[0]['kinesis']['data'])==payload
    settled(s.sd,mapping,seq)


def test_remote_key_ownership_survives_adding_local_kms(colocated,emulator):
    binary=os.environ.get('AWS_MOCK_KINESIS_FULL_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_KINESIS_FULL_BINARY to a combined executable with KMS')
    s=colocated;put(s,b'before-upgrade')
    s.sp.terminate();s.sp.wait(timeout=15)
    process,endpoint,_=emulator(executable=binary)
    local=client(endpoint,'kms')
    # A local managed alias must not replace the previously selected owner.
    local.describe_key(KeyId='alias/aws/kinesis')
    assert records(s)[0]['Data']==b'before-upgrade'
    s.api.start_stream_encryption(StreamName='events',EncryptionType='KMS',KeyId='alias/aws/kinesis')
    put(s,b'after-upgrade')
    with sqlite3.connect(s.sd) as db:
        assert db.execute('SELECT kms_remote FROM kinesis_streams').fetchall()==[(1,)]
        key=db.execute('SELECT kms_key FROM kinesis_records ORDER BY seq DESC LIMIT 1').fetchone()[0]
        assert not db.execute("SELECT 1 FROM kms_keys WHERE json_extract(metadata,'$.Arn')=?",[key]).fetchall()
    assert key==s.kms.describe_key(KeyId='alias/aws/kinesis')['KeyMetadata']['Arn']
    s.kms.disable_key(KeyId=s.key)
    with pytest.raises(ClientError,match='KMSDisabledException'):records(s)
    s.kms.enable_key(KeyId=s.key)
    assert [r['Data'] for r in records(s)]==[b'before-upgrade',b'after-upgrade']



def test_read_limit_does_not_decrypt_next_records_key(encrypted):
    s=encrypted;first=put(s,b'first-key')
    other=s.kms.create_key()['KeyMetadata']['Arn']
    s.api.start_stream_encryption(StreamName='events',EncryptionType='KMS',KeyId=other)
    put(s,b'second-key');s.kms.disable_key(KeyId=other)
    saved=iterator(s.api,first['ShardId'])
    page=s.api.get_records(ShardIterator=saved,Limit=1)
    assert [r['Data'] for r in page['Records']]==[b'first-key']
    with pytest.raises(ClientError,match='KMSDisabledException'):
        s.api.get_records(ShardIterator=page['NextShardIterator'],Limit=1)
    s.kms.enable_key(KeyId=other)
    assert s.api.get_records(ShardIterator=page['NextShardIterator'],Limit=1)['Records'][0]['Data']==b'second-key'


@pytest.mark.parametrize('mutation',['partition','replace'])
def test_delayed_read_rechecks_authenticated_context_and_source_identity(encrypted,services,mutation):
    s=encrypted;put(s,b'never-return-stale-plaintext')
    with cw_delay(s,services,'DecryptKinesisRecords',service='kms',first_only=True) as (entered,release,_):
        with ThreadPoolExecutor(max_workers=1) as pool:
            delayed=pool.submit(records,s);assert entered.wait(10)
            if mutation=='partition':
                with sqlite3.connect(s.sd) as db:db.execute("UPDATE kinesis_records SET partition_key='tampered'")
            else:
                s.api.delete_stream(StreamName='events');create(s.api,count=1)
            release.set()
            with pytest.raises(ClientError):delayed.result(timeout=15)


def test_key_outage_preserves_records_and_recovers_without_discovery(encrypted,services):
    from test_service_discovery import publish
    s=encrypted;put(s,b'preserved')
    s.kp.kill();s.kp.wait(timeout=10)
    with pytest.raises(ClientError):put(s,b'uncommitted')
    with pytest.raises(ClientError):records(s)
    assert s.api.describe_stream_summary(StreamName='events')['StreamDescriptionSummary']['EncryptionType']=='KMS'
    services('kms')
    assert [r['Data'] for r in records(s)]==[b'preserved']
    publish(s.root,{})
    with pytest.raises(ClientError,match='ServiceDisabled'):records(s)
    publish(s.root,services.endpoints)
    put(s,b'recovered')
    assert [r['Data'] for r in records(s)]==[b'preserved',b'recovered']


def test_encrypted_ten_thousand_record_read_and_large_cbor(encrypted):
    from test_kinesis_cbor import call
    s=encrypted
    for batch in range(20):
        s.api.put_records(StreamName='events',Records=[{'PartitionKey':'same','Data':str(batch*500+i).encode()} for i in range(500)])
    result=records(s)
    assert [r['Data'] for r in result]==[str(i).encode() for i in range(10000)]
    s.api.update_max_record_size(StreamARN=s.arn,MaxRecordSizeInKiB=10240)
    large=b'x'*(10*1024*1024-4)
    status,written=call(s.api.meta.endpoint_url,'PutRecord',StreamName='events',PartitionKey='same',Data=large)
    assert status==200,written
    token=iterator(s.api,written['ShardId'],'AT_SEQUENCE_NUMBER',StartingSequenceNumber=written['SequenceNumber'])
    status,page=call(s.api.meta.endpoint_url,'GetRecords',ShardIterator=token)
    assert status==200 and page['Records'][0]['Data']==large


@pytest.mark.parametrize('separate',[False,True])
def test_firehose_decrypts_full_ten_megabyte_source_page(request,services,separate):
    from test_firehose_kinesis import sourced,wait_sql,contents
    from test_firehose import update
    s=request.getfixturevalue('encrypted' if separate else 'colocated')
    if separate:
        _,se,_=services('s3');_,fe,database=services('firehose')
    else:se=fe=s.endpoint;database=s.sd
    s3=client(se,'s3');firehose=client(fe,'firehose')
    s3.create_bucket(Bucket='large-output');sourced(firehose,'large-output',s.arn,interval=900)
    update(firehose,BufferingHints={'IntervalInSeconds':900,'SizeInMBs':128})
    with sqlite3.connect(database) as db:db.execute('UPDATE firehose_kinesis_sources SET next_poll=9999999999')
    payload=b'x'*(900*1024)
    for _ in range(10):seq=put(s,payload)['SequenceNumber']
    with sqlite3.connect(database) as db:db.execute('UPDATE firehose_kinesis_sources SET next_poll=0')
    wait_sql(database,'SELECT after_seq FROM firehose_kinesis_sources',int(seq))
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*),sum(length(data)) FROM firehose_records').fetchone()==(10,len(payload)*10)
    update(firehose,BufferingHints={'IntervalInSeconds':0})
    wait_sql(database,'SELECT count(*) FROM firehose_records',0)
    assert b''.join(contents(s3,'large-output'))==payload*10



def test_local_key_ownership_survives_module_removal_with_discovery(services,emulator,tmp_path):
    full=os.environ.get('AWS_MOCK_KINESIS_FULL_BINARY');reduced=os.environ.get('AWS_MOCK_KINESIS_CONSUMERS_BINARY')
    if not full or not reduced:pytest.skip('Set full and reduced Kinesis executables')
    _,ke,_=services('kms');remote=client(ke,'kms');before=remote.list_keys()['Keys']
    process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=full)
    api=client(endpoint,'kinesis');local=client(endpoint,'kms');create(api,count=1)
    key=local.create_key()['KeyMetadata']['Arn']
    api.start_stream_encryption(StreamName='events',EncryptionType='KMS',KeyId=key)
    s=SimpleNamespace(api=api);put(s,b'local-key-owned')
    process.terminate();process.wait(timeout=15);process,_,_=emulator(executable=reduced)
    with pytest.raises(ClientError,match='NotImplemented'):records(s)
    with pytest.raises(ClientError,match='NotImplemented'):put(s,b'cannot-move')
    with pytest.raises(ClientError,match='NotImplemented'):
        api.start_stream_encryption(StreamName='events',EncryptionType='KMS',KeyId='alias/aws/kinesis')
    assert remote.list_keys()['Keys']==before
    process.terminate();process.wait(timeout=15);emulator(executable=full)
    assert records(s)[0]['Data']==b'local-key-owned'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT kms_remote FROM kinesis_records').fetchall()==[(0,)]
        assert db.execute('SELECT kms_remote FROM kinesis_streams').fetchall()==[(0,)]


def test_remote_configuration_rejects_foreign_unusable_keys_atomically(encrypted):
    s=encrypted;put(s,b'original')
    signing=s.kms.create_key(KeySpec='ECC_NIST_P256',KeyUsage='SIGN_VERIFY')['KeyMetadata']['Arn']
    for other in [client(s.kms.meta.endpoint_url,'kms',account='111111111111'),client(s.kms.meta.endpoint_url,'kms',region='eu-west-1')]:
        key=other.create_key()['KeyMetadata']['Arn']
        with pytest.raises(ClientError,match='KMSNotFoundException'):
            s.api.start_stream_encryption(StreamName='events',EncryptionType='KMS',KeyId=key)
    with pytest.raises(ClientError,match='KMSInvalidStateException'):
        s.api.start_stream_encryption(StreamName='events',EncryptionType='KMS',KeyId=signing)
    s.kms.schedule_key_deletion(KeyId=s.key,PendingWindowInDays=7)
    with pytest.raises(ClientError,match='KMSInvalidStateException'):put(s,b'blocked')
    with pytest.raises(ClientError,match='KMSInvalidStateException'):records(s)
    s.api.stop_stream_encryption(StreamName='events',EncryptionType='KMS',KeyId=s.key)
    put(s,b'plaintext')
    s.kms.cancel_key_deletion(KeyId=s.key);s.kms.enable_key(KeyId=s.key)
    assert [r['Data'] for r in records(s)]==[b'original',b'plaintext']



def test_enhanced_fan_out_does_not_fail_for_key_beyond_first_page(encrypted):
    s=encrypted;consumer=register(s.api,s.arn)
    first=put(s,b'x'*(900*1024));put(s,b'y'*(900*1024))
    other=s.kms.create_key()['KeyMetadata']['Arn']
    s.api.start_stream_encryption(StreamName='events',EncryptionType='KMS',KeyId=other)
    put(s,b'later-disabled-key');s.kms.disable_key(KeyId=other)
    stream,reader=subscription(s.api,consumer,first['ShardId'])
    try:
        page=event(reader)
        assert [r['Data'] for r in page['Records']]==[b'x'*(900*1024)]
        with pytest.raises(EventStreamError,match='KMSDisabledException'):event(reader)
    finally:stream.close()


def test_issued_credentials_resolve_before_remote_key_access(services):
    from test_discovered_credentials import issuer,api as authenticated,ACCOUNT
    from test_kinesis_cbor import call
    _,iam,_,_,credentials=issuer(services)
    _,ke,_=services('kms');kms=client(ke,'kms',account=ACCOUNT)
    _,se,_=services('kinesis');api=authenticated('kinesis',se,credentials)
    key=kms.create_key()['KeyMetadata']['Arn'];create(api,count=1)
    api.start_stream_encryption(StreamName='events',EncryptionType='KMS',KeyId=key)
    s=SimpleNamespace(api=api);put(s,b'issued-identity-private-record')
    assert records(s)[0]['Data']==b'issued-identity-private-record'
    iam.update_access_key(UserName='developer',AccessKeyId=credentials['AccessKeyId'],Status='Inactive')
    with pytest.raises(ClientError,match='InvalidClientTokenId'):records(s)
    status,error=call(se,'ListStreams',account=credentials['AccessKeyId'])
    assert status==403 and error['__type']=='InvalidClientTokenId'
    iam.update_access_key(UserName='developer',AccessKeyId=credentials['AccessKeyId'],Status='Active')
    assert records(s)[0]['Data']==b'issued-identity-private-record'
