"""Logs subscriptions use independent destinations and persistent source queues."""
from concurrent.futures import ThreadPoolExecutor
import gzip
import json
import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError

from test_discovered_logs import services, until, events
from test_firehose_discovered_s3 import rows
from test_logs import setup
from test_logs_subscriptions import subscribe, put, records, create_stream
from test_sns import client
from test_service_discovery import publish
from test_secretsmanager_discovered_writes import delayed_kms
from test_firehose import create as create_firehose, objects
from test_lambda_runtime import deployment


def pending(db):return rows(db,'SELECT id,attempts,last_error FROM logs_subscription_pending ORDER BY id')
def resume(db):
    with sqlite3.connect(db) as sql:sql.execute('UPDATE logs_subscription_pending SET available=0')

def kinesis_stack(services):
    target,endpoint,kdb=services('kinesis');api=client(endpoint,'kinesis')
    arn=create_stream(api,'destination',count=1)['StreamARN']
    source,endpoint,db=services('logs');logs=client(endpoint,'logs');setup(logs,'application',('app','other'))
    subscribe(logs,arn)
    return source,target,logs,api,db,kdb,arn

def decoded(api,count=1,name='destination'):
    return [json.loads(gzip.decompress(v['Data'])) for v in records(api,name,count)]


def test_independent_filtered_payloads_scope_quota_and_restarts(services):
    source,target,logs,api,db,_,arn=kinesis_stack(services)
    subscribe(logs,arn,pattern='{ $.level = "ERROR" }')
    message='{"level":"ERROR","text":"界\\n\\\""}'
    put(logs,'{"level":"INFO"}',message)
    payload,=decoded(api)
    stored=logs.filter_log_events(logGroupName='application',filterPattern='{ $.level = "ERROR" }')['events']
    assert payload['logEvents']==[{'id':v['eventId'],'timestamp':v['timestamp'],'message':v['message']} for v in stored]
    assert payload['owner']=='000000000000' and payload['subscriptionFilters']==['filtered']
    assert not rows(db,"SELECT 1 FROM sqlite_master WHERE name IN ('kinesis_streams','lambda_functions','firehose_streams')")
    original=logs.describe_subscription_filters(logGroupName='application')['subscriptionFilters']
    for invalid in [arn+'missing',arn.replace('us-east-1','eu-west-1'),arn.replace('000000000000','111122223333')]:
        with pytest.raises(ClientError):subscribe(logs,invalid)
    assert logs.describe_subscription_filters(logGroupName='application')['subscriptionFilters']==original
    for i in range(4):subscribe(logs,arn,name='extra'+str(i),pattern='NO_MATCH')
    with pytest.raises(ClientError,match='LimitExceeded'):subscribe(logs,arn,name='too-many')
    source.kill();source.wait(timeout=10);target.kill();target.wait(timeout=10)
    services('kinesis');services('logs')
    put(logs,message)
    assert [v['logEvents'][0]['message'] for v in decoded(api,2)]==[message,message]
    until(lambda:not pending(db))


def test_outages_missing_discovery_and_admission_rollback(services,tmp_path):
    source,target,logs,api,db,kdb,arn=kinesis_stack(services)
    publish(tmp_path,{'logs':logs.meta.endpoint_url})
    put(logs,'first');put(logs,'second')
    until(lambda:pending(db) and pending(db)[0][2])
    assert rows(db,'SELECT disabled_until FROM logs_subscription_filters')==[(0,)]
    with sqlite3.connect(kdb) as sql:sql.execute("CREATE TRIGGER refuse BEFORE INSERT ON kinesis_records BEGIN SELECT RAISE(ABORT,'unavailable'); END")
    publish(tmp_path,services.endpoints);resume(db)
    until(lambda:pending(db)[0][1]>=2)
    assert rows(kdb,'SELECT count(*) FROM kinesis_records')==[(0,)]
    source.kill();source.wait(timeout=10);target.kill();target.wait(timeout=10)
    services('logs',discovery=False);put(logs,'third')
    assert len(pending(db))==3
    with sqlite3.connect(kdb) as sql:sql.execute('DROP TRIGGER refuse')
    services.stop();services('kinesis');services('logs');resume(db)
    assert [v['logEvents'][0]['message'] for v in decoded(api,3)]==['first','second','third']
    until(lambda:not pending(db))


def test_ingress_failure_and_lost_ack_replay(services):
    source,_,logs,api,db,_,_=kinesis_stack(services)
    with sqlite3.connect(db) as sql:sql.execute("CREATE TRIGGER refuse BEFORE INSERT ON logs_subscription_pending BEGIN SELECT RAISE(ABORT,'ingestion'); END")
    with pytest.raises(ClientError):put(logs,'rolled back')
    assert logs.filter_log_events(logGroupName='application')['events']==[]
    with sqlite3.connect(db) as sql:
        sql.execute('DROP TRIGGER refuse')
        sql.execute("CREATE TRIGGER refuse BEFORE DELETE ON logs_subscription_pending BEGIN SELECT RAISE(ABORT,'acknowledgement'); END")
    put(logs,'replay 界')
    first,=decoded(api);until(lambda:pending(db)[0][1]>0)
    source.kill();source.wait(timeout=10)
    with sqlite3.connect(db) as sql:sql.execute('DROP TRIGGER refuse')
    services('logs');resume(db)
    assert decoded(api,2)==[first,first]
    until(lambda:not pending(db))


@pytest.mark.parametrize('change',['update','recreate','group'])
def test_validation_rechecks_identity_without_locking_logs(services,tmp_path,change):
    _,_,logs,api,db,_,arn=kinesis_stack(services)
    with delayed_kms(services,tmp_path,api.meta.endpoint_url,action='DescribeStreamSummary',service='kinesis') as (accepted,release), ThreadPoolExecutor() as pool:
        request=pool.submit(subscribe,logs,arn,pattern='stale')
        assert accepted.wait(5)
        if change=='group':logs.delete_log_group(logGroupName='application');setup(logs,'application')
        elif change=='recreate':logs.delete_subscription_filter(logGroupName='application',filterName='filtered')
        subscribe(logs,arn,pattern='current')
        logs.tag_log_group(logGroupName='application',tags={'parallel':'kept'})
        release.set()
        with pytest.raises(ClientError,match='OperationAbortedException'):request.result()
    assert logs.describe_subscription_filters(logGroupName='application')['subscriptionFilters'][0]['filterPattern']=='current'
    assert logs.list_tags_log_group(logGroupName='application')['tags']=={'parallel':'kept'}


@pytest.mark.parametrize('change',['update','recreate'])
def test_old_failure_cannot_suspend_new_filter(services,tmp_path,change):
    _,_,logs,api,db,_,arn=kinesis_stack(services)
    api.delete_stream(StreamName='destination')
    with delayed_kms(services,tmp_path,api.meta.endpoint_url,action='PutRecord',service='kinesis') as (accepted,release):
        put(logs,'old error');assert accepted.wait(5)
        create_stream(api,'destination',count=1)
        if change=='recreate':logs.delete_subscription_filter(logGroupName='application',filterName='filtered')
        subscribe(logs,arn);put(logs,'new revision')
        release.set()
    assert [v['logEvents'][0]['message'] for v in decoded(api)]==['new revision']
    until(lambda:not pending(db))
    assert rows(db,'SELECT disabled_until FROM logs_subscription_filters')==[(0,)]


def test_missing_destination_suspends_and_expiry_deletion_keep_source_logs(services,tmp_path):
    _,_,logs,api,db,_,arn=kinesis_stack(services)
    api.delete_stream(StreamName='destination');put(logs,'missing')
    until(lambda:rows(db,'SELECT disabled_until>0 FROM logs_subscription_filters')==[(1,)])
    put(logs,'suspended')
    assert pending(db)==[]
    create_stream(api,'destination',count=1);subscribe(logs,arn)
    publish(tmp_path,{'logs':logs.meta.endpoint_url});put(logs,'expires')
    with sqlite3.connect(db) as sql:sql.execute('UPDATE logs_subscription_pending SET created=created-86400001')
    until(lambda:not pending(db))
    put(logs,'deleted');logs.delete_subscription_filter(logGroupName='application',filterName='filtered')
    assert pending(db)==[]
    assert len(logs.filter_log_events(logGroupName='application')['events'])==4


def test_firehose_delivers_gzip_to_independent_s3(services):
    _,endpoint,_=services('s3');s3=client(endpoint,'s3');s3.create_bucket(Bucket='log-subscriptions')
    _,endpoint,_=services('firehose');api=client(endpoint,'firehose')
    arn=create_firehose(api,'log-subscriptions',BufferingHints={'SizeInMBs':1,'IntervalInSeconds':0})['DeliveryStreamARN']
    _,endpoint,db=services('logs');logs=client(endpoint,'logs');setup(logs,'application');subscribe(logs,arn)
    put(logs,'binary \\0 界','second')
    item,=objects(s3,'log-subscriptions')
    envelope=json.loads(gzip.decompress(s3.get_object(Bucket='log-subscriptions',Key=item['Key'])['Body'].read()))
    assert [v['message'] for v in envelope['logEvents']]==['binary \\0 界','second']
    until(lambda:not pending(db))


SOURCE='''import base64,gzip,json
def handler(event,context):
 if event.get('inspect'): return True
 payload=json.loads(gzip.decompress(base64.b64decode(event['awslogs']['data'])))
 print('CAPTURED '+json.dumps(payload),flush=True)
 return context.function_version
'''


def test_native_lambda_alias_recursion_provenance_and_restart(services,tmp_path):
    _,endpoint,db=services('logs');logs=client(endpoint,'logs');setup(logs,'application')
    target,endpoint,ldb=services('lambda','--docker','/does-not-exist');api=client(endpoint,'lambda')
    f=api.create_function(FunctionName='processor',Runtime='python3.12',Handler='app.handler',Timeout=5,MemorySize=128,Role='arn:aws:iam::000000000000:role/function',Code={'ZipFile':deployment(SOURCE)},Publish=True,LoggingConfig={'LogGroup':'application'})
    arn=api.create_alias(FunctionName='processor',Name='live',FunctionVersion=f['Version'])['AliasArn']
    subscribe(logs,arn)
    # A caller-created stream that resembles a Lambda stream is still ordinary input.
    logs.create_log_stream(logGroupName='application',logStreamName='processor[manual]')
    put(logs,'manual stream',stream='processor[manual]')
    def captured():return [json.loads(v['message'].split('CAPTURED ',1)[1]) for v in events(logs,'application') if v['message'].startswith('CAPTURED ')]
    first,=until(captured)
    assert first['logStream']=='processor[manual]'
    until(lambda:not pending(db) and rows(ldb,'SELECT count(*) FROM lambda_events')==[(0,)])
    provenance=rows(ldb,'SELECT log_group,log_stream FROM lambda_log_provenance')
    assert provenance and provenance[0][1]!='processor[manual]'
    # Queue actual processor output while Lambda is unreachable, then remove its runtimes.
    publish(tmp_path,{'logs':logs.meta.endpoint_url});put(logs,'queued own output',stream=provenance[0][1])
    target.terminate();target.wait(timeout=15)
    assert rows(ldb,'SELECT count(*) FROM lambda_native_log_sources')==[(0,)]
    services('lambda','--docker','/does-not-exist');resume(db)
    until(lambda:not pending(db));time.sleep(1)
    assert captured()==[first]
    put(logs,'after restart')
    result=until(lambda:captured() if len(captured())==2 else None)
    assert result[1]['logEvents'][0]['message']=='after restart'
    until(lambda:not pending(db) and rows(ldb,'SELECT count(*) FROM lambda_events')==[(0,)])
    api.delete_function(FunctionName='processor')


def test_remote_binding_survives_adding_local_modules(emulator,services,tmp_path):
    full=os.environ.get('AWS_MOCK_LOGS_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_LOGS_FULL_BINARY')
    _,endpoint,_=services('kinesis');remote=client(endpoint,'kinesis');arn=create_stream(remote,'destination',count=1)['StreamARN']
    process,endpoint,db=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_LOGS_BINARY'])
    logs=client(endpoint,'logs');setup(logs,'application');subscribe(logs,arn)
    publish(tmp_path,{})
    put(logs,'before upgrade');until(lambda:pending(db) and pending(db)[0][1]>0)
    process.kill();process.wait(timeout=10)
    emulator(executable=full)
    local=client(endpoint,'kinesis');create_stream(local,'destination',count=1)
    publish(tmp_path,services.endpoints);resume(db)
    subscribe(logs,arn);put(logs,'after upgrade')
    assert [v['logEvents'][0]['message'] for v in decoded(remote,2)]==['before upgrade','after upgrade']
    assert rows(db,'SELECT count(*) FROM kinesis_records')==[(0,)]
    assert rows(db,'SELECT remote FROM logs_subscription_filters')==[(1,)]


def test_legacy_local_queue_survives_upgrade_and_module_removal(emulator,services,tmp_path):
    legacy=os.environ.get('AWS_MOCK_LOGS_LEGACY_BINARY');full=os.environ.get('AWS_MOCK_LOGS_FULL_BINARY')
    if not legacy or not full:pytest.skip('Set full and legacy Logs executables')
    _,endpoint,kdb=services('kinesis');remote=client(endpoint,'kinesis');create_stream(remote,'destination',count=1)
    process,endpoint,db=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=legacy)
    logs,local=[client(endpoint,v) for v in ['logs','kinesis']];setup(logs,'application')
    arn=create_stream(local,'destination',count=1)['StreamARN'];subscribe(logs,arn)
    with sqlite3.connect(db) as sql:sql.execute("CREATE TRIGGER refuse BEFORE DELETE ON logs_subscription_pending BEGIN SELECT RAISE(ABORT,'hold legacy'); END")
    put(logs,'legacy');until(lambda:pending(db) and pending(db)[0][1]>0)
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(db) as sql:sql.execute('DROP TRIGGER refuse')
    process,_,_=emulator(executable=os.environ['AWS_MOCK_LOGS_BINARY']);resume(db)
    put(logs,'module omitted')
    until(lambda:'kinesis module' in (pending(db)[0][2] or ''))
    with pytest.raises(ClientError,match='kinesis module'):subscribe(logs,arn)
    assert rows(kdb,'SELECT count(*) FROM kinesis_records')==[(0,)]
    assert rows(db,'SELECT remote FROM logs_subscription_filters')==[(0,)]
    process.kill();process.wait(timeout=10);emulator(executable=full);resume(db)
    assert [v['logEvents'][0]['message'] for v in decoded(local,2)]==['legacy','module omitted']
    assert rows(kdb,'SELECT count(*) FROM kinesis_records')==[(0,)]


def test_pending_payload_keeps_destination_across_filter_update(services,tmp_path):
    _,_,logs,api,db,_,arn=kinesis_stack(services)
    new=create_stream(api,'new-destination',count=1)['StreamARN']
    publish(tmp_path,{'logs':logs.meta.endpoint_url});put(logs,'old destination')
    until(lambda:pending(db) and pending(db)[0][1]>0)
    publish(tmp_path,services.endpoints);subscribe(logs,new);put(logs,'new destination')
    assert decoded(api,name='new-destination')[0]['logEvents'][0]['message']=='new destination'
    resume(db)
    assert decoded(api)[0]['logEvents'][0]['message']=='old destination'
    until(lambda:not pending(db))
