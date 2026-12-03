"""Pipes execution logs survive independent delivery, configuration changes and restarts."""
import json
import os
import sqlite3
import subprocess
import time
from types import SimpleNamespace

import pytest
import requests
from botocore.exceptions import ClientError

from test_discovered_logs import services
from test_pipes import client, queue, create, receive, until, ROLE
from test_logs_cli import cli
from test_service_discovery import publish


@pytest.fixture
def pipeline(services,tmp_path):
    lp,endpoint,_=services('logs');logs=client(endpoint,'logs')
    process,endpoint,database=services('pipes');api=client(endpoint)
    _,endpoint,_=services('sqs');sqs=client(endpoint,'sqs')
    source,arn=queue(sqs,'source');target,target_arn=queue(sqs,'target')
    return SimpleNamespace(log_process=lp,logs=logs,process=process,api=api,database=database,sqs=sqs,
        source=source,arn=arn,target=target,target_arn=target_arn,root=tmp_path)


def group(logs,name):
    logs.create_log_group(logGroupName=name)
    return logs.describe_log_groups(logGroupNamePrefix=name)['logGroups'][0]['arn']


def config(arn,level='TRACE',data=False):
    return {'CloudwatchLogsLogDestination':{'LogGroupArn':arn},'Level':level,'IncludeExecutionData':['ALL'] if data else []}


def records(logs,name):
    try:return [json.loads(event['message']) for page in logs.get_paginator('filter_log_events').paginate(logGroupName=name) for event in page['events']]
    except ClientError as error:
        if error.response['Error']['Code']=='ResourceNotFoundException':return []
        raise


def logged(logs,name,count=1,terminal='ExecutionSucceeded'):
    def ready():
        rows=records(logs,name)
        return rows if sum(row['messageType']==terminal for row in rows)>=count else None
    return until(ready)


def pending(database):
    with sqlite3.connect(database) as db:return db.execute('SELECT count(*) FROM pipe_log_events').fetchone()[0]


def send(s,value):
    s.sqs.send_message(QueueUrl=s.source,MessageBody=value)


def test_default_capture_cli_redaction_filtering_and_group_recreation(pipeline):
    s=pipeline;name='/aws/vendedlogs/pipes/pipe'
    create(s.api,s.arn,s.target_arn,SourceParameters={'FilterCriteria':{'Filters':[{'Pattern':'{"body":{"kind":["keep"]}}'}]}})
    send(s,'{"kind":"drop"}');time.sleep(.4)
    assert not records(s.logs,name)
    send(s,'{"kind":"keep","private":"default payload stays private"}')
    receive(s.sqs,s.target)
    rows=logged(s.logs,name)
    assert [r['messageType'] for r in rows]==['ExecutionStarted','TargetStageEntered','TargetStageSucceeded','ExecutionSucceeded']
    assert len({r['executionId'] for r in rows})==1
    assert all(r['resourceArn'].endswith(':pipe/pipe') and r['logLevel']=='INFO' and r['error'] is None and r['truncatedFields'] is None for r in rows)
    assert all(not {'payload','awsRequest','awsResponse'} & r.keys() for r in rows)
    assert 'LogConfiguration' not in s.api.describe_pipe(Name='pipe')
    assert 'ExecutionSucceeded' in cli(s.logs.meta.endpoint_url,'logs','tail',name,'--since','1h')
    until(lambda:pending(s.database)==0)
    assert b'default payload stays private' not in s.database.read_bytes()
    with sqlite3.connect(s.database) as db:assert not db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'logs_%'").fetchall()
    s.logs.delete_log_group(logGroupName=name)
    send(s,'{"kind":"keep"}');receive(s.sqs,s.target);logged(s.logs,name)


@pytest.mark.parametrize('level',['OFF','ERROR','INFO','TRACE'])
def test_levels_and_actual_requests_responses(pipeline,level):
    s=pipeline;arn=group(s.logs,'explicit')
    create(s.api,s.arn,s.target_arn,LogConfiguration=config(arn,level,True),TargetParameters={'InputTemplate':'<$.body>'})
    send(s,'actual payload');assert receive(s.sqs,s.target)[0]['Body']=='actual payload'
    if level in ['OFF','ERROR']:
        time.sleep(.4);assert records(s.logs,'explicit')==[];assert pending(s.database)==0
    else:
        rows=logged(s.logs,'explicit');types=[r['messageType'] for r in rows]
        assert json.loads(rows[0]['payload'])[0]['body']=='actual payload'
        if level=='TRACE':
            assert types==['ExecutionStarted','TargetStageEntered','TargetTransformationStarted','TargetTransformationSucceeded','TargetInvocationStarted','TargetInvocationSucceeded','TargetStageSucceeded','ExecutionSucceeded']
            invocation=next(r for r in rows if r['messageType']=='TargetInvocationSucceeded')
            assert json.loads(invocation['awsRequest'])=={'QueueUrl':s.target,'MessageBody':'actual payload'}
            assert json.loads(invocation['awsResponse'])['MessageId']
        else:assert types==['ExecutionStarted','TargetStageEntered','TargetStageSucceeded','ExecutionSucceeded']
    assert s.logs.describe_log_groups(logGroupNamePrefix='/aws/vendedlogs/pipes')['logGroups']==[]


def test_error_records_name_failing_service_and_delivery_recovers(pipeline):
    s=pipeline;arn=group(s.logs,'errors')
    create(s.api,s.arn,s.target_arn,LogConfiguration=config(arn,'ERROR'))
    with sqlite3.connect(s.root/'sqs/state.sqlite') as db:
        db.execute("CREATE TRIGGER fail_delivery BEFORE INSERT ON messages WHEN NEW.queue IN (SELECT id FROM queues WHERE name='target') BEGIN SELECT RAISE(ABORT,'target refused'); END")
    send(s,'private failing body')
    rows=logged(s.logs,'errors',terminal='ExecutionFailed')
    assert {r['messageType'] for r in rows}=={'TargetInvocationFailed','TargetStageFailed','ExecutionFailed'}
    invocation=next(r for r in rows if r['messageType']=='TargetInvocationFailed')
    assert invocation['error']['awsService']=='sqs' and invocation['error']['httpStatusCode']>=400
    assert 'private failing body' not in json.dumps(rows)
    with sqlite3.connect(s.root/'sqs/state.sqlite') as db:db.execute('DROP TRIGGER fail_delivery')
    receive(s.sqs,s.target)
    until(lambda:pending(s.database)==0)
    assert not any(r['messageType']=='ExecutionSucceeded' for r in records(s.logs,'errors'))


def test_outage_missing_discovery_restart_and_pipe_deletion_retain_logs(pipeline,services):
    s=pipeline;name='/aws/vendedlogs/pipes/pipe';create(s.api,s.arn,s.target_arn)
    s.log_process.kill();s.log_process.wait(timeout=10)
    send(s,'outage');receive(s.sqs,s.target)
    until(lambda:pending(s.database)==4)
    with sqlite3.connect(s.database) as db:saved=[json.loads(json.loads(r[0])['message']) for r in db.execute('SELECT event FROM pipe_log_events ORDER BY id')]
    s.api.delete_pipe(Name='pipe');s.process.kill();s.process.wait(timeout=10)
    s.process=services('pipes',discovery=False)[0];services('logs')
    time.sleep(.4);assert pending(s.database)==4 and not records(s.logs,name)
    s.process.kill();s.process.wait(timeout=10);s.process=services('pipes')[0]
    assert logged(s.logs,name)==saved;until(lambda:pending(s.database)==0)


def test_explicit_group_is_not_created_or_recreated_and_other_pipes_progress(pipeline):
    s=pipeline;name='caller-owned';arn='arn:aws:logs:us-east-1:000000000000:log-group:'+name
    create(s.api,s.arn,s.target_arn,LogConfiguration=config(arn,'INFO'))
    send(s,'missing group');receive(s.sqs,s.target);until(lambda:pending(s.database)==4)
    assert s.logs.describe_log_groups()['logGroups']==[]
    other_source,other_arn=queue(s.sqs,'other-source')
    create(s.api,other_arn,s.target_arn,name='other')
    s.sqs.send_message(QueueUrl=other_source,MessageBody='other pipe');receive(s.sqs,s.target)
    logged(s.logs,'/aws/vendedlogs/pipes/other')
    group(s.logs,name);logged(s.logs,name);until(lambda:pending(s.database)==0)
    s.logs.delete_log_group(logGroupName=name)
    send(s,'deleted group');receive(s.sqs,s.target);until(lambda:pending(s.database)==4)
    assert not s.logs.describe_log_groups(logGroupNamePrefix=name)['logGroups']
    group(s.logs,name);logged(s.logs,name);until(lambda:pending(s.database)==0)


def test_log_acknowledgement_replay_keeps_execution_identity_without_reinvoking_target(pipeline,services):
    s=pipeline;create(s.api,s.arn,s.target_arn)
    with sqlite3.connect(s.database) as db:db.execute("CREATE TRIGGER fail_log_ack BEFORE DELETE ON pipe_log_events BEGIN SELECT RAISE(ABORT,'log ack failed'); END")
    send(s,'once');receive(s.sqs,s.target)
    rows=logged(s.logs,'/aws/vendedlogs/pipes/pipe');assert pending(s.database)>0
    s.process.kill();s.process.wait(timeout=10)
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER fail_log_ack')
    s.process=services('pipes')[0];until(lambda:pending(s.database)==0)
    replay=records(s.logs,'/aws/vendedlogs/pipes/pipe');assert len(replay)>len(rows)
    assert all(r in rows for r in replay)
    assert not s.sqs.receive_message(QueueUrl=s.target,WaitTimeSeconds=1).get('Messages')


def test_large_unicode_execution_data_is_bounded_and_marks_truncation(pipeline):
    s=pipeline;arn=group(s.logs,'large')
    create(s.api,s.arn,s.target_arn,LogConfiguration=config(arn,'TRACE',True),TargetParameters={'InputTemplate':'<$.body>'})
    value='界"\\\n'*60000;send(s,value);assert receive(s.sqs,s.target)[0]['Body']==value
    logged(s.logs,'large')
    events=s.logs.filter_log_events(logGroupName='large')['events']
    assert all(len(e['message'].encode())<=256*1024 for e in events)
    rows=[json.loads(e['message']) for e in events]
    assert next(r for r in rows if r['messageType']=='ExecutionStarted')['truncatedFields']==['payload']
    assert next(r for r in rows if r['messageType']=='TargetInvocationSucceeded')['truncatedFields']==['awsRequest']
    assert '\ufffd' not in json.dumps(rows,ensure_ascii=False)


def test_logging_configuration_validation_is_atomic(pipeline):
    s=pipeline;s.api=client(s.api.meta.endpoint_url,validation=False);arn=group(s.logs,'validation');original=config(arn,'INFO');create(s.api,s.arn,s.target_arn,LogConfiguration=original)
    invalid=[{'Level':'ALL'}, {'IncludeExecutionData':['BODY']}, {'IncludeExecutionData':['ALL','ALL']},
        config(arn.replace('us-east-1','eu-west-1')),config(arn.replace('000000000000','111111111111')),
        config(arn.replace('arn:aws:','arn:aws-cn:')),config(arn+':log-stream:invalid'),{'CloudwatchLogsLogDestination':{}},
        {'S3LogDestination':{'BucketName':'unsupported'},'Level':'INFO'}]
    for log in invalid:
        with pytest.raises(ClientError,match='ValidationException'):
            s.api.update_pipe(Name='pipe',RoleArn=ROLE,Description='must not commit',LogConfiguration=log)
        response=s.api.describe_pipe(Name='pipe')
        assert response['LogConfiguration']==original and 'Description' not in response
    s.api.update_pipe(Name='pipe',RoleArn=ROLE,LogConfiguration={'Level':'INFO'})
    send(s,'no destination');receive(s.sqs,s.target);time.sleep(.3)
    assert not records(s.logs,'validation') and pending(s.database)==0


def test_admitted_batch_and_queued_logs_keep_original_destination(pipeline,services):
    s=pipeline;old=group(s.logs,'old');new=group(s.logs,'new')
    create(s.api,s.arn,s.target_arn,LogConfiguration=config(old,'INFO'),
        SourceParameters={'SqsQueueParameters':{'BatchSize':2,'MaximumBatchingWindowInSeconds':5}})
    send(s,'admitted')
    def admitted():
        with sqlite3.connect(s.database) as db:return db.execute("SELECT 1 FROM pipe_batches WHERE json_array_length(document,'$.messages')=1").fetchone()
    until(admitted)
    s.log_process.kill();s.log_process.wait(timeout=10)
    s.api.update_pipe(Name='pipe',RoleArn=ROLE,LogConfiguration=config(new,'INFO'))
    send(s,'same batch')
    actual=[]
    until(lambda:len(actual)>=2 or (actual.extend(receive(s.sqs,s.target)) or len(actual)>=2))
    until(lambda:pending(s.database)==4)
    s.process.kill();s.process.wait(timeout=10);s.process=services('pipes')[0];services('logs')
    logged(s.logs,'old');assert not records(s.logs,'new')
    send(s,'new batch one');send(s,'new batch two')
    receive(s.sqs,s.target);logged(s.logs,'new')
    until(lambda:pending(s.database)==0)


def test_native_enrichment_trace_captures_actual_transforms_and_function_response(pipeline,services):
    from test_lambda import deployment
    s=pipeline;arn=group(s.logs,'enriched')
    _,endpoint,_=services('lambda','--docker','/usr/bin/false');functions=client(endpoint,'lambda')
    function=functions.create_function(FunctionName='enrich',Runtime='python3.12',Handler='app.handler',Role=ROLE,
        Code={'ZipFile':deployment('def handler(event,context):\n return [{"value":item["body"]+" enriched"} for item in event]')})['FunctionArn']
    create(s.api,s.arn,s.target_arn,Enrichment=function,LogConfiguration=config(arn,'TRACE',True),TargetParameters={'InputTemplate':'<$.value>'})
    send(s,'original');assert receive(s.sqs,s.target)[0]['Body']=='original enriched'
    rows=logged(s.logs,'enriched');types=[r['messageType'] for r in rows]
    assert types==['ExecutionStarted','EnrichmentStageEntered','EnrichmentTransformationStarted','EnrichmentTransformationSucceeded',
        'EnrichmentInvocationStarted','EnrichmentInvocationSucceeded','EnrichmentStageSucceeded','TargetStageEntered',
        'TargetTransformationStarted','TargetTransformationSucceeded','TargetInvocationStarted','TargetInvocationSucceeded','TargetStageSucceeded','ExecutionSucceeded']
    invocation=next(r for r in rows if r['messageType']=='EnrichmentInvocationSucceeded')
    request=json.loads(invocation['awsRequest'])
    assert request['FunctionName']==function and json.loads(request['Payload'])[0]['body']=='original'
    assert json.loads(invocation['awsResponse'])==[{'value':'original enriched'}]
    assert next(r for r in rows if r['messageType']=='TargetTransformationSucceeded')['payload']=='original enriched'


@pytest.mark.parametrize('mode',['lambda_target','lambda_enrichment','states','events'])
def test_http_success_with_failed_execution_emits_failure_records(pipeline,services,mode):
    from test_lambda import deployment
    s=pipeline;arn=group(s.logs,'execution-errors')
    target=s.target_arn;options={};params={};slot='Target'
    service='lambda' if mode.startswith('lambda') else mode
    _,endpoint,_=services(service,*(['--docker','/usr/bin/false'] if service=='lambda' else []))
    api=client(endpoint,'stepfunctions' if service=='states' else service)
    if service=='lambda':
        function=api.create_function(FunctionName='failure',Runtime='python3.12',Handler='app.handler',Role=ROLE,
            Code={'ZipFile':deployment('def handler(event,context):\n raise ValueError("native failure")')})['FunctionArn']
        if mode=='lambda_enrichment':options['Enrichment']=function;slot='Enrichment'
        else:target=function
    elif service=='states':
        target=api.create_state_machine(name='failure',roleArn=ROLE,type='EXPRESS',definition=json.dumps({
            'StartAt':'Fail','States':{'Fail':{'Type':'Fail','Error':'ExpectedFailure','Cause':'native failure'}}}))['stateMachineArn']
        params['StepFunctionStateMachineParameters']={'InvocationType':'REQUEST_RESPONSE'}
    else:
        target=api.create_event_bus(Name='failure')['EventBusArn']
        params['InputTemplate']='not-json'
        params['EventBridgeEventBusParameters']={'Source':'local.pipe'}
    create(s.api,s.arn,target,LogConfiguration=config(arn,'TRACE',True),TargetParameters=params,**options)
    send(s,'failed execution')
    rows=logged(s.logs,'execution-errors',terminal='ExecutionFailed')
    s.api.stop_pipe(Name='pipe')
    execution=next(row['executionId'] for row in rows if row['messageType']=='ExecutionFailed')
    rows=[row for row in rows if row['executionId']==execution]
    invocation=next(row for row in rows if row['messageType']==slot+'InvocationFailed')
    assert invocation['error']['awsService']==service
    assert invocation['error']['httpStatusCode']==200
    assert invocation['error']['requestId']
    assert invocation['error']['details']=='TargetInvocationFailed'
    assert not any(row['messageType'] in [slot+'InvocationSucceeded','ExecutionSucceeded'] for row in rows)
    response=json.loads(invocation['awsResponse'])
    if service=='lambda':assert response['errorType']=='ValueError' and response['errorMessage']=='native failure'
    elif service=='states':assert response['status']=='FAILED' and response['error']=='ExpectedFailure'
    else:assert response['FailedEntryCount']==1 and response['Entries'][0]['ErrorCode']=='MalformedDetail'
    assert any(row['messageType']==slot+'StageFailed' for row in rows)


def test_failed_log_write_preserves_source_messages_before_target_invocation(pipeline):
    s=pipeline;create(s.api,s.arn,s.target_arn)
    with sqlite3.connect(s.database) as db:db.execute("CREATE TRIGGER fail_capture BEFORE INSERT ON pipe_log_events BEGIN SELECT RAISE(ABORT,'capture refused'); END")
    send(s,'preserved')
    until(lambda:s.api.describe_pipe(Name='pipe').get('StateReason'))
    assert not s.sqs.receive_message(QueueUrl=s.target,WaitTimeSeconds=1).get('Messages')
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER fail_capture')
    receive(s.sqs,s.target);logged(s.logs,'/aws/vendedlogs/pipes/pipe')


def test_encrypted_independent_destination_recovers_kms_outage(pipeline,services):
    s=pipeline;_,endpoint,_=services('kms');kms=client(endpoint,'kms')
    key=kms.create_key()['KeyMetadata']['Arn']
    s.logs.create_log_group(logGroupName='encrypted',kmsKeyId=key)
    arn=s.logs.describe_log_groups(logGroupNamePrefix='encrypted')['logGroups'][0]['arn']
    create(s.api,s.arn,s.target_arn,LogConfiguration=config(arn,'TRACE',True))
    kms.disable_key(KeyId=key)
    send(s,'encrypted log payload');receive(s.sqs,s.target);until(lambda:pending(s.database)==8)
    kms.enable_key(KeyId=key);logged(s.logs,'encrypted');until(lambda:pending(s.database)==0)
    assert b'encrypted log payload' not in (s.root/'logs/state.sqlite').read_bytes()


def test_remote_and_local_log_ownership_survive_module_changes(pipeline,services):
    s=pipeline;full=os.environ.get('AWS_MOCK_PIPES_LOGS_BINARY');assert full,'Set AWS_MOCK_PIPES_LOGS_BINARY'
    create(s.api,s.arn,s.target_arn);send(s,'remote');receive(s.sqs,s.target);logged(s.logs,'/aws/vendedlogs/pipes/pipe')
    endpoint=s.api.meta.endpoint_url
    def upgrade():
        s.process.kill();s.process.wait(timeout=10)
        with s.database.with_name('server.log').open('a') as log:
            process=subprocess.Popen([full,'--bind',endpoint.removeprefix('http://'),'--data',str(s.database),'--service-endpoints',str(s.root/'endpoints.json')],stdout=log,stderr=log)
        def ready():
            assert process.poll() is None
            try:return requests.get(endpoint+'/health',timeout=1).status_code==200
            except requests.ConnectionError:return False
        until(ready);return process
    upgraded=upgrade()
    try:
        local=client(endpoint,'logs')
        remote_arn=s.logs.describe_log_groups()['logGroups'][0]['arn']
        # Naming the same default group explicitly must not move its ownership.
        s.api.update_pipe(Name='pipe',RoleArn=ROLE,LogConfiguration=config(remote_arn,'INFO'))
        send(s,'still remote');receive(s.sqs,s.target);logged(s.logs,'/aws/vendedlogs/pipes/pipe',count=2)
        assert local.describe_log_groups()['logGroups']==[]
        local_source,local_arn=queue(s.sqs,'local-source')
        create(s.api,local_arn,s.target_arn,name='local')
        s.sqs.send_message(QueueUrl=local_source,MessageBody='local');receive(s.sqs,s.target)
        logged(local,'/aws/vendedlogs/pipes/local')
        upgraded.kill();upgraded.wait(timeout=10);s.process=services('pipes')[0]
        s.sqs.send_message(QueueUrl=local_source,MessageBody='module absent');receive(s.sqs,s.target)
        until(lambda:pending(s.database)>0)
        assert not records(s.logs,'/aws/vendedlogs/pipes/local')
        upgraded=upgrade();logged(local,'/aws/vendedlogs/pipes/local',count=2);until(lambda:pending(s.database)==0)
        with sqlite3.connect(s.database) as db:
            assert {name:json.loads(binding)['Logs'] for name,binding in db.execute('SELECT name,bindings FROM pipes')}=={'pipe':'remote','local':'local'}
    finally:
        if upgraded.poll() is None:upgraded.terminate();upgraded.wait(timeout=15)


from test_pipes_streams import stream, kind, start as start_stream


def test_independent_stream_execution_logs(stream,services):
    s=stream
    if not s.independent:pytest.skip('Independent stream logging')
    _,endpoint,_=services('logs');logs=client(endpoint,'logs')
    url,target=queue(s.sqs,'stream-target');start_stream(s,target)
    s.write('stream-private-value');receive(s.sqs,url)
    rows=logged(logs,'/aws/vendedlogs/pipes/pipe')
    assert [r['messageType'] for r in rows]==['ExecutionStarted','TargetStageEntered','TargetStageSucceeded','ExecutionSucceeded']
    assert 'stream-private-value' not in json.dumps(rows)
    s.restart();s.write('after restart');receive(s.sqs,url)
    logged(logs,'/aws/vendedlogs/pipes/pipe',count=2)


from test_pipes_kafka import kafka, attach as attach_kafka, send as send_kafka


@pytest.mark.parametrize('kafka',['scram'],indirect=True)
def test_native_kafka_trace_never_includes_source_passwords(kafka,services):
    s=kafka;_,endpoint,_=services('logs');logs=client(endpoint,'logs')
    arn=group(logs,'kafka-executions');url,target=queue(s.sqs,'logged-target')
    create(s.api,s.arn,target,LogConfiguration=config(arn,'TRACE',True),SourceParameters={'ManagedStreamingKafkaParameters':{
        'TopicName':s.topic,'StartingPosition':'TRIM_HORIZON','Credentials':{'SaslScram512Auth':s.secret}}})
    send_kafka(s,b'native authenticated log');receive(s.sqs,url)
    rows=logged(logs,'kafka-executions')
    assert [r['messageType'] for r in rows]==['ExecutionStarted','TargetStageEntered','TargetTransformationStarted','TargetTransformationSucceeded','TargetInvocationStarted','TargetInvocationSucceeded','TargetStageSucceeded','ExecutionSucceeded']
    assert json.loads(rows[0]['payload'])[0]['eventSource']=='aws:kafka'
    assert 'local-scram-password' not in json.dumps(rows)
    until(lambda:pending(s.database)==0)
    for path in [s.database,s.database.with_name(s.database.name+'-wal'),s.database.with_name('server.log')]:
        if path.exists():assert b'local-scram-password' not in path.read_bytes()


def test_partial_target_failure_records_the_successful_prefix(pipeline):
    s=pipeline;s.sqs.set_queue_attributes(QueueUrl=s.target,Attributes={'SqsManagedSseEnabled':'false'})
    with sqlite3.connect(s.root/'sqs/state.sqlite') as db:
        db.execute("CREATE TRIGGER fail_one BEFORE INSERT ON messages WHEN NEW.queue IN (SELECT id FROM queues WHERE name='target') AND NEW.body='retry' BEGIN SELECT RAISE(ABORT,'one target failed'); END")
    for value in ['first','retry','last']:send(s,value)
    create(s.api,s.arn,s.target_arn,SourceParameters={'SqsQueueParameters':{'BatchSize':3}},TargetParameters={'InputTemplate':'<$.body>'})
    assert receive(s.sqs,s.target)[0]['Body']=='first'
    rows=logged(s.logs,'/aws/vendedlogs/pipes/pipe',terminal='ExecutionPartiallyFailed')
    partial=next(r for r in rows if r['messageType']=='ExecutionPartiallyFailed')
    execution=[r['messageType'] for r in rows if r['executionId']==partial['executionId']]
    assert execution==['ExecutionStarted','TargetStageEntered','TargetInvocationFailed','TargetStagePartiallyFailed','ExecutionPartiallyFailed']
    with sqlite3.connect(s.root/'sqs/state.sqlite') as db:db.execute('DROP TRIGGER fail_one')
    delivered=[]
    until(lambda:len(delivered)>=2 or (delivered.extend(m['Body'] for m in receive(s.sqs,s.target)) or len(delivered)>=2))
    assert delivered==['retry','last']


def test_default_log_groups_preserve_account_and_region(pipeline):
    s=pipeline
    for account,region in [('111122223333','us-east-1'),('000000000000','eu-west-1')]:
        sqs=client(s.sqs.meta.endpoint_url,'sqs',account=account,region=region)
        api=client(s.api.meta.endpoint_url,account=account,region=region)
        logs=client(s.logs.meta.endpoint_url,'logs',account=account,region=region)
        source,arn=queue(sqs,'scoped-source');target,target_arn=queue(sqs,'scoped-target')
        api.create_pipe(Name='scoped',Source=arn,Target=target_arn,RoleArn=ROLE.replace('000000000000',account))
        sqs.send_message(QueueUrl=source,MessageBody='scoped');receive(sqs,target)
        rows=logged(logs,'/aws/vendedlogs/pipes/scoped')
        assert {r['resourceArn'] for r in rows}=={f'arn:aws:pipes:{region}:{account}:pipe/scoped'}
    assert not s.logs.describe_log_groups()['logGroups']


def test_upgrade_preserves_legacy_admitted_messages_and_binds_new_logging(services,monkeypatch):
    legacy=os.environ.get('AWS_MOCK_PIPES_LEGACY_BINARY');assert legacy,'Set AWS_MOCK_PIPES_LEGACY_BINARY'
    current=os.environ['AWS_MOCK_PIPES_BINARY'];monkeypatch.setenv('AWS_MOCK_PIPES_BINARY',legacy)
    process,endpoint,database=services('pipes');api=client(endpoint)
    _,endpoint,_=services('sqs');sqs=client(endpoint,'sqs')
    _,endpoint,_=services('logs');logs=client(endpoint,'logs')
    source,arn=queue(sqs,'legacy-source');target,target_arn=queue(sqs,'legacy-target')
    create(api,arn,target_arn,SourceParameters={'SqsQueueParameters':{'BatchSize':2,'MaximumBatchingWindowInSeconds':5}})
    sqs.send_message(QueueUrl=source,MessageBody='legacy admitted message')
    def admitted():
        with sqlite3.connect(database) as db:return db.execute("SELECT 1 FROM pipe_batches WHERE json_array_length(document,'$.messages')=1").fetchone()
    until(admitted);process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='pipe_log_events'").fetchone()
        assert 'Logs' not in json.loads(db.execute('SELECT bindings FROM pipes').fetchone()[0])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER refuse_migration BEFORE UPDATE ON pipe_batches BEGIN SELECT RAISE(ABORT,'migration refused'); END")
    failed=subprocess.run([current,'--bind','127.0.0.1:0','--data',str(database)],capture_output=True,text=True,timeout=10)
    assert failed.returncode!=0 and 'migration refused' in failed.stderr
    with sqlite3.connect(database) as db:
        assert 'Logs' not in json.loads(db.execute('SELECT bindings FROM pipes').fetchone()[0])
        assert db.execute("SELECT json_array_length(document,'$.messages') FROM pipe_batches").fetchone()[0]==1
        db.execute('DROP TRIGGER refuse_migration')
    monkeypatch.setenv('AWS_MOCK_PIPES_BINARY',current);services('pipes')
    receive(sqs,target);logged(logs,'/aws/vendedlogs/pipes/pipe')
    with sqlite3.connect(database) as db:assert json.loads(db.execute('SELECT bindings FROM pipes').fetchone()[0])['Logs']=='remote'


def test_update_during_initial_queue_receive_uses_new_target_and_log_destination(pipeline,services):
    from test_autoscaling_discovered_tracking import cw_delay
    s=pipeline;other,other_arn=queue(s.sqs,'new-target');arn=group(s.logs,'new-destination')
    with cw_delay(s,services,'ReceiveLambdaMessages',service='sqs',before=True,first_only=True) as (entered,release,_):
        create(s.api,s.arn,s.target_arn)
        assert entered.wait(10)
        s.api.update_pipe(Name='pipe',RoleArn=ROLE,Target=other_arn,LogConfiguration=config(arn,'INFO'))
        send(s,'after configuration update');release.set()
        receive(s.sqs,other);logged(s.logs,'new-destination')
        assert not s.sqs.receive_message(QueueUrl=s.target,WaitTimeSeconds=1).get('Messages')
        assert not records(s.logs,'/aws/vendedlogs/pipes/pipe')
