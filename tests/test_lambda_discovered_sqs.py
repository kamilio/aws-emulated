"""Native Lambda and SQS own separate databases, batches and acknowledgements."""
import base64
import json
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest
from botocore.exceptions import ClientError

from test_discovered_logs import services, until, events
from test_service_discovery import publish
from test_autoscaling_discovered_tracking import cw_delay
from test_lambda_native import native_create
from test_lambda_sqs import SOURCE, arn, receive, wait_empty
from test_iam_service_linked import client


@pytest.fixture
def source(services,emulator,tmp_path,request):
    fifo=getattr(request,'param',False)
    qp,qe,qd=services('sqs');_,le,_=services('logs')
    binary=os.environ.get('AWS_MOCK_LAMBDA_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_LAMBDA_BINARY to cli,lambda')
    def restart(executable=binary,discovery=True):
        return emulator('--docker','/usr/bin/false','--service-endpoints',str(tmp_path/('endpoints.json' if discovery else 'missing.json')),executable=executable)
    process,endpoint,database=restart()
    services.endpoints['lambda']=endpoint;publish(tmp_path,services.endpoints)
    sqs=client(qe,'sqs');api=client(endpoint,'lambda')
    attrs={'VisibilityTimeout':'3'}
    if fifo:attrs.update(FifoQueue='true',ContentBasedDeduplication='true')
    queue=sqs.create_queue(QueueName='source.fifo' if fifo else 'source',Attributes=attrs)['QueueUrl']
    audit=sqs.create_queue(QueueName='audit')['QueueUrl']
    env={'AUDIT':audit,'AWS_ENDPOINT_URL_SQS':qe,'MODE':'success'}
    native_create(api,'worker',SOURCE.replace(' sqs.send_message'," print('queue-delivery',flush=True)\n sqs.send_message"),Environment={'Variables':env})
    return SimpleNamespace(qp=qp,qe=qe,qd=qd,sqs=sqs,api=api,logs=client(le,'logs'),root=tmp_path,
        process=process,endpoint=endpoint,database=database,restart=restart,queue=queue,audit=audit,env=env,fifo=fifo,arn=arn(sqs,queue))


def attach(s,**options):
    return s.api.create_event_source_mapping(FunctionName='worker',EventSourceArn=s.arn,**options)


def send(s,body,**options):
    return s.sqs.send_message(QueueUrl=s.queue,MessageBody=body,**({'MessageGroupId':'ordered'} if s.fifo else {}),**options)['MessageId']


def pending(s):
    with sqlite3.connect(s.database) as db:
        row=db.execute('SELECT pending FROM lambda_mappings').fetchone()
        return json.loads(row[0]) if row else []


def acknowledgements(s):
    with sqlite3.connect(s.database) as db:return db.execute('SELECT count(*) FROM lambda_sqs_settlements').fetchone()[0]


@pytest.mark.parametrize('source',[False,True],indirect=True,ids=['standard','fifo'])
def test_native_envelope_partial_failures_logs_and_separate_restarts(source,services):
    s=source
    s.api.update_function_configuration(FunctionName='worker',Environment={'Variables':dict(s.env,MODE='partial')})
    item=attach(s,Enabled=False,BatchSize=3,FunctionResponseTypes=['ReportBatchItemFailures'])
    sent=[send(s,body,MessageAttributes={'binary':{'DataType':'Binary','BinaryValue':b'\x00\xff'}}) for body in ['one','retry','three']]
    s.api.update_event_source_mapping(UUID=item['UUID'],Enabled=True)
    first=receive(s.sqs,s.audit)['records'];second=receive(s.sqs,s.audit)['records']
    assert [m['messageId'] for m in first]==sent and [m['messageId'] for m in second]==[sent[1]]
    for record in first:
        assert record['eventSourceARN']==s.arn and record['eventSource']=='aws:sqs' and record['awsRegion']=='us-east-1'
        assert record['attributes']['ApproximateReceiveCount']=='1'
        assert base64.b64decode(record['messageAttributes']['binary']['binaryValue'])==b'\x00\xff'
    assert second[0]['attributes']['ApproximateReceiveCount']=='2'
    wait_empty(s.sqs,s.queue)
    until(lambda:any('queue-delivery' in e['message'] for e in events(s.logs,'/aws/lambda/worker')))
    s.qp.kill();s.qp.wait(timeout=15);s.qp,_,_=services('sqs')
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=s.restart()
    message=send(s,'after independent restarts')
    assert [m['messageId'] for m in receive(s.sqs,s.audit)['records']]==[message]
    wait_empty(s.sqs,s.queue)
    with sqlite3.connect(s.database) as db:
        assert db.execute('SELECT remote FROM lambda_sqs_sources').fetchone()[0]==1
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('queues','messages','sqs_keys','logs_groups')").fetchall()


@pytest.mark.parametrize('metrics', [False, True])
def test_queue_acknowledgement_checkpoint_replay_does_not_reinvoke(source,services,metrics):
    s=source
    if metrics:
        from test_lambda_sqs_metrics import points
        cw=client(services('cloudwatch')[1],'cloudwatch')
    with sqlite3.connect(s.database) as db:db.execute("CREATE TRIGGER fail_ack BEFORE DELETE ON lambda_sqs_settlements BEGIN SELECT RAISE(ABORT,'ack checkpoint failed'); END")
    options={'MetricsConfig':{'Metrics':['EventCount']}} if metrics else {}
    mapping=attach(s,BatchSize=1,**options)
    message=send(s,'only one successful invocation')
    assert receive(s.sqs,s.audit)['records'][0]['messageId']==message
    wait_empty(s.sqs,s.queue);until(lambda:acknowledgements(s)==1)
    if metrics:
        assert not points(cw,mapping['UUID'],'DeletedEventCount')
    s.process.kill();s.process.wait(timeout=15)
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER fail_ack')
    s.process,_,_=s.restart();until(lambda:acknowledgements(s)==0)
    assert not s.sqs.receive_message(QueueUrl=s.audit,WaitTimeSeconds=2).get('Messages')
    with sqlite3.connect(s.qd) as db:assert db.execute('SELECT count(*) FROM sqs_lambda_settlements').fetchone()[0]==1
    if metrics:
        for metric in ['PolledEventCount','InvokedEventCount','DeletedEventCount']:
            until(lambda:sum(p['Sum'] for p in points(cw,mapping['UUID'],metric))==1)


def test_pending_encrypted_body_outage_and_deleted_mapping_release(source,services):
    s=source;item=attach(s,BatchSize=10,MaximumBatchingWindowInSeconds=300)
    secret='sensitive independent queue body'
    message=send(s,secret);until(lambda:pending(s))
    assert pending(s)[0]['MessageId']==message and 'Body' not in pending(s)[0]
    s.qp.kill();s.qp.wait(timeout=15)
    s.api.delete_event_source_mapping(UUID=item['UUID']);assert acknowledgements(s)==1
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=s.restart(discovery=False)
    assert acknowledgements(s)==1 and s.api.list_event_source_mappings()['EventSourceMappings']==[]
    for path in [s.database,s.database.with_name(s.database.name+'-wal'),s.database.with_name('server.log')]:
        if path.exists():assert secret.encode() not in path.read_bytes()
    s.qp,_,_=services('sqs');s.process.kill();s.process.wait(timeout=15);s.process,_,_=s.restart()
    until(lambda:acknowledgements(s)==0)
    result=s.sqs.receive_message(QueueUrl=s.queue)['Messages'][0]
    assert result['MessageId']==message and result['Body']==secret
    assert not s.sqs.receive_message(QueueUrl=s.audit,WaitTimeSeconds=1).get('Messages')


def test_scoped_validation_and_concurrent_update_delete(source,services):
    s=source
    for source_arn in [s.arn.replace('us-east-1','eu-west-1'),s.arn.replace('000000000000','111111111111'),s.arn.replace('arn:aws:','arn:aws-cn:'),s.arn+'-missing']:
        with pytest.raises(ClientError):s.api.create_event_source_mapping(FunctionName='worker',EventSourceArn=source_arn)
    item=attach(s,Enabled=False)
    for deletion in [False,True]:
        with cw_delay(s,services,'GetLambdaSource',service='sqs',before=True,first_only=True) as (entered,release,calls):
            with ThreadPoolExecutor() as pool:
                update=pool.submit(s.api.update_event_source_mapping,UUID=item['UUID'],BatchSize=3)
                assert entered.wait(5)
                if deletion:s.api.delete_event_source_mapping(UUID=item['UUID'])
                else:s.api.update_event_source_mapping(UUID=item['UUID'],BatchSize=2)
                release.set()
                with pytest.raises(ClientError):update.result(10)
        if not deletion:assert s.api.get_event_source_mapping(UUID=item['UUID'])['BatchSize']==2
    assert s.api.list_event_source_mappings()['EventSourceMappings']==[]


def test_six_mib_limit_does_not_receive_overflow_messages(source):
    s=source;s.api.update_function_configuration(FunctionName='worker',Environment={'Variables':dict(s.env,SUMMARY='1')})
    item=attach(s,Enabled=False,BatchSize=10,MaximumBatchingWindowInSeconds=1)
    sent=[send(s,'x'*(1024*1024)) for _ in range(7)]
    s.api.update_event_source_mapping(UUID=item['UUID'],Enabled=True)
    first,second=receive(s.sqs,s.audit),receive(s.sqs,s.audit)
    assert [first['count'],second['count']]==[5,2]
    assert first['ids']+second['ids']==sent
    assert set(first['receives']+second['receives'])=={'1'}
    assert max(first['bytes'],second['bytes'])<=6*1024*1024
    wait_empty(s.sqs,s.queue)


@pytest.mark.parametrize('source',[False,True],indirect=True,ids=['standard','fifo'])
def test_filtered_head_and_failed_batches_follow_redrive_policy(source):
    s=source;s.api.update_function_configuration(FunctionName='worker',Environment={'Variables':dict(s.env,MODE='fail')})
    attrs={'FifoQueue':'true','ContentBasedDeduplication':'true'} if s.fifo else {}
    dlq=s.sqs.create_queue(QueueName='dead.fifo' if s.fifo else 'dead',Attributes=attrs)['QueueUrl']
    s.sqs.set_queue_attributes(QueueUrl=s.queue,Attributes={'RedrivePolicy':json.dumps({'deadLetterTargetArn':arn(s.sqs,dlq),'maxReceiveCount':2})})
    item=attach(s,Enabled=False,BatchSize=2,FilterCriteria={'Filters':[{'Pattern':json.dumps({'body':['keep']})}]})
    send(s,'discard');keep=send(s,'keep')
    s.api.update_event_source_mapping(UUID=item['UUID'],Enabled=True)
    for count in ['1','2']:
        records=receive(s.sqs,s.audit)['records']
        assert [m['messageId'] for m in records]==[keep] and records[0]['attributes']['ApproximateReceiveCount']==count
    result=until(lambda:s.sqs.receive_message(QueueUrl=dlq).get('Messages'))
    assert [m['MessageId'] for m in result]==[keep]
    wait_empty(s.sqs,s.queue)


@pytest.mark.parametrize('filtered',[False,True])
def test_delete_during_remote_receive_returns_every_receipt(source,services,filtered):
    s=source;options={'FilterCriteria':{'Filters':[{'Pattern':json.dumps({'body':['different']})}]}} if filtered else {}
    item=attach(s,Enabled=False,MaximumBatchingWindowInSeconds=300,**options)
    message=send(s,'received while mapping is deleted')
    with cw_delay(s,services,'ReceiveLambdaMessages',service='sqs',first_only=True) as (entered,release,calls):
        s.api.update_event_source_mapping(UUID=item['UUID'],Enabled=True)
        assert entered.wait(5)
        s.api.delete_event_source_mapping(UUID=item['UUID']);release.set()
        result=until(lambda:s.sqs.receive_message(QueueUrl=s.queue).get('Messages'))
    assert result[0]['MessageId']==message
    assert not s.sqs.receive_message(QueueUrl=s.audit,WaitTimeSeconds=1).get('Messages')
    until(lambda:acknowledgements(s)==0)


def test_failed_destination_transaction_retries_without_invocation(source):
    s=source
    with sqlite3.connect(s.qd) as db:db.execute("CREATE TRIGGER fail_destination BEFORE INSERT ON sqs_lambda_settlements BEGIN SELECT RAISE(ABORT,'destination checkpoint failed'); END")
    attach(s,BatchSize=1);message=send(s,'durable completion')
    assert receive(s.sqs,s.audit)['records'][0]['messageId']==message
    until(lambda:acknowledgements(s)==1)
    assert not s.sqs.receive_message(QueueUrl=s.audit,WaitTimeSeconds=2).get('Messages')
    with sqlite3.connect(s.qd) as db:
        assert db.execute('SELECT count(*) FROM messages WHERE id=?',[message]).fetchone()[0]==1
        db.execute('DROP TRIGGER fail_destination')
    wait_empty(s.sqs,s.queue);until(lambda:acknowledgements(s)==0)


def test_failed_pending_checkpoint_does_not_invoke_or_acknowledge(source):
    s=source;item=attach(s,Enabled=False)
    with sqlite3.connect(s.database) as db:db.execute("CREATE TRIGGER fail_pending BEFORE UPDATE OF pending ON lambda_mappings WHEN NEW.pending!='[]' BEGIN SELECT RAISE(ABORT,'pending checkpoint failed'); END")
    message=send(s,'must survive checkpoint failure')
    s.api.update_event_source_mapping(UUID=item['UUID'],Enabled=True)
    until(lambda:'Database operation failed' in s.api.get_event_source_mapping(UUID=item['UUID'])['LastProcessingResult'])
    assert not s.sqs.receive_message(QueueUrl=s.audit,WaitTimeSeconds=1).get('Messages')
    with sqlite3.connect(s.qd) as db:assert db.execute('SELECT receives FROM messages WHERE id=?',[message]).fetchone()[0]==1
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER fail_pending')
    # Expire the unacknowledged receive lease to exercise ordinary queue redelivery.
    with sqlite3.connect(s.qd) as db:db.execute('UPDATE messages SET available=0 WHERE id=?',[message])
    record=receive(s.sqs,s.audit)['records'][0]
    assert record['messageId']==message and record['attributes']['ApproximateReceiveCount']=='2'
    wait_empty(s.sqs,s.queue)


def test_pending_window_recovers_after_outage_and_keeps_remote_owner_on_upgrade(source,services):
    s=source;attach(s,BatchSize=10,MaximumBatchingWindowInSeconds=5)
    message=send(s,'persisted selection');until(lambda:pending(s))
    full=os.environ.get('AWS_MOCK_LAMBDA_SQS_BINARY');assert full,'Set AWS_MOCK_LAMBDA_SQS_BINARY for the upgrade check'
    s.qp.kill();s.qp.wait(timeout=15)
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=s.restart(full,discovery=False)
    assert pending(s)[0]['MessageId']==message
    with sqlite3.connect(s.database) as db:
        assert db.execute('SELECT remote FROM lambda_sqs_sources').fetchone()[0]==1
        assert db.execute('SELECT count(*) FROM queues').fetchone()[0]==0
    s.qp,_,_=services('sqs')
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=s.restart(full)
    assert receive(s.sqs,s.audit)['records'][0]['messageId']==message
    wait_empty(s.sqs,s.queue)
    assert not s.sqs.receive_message(QueueUrl=s.audit,WaitTimeSeconds=1).get('Messages')


def test_legacy_local_mapping_is_not_redirected_when_sqs_module_is_removed(emulator,services,tmp_path):
    remote=services('sqs')[1];remote_api=client(remote,'sqs')
    remote_queue=remote_api.create_queue(QueueName='source')['QueueUrl']
    remote_api.send_message(QueueUrl=remote_queue,MessageBody='must stay remote')
    full=os.environ.get('AWS_MOCK_LAMBDA_SQS_BINARY');reduced=os.environ.get('AWS_MOCK_LAMBDA_BINARY')
    assert full and reduced
    process,endpoint,database=emulator('--docker','/usr/bin/false',executable=full)
    sqs=client(endpoint,'sqs');api=client(endpoint,'lambda')
    queue=sqs.create_queue(QueueName='source')['QueueUrl'];audit=sqs.create_queue(QueueName='audit')['QueueUrl']
    native_create(api,'worker',SOURCE,Environment={'Variables':{'AUDIT':audit,'AWS_ENDPOINT_URL_SQS':endpoint}})
    item=api.create_event_source_mapping(FunctionName='worker',EventSourceArn=arn(sqs,queue),MaximumBatchingWindowInSeconds=300)
    message=sqs.send_message(QueueUrl=queue,MessageBody='must stay local')['MessageId']
    s=SimpleNamespace(database=database);until(lambda:pending(s))
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(database) as db:db.execute('DROP TABLE lambda_sqs_sources')
    process,_,_=emulator('--docker','/usr/bin/false','--service-endpoints',str(tmp_path/'endpoints.json'),executable=reduced)
    assert pending(s)[0]['MessageId']==message
    with pytest.raises(ClientError,match='Locally bound SQS'):
        api.update_event_source_mapping(UUID=item['UUID'],Enabled=True)
    process.kill();process.wait(timeout=15)
    emulator(executable=full)
    api.update_event_source_mapping(UUID=item['UUID'],MaximumBatchingWindowInSeconds=0)
    assert receive(sqs,audit)['records'][0]['messageId']==message
    wait_empty(sqs,queue)
    assert remote_api.get_queue_attributes(QueueUrl=remote_queue,AttributeNames=['ApproximateNumberOfMessages'])['Attributes']['ApproximateNumberOfMessages']=='1'


def test_remote_lease_heartbeat_covers_slow_initialization(source):
    from test_lambda_runtime import deployment
    import time
    s=source;s.api.update_function_code(FunctionName='worker',ZipFile=deployment('import time\ntime.sleep(36)\n'+SOURCE))
    attach(s,BatchSize=1);started=time.monotonic();message=send(s,'slow cold start')
    until(lambda:pending(s))
    time.sleep(max(0,34-(time.monotonic()-started)))
    assert not s.sqs.receive_message(QueueUrl=s.queue).get('Messages')
    record=receive(s.sqs,s.audit)['records'][0]
    assert record['messageId']==message and record['attributes']['ApproximateReceiveCount']=='1'
    wait_empty(s.sqs,s.queue)


def test_replayed_failed_acknowledgement_does_not_extend_visibility(source,services):
    import requests
    s=source;s.api.update_function_configuration(FunctionName='worker',Environment={'Variables':dict(s.env,MODE='partial')})
    item=attach(s,Enabled=False,BatchSize=1,FunctionResponseTypes=['ReportBatchItemFailures'])
    message=send(s,'retry')
    with cw_delay(s,services,'SettleLambdaMessages',service='sqs',first_only=True) as (entered,release,calls):
        s.api.update_event_source_mapping(UUID=item['UUID'],Enabled=True)
        assert receive(s.sqs,s.audit)['records'][0]['messageId']==message
        assert entered.wait(5)
        with sqlite3.connect(s.qd) as db:deadline=db.execute('SELECT available FROM messages WHERE id=?',[message]).fetchone()[0]
        headers={'x-amz-target':'AwsEmulatedSqs.SettleLambdaMessages'}
        assert requests.post(s.qe,json=calls[0],headers=headers,timeout=5).status_code==200
        assert requests.post(s.qe,json=dict(calls[0],Retained=[]),headers=headers,timeout=5).status_code==400
        with sqlite3.connect(s.qd) as db:assert db.execute('SELECT available FROM messages WHERE id=?',[message]).fetchone()[0]==deadline
        release.set()
    assert receive(s.sqs,s.audit)['records'][0]['attributes']['ApproximateReceiveCount']=='2'
    wait_empty(s.sqs,s.queue)


def test_source_outage_during_invocation_keeps_completed_result(source,services):
    from test_lambda_runtime import deployment
    s=source
    code='''import boto3,json,os,time
sqs=boto3.client('sqs')
def handler(event,context):
 sqs.send_message(QueueUrl=os.environ['AUDIT'],MessageBody=json.dumps(event))
 time.sleep(8)
 return {}
'''
    s.sqs.set_queue_attributes(QueueUrl=s.queue,Attributes={'VisibilityTimeout':'20'})
    s.api.update_function_configuration(FunctionName='worker',Timeout=15)
    s.api.update_function_code(FunctionName='worker',ZipFile=deployment(code))
    attach(s,BatchSize=1);message=send(s,'finish during queue outage')
    assert receive(s.sqs,s.audit)['Records'][0]['messageId']==message
    s.qp.kill();s.qp.wait(timeout=15)
    until(lambda:acknowledgements(s)==1)
    assert pending(s)==[]
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=s.restart()
    s.qp,_,_=services('sqs')
    wait_empty(s.sqs,s.queue);until(lambda:acknowledgements(s)==0)
    assert not s.sqs.receive_message(QueueUrl=s.audit,WaitTimeSeconds=2).get('Messages')


def test_ten_thousand_record_configuration_across_independent_processes(source):
    s=source
    s.sqs.set_queue_attributes(QueueUrl=s.queue,Attributes={'VisibilityTimeout':'60'})
    s.api.update_function_configuration(FunctionName='worker',Timeout=60,Environment={'Variables':dict(s.env,SUMMARY='1')})
    item=attach(s,Enabled=False,BatchSize=10000,MaximumBatchingWindowInSeconds=1)
    sent=[]
    for offset in range(0,10000,10):
        batch=s.sqs.send_message_batch(QueueUrl=s.queue,Entries=[{'Id':str(i),'MessageBody':f'bulk-{i}'} for i in range(offset,offset+10)])
        assert not batch.get('Failed');sent.extend(m['MessageId'] for m in batch['Successful'])
    s.api.update_event_source_mapping(UUID=item['UUID'],Enabled=True)
    received=[]
    while len(received)<len(sent):
        batch=receive(s.sqs,s.audit,timeout=120)
        assert batch['bytes']<=6*1024*1024 and 0<batch['count']<=10000
        assert set(batch['receives'])=={'1'}
        received.extend(batch['ids'])
    assert received==sent
    wait_empty(s.sqs,s.queue)


def test_handler_deleted_message_does_not_count_as_poller_deletion(source, services):
    from test_lambda_sqs_metrics import points
    s = source
    cw = client(services('cloudwatch')[1], 'cloudwatch')
    mapping = attach(s, Enabled=False, BatchSize=1, MetricsConfig={'Metrics': ['EventCount']})
    message = send(s, 'application deletes receipt')
    with cw_delay(s, services, 'SettleLambdaMessages', service='sqs', before=True,
                  first_only=True) as (entered, release, _):
        s.api.update_event_source_mapping(UUID=mapping['UUID'], Enabled=True)
        record = receive(s.sqs, s.audit)['records'][0]
        assert record['messageId'] == message
        assert entered.wait(5)
        s.sqs.delete_message(QueueUrl=s.queue, ReceiptHandle=record['receiptHandle'])
        release.set()
        until(lambda: acknowledgements(s) == 0)
    samples = until(lambda: points(cw, mapping['UUID'], 'DeletedEventCount'))
    assert sum(p['Sum'] for p in samples) == 0
    assert sum(p['SampleCount'] for p in samples) == 1
