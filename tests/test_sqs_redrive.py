import json
import os
import sqlite3
import time
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError
from test_sns import client
from test_sqs_dead_letters import queues, receive


def arn(api,url):
    return api.get_queue_attributes(QueueUrl=url,AttributeNames=['QueueArn'])['Attributes']['QueueArn']


def wait_task(api,source,status='COMPLETED',timeout=10):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        task=api.list_message_move_tasks(SourceArn=source)['Results'][0]
        if task['Status']==status:return task
        assert task['Status']=='RUNNING',task
        time.sleep(.05)
    raise AssertionError(task)


def poison(api,source,count=1,fifo=False):
    result=[]
    for i in range(count):
        options={'MessageGroupId':'group','MessageDeduplicationId':str(i)} if fifo else {}
        result.append(api.send_message(QueueUrl=source,MessageBody=f'message-{i}',MessageAttributes={'kind':{'DataType':'String','StringValue':'poison'}},**options)['MessageId'])
    # A batch can hold several FIFO messages from one group; each needs a failed receive.
    while receive(api,source,MaxNumberOfMessages=10):pass
    return result


@pytest.mark.parametrize('fifo',[False,True])
def test_redrive_original_source_resets_delivery_state_and_retention(emulator,name,fifo):
    _,endpoint,database=emulator();api=client(endpoint,'sqs');source,dlq,origin=queues(api,name,fifo)
    old=poison(api,source,3,fifo)
    with sqlite3.connect(database) as db:
        before=db.execute('SELECT min(sent) FROM messages').fetchone()[0]
    handle=api.start_message_move_task(SourceArn=arn(api,dlq))['TaskHandle']
    task=wait_task(api,arn(api,dlq))
    assert task['ApproximateNumberOfMessagesMoved']==3 and task['ApproximateNumberOfMessagesToMove']==3
    assert 'TaskHandle' not in task and 'MaxNumberOfMessagesPerSecond' not in task
    delivered=receive(api,source,MaxNumberOfMessages=10)
    assert [m['Body'] for m in delivered]==[f'message-{i}' for i in range(3)]
    assert not set(old)&{m['MessageId'] for m in delivered}
    for m in delivered:
        assert m['Attributes']['ApproximateReceiveCount']=='1'
        assert int(m['Attributes']['SentTimestamp'])>before
        assert m['Attributes']['DeadLetterQueueSourceArn']==origin
        assert m['MessageAttributes']['kind']['StringValue']=='poison'
        if fifo:assert m['Attributes']['MessageDeduplicationId'] in old
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT DISTINCT expires-sent FROM messages').fetchall()==[(1209600000,)]
    with pytest.raises(ClientError):api.cancel_message_move_task(TaskHandle=handle)


def test_redrive_returns_messages_to_each_original_source(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint,'sqs');source,dlq,origin=queues(api,name)
    target=arn(api,dlq)
    second=api.create_queue(QueueName=name+'-second',Attributes={'VisibilityTimeout':'0','RedrivePolicy':json.dumps({'deadLetterTargetArn':target,'maxReceiveCount':1})})['QueueUrl']
    poison(api,source,2);poison(api,second,3)
    api.start_message_move_task(SourceArn=target,DestinationArn='')
    assert wait_task(api,target)['ApproximateNumberOfMessagesMoved']==5
    assert len(receive(api,source,MaxNumberOfMessages=10))==2
    assert len(receive(api,second,MaxNumberOfMessages=10))==3


def test_redrive_cancel_rate_restart(emulator,name):
    process,endpoint,database=emulator();api=client(endpoint,'sqs');source,dlq,_=queues(api,name)
    poison(api,source,6);target=arn(api,dlq)
    handle=api.start_message_move_task(SourceArn=target,MaxNumberOfMessagesPerSecond=1)['TaskHandle']
    deadline=time.monotonic()+3
    while time.monotonic()<deadline:
        task=api.list_message_move_tasks(SourceArn=target)['Results'][0]
        if task['ApproximateNumberOfMessagesMoved']:break
        time.sleep(.02)
    assert task['ApproximateNumberOfMessagesMoved']==1
    assert task['TaskHandle']==handle and task['MaxNumberOfMessagesPerSecond']==1
    process.kill();process.wait(timeout=10);emulator()
    cancelled=api.cancel_message_move_task(TaskHandle=handle)['ApproximateNumberOfMessagesMoved']
    assert cancelled in (1,2)
    task=wait_task(api,target,'CANCELLED');assert task['ApproximateNumberOfMessagesMoved']==cancelled
    with sqlite3.connect(database) as db:
        before=db.execute('SELECT id,queue FROM messages ORDER BY sequence').fetchall()
    time.sleep(.25)
    with sqlite3.connect(database) as db:assert db.execute('SELECT id,queue FROM messages ORDER BY sequence').fetchall()==before
    api.start_message_move_task(SourceArn=target)
    assert wait_task(api,target)['ApproximateNumberOfMessagesMoved']==6-cancelled
    assert len(receive(api,source,MaxNumberOfMessages=10))==6
    assert not receive(api,dlq)


def test_redrive_waits_for_inflight_and_delayed_messages_and_drains_new_arrivals(emulator,name):
    _,endpoint,database=emulator();api=client(endpoint,'sqs');source,dlq,_=queues(api,name)
    poison(api,source,2);target=arn(api,dlq)
    receipt=receive(api,dlq,VisibilityTimeout=30)[0]['ReceiptHandle']
    with sqlite3.connect(database) as db:
        db.execute('UPDATE messages SET available=? WHERE receipt IS NULL',[int(time.time()*1000)+30000])
    api.start_message_move_task(SourceArn=target)
    time.sleep(.2)
    assert api.list_message_move_tasks(SourceArn=target)['Results'][0]['Status']=='RUNNING'
    api.send_message(QueueUrl=source,MessageBody='arrived during task')
    assert receive(api,source);assert not receive(api,source)
    api.change_message_visibility(QueueUrl=dlq,ReceiptHandle=receipt,VisibilityTimeout=0)
    with sqlite3.connect(database) as db:db.execute('UPDATE messages SET available=0 WHERE queue=(SELECT id FROM queues WHERE name=?)',[dlq.rsplit('/',1)[1]])
    assert wait_task(api,target)['ApproximateNumberOfMessagesMoved']==3
    assert {m['Body'] for m in receive(api,source,MaxNumberOfMessages=10)}=={'message-0','message-1','arrived during task'}


def test_redrive_custom_destination_preserves_attributes_and_reencrypts(emulator,name):
    _,endpoint,database=emulator();api=client(endpoint,'sqs');source,dlq,origin=queues(api,name)
    poison(api,source)
    kms=client(endpoint,'kms');key=kms.create_key()['KeyMetadata']['Arn']
    destination=api.create_queue(QueueName=name+'-custom',Attributes={'KmsMasterKeyId':key,'MessageRetentionPeriod':'600'})['QueueUrl']
    api.start_message_move_task(SourceArn=arn(api,dlq),DestinationArn=arn(api,destination))
    wait_task(api,arn(api,dlq))
    m=receive(api,destination,VisibilityTimeout=0)[0]
    assert m['Body']=='message-0' and m['Attributes']['DeadLetterQueueSourceArn']==origin
    with sqlite3.connect(database) as db:
        body,enc,retention=db.execute('SELECT body,encryption,expires-sent FROM messages').fetchone()
    assert body!='message-0' and json.loads(enc)['KmsKeyId']==key and retention==600000
    kms.disable_key(KeyId=key)
    # The existing consumer data key remains usable during its reuse period.
    assert receive(api,destination,VisibilityTimeout=0)[0]['Body']=='message-0'


@pytest.mark.parametrize('failure',['insert','delete','checkpoint'])
def test_redrive_storage_failure_rolls_back_transfer_and_counter(emulator,name,failure):
    _,endpoint,database=emulator();api=client(endpoint,'sqs');source,dlq,_=queues(api,name)
    poison(api,source);target=arn(api,dlq)
    with sqlite3.connect(database) as db:
        original=db.execute('SELECT * FROM messages').fetchall()
        sql={
            'insert':"BEFORE INSERT ON messages WHEN NEW.receives=0",
            'delete':"BEFORE DELETE ON messages",
            'checkpoint':"BEFORE UPDATE ON sqs_move_tasks WHEN json_extract(NEW.document,'$.ApproximateNumberOfMessagesMoved')>0",
        }[failure]
        db.execute(f"CREATE TRIGGER fail_move {sql} BEGIN SELECT RAISE(ABORT,'injected movement failure'); END")
    api.start_message_move_task(SourceArn=target)
    time.sleep(.25)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT * FROM messages').fetchall()==original
        task=json.loads(db.execute('SELECT document FROM sqs_move_tasks').fetchone()[0])
        assert task['Status']=='RUNNING' and task['ApproximateNumberOfMessagesMoved']==0
        db.execute('DROP TRIGGER fail_move')
    assert wait_task(api,target)['ApproximateNumberOfMessagesMoved']==1
    assert receive(api,source)[0]['Body']=='message-0'


@pytest.mark.parametrize('failure',['missing-origin','small-destination','disabled-key'])
def test_redrive_delivery_failure_retains_source_and_reports_reason(emulator,name,failure):
    _,endpoint,database=emulator();api=client(endpoint,'sqs');source,dlq,_=queues(api,name)
    options={}
    if failure=='missing-origin':api.send_message(QueueUrl=dlq,MessageBody='manual DLQ entry')
    else:
        api.send_message(QueueUrl=source,MessageBody='x'*2000)
        assert receive(api,source);assert not receive(api,source)
        destination=api.create_queue(QueueName=name+'-custom',Attributes={'MaximumMessageSize':'1024'} if failure=='small-destination' else {})['QueueUrl']
        options={'DestinationArn':arn(api,destination)}
        if failure=='disabled-key':
            kms=client(endpoint,'kms');key=kms.create_key()['KeyMetadata']['Arn'];kms.disable_key(KeyId=key)
            api.set_queue_attributes(QueueUrl=destination,Attributes={'KmsMasterKeyId':key})
    with sqlite3.connect(database) as db:original=db.execute('SELECT * FROM messages').fetchall()
    api.start_message_move_task(SourceArn=arn(api,dlq),**options)
    task=wait_task(api,arn(api,dlq),'FAILED')
    assert task['FailureReason'] and task['ApproximateNumberOfMessagesMoved']==0 and 'TaskHandle' not in task
    with sqlite3.connect(database) as db:assert db.execute('SELECT * FROM messages').fetchall()==original


def test_redrive_validation_scope_concurrency_and_query_xml(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint,'sqs');source,dlq,_=queues(api,name);target=arn(api,dlq)
    poison(api,source,5)
    for options in [{'SourceArn':arn(api,source)},{'SourceArn':target,'MaxNumberOfMessagesPerSecond':0},{'SourceArn':target,'MaxNumberOfMessagesPerSecond':501},{'SourceArn':target,'DestinationArn':target},{'SourceArn':'bad-arn'}]:
        with pytest.raises(ClientError):api.start_message_move_task(**options)
    different=api.create_queue(QueueName=name+'.fifo',Attributes={'FifoQueue':'true'})['QueueUrl']
    with pytest.raises(ClientError):api.start_message_move_task(SourceArn=target,DestinationArn=arn(api,different))
    def start():
        try:return api.start_message_move_task(SourceArn=target,MaxNumberOfMessagesPerSecond=1)['TaskHandle']
        except ClientError:return None
    with ThreadPoolExecutor(max_workers=4) as pool:handles=list(pool.map(lambda _:start(),range(4)))
    assert len([h for h in handles if h])==1
    handle=next(h for h in handles if h)
    other=boto3.client('sqs',endpoint_url=endpoint,region_name='us-west-2',aws_access_key_id='test',aws_secret_access_key='test',config=Config(retries={'max_attempts':0}))
    for op,args in [(other.list_message_move_tasks,{'SourceArn':target}),(other.cancel_message_move_task,{'TaskHandle':handle})]:
        with pytest.raises(ClientError):op(**args)
    response=requests.post(endpoint,data={'Action':'ListMessageMoveTasks','Version':'2012-11-05','SourceArn':target,'MaxResults':'10'},timeout=5)
    assert response.status_code==200,response.text
    assert any(node.text==handle for node in ET.fromstring(response.content).iter())
    response=requests.post(endpoint,data={'Action':'CancelMessageMoveTask','Version':'2012-11-05','TaskHandle':handle},timeout=5)
    assert response.status_code==200,response.text
    response=requests.post(endpoint,data={'Action':'StartMessageMoveTask','Version':'2012-11-05','SourceArn':target,'MaxNumberOfMessagesPerSecond':'500'},timeout=5)
    assert response.status_code==200,response.text
    wait_task(api,target)


@pytest.mark.parametrize('delete_source',[False,True])
def test_redrive_deleted_queue_does_not_follow_recreated_identity(emulator,name,delete_source):
    process,endpoint,database=emulator();api=client(endpoint,'sqs');source,dlq,_=queues(api,name)
    poison(api,source,4);target=arn(api,dlq)
    api.start_message_move_task(SourceArn=target,DestinationArn=arn(api,source),MaxNumberOfMessagesPerSecond=1)
    deleted=dlq if delete_source else source
    api.delete_queue(QueueUrl=deleted)
    api.create_queue(QueueName=deleted.rsplit('/',1)[1])
    process.kill();process.wait(timeout=10);emulator()
    with sqlite3.connect(database) as db:
        task=json.loads(db.execute('SELECT document FROM sqs_move_tasks').fetchone()[0])
        assert task['Status']=='FAILED' and 'deleted' in task['FailureReason']
    assert receive(api,deleted)==[]


def test_redrive_resumes_after_crash_without_duplicate_delivery(emulator,name):
    process,endpoint,database=emulator();api=client(endpoint,'sqs');source,dlq,_=queues(api,name)
    poison(api,source,8);target=arn(api,dlq)
    api.start_message_move_task(SourceArn=target,MaxNumberOfMessagesPerSecond=5)
    deadline=time.monotonic()+5
    while time.monotonic()<deadline:
        task=api.list_message_move_tasks(SourceArn=target)['Results'][0]
        if task['ApproximateNumberOfMessagesMoved']:break
        time.sleep(.02)
    assert 0<task['ApproximateNumberOfMessagesMoved']<8
    process.kill();process.wait(timeout=10);emulator()
    assert wait_task(api,target)['ApproximateNumberOfMessagesMoved']==8
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM messages').fetchone()[0]==8
    assert len(receive(api,source,MaxNumberOfMessages=10))==8


def test_redrive_failure_does_not_block_other_tasks(emulator,name):
    _,endpoint,database=emulator();api=client(endpoint,'sqs');source,dlq,_=queues(api,name)
    poison(api,source)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_first BEFORE INSERT ON messages WHEN NEW.queue=(SELECT id FROM queues WHERE name='"+source.rsplit('/',1)[1]+"') BEGIN SELECT RAISE(ABORT,'injected'); END")
    api.start_message_move_task(SourceArn=arn(api,dlq))
    second,other,_=queues(api,name+'-other');poison(api,second)
    api.start_message_move_task(SourceArn=arn(api,other))
    assert wait_task(api,arn(api,other))['ApproximateNumberOfMessagesMoved']==1
    first=api.list_message_move_tasks(SourceArn=arn(api,dlq))['Results'][0]
    assert first['Status']=='RUNNING' and first['ApproximateNumberOfMessagesMoved']==0
    api.cancel_message_move_task(TaskHandle=first['TaskHandle'])
    assert receive(api,second)[0]['Body']=='message-0'


def test_redrive_history_limit_empty_source_and_expiration(emulator,name):
    _,endpoint,database=emulator();api=client(endpoint,'sqs');source,dlq,_=queues(api,name);target=arn(api,dlq)
    starts=[]
    for i in range(12):
        api.start_message_move_task(SourceArn=target)
        task=wait_task(api,target)
        assert task['ApproximateNumberOfMessagesMoved']==0
        starts.append(task['StartedTimestamp'])
    history=api.list_message_move_tasks(SourceArn=target,MaxResults=10)['Results']
    assert [t['StartedTimestamp'] for t in history]==starts[-10:][::-1]
    for limit in (0,11):
        with pytest.raises(ClientError):api.list_message_move_tasks(SourceArn=target,MaxResults=limit)
    api.send_message(QueueUrl=dlq,MessageBody='expired')
    with sqlite3.connect(database) as db:db.execute('UPDATE messages SET expires=0')
    api.start_message_move_task(SourceArn=target)
    assert wait_task(api,target)['ApproximateNumberOfMessagesMoved']==0
    api.send_message(QueueUrl=dlq,MessageBody='still waiting',DelaySeconds=900)
    api.start_message_move_task(SourceArn=target)
    with sqlite3.connect(database) as db:
        db.execute("UPDATE sqs_move_tasks SET document=json_set(document,'$.StartedTimestamp',0) WHERE json_extract(document,'$.Status')='RUNNING'")
    # The expired task is oldest after adjusting its start time, so inspect stored state.
    deadline=time.monotonic()+3
    while time.monotonic()<deadline:
        with sqlite3.connect(database) as db:
            task=json.loads(db.execute("SELECT document FROM sqs_move_tasks WHERE json_extract(document,'$.StartedTimestamp')=0").fetchone()[0])
        if task['Status']=='FAILED':break
        time.sleep(.05)
    assert task['Status']=='FAILED' and '36 hours' in task['FailureReason']
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM messages').fetchone()[0]==1


def test_redrive_sqs_only_pauses_kms_payloads_then_resumes(emulator,name):
    binary=os.environ.get('AWS_MOCK_SQS_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_SQS_BINARY')
    process,endpoint,database=emulator();api=client(endpoint,'sqs');source,dlq,_=queues(api,name)
    kms=client(endpoint,'kms');key=kms.create_key()['KeyMetadata']['Arn']
    api.set_queue_attributes(QueueUrl=source,Attributes={'KmsMasterKeyId':key})
    poison(api,source,2)
    api.start_message_move_task(SourceArn=arn(api,dlq),MaxNumberOfMessagesPerSecond=1)
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=binary)
    time.sleep(.2)
    task=api.list_message_move_tasks(SourceArn=arn(api,dlq))['Results'][0]
    assert task['Status']=='RUNNING'
    count=task['ApproximateNumberOfMessagesMoved']
    with sqlite3.connect(database) as db:before=db.execute('SELECT * FROM messages ORDER BY sequence').fetchall()
    time.sleep(1.1)
    assert api.list_message_move_tasks(SourceArn=arn(api,dlq))['Results'][0]['ApproximateNumberOfMessagesMoved']==count
    with sqlite3.connect(database) as db:assert db.execute('SELECT * FROM messages ORDER BY sequence').fetchall()==before
    process.kill();process.wait(timeout=10);emulator()
    assert wait_task(api,arn(api,dlq))['ApproximateNumberOfMessagesMoved']==2
    assert len(receive(api,source,MaxNumberOfMessages=10))==2


def test_redrive_account_active_task_quota(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint,'sqs')
    for index in range(100):
        source,dlq,_=queues(api,f'{name}-{index}',retention=86400)
        api.send_message(QueueUrl=dlq,MessageBody='delayed',DelaySeconds=900)
        api.start_message_move_task(SourceArn=arn(api,dlq),DestinationArn=arn(api,source))
    source,dlq,_=queues(api,name+'-limit')
    with pytest.raises(ClientError) as error:api.start_message_move_task(SourceArn=arn(api,dlq))
    assert '100' in error.value.response['Error']['Message']


def test_redrive_sqs_only_build_has_no_other_service_state(emulator,name):
    binary=os.environ.get('AWS_MOCK_SQS_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_SQS_BINARY')
    _,endpoint,database=emulator(executable=binary);api=client(endpoint,'sqs');source,dlq,_=queues(api,name,True)
    poison(api,source,3,True)
    api.start_message_move_task(SourceArn=arn(api,dlq))
    assert wait_task(api,arn(api,dlq))['ApproximateNumberOfMessagesMoved']==3
    assert len(receive(api,source,MaxNumberOfMessages=10))==3
    with sqlite3.connect(database) as db:
        tables={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert 'sqs_move_tasks' in tables
        assert not {'s3_objects','lambda_functions','dynamodb_tables','msk_clusters','kms_keys'}&tables


def test_redrive_commit_failure_preserves_all_messages_and_progress(emulator, name):
    _, endpoint, database = emulator()
    api = client(endpoint, 'sqs')
    pairs = [queues(api, name + suffix)[:2] for suffix in ['-first', '-second']]
    original = []
    for source, dlq in pairs:
        original.extend(poison(api, source))
    # Both tasks are admitted while their messages are unavailable. A deferred
    # constraint fails COMMIT after transfer and checkpoint statements succeeded.
    with sqlite3.connect(database) as db:
        db.execute('UPDATE messages SET available=?', [int(time.time() * 1000) + 60000])
    for source, dlq in pairs:
        api.start_message_move_task(SourceArn=arn(api, dlq), DestinationArn=arn(api, source))
    with sqlite3.connect(database) as db:
        db.execute('CREATE TABLE redrive_commit_failure (task TEXT, queue INTEGER REFERENCES queues(id) DEFERRABLE INITIALLY DEFERRED)')
        db.execute("""CREATE TRIGGER reject_redrive_commit AFTER UPDATE ON sqs_move_tasks
            WHEN json_extract(NEW.document,'$.ApproximateNumberOfMessagesMoved')>0
            BEGIN INSERT INTO redrive_commit_failure VALUES(NEW.handle,-1); END""")
        db.execute('UPDATE messages SET available=0')
        db.execute('UPDATE sqs_move_tasks SET next=0')
    # SQS requests advance due tasks before reading their state. Drive the failed
    # commit synchronously; the embedded router need not install a log subscriber.
    for _, dlq in pairs:
        task = api.list_message_move_tasks(SourceArn=arn(api, dlq))['Results'][0]
        assert task['Status'] == 'RUNNING' and task['ApproximateNumberOfMessagesMoved'] == 0
    with sqlite3.connect(database) as db:
        assert {row[0] for row in db.execute('SELECT id FROM messages')} == set(original)
        assert db.execute("SELECT count(*) FROM messages m JOIN queues q ON q.id=m.queue WHERE q.name LIKE '%-source'").fetchone()[0] == 0
        assert db.execute("SELECT json_extract(document,'$.ApproximateNumberOfMessagesMoved') FROM sqs_move_tasks").fetchall() == [(0,), (0,)]
        assert db.execute('SELECT count(*) FROM redrive_commit_failure').fetchone()[0] == 0
        db.execute('DROP TRIGGER reject_redrive_commit')
        db.execute('DROP TABLE redrive_commit_failure')
    for source, dlq in pairs:
        assert wait_task(api, arn(api, dlq))['ApproximateNumberOfMessagesMoved'] == 1
        delivered = receive(api, source)
        assert len(delivered) == 1 and delivered[0]['Body'] == 'message-0'
        assert delivered[0]['MessageId'] not in original
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM messages').fetchone()[0] == 2
