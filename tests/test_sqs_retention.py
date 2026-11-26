import json
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_sns import client
from test_sqs_dead_letters import queues, receive
from test_sqs_redrive import arn, wait_task


@pytest.mark.parametrize('fifo',[False,True])
def test_retention_shortening_expires_existing_visible_delayed_and_inflight_messages(emulator,name,fifo):
    _,endpoint,database=emulator();api=client(endpoint,'sqs')
    queue=api.create_queue(QueueName=name+('.fifo' if fifo else ''),Attributes={'MessageRetentionPeriod':'600',**({'FifoQueue':'true'} if fifo else {})})['QueueUrl']
    ids=[]
    for index in range(3):
        options={'MessageGroupId':str(index),'MessageDeduplicationId':str(index)} if fifo else {}
        ids.append(api.send_message(QueueUrl=queue,MessageBody=f'old-{index}',**options)['MessageId'])
    held=receive(api,queue,VisibilityTimeout=300)[0]
    with sqlite3.connect(database) as db:
        db.execute('UPDATE messages SET sent=sent-120000,expires=expires-120000')
        db.execute('UPDATE messages SET available=? WHERE id=?',[int(time.time()*1000)+300000,ids[-1]])
    api.set_queue_attributes(QueueUrl=queue,Attributes={'MessageRetentionPeriod':'60'})
    assert not receive(api,queue,MaxNumberOfMessages=10)
    attrs=api.get_queue_attributes(QueueUrl=queue,AttributeNames=['All'])['Attributes']
    assert all(attrs[key]=='0' for key in ['ApproximateNumberOfMessages','ApproximateNumberOfMessagesNotVisible','ApproximateNumberOfMessagesDelayed'])
    with pytest.raises(ClientError):api.delete_message(QueueUrl=queue,ReceiptHandle=held['ReceiptHandle'])
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM messages').fetchone()[0]==0


def test_retention_extension_preserves_receipt_and_does_not_revive_expired_messages(emulator,name):
    process,endpoint,database=emulator();api=client(endpoint,'sqs')
    queue=api.create_queue(QueueName=name,Attributes={'MessageRetentionPeriod':'60'})['QueueUrl']
    live=api.send_message(QueueUrl=queue,MessageBody='extend me')['MessageId']
    held=receive(api,queue,VisibilityTimeout=300)[0]
    expired=api.send_message(QueueUrl=queue,MessageBody='already expired')['MessageId']
    with sqlite3.connect(database) as db:
        db.execute('UPDATE messages SET sent=sent-50000,expires=expires-50000 WHERE id=?',[live])
        db.execute('UPDATE messages SET sent=sent-61000,expires=expires-61000 WHERE id=?',[expired])
        original=db.execute('SELECT body,encryption,receipt,available FROM messages WHERE id=?',[live]).fetchone()
    api.set_queue_attributes(QueueUrl=queue,Attributes={'MessageRetentionPeriod':'120'})
    process.kill();process.wait(timeout=10);emulator()
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT id FROM messages').fetchall()==[(live,)]
        assert db.execute('SELECT body,encryption,receipt,available FROM messages').fetchone()==original
        assert db.execute('SELECT expires-sent FROM messages').fetchone()[0]==120000
        db.execute('UPDATE messages SET sent=sent-15000,expires=expires-15000')
    api.change_message_visibility(QueueUrl=queue,ReceiptHandle=held['ReceiptHandle'],VisibilityTimeout=0)
    assert receive(api,queue,VisibilityTimeout=0)[0]['Body']=='extend me'
    api.set_queue_attributes(QueueUrl=queue,Attributes={'MessageRetentionPeriod':'60'})
    assert not receive(api,queue)


@pytest.mark.parametrize('fifo',[False,True])
def test_dead_letter_retention_update_uses_actual_retention_origin(emulator,name,fifo):
    _,endpoint,database=emulator();api=client(endpoint,'sqs');source,dlq,_=queues(api,name,fifo,retention=600)
    options={'MessageGroupId':'group','MessageDeduplicationId':'token'} if fifo else {}
    sent=api.send_message(QueueUrl=source,MessageBody='older than the new retention',**options)['MessageId']
    with sqlite3.connect(database) as db:db.execute('UPDATE messages SET sent=sent-120000,expires=expires-120000')
    assert receive(api,source);assert not receive(api,source)
    api.set_queue_attributes(QueueUrl=dlq,Attributes={'MessageRetentionPeriod':'60'})
    received=receive(api,dlq)
    if not fifo:assert received==[];return
    assert received[0]['MessageId']==sent
    assert int(received[0]['Attributes']['SentTimestamp'])<int(time.time()*1000)-100000
    with sqlite3.connect(database) as db:
        expires=db.execute('SELECT expires FROM messages').fetchone()[0]
        assert 50000<expires-int(time.time()*1000)<=60000
    api.set_queue_attributes(QueueUrl=dlq,Attributes={'MessageRetentionPeriod':'120'})
    assert receive(api,dlq)[0]['MessageId']==sent
    with sqlite3.connect(database) as db:assert db.execute('SELECT expires FROM messages').fetchone()[0]==expires+60000


@pytest.mark.parametrize('failure',['update','delete'])
def test_retention_update_failure_rolls_back_attributes_and_messages(emulator,name,failure):
    _,endpoint,database=emulator();api=client(endpoint,'sqs')
    queue=api.create_queue(QueueName=name,Attributes={'MessageRetentionPeriod':'600'})['QueueUrl']
    api.send_message(QueueUrl=queue,MessageBody='atomic retention')
    with sqlite3.connect(database) as db:
        db.execute('UPDATE messages SET sent=sent-120000,expires=expires-120000')
        before=db.execute('SELECT * FROM messages').fetchall()
        db.execute(f"CREATE TRIGGER fail_retention BEFORE {failure.upper()} ON messages BEGIN SELECT RAISE(ABORT,'injected retention failure'); END")
    with pytest.raises(ClientError):api.set_queue_attributes(QueueUrl=queue,Attributes={'MessageRetentionPeriod':'60','VisibilityTimeout':'99'})
    attributes=api.get_queue_attributes(QueueUrl=queue,AttributeNames=['All'])['Attributes']
    assert attributes['MessageRetentionPeriod']=='600' and attributes['VisibilityTimeout']=='30'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT * FROM messages').fetchall()==before
        db.execute('DROP TRIGGER fail_retention')
    api.set_queue_attributes(QueueUrl=queue,Attributes={'MessageRetentionPeriod':'60'})
    assert not receive(api,queue)


def test_expired_dead_letters_release_orphaned_source_encryption_key(emulator,name):
    _,endpoint,database=emulator();api=client(endpoint,'sqs');source,dlq,_=queues(api,name,retention=600)
    api.send_message(QueueUrl=source,MessageBody='expired source ciphertext')
    with sqlite3.connect(database) as db:db.execute('UPDATE messages SET sent=sent-120000,expires=expires-120000')
    assert receive(api,source);assert not receive(api,source)
    api.delete_queue(QueueUrl=source)
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM sqs_keys WHERE queue IS NULL').fetchone()[0]==1
    api.set_queue_attributes(QueueUrl=dlq,Attributes={'MessageRetentionPeriod':'60'})
    assert not receive(api,dlq)
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM sqs_keys').fetchone()[0]==0
