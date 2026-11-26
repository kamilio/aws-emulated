import json
import os
import sqlite3
import time
import xml.etree.ElementTree as ET

import pytest
import requests
from botocore.exceptions import ClientError
from test_sns import client


def queues(api,name,fifo=False,retention=60):
    suffix='.fifo' if fifo else ''
    common={'FifoQueue':'true','ContentBasedDeduplication':'true'} if fifo else {}
    dlq=api.create_queue(QueueName=name+'-dead'+suffix,Attributes={**common,'MessageRetentionPeriod':str(retention),'VisibilityTimeout':'0'})['QueueUrl']
    arn=api.get_queue_attributes(QueueUrl=dlq,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    source=api.create_queue(QueueName=name+'-source'+suffix,Attributes={**common,'VisibilityTimeout':'0','MessageRetentionPeriod':'1209600','RedrivePolicy':json.dumps({'deadLetterTargetArn':arn,'maxReceiveCount':1})})['QueueUrl']
    source_arn=api.get_queue_attributes(QueueUrl=source,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    return source,dlq,source_arn


def receive(api,url,**options):
    return api.receive_message(QueueUrl=url,MessageSystemAttributeNames=['All'],MessageAttributeNames=['All'],**options).get('Messages',[])


@pytest.mark.parametrize('fifo',[False,True])
@pytest.mark.parametrize('age',[5,61])
def test_sqs_dead_letter_retention_history_attribution_and_ciphertext(emulator,name,fifo,age):
    _,endpoint,database=emulator();api=client(endpoint,'sqs');source,dlq,source_arn=queues(api,name,fifo)
    options={'MessageGroupId':'group','MessageDeduplicationId':'dedup'} if fifo else {}
    sent=api.send_message(QueueUrl=source,MessageBody='retain encrypted data',MessageAttributes={'kind':{'DataType':'String','StringValue':'poison'}},**options)
    with sqlite3.connect(database) as db:
        db.execute('UPDATE messages SET sent=sent-?,expires=expires-? WHERE id=?',[age*1000,age*1000,sent['MessageId']])
        original=db.execute('SELECT body,encryption,sent,sequence FROM messages WHERE id=?',[sent['MessageId']]).fetchone()
    assert original[0]!='retain encrypted data' and original[1]
    first=receive(api,source)[0]
    assert first['Attributes']['ApproximateReceiveCount']=='1' and 'DeadLetterQueueSourceArn' not in first['Attributes']
    assert receive(api,source)==[]
    with sqlite3.connect(database) as db:
        moved=db.execute('SELECT body,encryption,sent,sequence,expires FROM messages WHERE id=?',[sent['MessageId']]).fetchone()
    assert moved[:3]==original[:3] and moved[3]>original[3]
    if fifo:assert abs(moved[4]-int(time.time()*1000)-60000)<5000
    else:assert moved[4]==original[2]+60000
    delivered=receive(api,dlq)
    if not fifo and age>60:
        assert delivered==[]
        return
    event=delivered[0]
    assert event['Body']=='retain encrypted data' and event['MessageId']==sent['MessageId']
    assert event['MessageAttributes']['kind']['StringValue']=='poison'
    assert event['Attributes']['SentTimestamp']==first['Attributes']['SentTimestamp']
    assert event['Attributes']['ApproximateFirstReceiveTimestamp']==first['Attributes']['ApproximateFirstReceiveTimestamp']
    assert event['Attributes']['ApproximateReceiveCount']=='2'
    assert event['Attributes']['DeadLetterQueueSourceArn']==source_arn
    if fifo:
        assert event['Attributes']['MessageDeduplicationId']==sent['MessageId']
        assert int(event['Attributes']['SequenceNumber'])>int(sent['SequenceNumber'])
        assert event['Attributes']['MessageGroupId']=='group'
    with pytest.raises(ClientError):api.delete_message(QueueUrl=source,ReceiptHandle=first['ReceiptHandle'])


def test_sqs_dead_letter_longer_retention_uses_destination_period(emulator,name):
    _,endpoint,database=emulator();api=client(endpoint,'sqs');source,dlq,_=queues(api,name,retention=600)
    api.set_queue_attributes(QueueUrl=source,Attributes={'MessageRetentionPeriod':'60'})
    sent=api.send_message(QueueUrl=source,MessageBody='longer DLQ life')['MessageId']
    with sqlite3.connect(database) as db:db.execute('UPDATE messages SET sent=sent-50000,expires=expires-50000 WHERE id=?',[sent])
    assert receive(api,source);assert receive(api,source)==[]
    with sqlite3.connect(database) as db:
        at,expires=db.execute('SELECT sent,expires FROM messages WHERE id=?',[sent]).fetchone()
        assert expires-at==600000
    assert receive(api,dlq)[0]['Body']=='longer DLQ life'


def test_sqs_dead_letter_fifo_order_follows_arrival_and_source_ids_are_distinct(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint,'sqs');source,dlq,origin=queues(api,name,True)
    old=api.send_message(QueueUrl=source,MessageBody='same body',MessageGroupId='shared',MessageDeduplicationId='source-token')
    direct=api.send_message(QueueUrl=dlq,MessageBody='direct',MessageGroupId='shared',MessageDeduplicationId='direct-token')
    assert receive(api,source);assert receive(api,source)==[]
    first=receive(api,dlq)[0];assert first['MessageId']==direct['MessageId']
    api.delete_message(QueueUrl=dlq,ReceiptHandle=first['ReceiptHandle'])
    second=receive(api,dlq)[0]
    assert second['MessageId']==old['MessageId'] and second['Attributes']['MessageDeduplicationId']==old['MessageId']
    assert second['Attributes']['DeadLetterQueueSourceArn']==origin


def test_sqs_dead_letter_insert_failure_restores_source_and_receipt(emulator,name):
    _,endpoint,database=emulator();api=client(endpoint,'sqs');source,_,_=queues(api,name)
    sent=api.send_message(QueueUrl=source,MessageBody='atomic')['MessageId'];first=receive(api,source)[0]
    with sqlite3.connect(database) as db:
        original=db.execute('SELECT * FROM messages WHERE id=?',[sent]).fetchone()
        db.execute("CREATE TRIGGER fail_dlq BEFORE INSERT ON messages WHEN NEW.dead_letter_source IS NOT NULL BEGIN SELECT RAISE(ABORT,'injected DLQ move failure'); END")
    with pytest.raises(ClientError):receive(api,source)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT * FROM messages WHERE id=?',[sent]).fetchone()==original
        db.execute('DROP TRIGGER fail_dlq')
    api.delete_message(QueueUrl=source,ReceiptHandle=first['ReceiptHandle'])
    assert receive(api,source)==[]


def test_sqs_dead_letter_source_selection_query_protocol_and_restart(emulator,name):
    process,endpoint,_=emulator();api=client(endpoint,'sqs');source,dlq,origin=queues(api,name)
    api.send_message(QueueUrl=source,MessageBody='source attribution')
    assert receive(api,source);assert receive(api,source)==[]
    process.kill();process.wait(timeout=10);emulator()
    selected=api.receive_message(QueueUrl=dlq,MessageSystemAttributeNames=['DeadLetterQueueSourceArn'])['Messages'][0]
    assert selected['Attributes']=={'DeadLetterQueueSourceArn':origin}
    raw=requests.post(endpoint,data={'Action':'ReceiveMessage','Version':'2012-11-05','QueueUrl':dlq,'AttributeName.1':'DeadLetterQueueSourceArn'},timeout=5)
    assert raw.status_code==200,raw.text
    root=ET.fromstring(raw.content)
    assert any(node.text==origin for node in root.iter() if node.tag.endswith('Value'))
    filtered=api.receive_message(QueueUrl=dlq,MessageSystemAttributeNames=['SentTimestamp'])['Messages'][0]
    assert set(filtered['Attributes'])=={'SentTimestamp'}


def test_sqs_dead_letter_existing_database_and_sqs_only_build(emulator,name):
    binary=os.environ.get('AWS_MOCK_SQS_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_SQS_BINARY')
    process,endpoint,database=emulator(executable=binary);api=client(endpoint,'sqs');source,dlq,origin=queues(api,name)
    api.send_message(QueueUrl=source,MessageBody='old schema')
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:db.execute('ALTER TABLE messages DROP COLUMN dead_letter_source')
    emulator(executable=binary)
    assert receive(api,source);assert receive(api,source)==[]
    assert receive(api,dlq)[0]['Attributes']['DeadLetterQueueSourceArn']==origin
    with sqlite3.connect(database) as db:
        tables={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert not {'s3_objects','lambda_functions','dynamodb_tables','msk_clusters'} & tables


@pytest.mark.parametrize('fifo',[False,True])
def test_sqs_chained_dead_letters_count_deliveries_in_each_queue(emulator,name,fifo):
    process,endpoint,_=emulator();api=client(endpoint,'sqs');source,dlq,source_arn=queues(api,name,fifo)
    suffix='.fifo' if fifo else ''
    archive=api.create_queue(QueueName=name+'-archive'+suffix,Attributes={'VisibilityTimeout':'0',**({'FifoQueue':'true'} if fifo else {})})['QueueUrl']
    archive_arn=api.get_queue_attributes(QueueUrl=archive,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    dlq_arn=api.get_queue_attributes(QueueUrl=dlq,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    api.set_queue_attributes(QueueUrl=dlq,Attributes={'RedrivePolicy':json.dumps({'deadLetterTargetArn':archive_arn,'maxReceiveCount':2})})
    api.set_queue_attributes(QueueUrl=archive,Attributes={'RedrivePolicy':json.dumps({'deadLetterTargetArn':source_arn,'maxReceiveCount':1})})
    options={'MessageGroupId':'group','MessageDeduplicationId':'dedup'} if fifo else {}
    original=api.send_message(QueueUrl=source,MessageBody='chained retries',**options)['MessageId']
    assert receive(api,source)[0]['Attributes']['ApproximateReceiveCount']=='1'
    assert not receive(api,source)
    assert receive(api,dlq)[0]['Attributes']['ApproximateReceiveCount']=='2'
    process.kill();process.wait(timeout=10);emulator()
    assert receive(api,dlq)[0]['Attributes']['ApproximateReceiveCount']=='3'
    assert not receive(api,dlq)
    message=receive(api,archive)[0]
    assert message['MessageId']==original and message['Attributes']['ApproximateReceiveCount']=='4'
    assert message['Attributes']['DeadLetterQueueSourceArn']==dlq_arn
    assert not receive(api,archive)
    returned=receive(api,source)[0]
    assert returned['MessageId']==original and returned['Attributes']['ApproximateReceiveCount']=='5'
    assert returned['Attributes']['DeadLetterQueueSourceArn']==archive_arn


@pytest.mark.parametrize('fail_migration',[False,True])
def test_sqs_per_queue_count_migration_preserves_receipts_and_rolls_back(emulator,name,fail_migration):
    process,endpoint,database=emulator();api=client(endpoint,'sqs');source,dlq,_=queues(api,name)
    target=api.get_queue_attributes(QueueUrl=dlq,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    api.set_queue_attributes(QueueUrl=source,Attributes={'RedrivePolicy':json.dumps({'deadLetterTargetArn':target,'maxReceiveCount':2})})
    sent=api.send_message(QueueUrl=source,MessageBody='migrated history')['MessageId']
    first=receive(api,source)[0]
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('ALTER TABLE messages DROP COLUMN queue_receives')
        if fail_migration:db.execute("CREATE TRIGGER fail_migration BEFORE UPDATE ON messages BEGIN SELECT RAISE(ABORT,'injected migration failure'); END")
    if fail_migration:
        with pytest.raises(AssertionError):emulator()
        with sqlite3.connect(database) as db:
            assert 'queue_receives' not in {row[1] for row in db.execute('PRAGMA table_info(messages)')}
            assert db.execute('SELECT receipt,receives FROM messages').fetchone()==(first['ReceiptHandle'],1)
            db.execute('DROP TRIGGER fail_migration')
    emulator()
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT receipt,receives,queue_receives FROM messages').fetchone()==(first['ReceiptHandle'],1,1)
    assert receive(api,source)[0]['Attributes']['ApproximateReceiveCount']=='2'
    assert not receive(api,source)
    message=receive(api,dlq)[0]
    assert message['MessageId']==sent and message['Attributes']['ApproximateReceiveCount']=='3'
    with sqlite3.connect(database) as db:assert db.execute('SELECT queue_receives FROM messages').fetchone()[0]==1
