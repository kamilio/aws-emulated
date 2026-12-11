"""SQS envelope encryption and requester-scoped KMS data-key reuse.

https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-key-management.html
https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-server-side-encryption.html
"""
import json
import sqlite3
import pytest
from test_sqs_kms_authorization import encrypted, denied
from test_sqs_resource_policy import queues, identity, grant, document
from test_discovered_logs import services
from test_discovered_credentials import api


def test_producer_cache_survives_kms_revocation_but_consumer_is_separate(encrypted):
    q=encrypted
    identity(q,grant('sqs:*'),grant(['kms:GenerateDataKey','kms:Decrypt'],q['key']))
    q['client'].send_message(QueueUrl=q['url'],MessageBody='first')
    identity(q,grant('sqs:*'))
    q['client'].send_message(QueueUrl=q['url'],MessageBody='cached')
    denied(q['client'].receive_message,QueueUrl=q['url'])
    identity(q,grant('sqs:*'),grant('kms:Decrypt',q['key']))
    assert q['client'].receive_message(QueueUrl=q['url'],VisibilityTimeout=0)['Messages'][0]['Body']=='first'
    identity(q,grant('sqs:*'))
    assert q['client'].receive_message(QueueUrl=q['url'],VisibilityTimeout=0)['Messages'][0]['Body']=='first'
    # SQS permissions are always live, even when its data key is cached.
    identity(q,grant([]))
    from botocore.exceptions import ClientError
    with pytest.raises(ClientError,match='AccessDenied'):
        q['client'].send_message(QueueUrl=q['url'],MessageBody='queue access revoked')


def envelopes(q):
    with sqlite3.connect(q['database']) as db:
        return [(body,json.loads(metadata)) for body,metadata in db.execute('SELECT body,encryption FROM messages ORDER BY sequence')]


def test_same_producer_reuses_envelope_but_other_users_and_queues_do_not(encrypted):
    q=encrypted;identity(q,grant('sqs:*'),grant('kms:*',q['key']))
    q['client'].send_message_batch(QueueUrl=q['url'],Entries=[{'Id':str(i),'MessageBody':'private body '+str(i)} for i in range(10)])
    rows=envelopes(q)
    assert len({v['DataKey']['CiphertextBlob'] for _,v in rows})==1
    assert len({body for body,_ in rows})==10
    assert all('private body' not in body for body,_ in rows)
    q['root'].send_message(QueueUrl=q['url'],MessageBody='different requester')
    assert envelopes(q)[-1][1]['DataKey']!=rows[0][1]['DataKey']
    other=q['root'].create_queue(QueueName='other',Attributes={'KmsMasterKeyId':q['key']})['QueueUrl']
    q['client'].send_message(QueueUrl=other,MessageBody='different queue')
    assert envelopes(q)[-1][1]['DataKey']!=rows[0][1]['DataKey']
    # The in-memory cache is not present in the database, WAL, or durable schema.
    with sqlite3.connect(q['database']) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE '%data_key%'").fetchall()
        assert db.execute('SELECT count(*) FROM sqs_keys').fetchone()==(0,)


def test_cached_producer_does_not_authorize_other_users(encrypted):
    q=encrypted;q['root'].send_message(QueueUrl=q['url'],MessageBody='root')
    denied(q['client'].send_message,QueueUrl=q['url'],MessageBody='different caller')
    denied(q['client'].receive_message,QueueUrl=q['url'])


def test_recreated_queue_and_restarted_process_have_cold_caches(encrypted,emulator,services):
    q=encrypted;identity(q,grant('sqs:*'),grant('kms:*',q['key']))
    q['client'].send_message(QueueUrl=q['url'],MessageBody='before restart')
    original=envelopes(q)[0][1]['DataKey']
    assert q['client'].receive_message(QueueUrl=q['url'],VisibilityTimeout=0)['Messages']
    q['process'].kill();q['process'].wait(timeout=15)
    if q['mode']=='combined':q['process'],_,_=emulator()
    else:
        q['process'],endpoint,_=services('sqs');q['client']=api('sqs',endpoint,q['credentials']);q['root']=api('sqs',endpoint)
    identity(q,grant('sqs:*'))
    denied(q['client'].receive_message,QueueUrl=q['url'])
    denied(q['client'].send_message,QueueUrl=q['url'],MessageBody='cold producer')
    identity(q,grant('sqs:*'),grant('kms:*',q['key']))
    assert q['client'].receive_message(QueueUrl=q['url'],VisibilityTimeout=0)['Messages'][0]['Body']=='before restart'
    q['client'].send_message(QueueUrl=q['url'],MessageBody='new data key')
    assert envelopes(q)[-1][1]['DataKey']!=original
    q['root'].delete_queue(QueueUrl=q['url'])
    q['url']=q['root'].create_queue(QueueName='events',Attributes={'KmsMasterKeyId':q['key']})['QueueUrl']
    identity(q,grant('sqs:*'))
    denied(q['client'].send_message,QueueUrl=q['url'],MessageBody='replacement cold')


def test_key_change_uses_new_envelope_and_keeps_old_messages_readable(encrypted):
    q=encrypted;identity(q,grant('sqs:*'),grant('kms:*'))
    q['client'].send_message(QueueUrl=q['url'],MessageBody='old')
    first=envelopes(q)[0][1]
    key=q['kms'].create_key()['KeyMetadata']['Arn']
    q['root'].set_queue_attributes(QueueUrl=q['url'],Attributes={'KmsMasterKeyId':key})
    q['client'].send_message(QueueUrl=q['url'],MessageBody='new')
    last=envelopes(q)[-1][1]
    assert last['KmsKeyId']==key and last['DataKey']!=first['DataKey']
    values=q['client'].receive_message(QueueUrl=q['url'],MaxNumberOfMessages=10)['Messages']
    assert [v['Body'] for v in values]==['old','new']


def test_warm_cache_does_not_hide_ciphertext_or_envelope_tampering(encrypted):
    q=encrypted;identity(q,grant('sqs:*'),grant('kms:*'))
    q['client'].send_message_batch(QueueUrl=q['url'],Entries=[{'Id':'a','MessageBody':'one'},{'Id':'b','MessageBody':'two'}])
    assert len(q['client'].receive_message(QueueUrl=q['url'],MaxNumberOfMessages=10,VisibilityTimeout=0)['Messages'])==2
    from botocore.exceptions import ClientError
    with sqlite3.connect(q['database']) as db:
        rows=db.execute('SELECT id,body,encryption FROM messages ORDER BY sequence').fetchall()
        db.execute('UPDATE messages SET body=? WHERE id=?',[rows[0][1],rows[1][0]])
    with pytest.raises(ClientError):q['client'].receive_message(QueueUrl=q['url'],MaxNumberOfMessages=10,VisibilityTimeout=0)
    with sqlite3.connect(q['database']) as db:
        assert db.execute('SELECT receives FROM messages').fetchall()==[(1,),(1,)]
        db.execute('UPDATE messages SET body=? WHERE id=?',[rows[1][1],rows[1][0]])
        metadata=json.loads(rows[1][2]);metadata['DataKey']['Id']='20000000-0000-0000-0000-000000000000'
        db.execute('UPDATE messages SET encryption=? WHERE id=?',[json.dumps(metadata),rows[1][0]])
    with pytest.raises(ClientError):q['client'].receive_message(QueueUrl=q['url'],MaxNumberOfMessages=10,VisibilityTimeout=0)


def test_minimum_reuse_period_expires_for_both_directions(encrypted):
    import time
    q=encrypted;identity(q,grant('sqs:*'),grant('kms:*'))
    q['root'].set_queue_attributes(QueueUrl=q['url'],Attributes={'KmsDataKeyReusePeriodSeconds':'60'})
    q['client'].send_message(QueueUrl=q['url'],MessageBody='initial')
    assert q['client'].receive_message(QueueUrl=q['url'],VisibilityTimeout=0)['Messages']
    identity(q,grant('sqs:*'))
    q['client'].send_message(QueueUrl=q['url'],MessageBody='warm')
    assert q['client'].receive_message(QueueUrl=q['url'],VisibilityTimeout=0)['Messages']
    time.sleep(61)
    denied(q['client'].send_message,QueueUrl=q['url'],MessageBody='expired producer')
    denied(q['client'].receive_message,QueueUrl=q['url'])
    identity(q,grant('sqs:*'),grant('kms:*'))
    q['client'].send_message(QueueUrl=q['url'],MessageBody='refreshed')
    assert envelopes(q)[0][1]['DataKey']!=envelopes(q)[-1][1]['DataKey']
    assert len(q['client'].receive_message(QueueUrl=q['url'],MaxNumberOfMessages=10)['Messages'])==3


def test_role_session_names_share_producer_cache(encrypted,services):
    q=encrypted
    sts=api('sts',q['endpoint'] if q['mode']=='combined' else services('sts')[1])
    role=q['iam'].create_role(RoleName='producer',AssumeRolePolicyDocument=document(grant('sts:AssumeRole',Principal={'AWS':f"arn:aws:iam::111122223333:root"})))['Role']['Arn']
    q['iam'].put_role_policy(RoleName='producer',PolicyName='queue',PolicyDocument=document(grant('sqs:*'),grant('kms:*')))
    callers=[]
    for name in ['first','second']:
        credentials=sts.assume_role(RoleArn=role,RoleSessionName=name)['Credentials']
        caller=api('sqs',q['endpoint'],credentials);callers.append(caller)
        caller.send_message(QueueUrl=q['url'],MessageBody=name)
    assert envelopes(q)[0][1]['DataKey']==envelopes(q)[1][1]['DataKey']
    q['iam'].put_role_policy(RoleName='producer',PolicyName='queue',PolicyDocument=document(grant('sqs:*')))
    callers[1].send_message(QueueUrl=q['url'],MessageBody='warm role')
    denied(callers[1].receive_message,QueueUrl=q['url'])


def test_independent_batches_call_kms_only_for_envelope_keys(services,tmp_path):
    from test_autoscaling_discovered_tracking import cw_delay
    from types import SimpleNamespace
    import base64
    _,ke,_=services('kms');_,se,_=services('sqs');kms=api('kms',ke);sqs=api('sqs',se)
    key=kms.create_key()['KeyMetadata']['Arn'];url=sqs.create_queue(QueueName='throughput',Attributes={'KmsMasterKeyId':key})['QueueUrl']
    with cw_delay(SimpleNamespace(root=tmp_path),services,operation='',service='kms') as (_,release,calls):
        release.set()
        for batch in range(10):
            result=sqs.send_message_batch(QueueUrl=url,Entries=[{'Id':str(i),'MessageBody':str(batch*10+i)+'x'*1000} for i in range(10)])
            assert len(result['Successful'])==10
        assert len(calls)==1 and len(base64.b64decode(calls[0]['Records'][0]['Plaintext']))==32
        for _ in range(10):assert len(sqs.receive_message(QueueUrl=url,MaxNumberOfMessages=10)['Messages'])==10
        assert len(calls)==2
        assert len(base64.b64decode(calls[1]['Records'][0]['CiphertextBlob']))<1024


def test_expired_keys_survive_kms_outage_then_recheck_disabled_key(services):
    import time
    from botocore.exceptions import ClientError
    kp,ke,_=services('kms');_,se,_=services('sqs');kms=api('kms',ke);sqs=api('sqs',se)
    key=kms.create_key()['KeyMetadata']['Arn'];url=sqs.create_queue(QueueName='outage',Attributes={'KmsMasterKeyId':key,'KmsDataKeyReusePeriodSeconds':'60'})['QueueUrl']
    sqs.send_message(QueueUrl=url,MessageBody='before outage')
    assert sqs.receive_message(QueueUrl=url,VisibilityTimeout=0)['Messages']
    kp.kill();kp.wait(timeout=15)
    sqs.send_message(QueueUrl=url,MessageBody='warm during outage')
    assert sqs.receive_message(QueueUrl=url,VisibilityTimeout=0)['Messages']
    time.sleep(61)
    sqs.send_message(QueueUrl=url,MessageBody='expired during outage')
    assert sqs.receive_message(QueueUrl=url,VisibilityTimeout=0)['Messages']
    kp,ke,_=services('kms');kms=api('kms',ke);kms.disable_key(KeyId=key)
    with pytest.raises(ClientError,match='KmsDisabled|KMS.DisabledException'):sqs.send_message(QueueUrl=url,MessageBody='must refresh')
    with pytest.raises(ClientError,match='KmsDisabled|KMS.DisabledException'):sqs.receive_message(QueueUrl=url)
    # A definitive rejection invalidates the stale cache; a later outage
    # must not revive an envelope that KMS has already refused.
    kp.kill();kp.wait(timeout=15)
    with pytest.raises(ClientError):sqs.send_message(QueueUrl=url,MessageBody='revoked during outage')
    with pytest.raises(ClientError):sqs.receive_message(QueueUrl=url)
    _,ke,_=services('kms');kms=api('kms',ke);kms.enable_key(KeyId=key)
    sqs.send_message(QueueUrl=url,MessageBody='recovered')
    assert len(sqs.receive_message(QueueUrl=url,MaxNumberOfMessages=10)['Messages'])==4


def test_pre_envelope_messages_remain_readable(emulator):
    import os
    binary=os.environ.get('AWS_MOCK_PREVIOUS_SQS_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_PREVIOUS_SQS_BINARY to the pre-envelope full binary')
    process,endpoint,_=emulator(executable=binary);kms=api('kms',endpoint);sqs=api('sqs',endpoint)
    key=kms.create_key()['KeyMetadata']['Arn'];url=sqs.create_queue(QueueName='upgrade',Attributes={'KmsMasterKeyId':key})['QueueUrl']
    sqs.send_message(QueueUrl=url,MessageBody='legacy encrypted body')
    process.kill();process.wait(timeout=15);emulator()
    sqs.send_message(QueueUrl=url,MessageBody='envelope encrypted body')
    assert [v['Body'] for v in sqs.receive_message(QueueUrl=url,MaxNumberOfMessages=10)['Messages']]==['legacy encrypted body','envelope encrypted body']


def test_alias_update_takes_effect_when_producer_cache_is_refreshed(encrypted,emulator,services):
    q=encrypted;identity(q,grant('sqs:*'),grant('kms:*'))
    q['kms'].create_alias(AliasName='alias/cache',TargetKeyId=q['key'])
    q['root'].set_queue_attributes(QueueUrl=q['url'],Attributes={'KmsMasterKeyId':'alias/cache'})
    q['client'].send_message(QueueUrl=q['url'],MessageBody='first target')
    other=q['kms'].create_key()['KeyMetadata']['Arn'];q['kms'].update_alias(AliasName='alias/cache',TargetKeyId=other)
    q['client'].send_message(QueueUrl=q['url'],MessageBody='cached target')
    assert [metadata['KmsKeyId'] for _,metadata in envelopes(q)]==[q['key'],q['key']]
    q['process'].kill();q['process'].wait(timeout=15)
    if q['mode']=='combined':emulator()
    else:services('sqs')
    q['client'].send_message(QueueUrl=q['url'],MessageBody='new target')
    assert envelopes(q)[-1][1]['KmsKeyId']==other
    assert len(q['client'].receive_message(QueueUrl=q['url'],MaxNumberOfMessages=10)['Messages'])==3


def test_dead_letter_consumer_cannot_reuse_source_queue_cache(encrypted):
    q=encrypted;identity(q,grant('sqs:*'),grant('kms:*'))
    dead=q['root'].create_queue(QueueName='dead')['QueueUrl']
    arn=q['root'].get_queue_attributes(QueueUrl=dead,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    q['root'].set_queue_attributes(QueueUrl=q['url'],Attributes={'VisibilityTimeout':'0','RedrivePolicy':json.dumps({'deadLetterTargetArn':arn,'maxReceiveCount':1})})
    q['client'].send_message(QueueUrl=q['url'],MessageBody='dead letter')
    assert q['client'].receive_message(QueueUrl=q['url'])['Messages']
    assert not q['root'].receive_message(QueueUrl=q['url']).get('Messages')
    identity(q,grant('sqs:*'))
    denied(q['client'].receive_message,QueueUrl=dead)
    identity(q,grant('sqs:*'),grant('kms:Decrypt',q['key']))
    assert q['client'].receive_message(QueueUrl=dead)['Messages'][0]['Body']=='dead letter'
