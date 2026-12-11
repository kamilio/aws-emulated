"""SQS retains ciphertext while an independent KMS process owns the keys."""
import base64
import hashlib
import json
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
import requests
from botocore.exceptions import ClientError

from test_stepfunctions_discovered_events import status_services as services
from test_sns import client
from test_sqs_encryption import receive
from test_service_discovery import publish


def stack(services):
    kp,ke,kd=services('kms');sp,se,sd=services('sqs')
    return sp,kp,client(se,'sqs'),client(ke,'kms'),sd,kd


def stop(process):
    process.kill();process.wait(timeout=10)


def test_alias_rotation_large_messages_restart_and_independent_state(services):
    sp,kp,sqs,kms,sd,_=stack(services)
    first,second=[kms.create_key()['KeyMetadata']['Arn'] for _ in range(2)]
    kms.create_alias(AliasName='alias/queue',TargetKeyId=first)
    url=sqs.create_queue(QueueName='encrypted',Attributes={'KmsMasterKeyId':'alias/queue'})['QueueUrl']
    bodies=['界'*300000,'rotated','managed']
    for index,body in enumerate(bodies):
        if index==1:
            kms.update_alias(AliasName='alias/queue',TargetKeyId=second)
            stop(sp);sp,_,_=services('sqs')  # cold producer resolves the changed alias
        if index==2: sqs.set_queue_attributes(QueueUrl=url,Attributes={'KmsMasterKeyId':'alias/aws/sqs'})
        assert sqs.send_message(QueueUrl=url,MessageBody=body)['MD5OfMessageBody']==hashlib.md5(body.encode()).hexdigest()
    with sqlite3.connect(sd) as db:
        rows=db.execute('SELECT body,encryption FROM messages ORDER BY sequence').fetchall()
        assert all(json.loads(row[1])['Remote'] for row in rows)
        assert [json.loads(row[1])['KmsKeyId'] for row in rows[:2]]==[first,second]
        assert all(base64.b64decode(json.loads(row[1])['DataKey']['CiphertextBlob']).startswith(b'AMK2') for row in rows)
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='kms_keys'").fetchall()
        assert db.execute('SELECT count(*) FROM sqs_keys').fetchone()==(0,)
    stop(sp);stop(kp);services('kms');services('sqs')
    assert [m['Body'] for m in receive(sqs,url)]==bodies
    assert kms.describe_key(KeyId='alias/aws/sqs')['KeyMetadata']['KeyManager']=='AWS'


def test_disabled_keys_and_outages_do_not_change_receipts_or_write_messages(services,tmp_path):
    sp,kp,sqs,kms,sd,_=stack(services);key=kms.create_key()['KeyMetadata']['Arn']
    url=sqs.create_queue(QueueName='encrypted',Attributes={'KmsMasterKeyId':key})['QueueUrl']
    sqs.send_message_batch(QueueUrl=url,Entries=[{'Id':str(i),'MessageBody':str(i)} for i in range(3)])
    kms.disable_key(KeyId=key)
    stop(sp);services('sqs')  # cold caches must reject disabled keys
    with pytest.raises(ClientError,match='KmsDisabled|KMS.DisabledException'): receive(sqs,url)
    response=sqs.send_message_batch(QueueUrl=url,Entries=[{'Id':'bad','MessageBody':'never stored'}])
    assert response['Failed'][0]['Code']=='KmsDisabled' and response['Successful']==[]
    with sqlite3.connect(sd) as db:
        assert db.execute('SELECT receives,receipt,first_received FROM messages').fetchall()==[(0,None,None)]*3
    kms.enable_key(KeyId=key);stop(kp)
    with pytest.raises(ClientError): receive(sqs,url)
    assert sqs.get_queue_attributes(QueueUrl=url,AttributeNames=['ApproximateNumberOfMessages'])['Attributes']['ApproximateNumberOfMessages']=='3'
    services('kms');publish(tmp_path,{})
    with pytest.raises(ClientError,match='ServiceDisabled'): receive(sqs,url)
    publish(tmp_path,services.endpoints)
    assert [m['Body'] for m in receive(sqs,url)]==['0','1','2']


def test_fifo_deduplication_and_receive_attempt_replay_require_no_new_send_key_use(services):
    _,_,sqs,kms,_,_=stack(services);key=kms.create_key()['KeyMetadata']['Arn']
    url=sqs.create_queue(QueueName='encrypted.fifo',Attributes={'FifoQueue':'true','KmsMasterKeyId':key})['QueueUrl']
    args={'QueueUrl':url,'MessageBody':'original','MessageGroupId':'orders','MessageDeduplicationId':'one'}
    sent=sqs.send_message(**args);kms.disable_key(KeyId=key)
    repeated=sqs.send_message(**args)
    assert repeated['MessageId']==sent['MessageId'] and repeated['SequenceNumber']==sent['SequenceNumber']
    with pytest.raises(ClientError,match='KmsDisabled|KMS.DisabledException'): sqs.receive_message(QueueUrl=url,ReceiveRequestAttemptId='attempt')
    kms.enable_key(KeyId=key)
    first=sqs.receive_message(QueueUrl=url,ReceiveRequestAttemptId='attempt',MessageSystemAttributeNames=['All'])['Messages']
    repeated=sqs.receive_message(QueueUrl=url,ReceiveRequestAttemptId='attempt',MessageSystemAttributeNames=['All'])['Messages']
    assert first==repeated and first[0]['Attributes']['ApproximateReceiveCount']=='1'


def test_dead_letters_retain_source_key_after_source_deletion(services):
    sp,_,sqs,kms,_,_=stack(services);key=kms.create_key()['KeyMetadata']['Arn']
    dead=sqs.create_queue(QueueName='dead',Attributes={'SqsManagedSseEnabled':'false'})['QueueUrl']
    arn=sqs.get_queue_attributes(QueueUrl=dead,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    source=sqs.create_queue(QueueName='source',Attributes={'KmsMasterKeyId':key,'VisibilityTimeout':'0','RedrivePolicy':json.dumps({'deadLetterTargetArn':arn,'maxReceiveCount':1})})['QueueUrl']
    sqs.send_message(QueueUrl=source,MessageBody='source encryption')
    assert receive(sqs,source)[0]['Body']=='source encryption'
    kms.disable_key(KeyId=key)
    assert receive(sqs,source)==[]
    sqs.delete_queue(QueueUrl=source);stop(sp);services('sqs')
    with pytest.raises(ClientError,match='KmsDisabled|KMS.DisabledException'): receive(sqs,dead)
    kms.enable_key(KeyId=key)
    assert receive(sqs,dead)[0]['Body']=='source encryption'


def test_failure_and_ciphertext_tampering_roll_back_whole_receive(services):
    _,_,sqs,kms,sd,_=stack(services);key=kms.create_key()['KeyMetadata']['Arn']
    url=sqs.create_queue(QueueName='encrypted',Attributes={'KmsMasterKeyId':key})['QueueUrl']
    result=sqs.send_message_batch(QueueUrl=url,Entries=[{'Id':'a','MessageBody':'one'},{'Id':'b','MessageBody':'two'},{'Id':'invalid','MessageBody':'\x00'}])
    assert len(result['Successful'])==2 and result['Failed'][0]['Code']=='InvalidMessageContents'
    with sqlite3.connect(sd) as db:
        rows=db.execute('SELECT id,body FROM messages ORDER BY sequence').fetchall()
        db.execute('UPDATE messages SET body=? WHERE id=?',(rows[0][1],rows[1][0]))
    with pytest.raises(ClientError,match='KmsInvalidState|KMS.InvalidStateException'): receive(sqs,url)
    with sqlite3.connect(sd) as db:
        assert db.execute('SELECT receives,receipt FROM messages').fetchall()==[(0,None)]*2
        db.execute('UPDATE messages SET body=? WHERE id=?',(rows[1][1],rows[1][0]))
        db.execute("CREATE TRIGGER reject_receipt BEFORE UPDATE ON messages BEGIN SELECT RAISE(ABORT,'receipt failure'); END")
    with pytest.raises(ClientError): receive(sqs,url)
    with sqlite3.connect(sd) as db:
        assert db.execute('SELECT receives,receipt FROM messages').fetchall()==[(0,None)]*2
        db.execute('DROP TRIGGER reject_receipt')
    assert [m['Body'] for m in receive(sqs,url)]==['one','two']


def test_query_protocol_and_private_kms_scope_validation(services):
    _,_,sqs,kms,_,_=stack(services);url=sqs.create_queue(QueueName='missing',Attributes={'KmsMasterKeyId':'alias/missing'})['QueueUrl']
    response=requests.post(sqs.meta.endpoint_url,data={'Action':'SendMessage','Version':'2012-11-05','QueueUrl':url,'MessageBody':'body'},timeout=5)
    assert response.status_code==400 and 'KMS.NotFoundException' in response.text
    key=kms.create_key()['KeyMetadata']['Arn']
    record={'KeyId':key,'Plaintext':base64.b64encode(b'body').decode(),'EncryptionContext':{'aws:sqs:arn':'arn:aws:sqs:us-east-1:111111111111:foreign','MessageId':'20000000-0000-0000-0000-000000000000'}}
    response=requests.post(kms.meta.endpoint_url,headers={'x-amz-target':'AwsEmulatedKms.EncryptSqsMessages'},json={'Records':[record]},timeout=5)
    assert response.status_code==400
    record['EncryptionContext']['aws:sqs:arn']='arn:aws:sqs:us-east-1:000000000000:valid'
    record['EncryptionContext']['MessageId']='invalid'
    assert requests.post(kms.meta.endpoint_url,headers={'x-amz-target':'AwsEmulatedKms.EncryptSqsMessages'},json={'Records':[record]},timeout=5).status_code==400


@pytest.mark.parametrize('change',['replace','attributes'])
def test_slow_kms_does_not_lock_queue_and_stale_send_cannot_commit(services,tmp_path,change):
    from types import SimpleNamespace
    from test_autoscaling_discovered_tracking import cw_delay
    _,_,sqs,kms,sd,_=stack(services);key=kms.create_key()['KeyMetadata']['Arn']
    url=sqs.create_queue(QueueName='concurrent',Attributes={'KmsMasterKeyId':key})['QueueUrl']
    with cw_delay(SimpleNamespace(root=tmp_path),services,'EncryptSqsMessages',service='kms',first_only=True) as (entered,release,_):
        with ThreadPoolExecutor() as pool:
            future=pool.submit(sqs.send_message,QueueUrl=url,MessageBody='must not commit')
            assert entered.wait(5)
            sqs.tag_queue(QueueUrl=url,Tags={'owner':'concurrent'})
            if change=='replace':
                sqs.delete_queue(QueueUrl=url)
                assert sqs.create_queue(QueueName='concurrent',Attributes={'KmsMasterKeyId':key})['QueueUrl']==url
            else: sqs.set_queue_attributes(QueueUrl=url,Attributes={'MaximumMessageSize':'1024'})
            release.set()
            with pytest.raises(ClientError,match='RequestThrottled'): future.result(5)
    assert receive(sqs,url)==[]
    if change=='attributes': assert sqs.list_queue_tags(QueueUrl=url)['Tags']=={'owner':'concurrent'}
    with sqlite3.connect(sd) as db: assert db.execute('SELECT count(*) FROM messages').fetchone()==(0,)


def test_concurrent_receive_cannot_overwrite_another_receipt(services,tmp_path):
    from types import SimpleNamespace
    from test_autoscaling_discovered_tracking import cw_delay
    _,_,sqs,kms,sd,_=stack(services);key=kms.create_key()['KeyMetadata']['Arn']
    url=sqs.create_queue(QueueName='concurrent',Attributes={'KmsMasterKeyId':key})['QueueUrl']
    sqs.send_message(QueueUrl=url,MessageBody='once')
    with cw_delay(SimpleNamespace(root=tmp_path),services,'DecryptSqsMessages',service='kms',first_only=True) as (entered,release,_):
        with ThreadPoolExecutor() as pool:
            future=pool.submit(sqs.receive_message,QueueUrl=url)
            assert entered.wait(5)
            winner=sqs.receive_message(QueueUrl=url)['Messages'][0]
            release.set();assert not future.result(5).get('Messages')
    with sqlite3.connect(sd) as db:
        assert db.execute('SELECT receives,receipt FROM messages').fetchone()==(1,winner['ReceiptHandle'])
    sqs.delete_message(QueueUrl=url,ReceiptHandle=winner['ReceiptHandle'])


def test_redrive_reencrypts_with_destination_key_and_survives_outage_restart(services):
    from test_sqs_redrive import arn,wait_task
    sp,kp,sqs,kms,sd,_=stack(services);first,second=[kms.create_key()['KeyMetadata']['Arn'] for _ in range(2)]
    dead=sqs.create_queue(QueueName='dead',Attributes={'VisibilityTimeout':'0'})['QueueUrl'];dead_arn=arn(sqs,dead)
    source=sqs.create_queue(QueueName='source',Attributes={'KmsMasterKeyId':first,'VisibilityTimeout':'0','RedrivePolicy':json.dumps({'deadLetterTargetArn':dead_arn,'maxReceiveCount':1})})['QueueUrl']
    ids=[sqs.send_message(QueueUrl=source,MessageBody=str(i))['MessageId'] for i in range(3)]
    assert len(receive(sqs,source))==3 and receive(sqs,source)==[]
    sqs.set_queue_attributes(QueueUrl=source,Attributes={'KmsMasterKeyId':second})
    stop(kp);sqs.start_message_move_task(SourceArn=dead_arn)
    time.sleep(.3)
    assert sqs.list_message_move_tasks(SourceArn=dead_arn)['Results'][0]['Status']=='RUNNING'
    stop(sp);services('sqs');services('kms')
    assert wait_task(sqs,dead_arn)['ApproximateNumberOfMessagesMoved']==3
    with sqlite3.connect(sd) as db:
        rows=db.execute('SELECT id,encryption FROM messages').fetchall()
        assert all(row[0] not in ids and json.loads(row[1])['KmsKeyId']==second and json.loads(row[1])['Remote'] for row in rows)
    assert [m['Body'] for m in receive(sqs,source)]==['0','1','2']


def test_lambda_receipts_use_remote_kms_and_preserve_admission_budget(services):
    _,_,sqs,kms,sd,_=stack(services);key=kms.create_key()['KeyMetadata']['Arn']
    url=sqs.create_queue(QueueName='lambda',Attributes={'KmsMasterKeyId':key})['QueueUrl']
    arn=sqs.get_queue_attributes(QueueUrl=url,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    for body in ['a'*1000,'b'*1000]: sqs.send_message(QueueUrl=url,MessageBody=body)
    def call(action,input):
        result=requests.post(sqs.meta.endpoint_url,headers={'x-amz-target':'AwsEmulatedSqs.'+action},json={'SourceARN':arn,**input},timeout=5)
        assert result.status_code==200,result.text
        return result.json()
    result=call('ReceiveLambdaMessages',{'Bytes':2000,'MaxNumberOfMessages':10})
    assert result['Full'] and len(result['Messages'])==1
    with sqlite3.connect(sd) as db: assert db.execute('SELECT receives FROM messages ORDER BY sequence').fetchall()==[(1,),(0,)]
    receipt=result['Messages'][0];receipt.pop('Body')
    assert call('ReadLambdaMessages',{'Messages':[receipt]})['Messages'][0]['Body']=='a'*1000
    call('SettleLambdaMessages',{'Messages':[receipt],'Retained':[],'RequestId':'settlement'})
    assert receive(sqs,url)[0]['Body']=='b'*1000


def test_remote_key_binding_survives_adding_and_removing_kms_module(services):
    import os
    full=os.environ.get('AWS_MOCK_SQS_FULL_BINARY')
    if not full: pytest.skip('Set AWS_MOCK_SQS_FULL_BINARY')
    sp,_,sqs,kms,sd,_=stack(services);key=kms.create_key()['KeyMetadata']['Arn']
    kms.create_alias(AliasName='alias/owner',TargetKeyId=key)
    url=sqs.create_queue(QueueName='remote',Attributes={'KmsMasterKeyId':'alias/owner'})['QueueUrl']
    sqs.send_message(QueueUrl=url,MessageBody='before module change')
    stop(sp);sp,endpoint,_=services('sqs',binary=full)
    local=client(endpoint,'kms');other=local.create_key()['KeyMetadata']['Arn']
    local.create_alias(AliasName='alias/owner',TargetKeyId=other)
    sqs.send_message(QueueUrl=url,MessageBody='still remote')
    with sqlite3.connect(sd) as db:
        assert [json.loads(v[0])['KmsKeyId'] for v in db.execute('SELECT encryption FROM messages')]==[key,key]
    stop(sp);sp,_,_=services('sqs',binary=full,discovery=False)
    with pytest.raises(ClientError,match='ServiceDisabled'): receive(sqs,url)
    stop(sp);services('sqs')
    assert [m['Body'] for m in receive(sqs,url)]==['before module change','still remote']


def test_legacy_local_ciphertext_is_not_rebound_to_independent_kms(services):
    import os
    legacy=os.environ.get('AWS_MOCK_LEGACY_SQS_BINARY');full=os.environ.get('AWS_MOCK_SQS_FULL_BINARY')
    if not legacy or not full: pytest.skip('Set AWS_MOCK_LEGACY_SQS_BINARY and AWS_MOCK_SQS_FULL_BINARY')
    services('kms');sp,endpoint,sd=services('sqs',binary=legacy);sqs=client(endpoint,'sqs');kms=client(endpoint,'kms')
    key=kms.create_key()['KeyMetadata']['Arn']
    url=sqs.create_queue(QueueName='legacy',Attributes={'KmsMasterKeyId':key})['QueueUrl']
    sqs.send_message(QueueUrl=url,MessageBody='old local data');stop(sp)
    sp,_,_=services('sqs')
    with pytest.raises(ClientError,match='NotImplemented'): receive(sqs,url)
    with sqlite3.connect(sd) as db:
        assert db.execute('SELECT kms_remote FROM queues').fetchone()==(0,)
        assert db.execute('SELECT receives,receipt FROM messages').fetchone()==(0,None)
    stop(sp);services('sqs',binary=full)
    assert receive(sqs,url)[0]['Body']=='old local data'


@pytest.mark.parametrize('account,region',[('111111111111','eu-west-1'),('222222222222','cn-north-1'),('333333333333','us-gov-west-1')])
def test_scope_and_partition_preserved_for_key_operations(services,account,region):
    _,_,default,_,_,_=stack(services)
    sqs=client(services.endpoints['sqs'],'sqs',account=account,region=region)
    kms=client(services.endpoints['kms'],'kms',account=account,region=region)
    key=kms.create_key()['KeyMetadata']['Arn']
    url=sqs.create_queue(QueueName='scoped',Attributes={'KmsMasterKeyId':key})['QueueUrl']
    sqs.send_message(QueueUrl=url,MessageBody='scoped')
    assert receive(sqs,url)[0]['Body']=='scoped'
    assert default.list_queues().get('QueueUrls',[])==[]


def test_cancel_and_failed_checkpoint_cannot_partially_move_encrypted_message(services,tmp_path):
    from types import SimpleNamespace
    from test_autoscaling_discovered_tracking import cw_delay
    from test_sqs_redrive import arn,wait_task
    sp,_,sqs,kms,sd,_=stack(services);key=kms.create_key()['KeyMetadata']['Arn']
    dead=sqs.create_queue(QueueName='dead')['QueueUrl'];dead_arn=arn(sqs,dead)
    source=sqs.create_queue(QueueName='source',Attributes={'KmsMasterKeyId':key,'VisibilityTimeout':'0','RedrivePolicy':json.dumps({'deadLetterTargetArn':dead_arn,'maxReceiveCount':1})})['QueueUrl']
    original=sqs.send_message(QueueUrl=source,MessageBody='retained')['MessageId'];receive(sqs,source);assert receive(sqs,source)==[]
    stop(sp);services('sqs')  # force the redrive to refresh its producer data key
    with cw_delay(SimpleNamespace(root=tmp_path),services,'EncryptSqsMessages',service='kms',first_only=True) as (entered,release,_):
        handle=sqs.start_message_move_task(SourceArn=dead_arn)['TaskHandle'];assert entered.wait(5)
        sqs.cancel_message_move_task(TaskHandle=handle);release.set()
    assert wait_task(sqs,dead_arn,'CANCELLED')['ApproximateNumberOfMessagesMoved']==0
    with sqlite3.connect(sd) as db:
        assert db.execute('SELECT id FROM messages').fetchall()==[(original,)]
        db.execute("CREATE TRIGGER fail_move BEFORE UPDATE ON sqs_move_tasks WHEN json_extract(NEW.document,'$.ApproximateNumberOfMessagesMoved')>0 BEGIN SELECT RAISE(ABORT,'failed move checkpoint'); END")
    sqs.start_message_move_task(SourceArn=dead_arn);time.sleep(.4)
    with sqlite3.connect(sd) as db:
        assert db.execute('SELECT id FROM messages').fetchall()==[(original,)]
        db.execute('DROP TRIGGER fail_move')
    assert wait_task(sqs,dead_arn)['ApproximateNumberOfMessagesMoved']==1
    assert receive(sqs,source)[0]['Body']=='retained'


from test_lambda_discovered_sqs import source as lambda_source, attach, send, pending


def test_native_lambda_reloads_encrypted_pending_messages_after_key_outage(lambda_source,services):
    from test_discovered_logs import until
    from test_lambda_sqs import receive as audit,wait_empty
    s=lambda_source
    _,endpoint,_=services('kms');kms=client(endpoint,'kms');key=kms.create_key()['KeyMetadata']['Arn']
    s.sqs.set_queue_attributes(QueueUrl=s.queue,Attributes={'KmsMasterKeyId':key,'VisibilityTimeout':'60'})
    mapping=attach(s,BatchSize=10,MaximumBatchingWindowInSeconds=300)
    message=send(s,'native encrypted message');until(lambda:pending(s))
    assert 'Body' not in pending(s)[0]
    kms.disable_key(KeyId=key)
    stop(s.qp);s.qp,_,_=services('sqs')  # discard the warm consumer cache
    s.api.update_event_source_mapping(UUID=mapping['UUID'],BatchSize=1,MaximumBatchingWindowInSeconds=0)
    assert not s.sqs.receive_message(QueueUrl=s.audit,WaitTimeSeconds=1).get('Messages')
    kms.enable_key(KeyId=key)
    record=audit(s.sqs,s.audit)['records'][0]
    assert record['messageId']==message and record['body']=='native encrypted message'
    wait_empty(s.sqs,s.queue)
    with sqlite3.connect(s.database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('queues','messages','kms_keys')").fetchall()


def test_colocated_lambda_uses_original_remote_key_after_module_change(services):
    import os
    from test_discovered_logs import until
    from test_lambda_native import native_create
    from test_lambda_sqs import SOURCE, arn, receive as audit, wait_empty
    full = os.environ.get('AWS_MOCK_LAMBDA_SQS_BINARY')
    if not full:
        pytest.skip('Set AWS_MOCK_LAMBDA_SQS_BINARY')
    sp, _, sqs, kms, database, _ = stack(services)
    key = kms.create_key()['KeyMetadata']['Arn']
    queue = sqs.create_queue(QueueName='source', Attributes={
        'KmsMasterKeyId': key, 'VisibilityTimeout': '60'})['QueueUrl']
    output = sqs.create_queue(QueueName='audit')['QueueUrl']
    message = sqs.send_message(QueueUrl=queue, MessageBody='remote key with local Lambda')['MessageId']
    stop(sp)
    sp, endpoint, _ = services('sqs', binary=full)
    api = client(endpoint, 'lambda')
    native_create(api, 'worker', SOURCE, Environment={'Variables':{
        'AUDIT': output, 'AWS_ENDPOINT_URL_SQS': endpoint}})
    mapping = api.create_event_source_mapping(FunctionName='worker', EventSourceArn=arn(sqs, queue),
        BatchSize=10, MaximumBatchingWindowInSeconds=300)
    def buffered():
        with sqlite3.connect(database) as db:
            row = db.execute('SELECT pending,COALESCE((SELECT remote FROM lambda_sqs_sources WHERE mapping=lambda_mappings.id),0) FROM lambda_mappings').fetchone()
            assert row[1] == 0
            return json.loads(row[0])
    until(buffered)
    assert 'Body' not in buffered()[0]
    kms.disable_key(KeyId=key)
    stop(sp);services('sqs',binary=full)  # pending receipts survive a cold-cache restart
    api.update_event_source_mapping(UUID=mapping['UUID'], BatchSize=1, MaximumBatchingWindowInSeconds=0)
    assert not sqs.receive_message(QueueUrl=output, WaitTimeSeconds=1).get('Messages')
    kms.enable_key(KeyId=key)
    record = audit(sqs, output)['records'][0]
    assert record['messageId'] == message and record['body'] == 'remote key with local Lambda'
    wait_empty(sqs, queue)
