"""Caller permissions for customer-managed and AWS-managed encrypted queues.

https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-key-management.html
"""
import json
import pytest
from botocore.exceptions import ClientError
from test_sqs_resource_policy import queues, identity, grant, document, policy
from test_discovered_credentials import api, ACCOUNT
from test_discovered_logs import services


@pytest.fixture
def encrypted(queues,services):
    q=queues
    endpoint=q['endpoint'] if q['mode']=='combined' else services('kms')[1]
    q['kms']=api('kms',endpoint)
    q['credentials']=q['key']
    q['key']=q['kms'].create_key()['KeyMetadata']['Arn']
    q['root'].set_queue_attributes(QueueUrl=q['url'],Attributes={'KmsMasterKeyId':q['key']})
    identity(q,grant('sqs:*'))
    return q


def denied(call,**kwargs):
    with pytest.raises(ClientError) as caught:call(**kwargs)
    assert caught.value.response['Error']['Code'] in ['KmsAccessDenied','KMS.AccessDeniedException'],caught.value.response


def test_producer_requires_generate_data_key_and_decrypt_before_first_send(encrypted):
    q=encrypted
    for actions in [[],['kms:Decrypt'],['kms:GenerateDataKey']]:
        identity(q,grant('sqs:*'),grant(actions,q['key']))
        denied(q['client'].send_message,QueueUrl=q['url'],MessageBody='denied')
        assert q['root'].get_queue_attributes(QueueUrl=q['url'],AttributeNames=['ApproximateNumberOfMessages'])['Attributes']['ApproximateNumberOfMessages']=='0'
    identity(q,grant('sqs:*'),grant(['kms:Decrypt','kms:GenerateDataKey'],q['key']))
    q['client'].send_message(QueueUrl=q['url'],MessageBody='authorized')
    assert q['root'].receive_message(QueueUrl=q['url'])['Messages'][0]['Body']=='authorized'


def test_consumer_needs_decrypt_before_receipts_are_issued(encrypted):
    q=encrypted;q['root'].send_message(QueueUrl=q['url'],MessageBody='retained')
    denied(q['client'].receive_message,QueueUrl=q['url'])
    assert q['root'].get_queue_attributes(QueueUrl=q['url'],AttributeNames=['ApproximateNumberOfMessagesNotVisible'])['Attributes']['ApproximateNumberOfMessagesNotVisible']=='0'
    identity(q,grant('sqs:*'),grant('kms:Decrypt',q['key']))
    message=q['client'].receive_message(QueueUrl=q['url'],MessageSystemAttributeNames=['All'])['Messages'][0]
    assert message['Body']=='retained' and message['Attributes']['ApproximateReceiveCount']=='1'


def key_policy(q,*statements):
    q['kms'].put_key_policy(KeyId=q['key'],PolicyName='default',Policy=document(
        grant('kms:*',Principal={'AWS':f'arn:aws:iam::{ACCOUNT}:root'}),*statements),BypassPolicyLockoutSafetyCheck=True)


def test_key_policy_denies_apply_to_user_and_bootstrap_root(encrypted):
    q=encrypted;identity(q,grant('sqs:*'),grant('kms:*',q['key']))
    key_policy(q,dict(Effect='Deny',Principal='*',Action='kms:GenerateDataKey',Resource='*'))
    for caller in [q['client'],q['root']]:denied(caller.send_message,QueueUrl=q['url'],MessageBody='denied by key')


def test_key_policy_direct_grant_and_exact_service_encryption_context(encrypted):
    q=encrypted
    key_policy(q,grant(['kms:Decrypt','kms:GenerateDataKey'],Principal={'AWS':q['user']['Arn']},Condition={
        'StringEquals':{'kms:ViaService':'sqs.us-east-1.amazonaws.com','kms:CallerAccount':ACCOUNT,'kms:EncryptionContext:aws:sqs:arn':q['arn']},
        'ForAllValues:StringEquals':{'kms:EncryptionContextKeys':['aws:sqs:arn']}}))
    q['client'].send_message(QueueUrl=q['url'],MessageBody='correct context')
    assert q['client'].receive_message(QueueUrl=q['url'])['Messages'][0]['Body']=='correct context'
    other=q['root'].create_queue(QueueName='other',Attributes={'KmsMasterKeyId':q['key']})['QueueUrl']
    denied(q['client'].send_message,QueueUrl=other,MessageBody='wrong queue')
    # The same key's SQS-only resource grant must not authorize a direct KMS call.
    kms=api('kms',q['kms'].meta.endpoint_url,q['credentials'])
    with pytest.raises(ClientError,match='AccessDeniedException'):
        kms.generate_data_key(KeyId=q['key'],KeySpec='AES_256',EncryptionContext={'aws:sqs:arn':q['arn']})


def test_live_kms_grants_and_scoped_constraints_authorize_messages(encrypted):
    q=encrypted
    grant_id=q['kms'].create_grant(KeyId=q['key'],GranteePrincipal=q['user']['Arn'],Operations=['Decrypt','GenerateDataKey'],Constraints={'EncryptionContextEquals':{'aws:sqs:arn':q['arn']}})['GrantId']
    q['client'].send_message(QueueUrl=q['url'],MessageBody='granted')
    assert q['client'].receive_message(QueueUrl=q['url'])['Messages'][0]['Body']=='granted'
    other=q['root'].create_queue(QueueName='not-granted',Attributes={'KmsMasterKeyId':q['key']})['QueueUrl']
    denied(q['client'].send_message,QueueUrl=other,MessageBody='constraint mismatch')
    q['kms'].revoke_grant(KeyId=q['key'],GrantId=grant_id)


def test_managed_key_allows_account_sqs_callers_but_not_cross_account(encrypted):
    q=encrypted;q['root'].set_queue_attributes(QueueUrl=q['url'],Attributes={'KmsMasterKeyId':'alias/aws/sqs'})
    q['client'].send_message(QueueUrl=q['url'],MessageBody='managed')
    assert q['client'].receive_message(QueueUrl=q['url'])['Messages'][0]['Body']=='managed'
    visitor=api('sqs',q['endpoint'],account='444455556666')
    policy(q,grant(['sqs:SendMessage','sqs:ReceiveMessage'],q['arn'],Principal={'AWS':'444455556666'}))
    denied(visitor.send_message,QueueUrl=q['url'],MessageBody='foreign requester')
    q['root'].send_message(QueueUrl=q['url'],MessageBody='foreign cannot decrypt')
    denied(visitor.receive_message,QueueUrl=q['url'])


def test_cross_account_needs_identity_queue_and_key_grants(encrypted):
    q=encrypted;other='444455556666';iam=api('iam',q['iam'].meta.endpoint_url,account=other)
    user=iam.create_user(UserName='visitor')['User'];credentials=iam.create_access_key(UserName='visitor')['AccessKey']
    visitor=api('sqs',q['endpoint'],credentials)
    iam.put_user_policy(UserName='visitor',PolicyName='queue',PolicyDocument=document(grant('sqs:*',q['arn'])))
    policy(q,grant(['sqs:SendMessage','sqs:ReceiveMessage'],q['arn'],Principal={'AWS':user['Arn']}))
    key_policy(q,grant(['kms:GenerateDataKey','kms:Decrypt'],Principal={'AWS':user['Arn']}))
    denied(visitor.send_message,QueueUrl=q['url'],MessageBody='missing identity grant')
    iam.put_user_policy(UserName='visitor',PolicyName='kms',PolicyDocument=document(grant(['kms:GenerateDataKey','kms:Decrypt'],q['key'])))
    visitor.send_message(QueueUrl=q['url'],MessageBody='both grants')
    assert visitor.receive_message(QueueUrl=q['url'])['Messages'][0]['Body']=='both grants'


def test_key_owned_by_third_account_uses_owner_policy_and_alias_catalog(encrypted):
    q=encrypted;kms=api('kms',q['kms'].meta.endpoint_url,account='777788889999')
    key=kms.create_key()['KeyMetadata']['Arn']
    kms.create_alias(AliasName='alias/shared',TargetKeyId=key)
    kms.put_key_policy(KeyId=key,PolicyName='default',Policy=document(grant('kms:*',Principal={'AWS':f'arn:aws:iam::{ACCOUNT}:root'})),BypassPolicyLockoutSafetyCheck=True)
    q['root'].set_queue_attributes(QueueUrl=q['url'],Attributes={'KmsMasterKeyId':key})
    identity(q,grant('sqs:*'),grant(['kms:Decrypt','kms:GenerateDataKey'],key,Condition={'StringEquals':{'aws:ResourceAccount':'777788889999'},'ForAnyValue:StringEquals':{'kms:ResourceAliases':'alias/shared'}}))
    q['client'].send_message(QueueUrl=q['url'],MessageBody='shared key')
    assert q['client'].receive_message(QueueUrl=q['url'])['Messages'][0]['Body']=='shared key'


def test_batch_denials_do_not_write_messages(encrypted):
    q=encrypted
    response=q['client'].send_message_batch(QueueUrl=q['url'],Entries=[{'Id':str(i),'MessageBody':'denied'} for i in range(2)])
    assert not response['Successful'] and len(response['Failed'])==2
    assert all(v['Code']=='KmsAccessDenied' for v in response['Failed'])
    assert not q['root'].receive_message(QueueUrl=q['url']).get('Messages')


from test_lambda_execution_credentials import execution
from test_lambda_sqs_authorization import queue as lambda_queue, permissions, attach, problem, receipts
from test_lambda_sqs import receive, wait_empty
from test_discovered_logs import until


@pytest.mark.parametrize('execution',[('combined','us-east-1'),('independent','us-east-1')],indirect=True,ids=['combined','independent'])
def test_native_lambda_uses_execution_role_to_decrypt(lambda_queue,services):
    s=lambda_queue;permissions(s)
    endpoint=s.endpoints['sqs'] if s.mode=='combined' else services('kms')[1]
    kms=api('kms',endpoint);key=kms.create_key()['KeyMetadata']['Arn']
    s.sqs.set_queue_attributes(QueueUrl=s.queue,Attributes={'KmsMasterKeyId':key})
    mapping=attach(s);s.sqs.send_message(QueueUrl=s.queue,MessageBody='encrypted native event')
    until(lambda:problem(s,mapping))
    assert receipts(s)==[(0,None)]
    s.iam.put_role_policy(RoleName='execution',PolicyName='decryption',PolicyDocument=document(grant('kms:Decrypt',key)))
    assert receive(s.sqs,s.audit)['records'][0]['body']=='encrypted native event'
    wait_empty(s.sqs,s.queue)


def test_colocated_queue_and_key_reuse_independent_iam_snapshot(emulator,services,tmp_path):
    _,ie,_=services('iam');iam=api('iam',ie)
    user=iam.create_user(UserName='producer')['User'];credentials=iam.create_access_key(UserName='producer')['AccessKey']
    _,endpoint,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'))
    root=api('sqs',endpoint);kms=api('kms',endpoint);caller=api('sqs',endpoint,credentials)
    key=kms.create_key()['KeyMetadata']['Arn'];url=root.create_queue(QueueName='events',Attributes={'KmsMasterKeyId':key})['QueueUrl']
    iam.put_user_policy(UserName='producer',PolicyName='queues',PolicyDocument=document(grant('sqs:*')))
    denied(caller.send_message,QueueUrl=url,MessageBody='denied')
    iam.put_user_policy(UserName='producer',PolicyName='kms',PolicyDocument=document(grant(['kms:Decrypt','kms:GenerateDataKey'],key)))
    caller.send_message(QueueUrl=url,MessageBody='independent IAM')
    assert caller.receive_message(QueueUrl=url)['Messages'][0]['Body']=='independent IAM'


@pytest.mark.parametrize('caller', ['user', 'root_session'])
@pytest.mark.parametrize('operation', ['EncryptSqsMessages', 'DecryptSqsMessages'])
def test_signed_callers_cannot_forge_kms_service_identity(encrypted,services,caller,operation):
    from test_dynamodb_authorization import signed
    import base64,uuid
    q=encrypted;identity(q,grant('sqs:*'),grant('kms:*'))
    key=q['credentials']
    if caller=='root_session':
        endpoint=q['endpoint'] if q['mode']=='combined' else services('sts')[1]
        key=api('sts',endpoint).get_session_token()['Credentials']
        assert api('sts',endpoint,key).get_caller_identity()['Arn']==f'arn:aws:iam::{ACCOUNT}:root'
    record={'KeyId':q['key'],'Plaintext':base64.b64encode(b'forged').decode(),'EncryptionContext':{'aws:sqs:arn':q['arn'],'MessageId':str(uuid.uuid4())}}
    bootstrap={'endpoint':q['kms'].meta.endpoint_url,'key':{'AccessKeyId':ACCOUNT,'SecretAccessKey':'local'}}
    if operation=='DecryptSqsMessages':
        ciphertext=signed(bootstrap,'AwsEmulatedKms.EncryptSqsMessages',{'Records':[record]},'kms')
        assert ciphertext.status_code==200,ciphertext.text
        record.pop('Plaintext')
        record['CiphertextBlob']=ciphertext.json()['Records'][0]['CiphertextBlob']
    response=signed({'endpoint':q['kms'].meta.endpoint_url,'key':key},'AwsEmulatedKms.'+operation,{
        'Caller':{'Account':ACCOUNT,'Identity':None},'Records':[record]},'kms')
    assert response.status_code in [400,403] and response.json()['__type']=='AccessDeniedException',response.text


def test_redrive_retains_original_caller_for_key_permissions(encrypted,emulator,services):
    import sqlite3,time
    from test_sqs_redrive import wait_task
    q=encrypted
    dead=q['root'].create_queue(QueueName='dead')['QueueUrl']
    dead_arn=q['root'].get_queue_attributes(QueueUrl=dead,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    q['root'].set_queue_attributes(QueueUrl=q['url'],Attributes={'VisibilityTimeout':'0','RedrivePolicy':json.dumps({'deadLetterTargetArn':dead_arn,'maxReceiveCount':1})})
    q['root'].send_message(QueueUrl=q['url'],MessageBody='redrive caller')
    assert q['root'].receive_message(QueueUrl=q['url'])['Messages']
    assert not q['root'].receive_message(QueueUrl=q['url']).get('Messages')
    q['client'].start_message_move_task(SourceArn=dead_arn)
    task=wait_task(q['root'],dead_arn,'FAILED')
    assert task['ApproximateNumberOfMessagesMoved']==0 and 'not authorized' in task['FailureReason']
    # Only the caller can use this key; a bootstrap retry would fail the key policy.
    q['kms'].put_key_policy(KeyId=q['key'],PolicyName='default',Policy=document(grant(['kms:Decrypt','kms:GenerateDataKey'],Principal={'AWS':q['user']['Arn']})),BypassPolicyLockoutSafetyCheck=True)
    with sqlite3.connect(q['database']) as db:
        db.execute("UPDATE messages SET available=? WHERE queue=(SELECT id FROM queues WHERE name='dead')",[int(time.time()*1000)+60000])
    q['client'].start_message_move_task(SourceArn=dead_arn)
    q['process'].kill();q['process'].wait(timeout=15)
    if q['mode']=='combined':emulator()
    else:services('sqs')
    with sqlite3.connect(q['database']) as db:
        db.execute("UPDATE messages SET available=0 WHERE queue=(SELECT id FROM queues WHERE name='dead')")
    assert wait_task(q['root'],dead_arn)['ApproximateNumberOfMessagesMoved']==1
    assert q['client'].receive_message(QueueUrl=q['url'])['Messages'][0]['Body']=='redrive caller'
