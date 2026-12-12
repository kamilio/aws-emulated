"""SQS resource policies apply to current callers and cross-account queue operations.

https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-using-identity-based-policies.html
https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-using-custom-policies.html
"""
import json

import pytest
from test_discovered_credentials import api, error, ACCOUNT
from test_discovered_logs import services


def document(*statements):
    return json.dumps({'Version':'2012-10-17','Statement':list(statements)})


def grant(action, resource='*', **extra):
    return dict(Effect='Allow',Action=action,Resource=resource,**extra)


@pytest.fixture(params=['combined','independent'])
def queues(request,emulator,services):
    if request.param=='combined':
        process,endpoint,database=emulator()
        iam=api('iam',endpoint)
    else:
        _,ie,_=services('iam');iam=api('iam',ie)
        process,endpoint,database=services('sqs')
    root=api('sqs',endpoint)
    user=iam.create_user(UserName='worker')['User']
    key=iam.create_access_key(UserName='worker')['AccessKey']
    url=root.create_queue(QueueName='events')['QueueUrl']
    arn=root.get_queue_attributes(QueueUrl=url,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    return dict(root=root,client=api('sqs',endpoint,key),iam=iam,user=user,key=key,url=url,arn=arn,
                endpoint=endpoint,database=database,process=process,mode=request.param)


def identity(q,*statements):
    q['iam'].put_user_policy(UserName='worker',PolicyName='queues',PolicyDocument=document(*statements))


def policy(q,*statements):
    q['root'].set_queue_attributes(QueueUrl=q['url'],Attributes={'Policy':document(*statements)})


def test_queue_deny_overrides_identity_and_bootstrap_root(queues):
    q=queues;identity(q,grant('sqs:*'))
    policy(q,dict(Effect='Deny',Principal='*',Action='sqs:SendMessage',Resource=q['arn']))
    for caller in [q['client'],q['root']]:
        error('AccessDenied',caller.send_message,QueueUrl=q['url'],MessageBody='forbidden')
    assert not q['root'].receive_message(QueueUrl=q['url']).get('Messages')


@pytest.mark.parametrize('protocol', ['json', 'query'])
@pytest.mark.parametrize('caller', ['root', 'user'])
@pytest.mark.parametrize('advertised_https', [False, True])
def test_secure_transport_uses_the_connection_not_the_advertised_endpoint(emulator,tmp_path,monkeypatch,protocol,caller,advertised_https):
    import boto3
    import botocore.model
    import requests
    monkeypatch.setattr(botocore.model,'PRIORITY_ORDERED_SUPPORTED_PROTOCOLS',[protocol,*botocore.model.PRIORITY_ORDERED_SUPPORTED_PROTOCOLS])
    _,endpoint,_=emulator('--tls',*(['--endpoint','https://localhost'] if advertised_https else []))
    ca=tmp_path/'ca.pem';ca.write_text(requests.get(endpoint+'/_aws/ca.pem',timeout=5).text)
    root=api('sqs',endpoint);url=root.create_queue(QueueName='secure')['QueueUrl']
    arn=root.get_queue_attributes(QueueUrl=url,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    credentials={'AccessKeyId':ACCOUNT,'SecretAccessKey':'local'}
    if caller=='user':
        iam=api('iam',endpoint);iam.create_user(UserName='worker')
        credentials=iam.create_access_key(UserName='worker')['AccessKey']
        iam.put_user_policy(UserName='worker',PolicyName='queue',PolicyDocument=document(grant('sqs:*',arn)))
    root.set_queue_attributes(QueueUrl=url,Attributes={'Policy':document(dict(Effect='Deny',Principal='*',Action='sqs:*',Resource=arn,Condition={'Bool':{'aws:SecureTransport':'false'}}))})
    secure=boto3.client('sqs',endpoint_url=endpoint.replace('http:','https:'),region_name='us-east-1',
        aws_access_key_id=credentials['AccessKeyId'],aws_secret_access_key=credentials['SecretAccessKey'],verify=str(ca))
    insecure=api('sqs',endpoint,credentials)
    def forwarded(request,**kwargs):
        request.headers['X-Forwarded-Proto']='https'
        request.headers['Forwarded']='proto=https'
    insecure.meta.events.register('before-sign.sqs',forwarded)
    secure.send_message(QueueUrl=url,MessageBody='verified TLS')
    error('AccessDenied',insecure.get_queue_attributes,QueueUrl=url,AttributeNames=['QueueArn'])
    error('AccessDenied',insecure.receive_message,QueueUrl=url)
    assert secure.receive_message(QueueUrl=url)['Messages'][0]['Body']=='verified TLS'
    secure.get_queue_attributes(QueueUrl=url,AttributeNames=['QueueArn'])


def test_named_principal_resource_grant_does_not_require_identity_allow(queues):
    q=queues
    policy(q,grant('sqs:SendMessage',q['arn'],Principal={'AWS':q['user']['Arn']}))
    q['client'].send_message(QueueUrl=q['url'],MessageBody='resource grant')
    assert q['root'].receive_message(QueueUrl=q['url'])['Messages'][0]['Body']=='resource grant'


def test_cross_account_needs_both_grants_and_returns_owner_arn(queues):
    q=queues;account='444455556666';iam=api('iam',q['iam'].meta.endpoint_url,account=account)
    user=iam.create_user(UserName='visitor')['User'];key=iam.create_access_key(UserName='visitor')['AccessKey']
    caller=api('sqs',q['endpoint'],key)
    iam.put_user_policy(UserName='visitor',PolicyName='queue',PolicyDocument=document(grant('sqs:*',q['arn'])))
    error('AccessDenied',caller.get_queue_url,QueueName='events',QueueOwnerAWSAccountId=ACCOUNT)
    policy(q,grant(['sqs:GetQueueUrl','sqs:GetQueueAttributes','sqs:SendMessage','sqs:ReceiveMessage','sqs:DeleteMessage','sqs:ChangeMessageVisibility'],q['arn'],Principal={'AWS':user['Arn']}))
    assert caller.get_queue_url(QueueName='events',QueueOwnerAWSAccountId=ACCOUNT)['QueueUrl']==q['url']
    assert caller.get_queue_attributes(QueueUrl=q['url'],AttributeNames=['QueueArn'])['Attributes']['QueueArn']==q['arn']
    caller.send_message(QueueUrl=q['url'],MessageBody='cross account')
    message=caller.receive_message(QueueUrl=q['url'],MessageSystemAttributeNames=['All'])['Messages'][0]
    assert message['Attributes']['SenderId']==user['UserId']
    caller.change_message_visibility(QueueUrl=q['url'],ReceiptHandle=message['ReceiptHandle'],VisibilityTimeout=10)
    caller.delete_message(QueueUrl=q['url'],ReceiptHandle=message['ReceiptHandle'])
    iam.delete_user_policy(UserName='visitor',PolicyName='queue')
    error('AccessDenied',caller.send_message,QueueUrl=q['url'],MessageBody='identity removed')


def test_current_denies_cover_batch_entries_and_receipts_atomically(queues):
    q=queues;identity(q,grant('sqs:*'))
    q['client'].send_message_batch(QueueUrl=q['url'],Entries=[{'Id':str(i),'MessageBody':str(i)} for i in range(2)])
    messages=q['client'].receive_message(QueueUrl=q['url'],MaxNumberOfMessages=2)['Messages']
    entries=[{'Id':str(i),'ReceiptHandle':m['ReceiptHandle']} for i,m in enumerate(messages)]
    policy(q,dict(Effect='Deny',Principal='*',Action=['sqs:DeleteMessage','sqs:ChangeMessageVisibility','sqs:SendMessage'],Resource=q['arn']))
    error('AccessDenied',q['client'].delete_message_batch,QueueUrl=q['url'],Entries=entries)
    error('AccessDenied',q['client'].change_message_visibility_batch,QueueUrl=q['url'],Entries=[dict(v,VisibilityTimeout=0) for v in entries])
    error('AccessDenied',q['client'].send_message_batch,QueueUrl=q['url'],Entries=[{'Id':'blocked','MessageBody':'blocked'}])
    assert q['root'].get_queue_attributes(QueueUrl=q['url'],AttributeNames=['ApproximateNumberOfMessagesNotVisible'])['Attributes']['ApproximateNumberOfMessagesNotVisible']=='2'
    q['root'].set_queue_attributes(QueueUrl=q['url'],Attributes={'Policy':''})
    assert len(q['client'].delete_message_batch(QueueUrl=q['url'],Entries=entries)['Successful'])==2


def test_identity_deny_overrides_resource_grant_and_conditions_are_current(queues):
    q=queues
    statement=grant('sqs:SendMessage',q['arn'],Principal={'AWS':q['user']['Arn']},Condition={'StringEquals':{'aws:ResourceTag/Team':'dev','aws:PrincipalAccount':ACCOUNT}})
    policy(q,statement)
    error('AccessDenied',q['client'].send_message,QueueUrl=q['url'],MessageBody='missing tag')
    q['root'].tag_queue(QueueUrl=q['url'],Tags={'Team':'dev'})
    q['client'].send_message(QueueUrl=q['url'],MessageBody='tag match')
    identity(q,dict(Effect='Deny',Action='sqs:SendMessage',Resource='*'))
    error('AccessDenied',q['client'].send_message,QueueUrl=q['url'],MessageBody='explicit deny')
    q['iam'].delete_user_policy(UserName='worker',PolicyName='queues')
    q['root'].untag_queue(QueueUrl=q['url'],TagKeys=['Team'])
    error('AccessDenied',q['client'].send_message,QueueUrl=q['url'],MessageBody='tag removed')


def test_add_and_remove_permission_controls_foreign_root_and_cannot_delegate_admin(queues):
    q=queues;other=api('sqs',q['endpoint'],account='444455556666')
    error('AccessDenied',other.send_message,QueueUrl=q['url'],MessageBody='denied')
    q['root'].add_permission(QueueUrl=q['url'],Label='visitor',AWSAccountIds=['444455556666'],Actions=['*'])
    other.send_message(QueueUrl=q['url'],MessageBody='allowed')
    for operation,options in [
        ('delete_queue',{}),('set_queue_attributes',{'Attributes':{'VisibilityTimeout':'5'}}),
        ('add_permission',{'Label':'grant','AWSAccountIds':[ACCOUNT],'Actions':['*']}),
        ('remove_permission',{'Label':'visitor'}),('list_queue_tags',{}),
        ('tag_queue',{'Tags':{'Team':'visitor'}}),('untag_queue',{'TagKeys':['Team']})]:
        error('AccessDenied',getattr(other,operation),QueueUrl=q['url'],**options)
    q['root'].remove_permission(QueueUrl=q['url'],Label='visitor')
    error('AccessDenied',other.send_message,QueueUrl=q['url'],MessageBody='revoked')


def test_long_poll_rechecks_policy_and_does_not_consume_after_revocation(queues):
    from concurrent.futures import ThreadPoolExecutor
    import time
    q=queues;identity(q,grant('sqs:ReceiveMessage',q['arn']))
    with ThreadPoolExecutor(1) as executor:
        pending=executor.submit(q['client'].receive_message,QueueUrl=q['url'],WaitTimeSeconds=10)
        time.sleep(.3)
        policy(q,dict(Effect='Deny',Principal='*',Action='sqs:ReceiveMessage',Resource=q['arn']))
        q['root'].send_message(QueueUrl=q['url'],MessageBody='retained')
        error('AccessDenied',pending.result,timeout=5)
    q['root'].set_queue_attributes(QueueUrl=q['url'],Attributes={'Policy':''})
    message=q['client'].receive_message(QueueUrl=q['url'],MessageSystemAttributeNames=['All'])['Messages'][0]
    assert message['Body']=='retained' and message['Attributes']['ApproximateReceiveCount']=='1'


def test_policy_survives_restart_and_malformed_replacements_are_atomic(queues,emulator,services):
    q=queues
    statement=grant('sqs:SendMessage',q['arn'],Principal={'AWS':q['user']['Arn']})
    policy(q,statement);saved=document(statement)
    for value in [[],{}, {'Statement':'invalid'}, {'Statement':[dict(statement,Principal=3)]},
                  {'Statement':[dict(statement,Principal={'AWS':'someone'})]},
                  {'Statement':[dict(statement,Effect='Maybe')]},
                  {'Statement':[dict(statement,Action=[])]},
                  {'Statement':[dict(statement,Action='s3:*')]},
                  {'Statement':[dict(statement,Resource=3)]},
                  {'Statement':[dict(statement,Condition={'StringEquals':{'a':{}}})]},
                  {'Statement':[dict(statement,NotPrincipal='*')]},
                  {'Statement':[dict(statement,Sid=str(i)) for i in range(21)]},
                  {'Statement':[dict(statement,Principal={'AWS':['111111111111']*51})]},
                  {'Statement':[statement],'Id':'x'*8192}]:
        error('InvalidAttributeValue',q['root'].set_queue_attributes,QueueUrl=q['url'],Attributes={'Policy':json.dumps(value)})
        assert q['root'].get_queue_attributes(QueueUrl=q['url'],AttributeNames=['Policy'])['Attributes']['Policy']==saved
    q['process'].terminate();q['process'].wait(timeout=20)
    if q['mode']=='combined':emulator()
    else:services('sqs')
    q['client'].send_message(QueueUrl=q['url'],MessageBody='after restart')


def test_cross_account_receive_preserves_owner_encryption_and_dead_letter_routing(queues):
    q=queues;other=api('sqs',q['endpoint'],account='444455556666')
    dead=q['root'].create_queue(QueueName='failures')['QueueUrl']
    dead_arn=q['root'].get_queue_attributes(QueueUrl=dead,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    q['root'].set_queue_attributes(QueueUrl=q['url'],Attributes={'RedrivePolicy':json.dumps({'deadLetterTargetArn':dead_arn,'maxReceiveCount':1})})
    policy(q,grant(['sqs:SendMessage','sqs:ReceiveMessage','sqs:ChangeMessageVisibility'],q['arn'],Principal={'AWS':'444455556666'}))
    other.send_message(QueueUrl=q['url'],MessageBody='dead letter')
    message=other.receive_message(QueueUrl=q['url'])['Messages'][0]
    other.change_message_visibility(QueueUrl=q['url'],ReceiptHandle=message['ReceiptHandle'],VisibilityTimeout=0)
    assert not other.receive_message(QueueUrl=q['url']).get('Messages')
    message=q['root'].receive_message(QueueUrl=dead,MessageSystemAttributeNames=['All'])['Messages'][0]
    assert message['Body']=='dead letter' and message['Attributes']['SenderId']=='444455556666'
    assert message['Attributes']['DeadLetterQueueSourceArn']==q['arn']


def test_cross_account_kms_storage_uses_queue_owner_and_preserves_receipts_on_failure(queues,services):
    from botocore.exceptions import ClientError
    q=queues
    endpoint=q['endpoint'] if q['mode']=='combined' else services('kms')[1]
    kms=api('kms',endpoint)
    key=kms.create_key()['KeyMetadata']['Arn']
    q['root'].set_queue_attributes(QueueUrl=q['url'],Attributes={'KmsMasterKeyId':key})
    kms.put_key_policy(KeyId=key,PolicyName='default',Policy=document(grant('kms:*',Principal={'AWS':[ACCOUNT,'444455556666']})),BypassPolicyLockoutSafetyCheck=True)
    other=api('sqs',q['endpoint'],account='444455556666')
    policy(q,grant(['sqs:SendMessage','sqs:ReceiveMessage','sqs:DeleteMessage'],q['arn'],Principal={'AWS':'444455556666'}))
    other.send_message(QueueUrl=q['url'],MessageBody='encrypted across accounts')
    kms.disable_key(KeyId=key)
    with pytest.raises(ClientError,match='KmsDisabled|KMS.DisabledException'):
        other.receive_message(QueueUrl=q['url'])
    assert q['root'].get_queue_attributes(QueueUrl=q['url'],AttributeNames=['ApproximateNumberOfMessagesNotVisible'])['Attributes']['ApproximateNumberOfMessagesNotVisible']=='0'
    kms.enable_key(KeyId=key)
    message=other.receive_message(QueueUrl=q['url'],MessageSystemAttributeNames=['All'])['Messages'][0]
    assert message['Body']=='encrypted across accounts'
    assert message['Attributes']['SenderId']=='444455556666'
    assert message['Attributes']['ApproximateReceiveCount']=='1'
    other.delete_message(QueueUrl=q['url'],ReceiptHandle=message['ReceiptHandle'])


def test_legacy_invalid_policy_can_be_repaired_without_weakening_valid_denies(queues):
    import sqlite3
    from botocore.exceptions import ClientError
    q=queues;identity(q,grant('sqs:*'))
    q['root'].send_message(QueueUrl=q['url'],MessageBody='keep through repair')
    with sqlite3.connect(q['database']) as db:
        db.execute("UPDATE queues SET attributes=json_set(attributes,'$.Policy','[]')")
    with pytest.raises(ClientError):q['client'].set_queue_attributes(QueueUrl=q['url'],Attributes={'Policy':''})
    q['root'].set_queue_attributes(QueueUrl=q['url'],Attributes={'Policy':''})
    assert q['root'].receive_message(QueueUrl=q['url'])['Messages'][0]['Body']=='keep through repair'
    policy(q,dict(Effect='Deny',Principal={'AWS':f'arn:aws:iam::{ACCOUNT}:root'},Action='sqs:SetQueueAttributes',Resource=q['arn']))
    error('AccessDenied',q['root'].set_queue_attributes,QueueUrl=q['url'],Attributes={'Policy':''})


def test_pre_sender_column_database_upgrades_and_new_receipts_keep_sender(queues,emulator,services):
    import sqlite3
    q=queues;q['root'].send_message(QueueUrl=q['url'],MessageBody='legacy')
    q['process'].terminate();q['process'].wait(timeout=20)
    with sqlite3.connect(q['database']) as db:db.execute('ALTER TABLE messages DROP COLUMN sender')
    if q['mode']=='combined':emulator()
    else:services('sqs')
    message=q['root'].receive_message(QueueUrl=q['url'],MessageSystemAttributeNames=['All'])['Messages'][0]
    assert message['Body']=='legacy' and message['Attributes']['SenderId']==ACCOUNT
    policy(q,grant('sqs:SendMessage',q['arn'],Principal={'AWS':q['user']['Arn']}))
    q['client'].send_message(QueueUrl=q['url'],MessageBody='new sender')
    message=q['root'].receive_message(QueueUrl=q['url'],MessageSystemAttributeNames=['All'])['Messages'][0]
    assert message['Body']=='new sender' and message['Attributes']['SenderId']==q['user']['UserId']
