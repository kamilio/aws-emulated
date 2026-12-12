"""STS policy intersection across real requests, credential owners and service handoffs.

https://docs.aws.amazon.com/IAM/latest/UserGuide/access_policies.html#policies_session
https://docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRole.html
"""
import json
import sqlite3

import pytest
from botocore.exceptions import ClientError

from test_discovered_credentials import api, ACCOUNT
from test_discovered_logs import services
from test_iam_authorization import policy, grant
from test_sts import trust
from test_apigatewayv2_jwt import issuer
from test_lambda_urls import runtime


@pytest.fixture(params=['combined','independent'])
def stack(request, emulator, services):
    if request.param == 'combined':
        process, endpoint, database = emulator()
        endpoints = dict.fromkeys(['iam','sts','sqs','kms','logs'],endpoint)
    else:
        endpoints = {}
        for service in ['iam','sts','sqs','kms','logs']:
            p, e, db = services(service)
            endpoints[service] = e
            if service == 'sts': process,database=p,db
    iam=api('iam',endpoints['iam']);sts=api('sts',endpoints['sts']);sqs=api('sqs',endpoints['sqs'])
    role=iam.create_role(RoleName='scoped',AssumeRolePolicyDocument=json.dumps(trust(f'arn:aws:iam::{ACCOUNT}:root')))['Role']
    iam.put_role_policy(RoleName='scoped',PolicyName='base',PolicyDocument=policy(grant('*')))
    queues=[sqs.create_queue(QueueName=name)['QueueUrl'] for name in ['first','second']]
    arns=[sqs.get_queue_attributes(QueueUrl=url,AttributeNames=['QueueArn'])['Attributes']['QueueArn'] for url in queues]
    return dict(iam=iam,sts=sts,sqs=sqs,role=role,queues=queues,arns=arns,endpoints=endpoints,mode=request.param,process=process,database=database)


def assume(s, document=None, **kwargs):
    if document is not None: kwargs['Policy']=document
    return s['sts'].assume_role(RoleArn=s['role']['Arn'],RoleSessionName='same-session',**kwargs)['Credentials']


def denied(call,**kwargs):
    with pytest.raises(ClientError) as caught:call(**kwargs)
    assert caught.value.response['Error']['Code'] in ['AccessDenied','AccessDeniedException','KmsAccessDenied','KMS.AccessDeniedException'], caught.value.response


def test_inline_policy_intersects_identity_grants_across_services(stack):
    s=stack;creds=assume(s,policy(grant('sqs:GetQueueAttributes',s['arns'][0])))
    sqs=api('sqs',s['endpoints']['sqs'],creds)
    assert sqs.get_queue_attributes(QueueUrl=s['queues'][0],AttributeNames=['QueueArn'])['Attributes']['QueueArn']==s['arns'][0]
    denied(sqs.get_queue_attributes,QueueUrl=s['queues'][1],AttributeNames=['QueueArn'])
    denied(sqs.send_message,QueueUrl=s['queues'][0],MessageBody='not granted')
    denied(api('iam',s['endpoints']['iam'],creds).list_users)
    denied(api('logs',s['endpoints']['logs'],creds).describe_log_groups)
    assert api('sts',s['endpoints']['sts'],creds).get_caller_identity()['Account']==ACCOUNT
    s['iam'].put_role_policy(RoleName='scoped',PolicyName='base',PolicyDocument=policy(grant('logs:*')))
    denied(sqs.get_queue_attributes,QueueUrl=s['queues'][0],AttributeNames=['QueueArn'])


def test_resource_role_and_session_principals_have_different_intersections(stack):
    s=stack;creds=assume(s,policy(grant('sqs:GetQueueAttributes',s['arns'][0])))
    sqs=api('sqs',s['endpoints']['sqs'],creds)
    session=api('sts',s['endpoints']['sts'],creds).get_caller_identity()['Arn']
    for principal,allowed in [(s['role']['Arn'],False),(session,True),('*',True)]:
        s['sqs'].set_queue_attributes(QueueUrl=s['queues'][1],Attributes={'Policy':policy(dict(grant('sqs:SendMessage',s['arns'][1]),Principal={'AWS':principal}))})
        if allowed:assert sqs.send_message(QueueUrl=s['queues'][1],MessageBody='resource grant')['MessageId']
        else:denied(sqs.send_message,QueueUrl=s['queues'][1],MessageBody='role grant constrained')
    restricted=api('sqs',s['endpoints']['sqs'],assume(s,policy(grant('*'),grant('sqs:SendMessage',effect='Deny'))))
    denied(restricted.send_message,QueueUrl=s['queues'][1],MessageBody='explicit session deny')


def test_inline_and_managed_policy_union_tracks_live_versions(stack):
    s=stack;iam=s['iam']
    arn=iam.create_policy(PolicyName='scope',PolicyDocument=policy(grant('sqs:GetQueueAttributes',s['arns'][0])))['Policy']['Arn']
    creds=assume(s,policy(grant('sqs:SendMessage',s['arns'][0])),PolicyArns=[{'arn':arn}])
    sqs=api('sqs',s['endpoints']['sqs'],creds)
    assert sqs.get_queue_attributes(QueueUrl=s['queues'][0],AttributeNames=['QueueArn'])['Attributes']
    assert sqs.send_message(QueueUrl=s['queues'][0],MessageBody='inline union')['MessageId']
    denied(sqs.send_message,QueueUrl=s['queues'][1],MessageBody='outside union')
    iam.create_policy_version(PolicyArn=arn,SetAsDefault=True,PolicyDocument=policy(grant('sqs:GetQueueAttributes',s['arns'][1]),grant('sqs:SendMessage',effect='Deny')))
    assert sqs.get_queue_attributes(QueueUrl=s['queues'][1],AttributeNames=['QueueArn'])['Attributes']
    denied(sqs.get_queue_attributes,QueueUrl=s['queues'][0],AttributeNames=['QueueArn'])
    denied(sqs.send_message,QueueUrl=s['queues'][0],MessageBody='managed explicit deny')


def test_role_chaining_checks_parent_policy_without_inheriting_it(stack):
    s=stack
    target=s['iam'].create_role(RoleName='next',AssumeRolePolicyDocument=json.dumps(trust(s['role']['Arn'])))['Role']
    s['iam'].put_role_policy(RoleName='next',PolicyName='base',PolicyDocument=policy(grant('sqs:*')))
    parent=assume(s,policy(grant('sts:AssumeRole',target['Arn'])))
    caller=api('sts',s['endpoints']['sts'],parent)
    child=caller.assume_role(RoleArn=target['Arn'],RoleSessionName='child')['Credentials']
    assert api('sqs',s['endpoints']['sqs'],child).send_message(QueueUrl=s['queues'][0],MessageBody='new role permissions')['MessageId']
    restricted=api('sts',s['endpoints']['sts'],assume(s,policy(grant('sqs:*'))))
    denied(restricted.assume_role,RoleArn=target['Arn'],RoleSessionName='blocked')


def test_federated_users_require_session_grants_and_observe_direct_resource_grants(stack):
    s=stack
    s['iam'].create_user(UserName='federating')
    credentials=s['iam'].create_access_key(UserName='federating')['AccessKey']
    s['iam'].put_user_policy(UserName='federating',PolicyName='base',PolicyDocument=policy(grant('*')))
    sts=api('sts',s['endpoints']['sts'],credentials)
    for issuer in [sts,s['sts']]:
        creds=issuer.get_federation_token(Name='scoped',Policy=policy(grant('sqs:GetQueueAttributes',s['arns'][0])))['Credentials']
        sqs=api('sqs',s['endpoints']['sqs'],creds)
        assert sqs.get_queue_attributes(QueueUrl=s['queues'][0],AttributeNames=['QueueArn'])['Attributes']
        denied(sqs.send_message,QueueUrl=s['queues'][0],MessageBody='no session grant')
    result=sts.get_federation_token(Name='without-policy');creds=result['Credentials']
    sqs=api('sqs',s['endpoints']['sqs'],creds)
    denied(sqs.get_queue_attributes,QueueUrl=s['queues'][0],AttributeNames=['QueueArn'])
    s['sqs'].set_queue_attributes(QueueUrl=s['queues'][0],Attributes={'Policy':policy(dict(grant('sqs:SendMessage',s['arns'][0]),Principal={'AWS':result['FederatedUser']['Arn']}))})
    assert sqs.send_message(QueueUrl=s['queues'][0],MessageBody='direct grant')['MessageId']


def test_restrictions_survive_issuer_restart(stack,emulator,services):
    s=stack;creds=assume(s,policy(grant('sqs:GetQueueAttributes',s['arns'][0])))
    sqs=api('sqs',s['endpoints']['sqs'],creds)
    s['process'].kill();s['process'].wait(timeout=10)
    if s['mode']=='combined':emulator()
    else:services('sts')
    assert sqs.get_queue_attributes(QueueUrl=s['queues'][0],AttributeNames=['QueueArn'])['Attributes']
    denied(sqs.send_message,QueueUrl=s['queues'][0],MessageBody='still constrained')


def test_sqs_kms_handoff_and_cache_do_not_drop_session_restrictions(stack):
    s=stack;kms=api('kms',s['endpoints']['kms'])
    key=kms.create_key()['KeyMetadata']['Arn']
    s['sqs'].set_queue_attributes(QueueUrl=s['queues'][0],Attributes={'KmsMasterKeyId':key})
    broad=api('sqs',s['endpoints']['sqs'],assume(s,policy(grant('*'))))
    broad.send_message(QueueUrl=s['queues'][0],MessageBody='warm producer cache')
    narrow=api('sqs',s['endpoints']['sqs'],assume(s,policy(grant('sqs:*'))))
    denied(narrow.send_message,QueueUrl=s['queues'][0],MessageBody='must not reuse broad session key')
    message=broad.receive_message(QueueUrl=s['queues'][0])['Messages'][0]
    broad.change_message_visibility(QueueUrl=s['queues'][0],ReceiptHandle=message['ReceiptHandle'],VisibilityTimeout=0)
    denied(narrow.receive_message,QueueUrl=s['queues'][0])
    denied(api('kms',s['endpoints']['kms'],assume(s,policy(grant('sqs:*')))).encrypt,KeyId=key,Plaintext=b'no grant')


def test_invalid_policy_inputs_issue_no_credentials(stack):
    s=stack
    with sqlite3.connect(s['database']) as db:before=db.execute('SELECT count(*) FROM local_credentials').fetchone()[0]
    malformed=['{}','not-json',policy(),policy({'Effect':'Maybe','Action':'*','Resource':'*'}),policy({'Effect':'Allow','Action':'*'}),policy(dict(grant('*'),Principal='*'))]
    for document in malformed:
        with pytest.raises(ClientError) as error:assume(s,document)
        assert error.value.response['Error']['Code']=='MalformedPolicyDocument'
    for options in [{'Policy':policy(grant('*'))+' '*2048},{'PolicyArns':[{'arn':f'arn:aws:iam::{ACCOUNT}:policy/no-such-policy'}]}, {'PolicyArns':[{'arn':'arn:aws:iam::444455556666:policy/foreign'}]}, {'PolicyArns':[{'arn':f'arn:aws:iam::{ACCOUNT}:policy/p{i}'} for i in range(11)]}]:
        with pytest.raises(ClientError):assume(s,**options)
    with sqlite3.connect(s['database']) as db:assert db.execute('SELECT count(*) FROM local_credentials').fetchone()[0]==before


def test_aws_managed_and_deleted_customer_policy_references(stack):
    s=stack
    creds=assume(s,PolicyArns=[{'arn':'arn:aws:iam::aws:policy/AmazonSQSReadOnlyAccess'}])
    sqs=api('sqs',s['endpoints']['sqs'],creds)
    assert sqs.get_queue_attributes(QueueUrl=s['queues'][0],AttributeNames=['QueueArn'])['Attributes']
    denied(sqs.send_message,QueueUrl=s['queues'][0],MessageBody='read only')
    arn=s['iam'].create_policy(PolicyName='deleted-scope',PolicyDocument=policy(grant('sqs:*')))['Policy']['Arn']
    sqs=api('sqs',s['endpoints']['sqs'],assume(s,PolicyArns=[{'arn':arn}]))
    assert sqs.send_message(QueueUrl=s['queues'][0],MessageBody='before deletion')['MessageId']
    s['iam'].delete_policy(PolicyArn=arn)
    denied(sqs.send_message,QueueUrl=s['queues'][0],MessageBody='must fail closed')


def test_cross_account_policies_belong_to_destination_and_cannot_expand_role(stack):
    s=stack;foreign='444455556666'
    iam=api('iam',s['endpoints']['iam'],account=foreign)
    role=iam.create_role(RoleName='foreign',AssumeRolePolicyDocument=json.dumps(trust(f'arn:aws:iam::{ACCOUNT}:root')))['Role']
    iam.put_role_policy(RoleName='foreign',PolicyName='base',PolicyDocument=policy(grant('sqs:GetQueueAttributes')))
    arn=iam.create_policy(PolicyName='scope',PolicyDocument=policy(grant('sqs:*')))['Policy']['Arn']
    response=s['sts'].assume_role(RoleArn=role['Arn'],RoleSessionName='foreign',PolicyArns=[{'arn':arn}])
    root=api('sqs',s['endpoints']['sqs'],account=foreign)
    url=root.create_queue(QueueName='foreign')['QueueUrl']
    caller=api('sqs',s['endpoints']['sqs'],response['Credentials'])
    assert caller.get_queue_attributes(QueueUrl=url,AttributeNames=['QueueArn'])['Attributes']
    denied(caller.send_message,QueueUrl=url,MessageBody='session cannot expand identity')
    local=s['iam'].create_policy(PolicyName='wrong-owner',PolicyDocument=policy(grant('*')))['Policy']['Arn']
    with pytest.raises(ClientError):s['sts'].assume_role(RoleArn=role['Arn'],RoleSessionName='foreign',PolicyArns=[{'arn':local}])


def test_web_identity_session_policies_restrict_signed_oidc_credentials(stack,issuer):
    from test_sts_web_identity import setup, assume as web_assume
    s=stack
    iam,_,role,_=setup(s['endpoints']['iam'],issuer.url)
    iam.put_role_policy(RoleName=role['RoleName'],PolicyName='base',PolicyDocument=policy(grant('sqs:*')))
    root=api('sqs',s['endpoints']['sqs'],account='111222333444')
    url=root.create_queue(QueueName='oidc-policy')['QueueUrl']
    arn=root.get_queue_attributes(QueueUrl=url,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    managed=iam.create_policy(PolicyName='oidc-scope',PolicyDocument=policy(grant('sqs:GetQueueAttributes',arn)))['Policy']['Arn']
    response=web_assume(s['endpoints']['sts'],role,issuer.token(),Policy=policy(grant('sqs:ReceiveMessage',arn)),PolicyArns=[{'arn':managed}])
    caller=api('sqs',s['endpoints']['sqs'],response['Credentials'])
    assert caller.get_queue_attributes(QueueUrl=url,AttributeNames=['QueueArn'])['Attributes']
    assert caller.receive_message(QueueUrl=url).get('Messages',[])==[]
    denied(caller.send_message,QueueUrl=url,MessageBody='not in OIDC session')


def test_native_lambda_urls_enforce_session_policy_and_managed_versions(stack,services,runtime,name):
    from test_lambda_runtime import deployment
    from test_lambda_urls import SOURCE
    from test_lambda_url_authorization import request, grant as resource_grant, ACTIONS
    s=stack
    endpoint=s['endpoints']['sts'] if s['mode']=='combined' else services('lambda')[1]
    client=api('lambda',endpoint)
    function=client.create_function(FunctionName=name,Runtime="python3.11",Handler="app.handler",Role=f"arn:aws:iam::{ACCOUNT}:role/test",Timeout=3,Code={"ZipFile":deployment(SOURCE)})
    url=client.create_function_url_config(FunctionName=name,AuthType='AWS_IAM')['FunctionUrl']
    try:
        assert request(url,assume(s,policy(grant(ACTIONS,function['FunctionArn'])))).status_code==202
        restricted=assume(s,policy(grant(ACTIONS[0],function['FunctionArn'])))
        assert request(url,restricted).status_code==403
        resource_grant(client,name,s['role']['Arn'])
        assert request(url,restricted).status_code==403
        for sid in ['url','invoke']:client.remove_permission(FunctionName=name,StatementId=sid)
        resource_grant(client,name,api('sts',s['endpoints']['sts'],restricted).get_caller_identity()['Arn'])
        assert request(url,restricted).status_code==202
        assert request(url,assume(s,policy(grant('*'),grant(ACTIONS[1],effect='Deny')))).status_code==403
        for sid in ['url','invoke']:client.remove_permission(FunctionName=name,StatementId=sid)
        arn=s['iam'].create_policy(PolicyName='url-scope',PolicyDocument=policy(grant(ACTIONS,function['FunctionArn'])))['Policy']['Arn']
        creds=assume(s,PolicyArns=[{'arn':arn}])
        assert request(url,creds).status_code==202
        root_inline=s['sts'].get_federation_token(Name='root-inline',Policy=policy(grant(ACTIONS,function['FunctionArn'])))['Credentials']
        root_managed=s['sts'].get_federation_token(Name='root-managed',PolicyArns=[{'arn':arn}])['Credentials']
        assert request(url,root_inline).status_code==202
        assert request(url,root_managed).status_code==202
        s['iam'].create_policy_version(PolicyArn=arn,SetAsDefault=True,PolicyDocument=policy(grant('sqs:*')))
        assert request(url,creds).status_code==403
        assert request(url,root_managed).status_code==403
    finally:client.delete_function(FunctionName=name)
