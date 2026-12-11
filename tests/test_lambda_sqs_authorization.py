"""Lambda SQS execution roles, current queue policies and durable acknowledgements.

https://docs.aws.amazon.com/aws-managed-policy/latest/reference/AWSLambdaSQSQueueExecutionRole.html
https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-configure.html
"""
import json
import time

import pytest
from test_discovered_credentials import api, error, ACCOUNT
from test_discovered_logs import services, until
from test_firehose_discovered_s3 import rows
from test_lambda_execution_credentials import execution, create, sessions
from test_lambda_sqs import receive, wait_empty

pytestmark=pytest.mark.parametrize('execution', [('combined','us-east-1'),('independent','us-east-1')],indirect=True,ids=['combined','independent'])
ACTIONS=['sqs:GetQueueAttributes','sqs:ReceiveMessage','sqs:DeleteMessage']
SOURCE='''import boto3,json,os,time
def handler(event,context):
 sqs=boto3.client('sqs')
 sqs.send_message(QueueUrl=os.environ['AUDIT'],MessageBody=json.dumps({'records':event['Records'],'identity':boto3.client('sts').get_caller_identity()['UserId'],'version':context.function_version}))
 if os.environ.get('GATE'):
  while not sqs.receive_message(QueueUrl=os.environ['GATE']).get('Messages'): time.sleep(.05)
 return {}
'''


def document(*statements):return json.dumps({'Version':'2012-10-17','Statement':list(statements)})
def grant(actions,resource='*',**extra):return dict(Effect='Allow',Action=actions,Resource=resource,**extra)


@pytest.fixture
def queue(execution):
    s=execution;s.sqs=api('sqs',s.endpoints['sqs'])
    s.queue=s.sqs.create_queue(QueueName='events',Attributes={'VisibilityTimeout':'60'})['QueueUrl']
    s.arn=s.sqs.get_queue_attributes(QueueUrl=s.queue,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    s.audit=s.sqs.create_queue(QueueName='audit')['QueueUrl']
    create(s,source=SOURCE,Environment={'Variables':{'AUDIT':s.audit}})
    return s


def permissions(s,actions=ACTIONS,role='execution'):
    s.iam.put_role_policy(RoleName=role,PolicyName='queues',PolicyDocument=document(grant(actions,s.arn),grant('sqs:SendMessage',s.arn.rsplit(':',1)[0]+':audit')))


def attach(s,**kwargs):return s.api.create_event_source_mapping(FunctionName='worker',EventSourceArn=s.arn,BatchSize=1,**kwargs)
def problem(s,m):return 'PROBLEM' in s.api.get_event_source_mapping(UUID=m['UUID']).get('LastProcessingResult','')
def receipts(s):return rows(s.owners['sqs'][2] if s.owners else s.db,"SELECT receives,receipt FROM messages WHERE queue=(SELECT id FROM queues WHERE name='events')")
def acknowledgements(s):return [json.loads(r[0]) for r in rows(s.db,'SELECT input FROM lambda_sqs_settlements')]


def test_mapping_admission_requires_all_three_permissions_even_when_disabled(queue):
    s=queue
    for actions in [[],*[ACTIONS[:i]+ACTIONS[i+1:] for i in range(3)]]:
        permissions(s,actions)
        error('InvalidParameterValueException',attach,s=s,Enabled=False)
        assert s.api.list_event_source_mappings()['EventSourceMappings']==[]
    permissions(s);mapping=attach(s,Enabled=False)
    permissions(s,[])
    error('InvalidParameterValueException',s.api.update_event_source_mapping,UUID=mapping['UUID'],Enabled=True)
    assert s.api.get_event_source_mapping(UUID=mapping['UUID'])['State']=='Disabled'


def test_managed_policy_native_delivery_and_bounded_poller_sessions(queue):
    s=queue
    permissions(s,[])
    s.iam.attach_role_policy(RoleName='execution',PolicyArn='arn:aws:iam::aws:policy/service-role/AWSLambdaSQSQueueExecutionRole')
    attach(s)
    for index in range(3):
        s.sqs.send_message(QueueUrl=s.queue,MessageBody=str(index))
        result=receive(s.sqs,s.audit)
        assert result['records'][0]['body']==str(index)
        assert result['identity']==s.role['RoleId']+':worker'
    wait_empty(s.sqs,s.queue)
    assert len(sessions(s))==2 # one poller and one warm invocation runtime
    assert not acknowledgements(s)


def test_current_identity_and_queue_policy_revocation_prevent_receives(queue):
    s=queue;permissions(s);mapping=attach(s)
    permissions(s,[])
    until(lambda:problem(s,mapping))
    s.sqs.send_message(QueueUrl=s.queue,MessageBody='held')
    time.sleep(.4);assert receipts(s)==[(0,None)]
    s.sqs.set_queue_attributes(QueueUrl=s.queue,Attributes={'Policy':document(dict(Effect='Deny',Principal='*',Action='sqs:ReceiveMessage',Resource=s.arn))})
    permissions(s);time.sleep(1.2);assert receipts(s)==[(0,None)]
    s.sqs.set_queue_attributes(QueueUrl=s.queue,Attributes={'Policy':''})
    assert receive(s.sqs,s.audit)['records'][0]['body']=='held'
    wait_empty(s.sqs,s.queue)


def test_cross_account_source_needs_resource_and_execution_role_grants(queue):
    s=queue;foreign=api('sqs',s.endpoints['sqs'],account='444455556666')
    s.queue=foreign.create_queue(QueueName='foreign',Attributes={'VisibilityTimeout':'60'})['QueueUrl']
    s.arn=foreign.get_queue_attributes(QueueUrl=s.queue,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    permissions(s)
    # Audit remains in the function account.
    s.iam.put_role_policy(RoleName='execution',PolicyName='audit',PolicyDocument=document(grant('sqs:SendMessage',f'arn:aws:sqs:us-east-1:{ACCOUNT}:audit')))
    error('InvalidParameterValueException',attach,s=s)
    foreign.set_queue_attributes(QueueUrl=s.queue,Attributes={'Policy':document(grant(ACTIONS,s.arn,Principal={'AWS':s.role['Arn']}))})
    attach(s);foreign.send_message(QueueUrl=s.queue,MessageBody='foreign owner')
    record=receive(s.sqs,s.audit)['records'][0]
    assert record['body']=='foreign owner' and record['eventSourceARN']==s.arn
    wait_empty(foreign,s.queue)


def gate(s):
    url=s.sqs.create_queue(QueueName='gate')['QueueUrl']
    s.iam.put_role_policy(RoleName='execution',PolicyName='gate',PolicyDocument=document(grant('sqs:ReceiveMessage',f'arn:aws:sqs:us-east-1:{ACCOUNT}:gate')))
    s.api.update_function_configuration(FunctionName='worker',Timeout=20,Environment={'Variables':{'AUDIT':s.audit,'GATE':url}})
    return url


def test_acknowledgement_after_restart_and_function_deletion_keeps_original_role(queue):
    s=queue;permissions(s);release=gate(s);mapping=attach(s)
    s.sqs.send_message(QueueUrl=s.queue,MessageBody='delete only when authorized')
    receive(s.sqs,s.audit)
    permissions(s,['sqs:ReceiveMessage','sqs:GetQueueAttributes'])
    s.sqs.send_message(QueueUrl=release,MessageBody='finish')
    until(lambda:acknowledgements(s))
    saved=acknowledgements(s)[0]
    assert saved['ExecutionPrincipal']['UserId']==s.role['RoleId']+':worker'
    assert set(saved['ExecutionPrincipal'])=={'Arn','UserId'}
    s.api.delete_event_source_mapping(UUID=mapping['UUID'])
    s.api.delete_function(FunctionName='worker')
    s.process.kill();s.process.wait(timeout=15);s.restart()
    time.sleep(1.2)
    assert acknowledgements(s) and len(receipts(s))==1
    permissions(s)
    until(lambda:not acknowledgements(s))
    wait_empty(s.sqs,s.queue)
    if s.mode=='independent':
        for credential in sessions(s):
            for path in [s.db,*s.db.parent.glob(s.db.name+'-*')]:
                if path.exists():
                    for field in ['SecretAccessKey','SessionToken']:assert credential[field].encode() not in path.read_bytes()


def test_recreated_role_cannot_inherit_queued_acknowledgements(queue):
    s=queue;permissions(s);release=gate(s);mapping=attach(s)
    s.sqs.send_message(QueueUrl=s.queue,MessageBody='original role only');receive(s.sqs,s.audit)
    permissions(s,['sqs:ReceiveMessage','sqs:GetQueueAttributes'])
    s.sqs.send_message(QueueUrl=release,MessageBody='finish');until(lambda:acknowledgements(s))
    s.api.delete_event_source_mapping(UUID=mapping['UUID']);s.api.delete_function(FunctionName='worker')
    for name in ['queues','gate']:s.iam.delete_role_policy(RoleName='execution',PolicyName=name)
    s.iam.delete_role(RoleName='execution')
    replacement=s.iam.create_role(RoleName='execution',Path='/functions/',AssumeRolePolicyDocument=json.dumps(s.trust))['Role']
    assert replacement['RoleId']!=s.role['RoleId']
    permissions(s);time.sleep(1.2)
    assert acknowledgements(s) and len(receipts(s))==1


def test_resource_grant_cannot_override_role_permissions_boundary(queue):
    s=queue;permissions(s)
    boundary=s.iam.create_policy(PolicyName='boundary',PolicyDocument=document(grant('sqs:GetQueueAttributes',s.arn)))['Policy']['Arn']
    s.iam.put_role_permissions_boundary(RoleName='execution',PermissionsBoundary=boundary)
    s.sqs.set_queue_attributes(QueueUrl=s.queue,Attributes={'Policy':document(grant(ACTIONS,s.arn,Principal={'AWS':s.role['Arn']}))})
    error('InvalidParameterValueException',attach,s=s)
    s.iam.delete_role_permissions_boundary(RoleName='execution')
    attach(s);s.sqs.send_message(QueueUrl=s.queue,MessageBody='boundary restored')
    assert receive(s.sqs,s.audit)['records'][0]['body']=='boundary restored'
    wait_empty(s.sqs,s.queue)


def test_filter_deletion_retries_under_current_queue_policy(queue):
    s=queue;permissions(s)
    mapping=attach(s,FilterCriteria={'Filters':[{'Pattern':json.dumps({'body':['keep']})}]})
    s.sqs.set_queue_attributes(QueueUrl=s.queue,Attributes={'Policy':document(dict(Effect='Deny',Principal='*',Action=['sqs:ReceiveMessage','sqs:DeleteMessage'],Resource=s.arn))})
    until(lambda:problem(s,mapping))
    s.sqs.send_message(QueueUrl=s.queue,MessageBody='discard too')
    s.sqs.set_queue_attributes(QueueUrl=s.queue,Attributes={'Policy':document(dict(Effect='Deny',Principal='*',Action='sqs:DeleteMessage',Resource=s.arn))})
    until(lambda:acknowledgements(s))
    assert len(receipts(s))==1
    assert not s.sqs.receive_message(QueueUrl=s.audit).get('Messages')
    s.sqs.set_queue_attributes(QueueUrl=s.queue,Attributes={'Policy':''})
    until(lambda:not acknowledgements(s));wait_empty(s.sqs,s.queue)


def test_signed_callers_cannot_forge_execution_principal_on_private_routes(queue):
    from test_dynamodb_authorization import signed
    s=queue;permissions(s)
    user=s.iam.create_user(UserName='attacker')['User']
    key=s.iam.create_access_key(UserName='attacker')['AccessKey']
    s.iam.put_user_policy(UserName='attacker',PolicyName='all-sqs',PolicyDocument=document(grant('sqs:*')))
    o={'endpoint':s.endpoints['sqs'],'key':key}
    principal={'Arn':f'arn:aws:sts::{ACCOUNT}:assumed-role/execution/worker','UserId':s.role['RoleId']+':worker'}
    for action in ['GetLambdaSource','ReceiveLambdaMessages','ReadLambdaMessages','SettleLambdaMessages']:
        response=signed(o,'AwsEmulatedSqs.'+action,{'SourceARN':s.arn,'ExecutionPrincipal':principal,'Messages':[],'Retained':[]},'sqs')
        assert response.status_code==403 and response.json()['__type']=='AccessDenied',response.text


def test_published_alias_poller_uses_version_role_after_latest_role_changes(queue):
    s=queue;permissions(s)
    s.api.publish_version(FunctionName='worker')
    s.api.create_alias(FunctionName='worker',Name='live',FunctionVersion='1')
    other=s.iam.create_role(RoleName='other',AssumeRolePolicyDocument=json.dumps(s.trust))['Role']
    s.api.update_function_configuration(FunctionName='worker',Role=other['Arn'])
    error('InvalidParameterValueException',attach,s=s)
    mapping=s.api.create_event_source_mapping(FunctionName='worker:live',EventSourceArn=s.arn,BatchSize=1)
    s.sqs.send_message(QueueUrl=s.queue,MessageBody='published')
    result=receive(s.sqs,s.audit)
    assert result['identity']==s.role['RoleId']+':worker' and result['version']=='1'
    wait_empty(s.sqs,s.queue)
    s.api.publish_version(FunctionName='worker')
    s.api.update_alias(FunctionName='worker',Name='live',FunctionVersion='2')
    until(lambda:problem(s,mapping))
    s.sqs.send_message(QueueUrl=s.queue,MessageBody='new version denied')
    time.sleep(.4);assert receipts(s)==[(0,None)]
    permissions(s,role='other')
    result=receive(s.sqs,s.audit)
    assert result['identity']==other['RoleId']+':worker' and result['version']=='2'
    wait_empty(s.sqs,s.queue)



def test_role_context_and_current_principal_tags_are_used(queue):
    s=queue
    s.iam.tag_role(RoleName='execution',Tags=[{'Key':'Team','Value':'dev'}])
    s.iam.put_role_policy(RoleName='execution',PolicyName='queues',PolicyDocument=document(
        grant(ACTIONS,s.arn,Condition={'Bool':{'aws:MultiFactorAuthPresent':'false'},'StringEquals':{'aws:PrincipalTag/Team':'dev'}}),
        grant('sqs:SendMessage',f'arn:aws:sqs:us-east-1:{ACCOUNT}:audit')))
    mapping=attach(s)
    s.iam.untag_role(RoleName='execution',TagKeys=['Team'])
    until(lambda:problem(s,mapping))
    s.sqs.send_message(QueueUrl=s.queue,MessageBody='current tags')
    time.sleep(.3);assert receipts(s)==[(0,None)]
    s.iam.tag_role(RoleName='execution',Tags=[{'Key':'Team','Value':'dev'}])
    assert receive(s.sqs,s.audit)['records'][0]['body']=='current tags'
    wait_empty(s.sqs,s.queue)
