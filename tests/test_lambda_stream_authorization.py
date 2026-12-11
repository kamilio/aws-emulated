"""DynamoDB pollers use execution roles and current stream policies, including native delivery.

https://docs.aws.amazon.com/lambda/latest/dg/services-dynamodb-eventsourcemapping.html
https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/rbac-cross-account-access.html
"""
import json

import pytest

from test_discovered_credentials import api, error, ACCOUNT
from test_discovered_logs import services, until
from test_firehose_discovered_s3 import rows
from test_lambda_execution_credentials import execution, create, sessions, inactive
from test_lambda_kinesis import settled
from test_lambda_sqs import receive
from test_scheduler import execute

pytestmark = pytest.mark.parametrize('execution', [('combined', 'us-east-1'), ('independent', 'us-east-1')], indirect=True, ids=['combined','independent'])
ACTIONS = ['dynamodb:DescribeStream', 'dynamodb:GetShardIterator', 'dynamodb:GetRecords']
SOURCE = '''import boto3,json,os
def handler(event,context):
 boto3.client('sqs').send_message(QueueUrl=os.environ['AUDIT'],MessageBody=json.dumps({'records':event['Records'],'identity':boto3.client('sts').get_caller_identity()['UserId']}))
 return {}
'''


def document(*statements):
    return json.dumps({'Version':'2012-10-17','Statement':list(statements)})


def grant(actions, resource='*', **extra):
    return dict(Effect='Allow', Action=actions, Resource=resource, **extra)


@pytest.fixture
def stream(execution, services):
    s=execution
    owner=services('dynamodb') if s.mode=='independent' else (s.process,s.api.meta.endpoint_url,s.db)
    s.ddb_owner=owner
    s.ddb=api('dynamodb',owner[1])
    s.arn=s.ddb.create_table(TableName='events',KeySchema=[{'AttributeName':'pk','KeyType':'HASH'}],
        AttributeDefinitions=[{'AttributeName':'pk','AttributeType':'S'}],BillingMode='PAY_PER_REQUEST',
        StreamSpecification={'StreamEnabled':True,'StreamViewType':'NEW_IMAGE'})['TableDescription']['LatestStreamArn']
    s.sqs=api('sqs',s.endpoints['sqs'])
    s.queue=s.sqs.create_queue(QueueName='audit')['QueueUrl']
    create(s,source=SOURCE,Environment={'Variables':{'AUDIT':s.queue}})
    return s


def permissions(s, actions=ACTIONS, role='execution'):
    s.iam.put_role_policy(RoleName=role,PolicyName='stream',PolicyDocument=document(grant(actions,s.arn),grant('sqs:SendMessage')))


def mapping(s, **options):
    return s.api.create_event_source_mapping(**dict({'FunctionName':'worker','EventSourceArn':s.arn,'StartingPosition':'TRIM_HORIZON','Enabled':False},**options))


def policy(s, *statements):
    # AWS policy replacement has a 15-second control-plane cooldown, unrelated to polling.
    execute(s.ddb_owner[2], 'UPDATE dynamodb_resource_policies SET updated=0')
    s.ddb.put_resource_policy(ResourceArn=s.arn,Policy=document(*statements))


def write(s, value):
    s.ddb.put_item(TableName='events',Item={'pk':{'S':value}})
    return rows(s.ddb_owner[2],'SELECT max(seq) FROM dynamodb_stream_records')[0][0]


def delivered(s, mid, seq):
    result=receive(s.sqs,s.queue)
    assert int(result['records'][0]['dynamodb']['SequenceNumber'])==seq
    settled(s.db,mid,seq)
    return result


def paused(s, mid, checkpoint):
    until(lambda:'PROBLEM:' in s.api.get_event_source_mapping(UUID=mid)['LastProcessingResult'])
    assert rows(s.db,'SELECT checkpoint FROM lambda_stream_shards WHERE mapping=?',[mid])==[(checkpoint,)]
    assert not s.sqs.receive_message(QueueUrl=s.queue,WaitTimeSeconds=1).get('Messages')


def test_creation_uses_function_role_and_requires_every_stream_permission(stream):
    s=stream
    error('InvalidParameterValueException',mapping,s=s)
    for omitted in ACTIONS:
        permissions(s,[a for a in ACTIONS if a!=omitted])
        error('InvalidParameterValueException',mapping,s=s)
    permissions(s)
    policy(s,dict(Effect='Deny',Principal='*',Action=ACTIONS,Resource=s.arn))
    error('InvalidParameterValueException',mapping,s=s)
    execute(s.ddb_owner[2],'UPDATE dynamodb_resource_policies SET updated=0')
    s.ddb.delete_resource_policy(ResourceArn=s.arn)
    # Management caller's DynamoDB deny must not replace the execution role.
    s.iam.create_user(UserName='manager')
    key=s.iam.create_access_key(UserName='manager')['AccessKey']
    s.iam.put_user_policy(UserName='manager',PolicyName='manage',PolicyDocument=document(grant('lambda:*'),dict(Effect='Deny',Action='dynamodb:*',Resource='*')))
    s.api=api('lambda',s.api.meta.endpoint_url,key)
    assert mapping(s)['State']=='Disabled'
    assert len(sessions(s))==1  # failures and retries reuse the poller's lease


@pytest.mark.parametrize('revoke',['identity','resource'])
def test_revocation_preserves_checkpoint_and_restoration_resumes_native_delivery(stream,revoke):
    s=stream;permissions(s)
    mid=mapping(s)['UUID'];s.api.update_event_source_mapping(UUID=mid,Enabled=True)
    seq=write(s,'first');assert delivered(s,mid,seq)['identity']==s.role['RoleId']+':worker'
    if revoke=='identity':permissions(s,[])
    else:policy(s,dict(Effect='Deny',Principal='*',Action='dynamodb:GetRecords',Resource=s.arn))
    next_seq=write(s,'after revoke');paused(s,mid,seq)
    assert len(sessions(s))==2  # one poller and one native runtime, not a session per poll
    if revoke=='identity':permissions(s)
    else:
        execute(s.ddb_owner[2],'UPDATE dynamodb_resource_policies SET updated=0')
        s.ddb.delete_resource_policy(ResourceArn=s.arn)
    delivered(s,mid,next_seq)
    assert len(sessions(s))==2
    s.api.delete_function(FunctionName='worker')
    until(lambda:not rows(s.db,'SELECT * FROM lambda_runtime_credentials'))
    assert all(v['Status']=='Inactive' for v in sessions(s))


def test_cross_account_requires_identity_and_stream_resource_grants(stream):
    s=stream;other=api('dynamodb',s.ddb_owner[1],account='444455556666')
    s.arn=other.create_table(TableName='events',KeySchema=[{'AttributeName':'pk','KeyType':'HASH'}],
        AttributeDefinitions=[{'AttributeName':'pk','AttributeType':'S'}],BillingMode='PAY_PER_REQUEST',
        StreamSpecification={'StreamEnabled':True,'StreamViewType':'NEW_IMAGE'})['TableDescription']['LatestStreamArn']
    s.ddb=other;permissions(s)
    error('InvalidParameterValueException',mapping,s=s)
    policy(s,grant(ACTIONS,s.arn,Principal={'AWS':s.role['Arn']}))
    permissions(s,[]);error('InvalidParameterValueException',mapping,s=s)
    permissions(s);mid=mapping(s)['UUID'];s.api.update_event_source_mapping(UUID=mid,Enabled=True)
    seq=write(s,'cross-account');result=delivered(s,mid,seq)
    assert result['records'][0]['eventSourceARN']==s.arn
    assert result['identity']==s.role['RoleId']+':worker'


def test_role_replacement_cannot_reuse_cached_grants_or_downgrade_to_mock(stream):
    s=stream;permissions(s);mid=mapping(s)['UUID'];s.api.update_event_source_mapping(UUID=mid,Enabled=True)
    seq=write(s,'first');delivered(s,mid,seq)
    s.iam.delete_role_policy(RoleName='execution',PolicyName='stream')
    s.iam.delete_role(RoleName='execution')
    replacement=s.iam.create_role(RoleName='execution',Path='/functions/',AssumeRolePolicyDocument=json.dumps(s.trust))['Role']
    assert replacement['RoleId']!=s.role['RoleId'];permissions(s)
    write(s,'do not deliver');paused(s,mid,seq)
    error('InvalidParameterValueException',s.api.update_event_source_mapping,UUID=mid,Enabled=True)
    s.api.update_function_configuration(FunctionName='worker',MemorySize=384)
    paused(s,mid,seq)
    assert len(sessions(s))==2


def test_restart_and_execution_role_update(stream):
    s=stream;permissions(s);mid=mapping(s)['UUID'];s.api.update_event_source_mapping(UUID=mid,Enabled=True)
    seq=write(s,'first');delivered(s,mid,seq)
    old=[v['AccessKeyId'] for v in sessions(s)]
    s.process.kill();s.process.wait(timeout=10);s.process,_,_=s.restart()
    until(lambda:all(inactive(s,key) for key in old))
    seq=write(s,'restart');delivered(s,mid,seq)
    role=s.iam.create_role(RoleName='next-role',AssumeRolePolicyDocument=json.dumps(s.trust))['Role']
    s.api.update_function_configuration(FunctionName='worker',Role=role['Arn'])
    next_seq=write(s,'new role');paused(s,mid,seq)
    permissions(s,role='next-role')
    assert delivered(s,mid,next_seq)['identity']==role['RoleId']+':worker'


def test_alias_keeps_version_role_when_latest_changes(stream):
    s=stream;permissions(s)
    s.api.publish_version(FunctionName='worker')
    s.api.create_alias(FunctionName='worker',Name='live',FunctionVersion='1')
    role=s.iam.create_role(RoleName='next-role',AssumeRolePolicyDocument=json.dumps(s.trust))['Role']
    s.api.update_function_configuration(FunctionName='worker',Role=role['Arn'])
    # The unqualified function has no source permission; its published version does.
    error('InvalidParameterValueException',mapping,s=s)
    mid=mapping(s,FunctionName='worker:live')['UUID']
    s.api.update_event_source_mapping(UUID=mid,Enabled=True)
    seq=write(s,'version one');assert delivered(s,mid,seq)['identity']==s.role['RoleId']+':worker'
    s.api.publish_version(FunctionName='worker')
    s.api.update_alias(FunctionName='worker',Name='live',FunctionVersion='2')
    next_seq=write(s,'version two');paused(s,mid,seq)
    permissions(s,role='next-role')
    assert delivered(s,mid,next_seq)['identity']==role['RoleId']+':worker'


def test_mock_role_is_not_a_permanent_grant(stream):
    s=stream
    s.api.update_function_configuration(FunctionName='worker',Role=f'arn:aws:iam::{ACCOUNT}:role/placeholder')
    mid=mapping(s)['UUID']
    assert sessions(s)==[]
    s.api.update_event_source_mapping(UUID=mid,Enabled=True)
    seq=write(s,'development role');delivered(s,mid,seq)
    role=s.iam.create_role(RoleName='placeholder',AssumeRolePolicyDocument=json.dumps(s.trust))['Role']
    next_seq=write(s,'role now exists');paused(s,mid,seq)
    permissions(s,role='placeholder')
    # Existing native processes retain their original environment until recycled.
    s.api.update_function_configuration(FunctionName='worker',MemorySize=384)
    assert delivered(s,mid,next_seq)['identity']==role['RoleId']+':worker'


def test_independent_owner_outages_fail_closed_and_recover(stream,services):
    s=stream
    if s.mode!='independent':pytest.skip('Separate process outages require independent services')
    permissions(s);mid=mapping(s)['UUID'];s.api.update_event_source_mapping(UUID=mid,Enabled=True)
    seq=write(s,'first');delivered(s,mid,seq)
    for name in ['iam','sts','dynamodb']:
        process=s.ddb_owner[0] if name=='dynamodb' else s.owners[name][0]
        process.kill();process.wait(timeout=10)
        paused(s,mid,seq)
        services(name)
        seq=write(s,'restored '+name);delivered(s,mid,seq)


def test_independent_bindings_survive_enabling_local_modules(stream):
    import os
    s=stream
    if s.mode!='independent':pytest.skip('Owner migration requires independent services')
    permissions(s);mid=mapping(s)['UUID'];s.api.update_event_source_mapping(UUID=mid,Enabled=True)
    seq=write(s,'before module change');delivered(s,mid,seq)
    s.process.kill();s.process.wait(timeout=10)
    s.process,_,_=s.restart(os.environ['AWS_MOCK_LAMBDA_ROLE_FULL_BINARY'])
    local=api('iam',s.api.meta.endpoint_url)
    shadow=local.create_role(RoleName='execution',Path='/functions/',AssumeRolePolicyDocument=json.dumps(s.trust))['Role']
    assert shadow['RoleId']!=s.role['RoleId']
    seq=write(s,'after module change');assert delivered(s,mid,seq)['identity']==s.role['RoleId']+':worker'
    assert not rows(s.db,'SELECT * FROM dynamodb_streams')
    assert rows(s.db,'SELECT remote_source FROM lambda_stream_sources')[0][0]
    permissions(s,[])
    write(s,'owner policy still applies');paused(s,mid,seq)
