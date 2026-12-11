"""Resource policies: SDK operations, authorization and durable optimistic revisions.

https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_PutResourcePolicy.html
https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/rbac-iam-actions.html
https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/rbac-cross-account-access.html
"""
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor

import pytest
from botocore.exceptions import ClientError

from test_dynamodb_authorization import owners, permission, signed
from test_discovered_credentials import api, error, ACCOUNT
from test_discovered_logs import services
from test_iam_authorization import grant, policy


def resource_grant(principal, actions='dynamodb:GetItem', resource='*', **kwargs):
    return {**grant(actions, resource, **kwargs), 'Principal': {'AWS': principal}}


def age(o):
    # Other cases exercise mutation semantics without spending 15s per policy edit.
    # The cooldown itself is checked explicitly, including persistence across restart.
    with sqlite3.connect(o['database']) as db:
        db.execute('UPDATE dynamodb_resource_policies SET updated=updated-16')


def attach(o, resource, *statements, **kwargs):
    return o['root'].put_resource_policy(ResourceArn=resource, Policy=policy(*statements), **kwargs)['RevisionId']


def get(client, table='Alpha'):
    return client.get_item(TableName=table, Key={'pk': {'S': 'allowed'}})


def foreign(o):
    account='444455556666'
    iam=api('iam',o['iam'].meta.endpoint_url,account=account)
    user=iam.create_user(UserName='visitor')['User']
    key=iam.create_access_key(UserName='visitor')['AccessKey']
    return iam,user,key,api('dynamodb',o['endpoint'],key)


def test_policy_lifecycle_revisions_cooldown_and_restart(owners,emulator,services):
    o=owners; c=o['root']; arn=o['tables']['Alpha']['TableArn']
    error('PolicyNotFoundException',c.get_resource_policy,ResourceArn=arn)
    assert 'RevisionId' not in c.delete_resource_policy(ResourceArn=arn)
    error('PolicyNotFoundException',c.delete_resource_policy,ResourceArn=arn,ExpectedRevisionId='NO_POLICY')
    text=policy(resource_grant(o['user']['Arn']))
    error('PolicyNotFoundException',c.put_resource_policy,ResourceArn=arn,Policy=text,ExpectedRevisionId='missing')
    rev=c.put_resource_policy(ResourceArn=arn,Policy=text,ExpectedRevisionId='NO_POLICY')['RevisionId']
    assert c.get_resource_policy(ResourceArn=arn)['Policy']==text
    assert c.put_resource_policy(ResourceArn=arn,Policy=text)['RevisionId']==rev
    error('PolicyNotFoundException',c.put_resource_policy,ResourceArn=arn,Policy=text,ExpectedRevisionId='NO_POLICY')
    updated=policy(resource_grant(o['user']['Arn'],'dynamodb:PutItem'))
    error('ResourceInUseException',c.put_resource_policy,ResourceArn=arn,Policy=updated,ExpectedRevisionId=rev)
    o['process'].terminate();o['process'].wait(timeout=20)
    if o['mode']=='combined':_,endpoint,_=emulator()
    else:_,endpoint,_=services('dynamodb')
    c=api('dynamodb',endpoint)
    assert c.get_resource_policy(ResourceArn=arn)['RevisionId']==rev
    error('ResourceInUseException',c.put_resource_policy,ResourceArn=arn,Policy=updated,ExpectedRevisionId=rev)
    age(o)
    next_rev=c.put_resource_policy(ResourceArn=arn,Policy=updated,ExpectedRevisionId=rev)['RevisionId']
    assert next_rev!=rev
    error('PolicyNotFoundException',c.delete_resource_policy,ResourceArn=arn,ExpectedRevisionId=rev)
    age(o)
    assert c.delete_resource_policy(ResourceArn=arn,ExpectedRevisionId=next_rev)['RevisionId']
    error('PolicyNotFoundException',c.get_resource_policy,ResourceArn=arn)
    assert 'RevisionId' not in c.delete_resource_policy(ResourceArn=arn)
    error('PolicyNotFoundException',c.delete_resource_policy,ResourceArn=arn,ExpectedRevisionId=next_rev)


def test_resource_allow_and_explicit_deny_are_applied_before_reads_and_writes(owners):
    o=owners; arn=o['tables']['Alpha']['TableArn']; c=o['client']
    attach(o,arn,resource_grant(o['user']['Arn'],['dynamodb:GetItem','dynamodb:PutItem']))
    assert get(c)['Item']['secret']=={'S':'value'}
    error('AccessDeniedException',c.get_item,TableName='Beta',Key={'pk':{'S':'allowed'}})
    permission(o,grant('dynamodb:GetItem',effect='Deny'))
    error('AccessDeniedException',c.get_item,TableName='Alpha',Key={'pk':{'S':'allowed'}})
    permission(o,grant('dynamodb:*'))
    age(o)
    attach(o,arn,resource_grant(o['user']['Arn'],['dynamodb:GetItem','dynamodb:PutItem'],effect='Deny'))
    error('AccessDeniedException',c.put_item,TableName='Alpha',Item={'pk':{'S':'new'}})
    assert 'Item' not in o['root'].get_item(TableName='Alpha',Key={'pk':{'S':'new'}})


def test_lockout_confirmation_and_root_recovery(owners):
    o=owners; c=o['root']; arn=o['tables']['Alpha']['TableArn']
    deny=policy(resource_grant('*','dynamodb:*',effect='Deny'))
    error('ValidationException',c.put_resource_policy,ResourceArn=arn,Policy=deny)
    error('PolicyNotFoundException',c.get_resource_policy,ResourceArn=arn)
    c.put_resource_policy(ResourceArn=arn,Policy=deny,ConfirmRemoveSelfResourceAccess=True)
    error('AccessDeniedException',c.get_item,TableName='Alpha',Key={'pk':{'S':'allowed'}})
    error('AccessDeniedException',c.put_resource_policy,ResourceArn=arn,Policy=deny,ConfirmRemoveSelfResourceAccess=True)
    age(o)
    c.delete_resource_policy(ResourceArn=arn)
    assert get(c)['Item']


def test_author_cannot_replace_its_only_management_grant_without_confirmation(owners):
    o=owners; arn=o['tables']['Alpha']['TableArn']; c=o['client']
    attach(o,arn,resource_grant(o['user']['Arn'],'dynamodb:PutResourcePolicy'))
    age(o)
    replacement=policy(resource_grant(o['user']['Arn']))
    error('ValidationException',c.put_resource_policy,ResourceArn=arn,Policy=replacement)
    c.put_resource_policy(ResourceArn=arn,Policy=replacement,ConfirmRemoveSelfResourceAccess=True)
    assert get(c)['Item']
    error('AccessDeniedException',c.put_resource_policy,ResourceArn=arn,Policy=replacement)


def test_account_delegation_and_direct_user_grants_handle_boundaries(owners):
    o=owners; c=o['client']; arn=o['tables']['Alpha']['TableArn']; iam=o['iam']
    attach(o,arn,resource_grant(f'arn:aws:iam::{ACCOUNT}:root'))
    error('AccessDeniedException',c.get_item,TableName='Alpha',Key={'pk':{'S':'allowed'}})
    permission(o,grant('dynamodb:GetItem'))
    assert get(c)['Item']
    boundary=iam.create_policy(PolicyName='limit',PolicyDocument=policy(grant('dynamodb:ListTables')))['Policy']['Arn']
    iam.put_user_permissions_boundary(UserName='developer',PermissionsBoundary=boundary)
    error('AccessDeniedException',c.get_item,TableName='Alpha',Key={'pk':{'S':'allowed'}})
    age(o);attach(o,arn,resource_grant(o['user']['Arn']))
    assert get(c)['Item']
    iam.create_policy_version(PolicyArn=boundary,PolicyDocument=policy(grant('dynamodb:GetItem',effect='Deny')),SetAsDefault=True)
    error('AccessDeniedException',c.get_item,TableName='Alpha',Key={'pk':{'S':'allowed'}})


def test_cross_account_requires_both_grants_and_preserves_resource_owner(owners):
    o=owners; arn=o['tables']['Alpha']['TableArn']; iam,user,key,c=foreign(o)
    args=dict(TableName=arn,Key={'pk':{'S':'allowed'}})
    error('AccessDeniedException',c.get_item,**args)
    attach(o,arn,resource_grant(user['Arn'],'dynamodb:*'))
    error('AccessDeniedException',c.get_item,**args)
    iam.put_user_policy(UserName='visitor',PolicyName='access',PolicyDocument=policy(grant('dynamodb:*',arn)))
    assert c.get_item(**args)['Item']['secret']=={'S':'value'}
    assert c.describe_table(TableName=arn)['Table']['TableArn']==arn
    c.tag_resource(ResourceArn=arn,Tags=[{'Key':'Shared','Value':'yes'}])
    assert {'Key':'Shared','Value':'yes'} in o['root'].list_tags_of_resource(ResourceArn=arn)['Tags']
    c.update_table(TableName=arn,StreamSpecification={'StreamEnabled':False})
    result=c.update_table(TableName=arn,StreamSpecification={'StreamEnabled':True,'StreamViewType':'NEW_IMAGE'})
    stream=result['TableDescription']['LatestStreamArn']
    assert f':{ACCOUNT}:table/' in stream
    assert o['root_stream'].describe_stream(StreamArn=stream)['StreamDescription']['StreamArn']==stream
    for call,params in [(c.get_resource_policy,{'ResourceArn':arn}),
                        (c.update_time_to_live,{'TableName':arn,'TimeToLiveSpecification':{'Enabled':True,'AttributeName':'expires'}}),
                        (c.describe_continuous_backups,{'TableName':arn})]:
        error('AccessDeniedException',call,**params)
    error('AccessDeniedException',c.get_item,TableName='Alpha',Key=args['Key'])
    age(o);o['root'].delete_resource_policy(ResourceArn=arn)
    error('AccessDeniedException',c.get_item,**args)


def test_batches_and_transactions_authorize_every_foreign_table_before_mutation(owners):
    o=owners; iam,user,key,c=foreign(o)
    a,b=[o['tables'][n]['TableArn'] for n in ['Alpha','Beta']]
    iam.put_user_policy(UserName='visitor',PolicyName='access',PolicyDocument=policy(grant('dynamodb:*')))
    attach(o,a,resource_grant(user['Arn'],'dynamodb:*'))
    item={'pk':{'S':'cross'}}
    batch={n:[{'PutRequest':{'Item':item}}] for n in [a,b]}
    tx=[{'Put':{'TableName':n,'Item':item}} for n in [a,b]]
    error('AccessDeniedException',c.batch_write_item,RequestItems=batch)
    error('AccessDeniedException',c.transact_write_items,TransactItems=tx)
    assert 'Item' not in o['root'].get_item(TableName='Alpha',Key=item)
    attach(o,b,resource_grant(user['Arn'],'dynamodb:*'))
    c.batch_write_item(RequestItems=batch)
    c.transact_write_items(TransactItems=tx,ClientRequestToken='foreign-write')
    assert len(c.batch_get_item(RequestItems={n:{'Keys':[item]} for n in [a,b]})['Responses'])==2
    assert len(c.transact_get_items(TransactItems=[{'Get':{'TableName':n,'Key':item}} for n in [a,b]])['Responses'])==2
    own=api('dynamodb',o['endpoint'],account='444455556666')
    own.create_table(TableName='Owned',KeySchema=[{'AttributeName':'pk','KeyType':'HASH'}],
        AttributeDefinitions=[{'AttributeName':'pk','AttributeType':'S'}],BillingMode='PAY_PER_REQUEST')
    error('ValidationException',c.transact_write_items,TransactItems=[{'Put':{'TableName':n,'Item':item}} for n in ['Owned',a]])
    assert 'Item' not in own.get_item(TableName='Owned',Key=item)
    age(o);o['root'].delete_resource_policy(ResourceArn=b)
    error('AccessDeniedException',c.transact_write_items,TransactItems=tx,ClientRequestToken='foreign-write')


def test_foreign_resource_conditions_use_owner_schema_and_tags(owners):
    o=owners; arn=o['tables']['Alpha']['TableArn']; iam,user,key,c=foreign(o)
    iam.put_user_policy(UserName='visitor',PolicyName='access',PolicyDocument=policy(grant('dynamodb:GetItem')))
    attach(o,arn,resource_grant(user['Arn'],condition={
        'StringEquals':{'aws:ResourceAccount':ACCOUNT,'aws:ResourceTag/Team':'dev','dynamodb:Select':'SPECIFIC_ATTRIBUTES'},
        'ForAllValues:StringEquals':{'dynamodb:LeadingKeys':['allowed'],'dynamodb:Attributes':['pk']},
        'Null':{'dynamodb:LeadingKeys':'false'}}))
    args=dict(TableName=arn,Key={'pk':{'S':'allowed'}},ProjectionExpression='pk')
    assert c.get_item(**args)['Item']==args['Key']
    error('AccessDeniedException',c.get_item,**{**args,'Key':{'pk':{'S':'other'}}})
    error('AccessDeniedException',c.get_item,**{**args,'ProjectionExpression':'secret'})
    o['root'].tag_resource(ResourceArn=arn,Tags=[{'Key':'Team','Value':'other'}])
    error('AccessDeniedException',c.get_item,**args)


def test_stream_policy_is_separate_and_reauthorizes_existing_iterators(owners):
    o=owners; arn=o['tables']['Alpha']['TableArn']; stream=o['tables']['Alpha']['LatestStreamArn']
    iam,user,key,c=foreign(o); reader=api('dynamodbstreams',o['endpoint'],key)
    iam.put_user_policy(UserName='visitor',PolicyName='access',PolicyDocument=policy(grant('dynamodb:*')))
    attach(o,arn,resource_grant(user['Arn'],'dynamodb:*'))
    error('AccessDeniedException',reader.describe_stream,StreamArn=stream)
    attach(o,stream,resource_grant(user['Arn'],['dynamodb:DescribeStream','dynamodb:GetShardIterator','dynamodb:GetRecords']))
    shard=reader.describe_stream(StreamArn=stream)['StreamDescription']['Shards'][0]['ShardId']
    iterator=reader.get_shard_iterator(StreamArn=stream,ShardId=shard,ShardIteratorType='TRIM_HORIZON')['ShardIterator']
    assert reader.get_records(ShardIterator=iterator)['Records'][0]['eventName']=='INSERT'
    # A closed stream retains its own policy and records after the table is deleted.
    o['root'].delete_table(TableName='Alpha')
    assert reader.get_records(ShardIterator=iterator)['Records']
    assert o['root'].get_resource_policy(ResourceArn=stream)['Policy']
    age(o);o['root'].delete_resource_policy(ResourceArn=stream)
    error('AccessDeniedException',reader.get_records,ShardIterator=iterator)


def test_private_stream_consumer_routes_cannot_bypass_resource_denies(owners):
    o=owners; stream=o['tables']['Alpha']['LatestStreamArn']
    permission(o,grant('dynamodb:*'))
    attach(o,stream,resource_grant(o['user']['Arn'],'dynamodb:*',effect='Deny'))
    for action in ['GetLambdaSource','ReadLambdaSource','GetPipeSource','ReleasePipeSource']:
        response=signed(o,'AwsEmulatedDynamoDb.'+action,{'SourceARN':stream})
        assert response.status_code==403 and response.json()['__type']=='AccessDeniedException',response.text


def test_table_policy_covers_only_its_own_resources_and_indexes(owners):
    o=owners; c=o['client']; arn=o['tables']['Alpha']['TableArn']
    attach(o,arn,resource_grant(o['user']['Arn'],'dynamodb:*',o['tables']['Beta']['TableArn']))
    error('AccessDeniedException',c.get_item,TableName='Beta',Key={'pk':{'S':'allowed'}})
    o['root'].update_table(TableName='Alpha',GlobalSecondaryIndexUpdates=[{'Create':{
        'IndexName':'ByKey','KeySchema':[{'AttributeName':'pk','KeyType':'HASH'}],'Projection':{'ProjectionType':'ALL'}}}])
    age(o);attach(o,arn,resource_grant(o['user']['Arn'],'dynamodb:Query',arn))
    args=dict(TableName='Alpha',IndexName='ByKey',KeyConditionExpression='pk = :key',ExpressionAttributeValues={':key':{'S':'allowed'}})
    error('AccessDeniedException',c.query,**args)
    age(o);attach(o,arn,resource_grant(o['user']['Arn'],'dynamodb:Query',[arn,arn+'/index/*']))
    assert c.query(**args)['Count']==1


def test_create_with_policy_is_atomic_and_requires_dependent_permission(owners):
    o=owners; c=o['client']; arn=f'arn:aws:dynamodb:us-east-1:{ACCOUNT}:table/Created'
    args=dict(TableName='Created',KeySchema=[{'AttributeName':'pk','KeyType':'HASH'}],
        AttributeDefinitions=[{'AttributeName':'pk','AttributeType':'S'}],BillingMode='PAY_PER_REQUEST',
        ResourcePolicy=policy(resource_grant(o['user']['Arn'],'dynamodb:*',arn)))
    permission(o,grant('dynamodb:CreateTable'))
    error('AccessDeniedException',c.create_table,**args)
    permission(o,grant(['dynamodb:CreateTable','dynamodb:PutResourcePolicy']))
    error('ValidationException',c.create_table,**{**args,'ResourcePolicy':'{"Statement":[]}'})
    error('ResourceNotFoundException',o['root'].describe_table,TableName='Created')
    c.create_table(**args)
    assert c.get_resource_policy(ResourceArn=arn)['Policy']==args['ResourcePolicy']
    c.put_item(TableName='Created',Item={'pk':{'S':'new'}})
    o['root'].delete_table(TableName='Created')
    o['root'].create_table(**{k:v for k,v in args.items() if k!='ResourcePolicy'})
    error('PolicyNotFoundException',o['root'].get_resource_policy,ResourceArn=arn)
    error('AccessDeniedException',c.get_item,TableName='Created',Key={'pk':{'S':'new'}})


def test_expected_revision_serializes_concurrent_writers(owners):
    o=owners; arn=o['tables']['Alpha']['TableArn']; rev=attach(o,arn,resource_grant(o['user']['Arn']))
    age(o)
    def write(action):
        try:
            return attach(o,arn,resource_grant(o['user']['Arn'],action),ExpectedRevisionId=rev)
        except ClientError as e:return e.response['Error']['Code']
    with ThreadPoolExecutor(max_workers=2) as pool:
        results=list(pool.map(write,['dynamodb:PutItem','dynamodb:DeleteItem']))
    assert results.count('PolicyNotFoundException')==1,results
    assert o['root'].get_resource_policy(ResourceArn=arn)['RevisionId'] in results


@pytest.mark.parametrize('document',[
    '{', '{"Version":"2012-10-17","Statement":[]}',
    policy({'Effect':'Allow','Action':'dynamodb:*','Resource':'*'}),
    policy({'Effect':'Maybe','Principal':'*','Action':'dynamodb:*','Resource':'*'}),
    policy({'Effect':'Allow','Principal':'*','Action':'dynamodb:*','NotAction':'dynamodb:GetItem','Resource':'*'}),
    policy({'Effect':'Allow','Principal':{'AWS':'arn:aws:iam::wrong:role/'},'Action':'dynamodb:*','Resource':'*'}),
    policy({'Effect':'Allow','Principal':f'arn:aws:iam::{ACCOUNT}:root','Action':'dynamodb:*','Resource':'*'}),
    policy({'Effect':'Allow','Principal':'*','Action':'dynamodb:*','Resource':'*','Conditions':{'Bool':{'aws:SecureTransport':True}}}),
    ' '*20481,
])
def test_invalid_policies_never_replace_a_valid_policy(owners,document):
    o=owners; arn=o['tables']['Alpha']['TableArn']; rev=attach(o,arn,resource_grant(o['user']['Arn']))
    age(o)
    error('ValidationException',o['root'].put_resource_policy,ResourceArn=arn,Policy=document,ConfirmRemoveSelfResourceAccess=True)
    assert o['root'].get_resource_policy(ResourceArn=arn)['RevisionId']==rev


def test_workflow_direct_writes_obey_resource_policy_denies(emulator,name):
    from test_dynamodb_streams import setup, records
    from test_stepfunctions import client, machine, start, finished
    _,endpoint,_=emulator()
    ddb,streams,stream,shard=setup(endpoint,name)
    arn=stream.split('/stream/')[0]
    ddb.put_resource_policy(ResourceArn=arn,Policy=policy(resource_grant('*','dynamodb:PutItem',effect='Deny')))
    workflows=client(endpoint)
    for resource in ['arn:aws:states:::dynamodb:putItem','arn:aws:states:::aws-sdk:dynamodb:putItem']:
        machine_arn=machine(workflows,{'Write':{'Type':'Task','Resource':resource,
            'Parameters':{'TableName':name,'Item':{'pk':{'S':'forbidden'}}},'End':True}},
            name=name+str(len(resource)))['stateMachineArn']
        result=finished(workflows,start(workflows,machine_arn),status='FAILED')
        assert result['error'].endswith('.AccessDeniedException'),result
    assert ddb.scan(TableName=name)['Items']==[]
    assert records(streams,stream,shard)==[]
