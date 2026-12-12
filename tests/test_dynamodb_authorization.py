"""DynamoDB IAM permissions cover every requested table and transaction item.

https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazondynamodb.html
https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/specifying-conditions.html
"""
import json
import pytest
from botocore.exceptions import ClientError

from test_discovered_credentials import api, error, ACCOUNT
from test_discovered_logs import services
from test_iam_authorization import grant, policy


@pytest.fixture(params=['combined', 'independent'])
def owners(request, emulator, services):
    if request.param == 'combined':
        process, endpoint, database = emulator()
        iam = api('iam', endpoint)
        iam_process = process
    else:
        iam_process, endpoint, _ = services('iam')
        iam = api('iam', endpoint)
        process, endpoint, database = services('dynamodb')
    user = iam.create_user(UserName='developer')['User']
    key = iam.create_access_key(UserName='developer')['AccessKey']
    root = api('dynamodb', endpoint)
    tables = {}
    for name in ['Alpha', 'Beta']:
        tables[name] = root.create_table(TableName=name, KeySchema=[{'AttributeName':'pk','KeyType':'HASH'}],
            AttributeDefinitions=[{'AttributeName':'pk','AttributeType':'S'}], BillingMode='PAY_PER_REQUEST',
            StreamSpecification={'StreamEnabled':True,'StreamViewType':'NEW_AND_OLD_IMAGES'},
            Tags=[{'Key':'Team','Value':'dev'}])['TableDescription']
        root.put_item(TableName=name, Item={'pk':{'S':'allowed'},'secret':{'S':'value'}})
    return dict(iam=iam, root=root, client=api('dynamodb',endpoint,key), stream=api('dynamodbstreams',endpoint,key),
        root_stream=api('dynamodbstreams',endpoint), tables=tables, user=user, key=key,
        endpoint=endpoint, process=process, iam_process=iam_process, database=database, mode=request.param)


def permission(o, *statements):
    o['iam'].put_user_policy(UserName='developer', PolicyName='tables', PolicyDocument=policy(*statements))


def test_signed_identity_requires_permission(owners):
    o=owners
    error('AccessDeniedException',o['client'].get_item,TableName='Alpha',Key={'pk':{'S':'allowed'}})
    error('AccessDeniedException',o['client'].list_tables)
    error('AccessDeniedException',o['stream'].describe_stream,StreamArn=o['tables']['Alpha']['LatestStreamArn'])


def test_table_grants_and_current_denies(owners):
    o=owners; arn=o['tables']['Alpha']['TableArn']
    permission(o, grant('dynamodb:GetItem',arn))
    assert o['client'].get_item(TableName='Alpha',Key={'pk':{'S':'allowed'}})['Item']['secret']['S']=='value'
    error('AccessDeniedException',o['client'].get_item,TableName='Beta',Key={'pk':{'S':'allowed'}})
    permission(o, grant('dynamodb:*'), grant('dynamodb:GetItem',arn,effect='Deny'))
    error('AccessDeniedException',o['client'].get_item,TableName='Alpha',Key={'pk':{'S':'allowed'}})


def test_batch_denial_is_atomic_across_tables(owners):
    o=owners
    permission(o, grant('dynamodb:BatchWriteItem',o['tables']['Alpha']['TableArn']))
    item={'pk':{'S':'new'}}
    error('AccessDeniedException',o['client'].batch_write_item,RequestItems={
        'Alpha':[{'PutRequest':{'Item':item}}], 'Beta':[{'PutRequest':{'Item':item}}]})
    assert 'Item' not in o['root'].get_item(TableName='Alpha',Key=item)
    permission(o,grant('dynamodb:BatchGetItem',o['tables']['Alpha']['TableArn']))
    error('AccessDeniedException',o['client'].batch_get_item,RequestItems={
        name:{'Keys':[{'pk':{'S':'allowed'}}]} for name in ['Alpha','Beta']})


def test_transactions_use_item_permissions_and_reauthorize_replays(owners):
    o=owners; arn=o['tables']['Alpha']['TableArn']
    permission(o,grant('dynamodb:PutItem',arn))
    request=dict(TransactItems=[{'Put':{'TableName':'Alpha','Item':{'pk':{'S':'new'}}}}],ClientRequestToken='write')
    o['client'].transact_write_items(**request)
    permission(o,grant('dynamodb:PutItem',arn,effect='Deny'))
    error('AccessDeniedException',o['client'].transact_write_items,**request)
    permission(o,grant('dynamodb:GetItem',arn))
    error('AccessDeniedException',o['client'].transact_get_items,TransactItems=[
        {'Get':{'TableName':name,'Key':{'pk':{'S':'allowed'}}}} for name in ['Alpha','Beta']])


def test_stream_iterator_is_not_a_permission_grant(owners):
    o=owners; arn=o['tables']['Alpha']['LatestStreamArn']
    shard=o['root_stream'].describe_stream(StreamArn=arn)['StreamDescription']['Shards'][0]['ShardId']
    iterator=o['root_stream'].get_shard_iterator(StreamArn=arn,ShardId=shard,ShardIteratorType='TRIM_HORIZON')['ShardIterator']
    error('AccessDeniedException',o['stream'].get_records,ShardIterator=iterator)
    permission(o,grant('dynamodb:GetRecords',arn))
    assert o['stream'].get_records(ShardIterator=iterator)['Records']
    permission(o,grant('dynamodb:GetRecords',arn,effect='Deny'))
    error('AccessDeniedException',o['stream'].get_records,ShardIterator=iterator)


def test_leading_keys_cover_batches_transactions_and_queries(owners):
    o=owners; c=o['client']; arn=o['tables']['Alpha']['TableArn']
    permission(o,grant(['dynamodb:GetItem','dynamodb:PutItem','dynamodb:BatchWriteItem','dynamodb:Query','dynamodb:Scan'],arn,
        condition={'ForAllValues:StringEquals':{'dynamodb:LeadingKeys':['allowed']},'Null':{'dynamodb:LeadingKeys':'false'}}))
    c.get_item(TableName='Alpha',Key={'pk':{'S':'allowed'}})
    error('AccessDeniedException',c.get_item,TableName='Alpha',Key={'pk':{'S':'other'}})
    error('AccessDeniedException',c.batch_write_item,RequestItems={'Alpha':[
        {'PutRequest':{'Item':{'pk':{'S':'allowed'},'changed':{'BOOL':True}}}},
        {'PutRequest':{'Item':{'pk':{'S':'other'}}}}]})
    assert 'changed' not in o['root'].get_item(TableName='Alpha',Key={'pk':{'S':'allowed'}})['Item']
    error('AccessDeniedException',c.transact_write_items,TransactItems=[
        {'Put':{'TableName':'Alpha','Item':{'pk':{'S':key}}}} for key in ['allowed','other']])
    c.query(TableName='Alpha',KeyConditionExpression='#key = :key',ExpressionAttributeNames={'#key':'pk'},ExpressionAttributeValues={':key':{'S':'allowed'}})
    error('AccessDeniedException',c.query,TableName='Alpha',KeyConditions={'pk':{'ComparisonOperator':'EQ','AttributeValueList':[{'S':'other'}]}})
    error('AccessDeniedException',c.scan,TableName='Alpha')


@pytest.mark.parametrize('kind,operator,allowed,other,expected',[
    ('N','NumericEquals','12345.0','12346','12345'),
    ('B','BinaryEquals',b'allowed',b'other','YWxsb3dlZA==')])
def test_number_and_binary_partition_keys(owners,kind,operator,allowed,other,expected):
    o=owners
    o['root'].create_table(TableName='Typed',KeySchema=[{'AttributeName':'pk','KeyType':'HASH'}],
        AttributeDefinitions=[{'AttributeName':'pk','AttributeType':kind}],BillingMode='PAY_PER_REQUEST')
    permission(o,grant('dynamodb:PutItem',condition={'ForAllValues:'+operator:{'dynamodb:LeadingKeys':[expected]},'Null':{'dynamodb:LeadingKeys':'false'}}))
    o['client'].put_item(TableName='Typed',Item={'pk':{kind:allowed}})
    error('AccessDeniedException',o['client'].put_item,TableName='Typed',Item={'pk':{kind:other}})
    if kind=='B':
        permission(o,grant('dynamodb:PutItem',condition={'ForAllValues:StringEquals':{'dynamodb:LeadingKeys':[expected]}}))
        with pytest.raises(ClientError) as caught:o['client'].put_item(TableName='Typed',Item={'pk':{kind:allowed}})
        assert 'Binary' in str(caught.value)


def test_attributes_use_parsed_paths_and_select_defaults(owners):
    o=owners; c=o['client']
    permission(o,grant(['dynamodb:GetItem','dynamodb:UpdateItem','dynamodb:PutItem'],condition={
        'ForAllValues:StringEquals':{'dynamodb:Attributes':['pk','profile']},
        'StringEqualsIfExists':{'dynamodb:Select':'SPECIFIC_ATTRIBUTES','dynamodb:ReturnValues':['NONE','UPDATED_NEW']}}))
    assert c.get_item(TableName='Alpha',Key={'pk':{'S':'allowed'}},ProjectionExpression='pk')['Item']=={'pk':{'S':'allowed'}}
    error('AccessDeniedException',c.get_item,TableName='Alpha',Key={'pk':{'S':'allowed'}})
    error('AccessDeniedException',c.get_item,TableName='Alpha',Key={'pk':{'S':'allowed'}},ProjectionExpression='#a',ExpressionAttributeNames={'#a':'secret'})
    c.update_item(TableName='Alpha',Key={'pk':{'S':'allowed'}},UpdateExpression='SET #a = :v',ExpressionAttributeNames={'#a':'profile'},ExpressionAttributeValues={':v':{'M':{'nested':{'S':'ok'}}}})
    assert c.get_item(TableName='Alpha',Key={'pk':{'S':'allowed'}},ProjectionExpression='profile.nested')['Item']=={'profile':{'M':{'nested':{'S':'ok'}}}}
    for expression in ['SET profile = secret','SET profile = if_not_exists(secret, :v)','SET profile = list_append(secret, :v)']:
        args={'ExpressionAttributeValues':{':v':{'L':[]}}} if ':v' in expression else {}
        error('AccessDeniedException',c.update_item,TableName='Alpha',Key={'pk':{'S':'allowed'}},UpdateExpression=expression,**args)
    error('AccessDeniedException',c.update_item,TableName='Alpha',Key={'pk':{'S':'allowed'}},UpdateExpression='REMOVE profile',ReturnValues='ALL_OLD')
    error('AccessDeniedException',c.put_item,TableName='Alpha',Item={'pk':{'S':'allowed'},'secret':{'S':'x'}})


def test_transaction_enclosing_operation_and_condition_checks(owners):
    o=owners; c=o['client']; key={'pk':{'S':'allowed'}}
    permission(o,grant('dynamodb:GetItem',condition={'StringEquals':{'dynamodb:EnclosingOperation':'TransactGetItems'}}))
    assert c.transact_get_items(TransactItems=[{'Get':{'TableName':'Alpha','Key':key}}])['Responses'][0]['Item']
    error('AccessDeniedException',c.get_item,TableName='Alpha',Key=key)
    permission(o,grant('dynamodb:PutItem'))
    request=[{'Put':{'TableName':'Beta','Item':{'pk':{'S':'new'}}}},
        {'ConditionCheck':{'TableName':'Alpha','Key':key,'ConditionExpression':'attribute_exists(pk)'}}]
    error('AccessDeniedException',c.transact_write_items,TransactItems=request)
    assert 'Item' not in o['root'].get_item(TableName='Beta',Key={'pk':{'S':'new'}})
    permission(o,grant(['dynamodb:PutItem','dynamodb:ConditionCheckItem']))
    c.transact_write_items(TransactItems=request)


def test_table_and_index_permissions(owners):
    o=owners; c=o['client']
    table=o['root'].create_table(TableName='Indexed',KeySchema=[{'AttributeName':'pk','KeyType':'HASH'}],
        AttributeDefinitions=[{'AttributeName':'pk','AttributeType':'S'}],BillingMode='PAY_PER_REQUEST',
        GlobalSecondaryIndexes=[{'IndexName':'ByKey','KeySchema':[{'AttributeName':'pk','KeyType':'HASH'}],'Projection':{'ProjectionType':'ALL'}}])['TableDescription']
    permission(o,grant(['dynamodb:Query','dynamodb:Scan'],table['TableArn']))
    args=dict(TableName='Indexed',IndexName='ByKey')
    error('AccessDeniedException',c.scan,**args)
    permission(o,grant(['dynamodb:Query','dynamodb:Scan'],[table['TableArn'],table['TableArn']+'/index/*']))
    c.scan(**args)
    c.query(**args,KeyConditionExpression='pk = :key',ExpressionAttributeValues={':key':{'S':'allowed'}})


def test_tag_grants_and_tag_on_create_dependency(owners):
    o=owners; c=o['client']
    permission(o,grant('dynamodb:GetItem',condition={'StringEquals':{'aws:ResourceTag/Team':'dev'}}))
    c.get_item(TableName='Alpha',Key={'pk':{'S':'allowed'}})
    o['root'].tag_resource(ResourceArn=o['tables']['Alpha']['TableArn'],Tags=[{'Key':'Team','Value':'other'}])
    error('AccessDeniedException',c.get_item,TableName='Alpha',Key={'pk':{'S':'allowed'}})
    permission(o,grant('dynamodb:CreateTable'))
    args=dict(TableName='Tagged',KeySchema=[{'AttributeName':'pk','KeyType':'HASH'}],AttributeDefinitions=[{'AttributeName':'pk','AttributeType':'S'}],BillingMode='PAY_PER_REQUEST',Tags=[{'Key':'Team','Value':'dev'}])
    error('AccessDeniedException',c.create_table,**args)
    permission(o,grant('dynamodb:CreateTable'),grant('dynamodb:TagResource',condition={'StringEquals':{'aws:RequestTag/Team':'dev'},'ForAllValues:StringEquals':{'aws:TagKeys':['Team']}}))
    c.create_table(**args)


def test_groups_managed_policy_versions_and_boundaries(owners):
    o=owners; iam=o['iam']; c=o['client']; args=dict(TableName='Alpha',Key={'pk':{'S':'allowed'}})
    iam.create_group(GroupName='readers');iam.add_user_to_group(GroupName='readers',UserName='developer')
    attached=iam.create_policy(PolicyName='reader',PolicyDocument=policy(grant('dynamodb:GetItem')))['Policy']['Arn']
    iam.attach_group_policy(GroupName='readers',PolicyArn=attached)
    c.get_item(**args)
    boundary=iam.create_policy(PolicyName='boundary',PolicyDocument=policy(grant('dynamodb:ListTables')))['Policy']['Arn']
    iam.put_user_permissions_boundary(UserName='developer',PermissionsBoundary=boundary)
    error('AccessDeniedException',c.get_item,**args)
    iam.create_policy_version(PolicyArn=boundary,SetAsDefault=True,PolicyDocument=policy(grant('dynamodb:*')))
    c.get_item(**args)
    iam.create_policy_version(PolicyArn=attached,SetAsDefault=True,PolicyDocument=policy(grant('dynamodb:GetItem',effect='Deny')))
    error('AccessDeniedException',c.get_item,**args)


def test_session_tokens_and_federation_keep_distinct_permissions(owners,services):
    o=owners
    if o['mode']=='independent':_,endpoint,_=services('sts')
    else:endpoint=o['endpoint']
    permission(o,grant(['dynamodb:GetItem','sts:GetFederationToken']))
    sts=api('sts',endpoint,o['key'])
    session=sts.get_session_token()['Credentials']
    federation=sts.get_federation_token(Name='developer')['Credentials']
    args=dict(TableName='Alpha',Key={'pk':{'S':'allowed'}})
    api('dynamodb',o['endpoint'],session).get_item(**args)
    error('AccessDeniedException',api('dynamodb',o['endpoint'],federation).get_item,**args)
    permission(o,grant('dynamodb:*',effect='Deny'))
    error('AccessDeniedException',api('dynamodb',o['endpoint'],session).get_item,**args)


def signed(o, target, body, signing_service='dynamodb'):
    import requests
    from botocore.auth import SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials
    request=AWSRequest(method='POST',url=o['endpoint'],data=json.dumps(body),
        headers={'X-Amz-Target':target,'Content-Type':'application/x-amz-json-1.0'})
    SigV4Auth(Credentials(o['key']['AccessKeyId'],o['key']['SecretAccessKey'],o['key'].get('SessionToken')),signing_service,'us-east-1').add_auth(request)
    return requests.post(o['endpoint'],headers=dict(request.headers),data=request.data,timeout=10)


def test_actual_route_and_private_stream_reads_enforce_permissions(owners):
    o=owners
    permission(o,grant('sqs:*'))
    response=signed(o,'DynamoDB_20120810.GetItem',{'TableName':'Alpha','Key':{'pk':{'S':'allowed'}}},signing_service='sqs')
    assert response.status_code==403 and response.json()['__type']=='AccessDeniedException',response.text
    for action in ['GetLambdaSource','ReadLambdaSource','GetPipeSource','ReleasePipeSource']:
        response=signed(o,'AwsEmulatedDynamoDb.'+action,{'SourceARN':o['tables']['Alpha']['LatestStreamArn']})
        assert response.status_code==403 and response.json()['__type']=='AccessDeniedException',response.text


def test_control_plane_permissions_and_restore_source_and_target(owners):
    o=owners; c=o['client']; arn=o['tables']['Alpha']['TableArn']
    permission(o,grant('dynamodb:DescribeTable',arn))
    assert c.describe_table(TableName='Alpha')['Table']['TableArn']==arn
    error('AccessDeniedException',c.delete_table,TableName='Alpha')
    error('AccessDeniedException',c.update_time_to_live,TableName='Alpha',TimeToLiveSpecification={'Enabled':True,'AttributeName':'expires'})
    error('AccessDeniedException',c.update_continuous_backups,TableName='Alpha',PointInTimeRecoverySpecification={'PointInTimeRecoveryEnabled':True})
    o['root'].update_continuous_backups(TableName='Alpha',PointInTimeRecoverySpecification={'PointInTimeRecoveryEnabled':True})
    permission(o,grant('dynamodb:RestoreTableToPointInTime',arn))
    args=dict(SourceTableArn=arn,TargetTableName='Restored',UseLatestRestorableTime=True)
    error('AccessDeniedException',c.restore_table_to_point_in_time,**args)
    permission(o,grant('dynamodb:RestoreTableToPointInTime',[arn,arn.rsplit('/',1)[0]+'/Restored']))
    assert c.restore_table_to_point_in_time(**args)['TableDescription']['TableName']=='Restored'


def test_table_authorization_survives_process_restart(owners,emulator,services):
    o=owners; args=dict(TableName='Alpha',Key={'pk':{'S':'allowed'}})
    permission(o,grant('dynamodb:GetItem'))
    o['client'].get_item(**args)
    o['process'].terminate();o['process'].wait(timeout=20)
    if o['mode']=='combined': _,endpoint,_=emulator()
    else: _,endpoint,_=services('dynamodb')
    c=api('dynamodb',endpoint,o['key'])
    c.get_item(**args)
    permission(o,grant('dynamodb:GetItem',effect='Deny'))
    error('AccessDeniedException',c.get_item,**args)


def test_assumed_roles_and_independent_policy_owner_outage(owners,services):
    o=owners; iam=o['iam']
    if o['mode']=='independent':_,endpoint,_=services('sts')
    else:endpoint=o['endpoint']
    role=iam.create_role(RoleName='reader',AssumeRolePolicyDocument=json.dumps({'Statement':[{
        'Effect':'Allow','Principal':{'AWS':f'arn:aws:iam::{ACCOUNT}:root'},'Action':['sts:AssumeRole','sts:TagSession']}]}))['Role']
    statement=grant('dynamodb:GetItem',condition={'StringEquals':{'aws:PrincipalTag/Team':'dev'}})
    iam.put_role_policy(RoleName='reader',PolicyName='read',PolicyDocument=policy(statement))
    sts=api('sts',endpoint)
    credentials=sts.assume_role(RoleArn=role['Arn'],RoleSessionName='reader',Tags=[{'Key':'Team','Value':'dev'}])['Credentials']
    c=api('dynamodb',o['endpoint'],credentials)
    args=dict(TableName='Alpha',Key={'pk':{'S':'allowed'}})
    c.get_item(**args)
    wrong=sts.assume_role(RoleArn=role['Arn'],RoleSessionName='wrong',Tags=[{'Key':'Team','Value':'other'}])['Credentials']
    error('AccessDeniedException',api('dynamodb',o['endpoint'],wrong).get_item,**args)
    if o['mode']=='independent':
        o['iam_process'].terminate();o['iam_process'].wait(timeout=20)
        error('AccessDeniedException',c.get_item,**args)
        _,endpoint,_=services('iam');iam=api('iam',endpoint)
        c.get_item(**args)
    iam.put_role_policy(RoleName='reader',PolicyName='read',PolicyDocument=policy(grant('dynamodb:*',effect='Deny')))
    error('AccessDeniedException',c.get_item,**args)


def test_malformed_transaction_envelope_does_not_bypass_validation(owners):
    o=owners;permission(o,grant('dynamodb:*'))
    response=signed(o,'DynamoDB_20120810.TransactWriteItems',{'TransactItems':[{'Put':'invalid'}],'ReturnConsumedCapacity':'TOTAL'})
    assert response.status_code==400 and response.json()['__type']=='ValidationException',response.text


def test_ignored_fields_cannot_forge_permission_conditions(owners):
    o=owners
    permission(o,grant('dynamodb:GetItem',condition={'StringEquals':{'dynamodb:Select':'SPECIFIC_ATTRIBUTES'}}))
    response=signed(o,'DynamoDB_20120810.GetItem',{'TableName':'Alpha','Key':{'pk':{'S':'allowed'}},'Select':'SPECIFIC_ATTRIBUTES'})
    assert response.status_code==403,response.text
    permission(o,grant('dynamodb:GetItem',condition={'StringEquals':{'aws:RequestTag/Team':'dev'}}))
    response=signed(o,'DynamoDB_20120810.GetItem',{'TableName':'Alpha','Key':{'pk':{'S':'allowed'}},'Tags':[{'Key':'Team','Value':'dev'}]})
    assert response.status_code==403,response.text
    permission(o,grant(['dynamodb:GetItem','dynamodb:PutItem'],condition={'ForAnyValue:StringEquals':{'dynamodb:Attributes':['profile']}}))
    for field in ['FilterExpression','ConditionExpression']:
        response=signed(o,'DynamoDB_20120810.GetItem',{'TableName':'Alpha','Key':{'pk':{'S':'allowed'}},field:'attribute_exists(profile)'})
        assert response.status_code==403,response.text
    response=signed(o,'DynamoDB_20120810.PutItem',{'TableName':'Alpha','Item':{'pk':{'S':'forged'}},'ProjectionExpression':'profile'})
    assert response.status_code==403,response.text


def test_condition_failure_images_require_return_value_permission(owners):
    o=owners; c=o['client']
    permission(o,grant('dynamodb:PutItem',condition={'StringEqualsIfExists':{'dynamodb:ReturnValues':'NONE'}}))
    args=dict(TableName='Alpha',Item={'pk':{'S':'allowed'}},ConditionExpression='attribute_not_exists(pk)',ReturnValuesOnConditionCheckFailure='ALL_OLD')
    for extra in [{},{'ReturnValues':'NONE'}]:
        result=error('AccessDeniedException',c.put_item,**args,**extra)
        assert 'Item' not in result,result
    permission(o,grant('dynamodb:PutItem',condition={'StringEqualsIfExists':{'dynamodb:ReturnValues':['NONE','ALL_OLD']}}))
    result=error('ConditionalCheckFailedException',c.put_item,**args,ReturnValues='NONE')
    assert result['Item']['secret']=={'S':'value'}


def test_nested_conditions_preserve_depth_limit_for_signed_callers(owners):
    o=owners; permission(o,grant('dynamodb:PutItem'))
    for index,expression in enumerate(['('*127+'attribute_not_exists(pk)'+')'*127,'NOT '*126+'attribute_not_exists(pk)']):
        o['client'].put_item(TableName='Alpha',Item={'pk':{'S':f'depth-{index}'}},ConditionExpression=expression)
    error('ValidationException',o['client'].put_item,TableName='Alpha',Item={'pk':{'S':'depth-rejected'}},
        ConditionExpression='('*128+'attribute_not_exists(pk)'+')'*128)


def test_create_policy_cannot_silently_lock_out_its_author(owners):
    o=owners
    response=error('ValidationException',o['root'].create_table,TableName='PolicyTable',KeySchema=[{'AttributeName':'pk','KeyType':'HASH'}],
        AttributeDefinitions=[{'AttributeName':'pk','AttributeType':'S'}],BillingMode='PAY_PER_REQUEST',
        ResourcePolicy=policy({'Effect':'Deny','Principal':'*','Action':'dynamodb:*','Resource':'*'}))
    assert 'update the resource policy' in response['Error']['Message']
    error('ResourceNotFoundException',o['root'].describe_table,TableName='PolicyTable')
