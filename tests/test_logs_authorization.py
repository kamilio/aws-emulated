"""Logging roles, queries and policy ownership across independent Logs/IAM/STS."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError

from test_discovered_credentials import api, ACCOUNT
from test_discovered_logs import services, until
from test_iam_authorization import policy, grant
from test_logs_insights import put, start, wait, rows
from test_secretsmanager_discovered_writes import delayed_kms


@pytest.fixture(params=[False,True],ids=['combined','independent'])
def owners(request,emulator,services):
    if request.param:
        ip,ie,idb=services('iam');sp,se,sdb=services('sts');lp,le,ldb=services('logs')
    else:
        lp,le,ldb=emulator();ip=sp=lp;ie=se=le;idb=sdb=ldb
    return dict(iam=api('iam',ie),sts=api('sts',se),logs=api('logs',le),ip=ip,sp=sp,lp=lp,idb=idb,sdb=sdb,ldb=ldb,independent=request.param)


def caller(owners):
    iam=owners['iam'];iam.create_user(UserName='writer',Tags=[{'Key':'Team','Value':'dev'}])
    key=iam.create_access_key(UserName='writer')['AccessKey']
    return api('logs',owners['logs'].meta.endpoint_url,key),key


def permission(owners,*statements):
    owners['iam'].put_user_policy(UserName='writer',PolicyName='logging',PolicyDocument=policy(*statements))


def denied(call,**args):
    with pytest.raises(ClientError) as caught:call(**args)
    assert caught.value.response['Error']['Code']=='AccessDeniedException',caught.value.response
    assert caught.value.response['ResponseMetadata']['HTTPStatusCode']==400
    return caught.value.response


def arn(name,region='us-east-1',partition='aws'):return f'arn:{partition}:logs:{region}:{ACCOUNT}:log-group:{name}'

def setup(logs,name='application'):
    logs.create_log_group(logGroupName=name);logs.create_log_stream(logGroupName=name,logStreamName='app')


def test_default_deny_exact_stream_scope_and_current_grants(owners):
    root=owners['logs'];logs,_=caller(owners)
    denied(logs.create_log_group,logGroupName='forbidden');assert root.describe_log_groups()['logGroups']==[]
    permission(owners,grant('logs:CreateLogGroup',arn('application')))
    logs.create_log_group(logGroupName='application')
    denied(logs.create_log_group,logGroupName='other')
    permission(owners,grant(['logs:CreateLogStream','logs:PutLogEvents','logs:GetLogEvents'],arn('application')+':log-stream:app'))
    logs.create_log_stream(logGroupName='application',logStreamName='app')
    denied(logs.create_log_stream,logGroupName='application',logStreamName='other')
    put(logs,'application',['role-owned output'])
    assert logs.get_log_events(logGroupName='application',logStreamName='app')['events'][0]['message']=='role-owned output'
    permission(owners,grant('logs:*'),grant('logs:PutLogEvents',arn('application')+':log-stream:app',effect='Deny'))
    denied(logs.put_log_events,logGroupName='application',logStreamName='app',logEvents=[{'timestamp':int(time.time()*1000),'message':'forbidden'}])
    assert len(root.get_log_events(logGroupName='application',logStreamName='app')['events'])==1


def test_tagged_create_requires_tagging_grant_and_checks_current_tags(owners):
    logs,_=caller(owners);scope=arn('application')
    condition={'StringEquals':{'aws:RequestTag/Team':'${aws:PrincipalTag/Team}'},'ForAllValues:StringEquals':{'aws:TagKeys':['Team']}}
    permission(owners,grant('logs:CreateLogGroup',scope,condition))
    denied(logs.create_log_group,logGroupName='application',tags={'Team':'dev'})
    permission(owners,grant('logs:CreateLogGroup',scope,condition),grant('logs:TagResource',scope,condition))
    denied(logs.create_log_group,logGroupName='application',tags={'Team':'prod'})
    logs.create_log_group(logGroupName='application',tags={'Team':'dev'})
    permission(owners,grant('logs:PutRetentionPolicy',scope,{'StringEquals':{'aws:ResourceTag/Team':'dev'}}))
    logs.put_retention_policy(logGroupName='application',retentionInDays=3)
    owners['logs'].tag_resource(resourceArn=scope,tags={'Team':'prod'})
    denied(logs.put_retention_policy,logGroupName='application',retentionInDays=7)
    assert owners['logs'].describe_log_groups()['logGroups'][0]['retentionInDays']==3


def test_legacy_group_arn_aliases_preserve_denies_and_notresource(owners):
    logs,_=caller(owners);scope=arn('application')
    permission(owners,grant(['logs:CreateLogGroup','logs:TagLogGroup'],scope+':*'))
    logs.create_log_group(logGroupName='application',tags={'Team':'dev'})
    permission(owners,grant('logs:*'),{'Effect':'Deny','Action':'logs:DeleteLogGroup','NotResource':scope})
    owners['logs'].create_log_group(logGroupName='other')
    denied(logs.delete_log_group,logGroupName='other')
    logs.delete_log_group(logGroupName='application')
    permission(owners,grant('logs:DeleteLogGroup','*'),grant('logs:DeleteLogGroup',arn('other'),effect='Deny'))
    denied(logs.delete_log_group,logGroupName='other')


def test_groups_managed_versions_boundaries_and_role_sessions(owners):
    iam=owners['iam'];logs,key=caller(owners);setup(owners['logs'])
    iam.create_group(GroupName='readers');iam.add_user_to_group(GroupName='readers',UserName='writer')
    document=policy(grant('logs:DescribeLogStreams',arn('application')+':*'))
    attached=iam.create_policy(PolicyName='read',PolicyDocument=document)['Policy']['Arn']
    iam.attach_group_policy(GroupName='readers',PolicyArn=attached)
    assert logs.describe_log_streams(logGroupName='application')['logStreams']
    boundary=iam.create_policy(PolicyName='boundary',PolicyDocument=policy(grant('logs:DescribeLogGroups')))['Policy']['Arn']
    iam.put_user_permissions_boundary(UserName='writer',PermissionsBoundary=boundary)
    denied(logs.describe_log_streams,logGroupName='application')
    iam.create_policy_version(PolicyArn=boundary,PolicyDocument=document,SetAsDefault=True)
    assert logs.describe_log_streams(logGroupName='application')['logStreams']
    trust=policy({'Effect':'Allow','Principal':{'AWS':f'arn:aws:iam::{ACCOUNT}:root'},'Action':['sts:AssumeRole','sts:TagSession','sts:SetSourceIdentity']})
    role=iam.create_role(RoleName='logging-role',AssumeRolePolicyDocument=trust,PermissionsBoundary=boundary)['Role']
    iam.put_role_policy(RoleName='logging-role',PolicyName='read',PolicyDocument=policy(grant('logs:DescribeLogStreams',arn('application')+':*',{'StringEquals':{'aws:PrincipalTag/Team':'dev','aws:SourceIdentity':'worker'}})))
    creds=owners['sts'].assume_role(RoleArn=role['Arn'],RoleSessionName='local',SourceIdentity='worker',Tags=[{'Key':'Team','Value':'dev'}])['Credentials']
    role_client=api('logs',logs.meta.endpoint_url,creds)
    assert role_client.describe_log_streams(logGroupName='application')['logStreams']
    iam.create_policy_version(PolicyArn=boundary,PolicyDocument=policy(grant('logs:DescribeLogGroups')),SetAsDefault=True)
    denied(role_client.describe_log_streams,logGroupName='application')
    iam.delete_role_permissions_boundary(RoleName='logging-role');iam.delete_role_policy(RoleName='logging-role',PolicyName='read');iam.delete_role(RoleName='logging-role')
    iam.create_role(RoleName='logging-role',AssumeRolePolicyDocument=trust)
    iam.put_role_policy(RoleName='logging-role',PolicyName='read',PolicyDocument=policy(grant('logs:*')))
    denied(role_client.describe_log_streams,logGroupName='application')


def test_query_results_and_record_pointers_require_each_source_group(owners):
    logs,_=caller(owners);root=owners['logs']
    for name in ['application','secret']:setup(root,name);put(root,name,[name+' output'])
    permission(owners,grant(['logs:StartQuery','logs:GetQueryResults','logs:GetLogRecord'],arn('application')+':*'))
    denied(logs.start_query,logGroupNames=['application','secret'],startTime=0,endTime=int(time.time())+3600,queryString='fields @message')
    query=start(root,None,logGroupNames=['application','secret']);result=rows(wait(root,query))
    denied(logs.get_query_results,queryId=query)
    for row in result:
        if row['@message']=='secret output':denied(logs.get_log_record,logRecordPointer=row['@ptr'])
        else:assert logs.get_log_record(logRecordPointer=row['@ptr'])['logRecord']['@message']=='application output'
    own=start(logs,'application');assert rows(wait(logs,own))[0]['@message']=='application output'
    permission(owners,grant(['logs:GetQueryResults','logs:GetLogRecord'],[arn(n)+':*' for n in ['application','secret']]))
    assert len(logs.get_query_results(queryId=query)['results'])==2
    root.delete_log_group(logGroupName='secret')
    assert len(logs.get_query_results(queryId=query)['results'])==2
    permission(owners,grant('logs:GetQueryResults',arn('application')+':*'))
    denied(logs.get_query_results,queryId=query)


def test_user_sessions_inherit_policies_but_unscoped_federation_does_not(owners):
    logs,key=caller(owners);setup(owners['logs']);sts=api('sts',owners['sts'].meta.endpoint_url,key)
    owners['iam'].put_user_policy(UserName='writer',PolicyName='federation',PolicyDocument=policy(grant('sts:GetFederationToken',f'arn:aws:sts::{ACCOUNT}:federated-user/session')))
    credentials=[sts.get_session_token(DurationSeconds=900)['Credentials'],sts.get_federation_token(Name='session',DurationSeconds=900)['Credentials']]
    for key in credentials:denied(api('logs',logs.meta.endpoint_url,key).describe_log_streams,logGroupName='application')
    permission(owners,grant('logs:DescribeLogStreams',arn('application')+':*'))
    assert api('logs',logs.meta.endpoint_url,credentials[0]).describe_log_streams(logGroupName='application')['logStreams']
    denied(api('logs',logs.meta.endpoint_url,credentials[1]).describe_log_streams,logGroupName='application')
    permission(owners,grant('logs:DescribeLogStreams',arn('application')+':*',{'StringEquals':{'aws:PrincipalType':'FederatedUser','aws:PrincipalArn':f'arn:aws:sts::{ACCOUNT}:federated-user/session'},'Null':{'aws:username':'true'}}))
    denied(api('logs',logs.meta.endpoint_url,credentials[0]).describe_log_streams,logGroupName='application')
    denied(api('logs',logs.meta.endpoint_url,credentials[1]).describe_log_streams,logGroupName='application')
    permission(owners,grant('logs:DescribeLogStreams',arn('application')+':*',effect='Deny'))
    for key in credentials:denied(api('logs',logs.meta.endpoint_url,key).describe_log_streams,logGroupName='application')


def test_independent_iam_outage_restarts_and_policy_snapshot_not_cached(services,tmp_path):
    ip,ie,idb=services('iam');_,se,_=services('sts');lp,le,ldb=services('logs')
    owners=dict(iam=api('iam',ie),logs=api('logs',le));logs,key=caller(owners)
    permission(owners,grant('logs:CreateLogGroup',arn('application')))
    logs.create_log_group(logGroupName='application')
    role=owners['iam'].create_role(RoleName='outage-role',AssumeRolePolicyDocument=policy({'Effect':'Allow','Principal':'*','Action':'sts:AssumeRole'}))['Role']
    owners['iam'].put_role_policy(RoleName='outage-role',PolicyName='write',PolicyDocument=policy(grant('logs:CreateLogGroup',arn('role-*'))))
    credentials=api('sts',se).assume_role(RoleArn=role['Arn'],RoleSessionName='outage')['Credentials']
    role_logs=api('logs',le,credentials);role_logs.create_log_group(logGroupName='role-before')
    for path in [ldb,ldb.with_name(ldb.name+'-wal')]:
        if path.exists():
            raw=path.read_bytes();assert key['SecretAccessKey'].encode() not in raw and b'_LogsPolicySnapshot' not in raw and b'logs:CreateLogGroup' not in raw
    ip.kill();ip.wait(timeout=10)
    # STS still recognizes the session; only its separate policy owner is unavailable.
    assert api('sts',se,credentials).get_caller_identity()['UserId'].startswith(role['RoleId']+':')
    denied(role_logs.create_log_group,logGroupName='role-during-outage')
    with pytest.raises(ClientError):logs.create_log_group(logGroupName='during-outage')
    services('iam');lp.kill();lp.wait(timeout=10);services('logs')
    permission(owners,grant('logs:CreateLogGroup',arn('recovered')))
    logs.create_log_group(logGroupName='recovered')
    role_logs.create_log_group(logGroupName='role-recovered')
    denied(logs.create_log_group,logGroupName='application2')


def test_delayed_policy_lookup_does_not_lock_logs_and_rechecks_expiry(services,tmp_path):
    _,ie,_=services('iam');_,se,sdb=services('sts');_,le,_=services('logs')
    owners=dict(iam=api('iam',ie),logs=api('logs',le));logs,key=caller(owners)
    permission(owners,grant('logs:CreateLogGroup',arn('after-wait')))
    role=owners['iam'].create_role(RoleName='expiring',AssumeRolePolicyDocument=policy({'Effect':'Allow','Principal':'*','Action':'sts:AssumeRole'}))['Role']
    owners['iam'].put_role_policy(RoleName='expiring',PolicyName='write',PolicyDocument=policy(grant('logs:CreateLogGroup',arn('expired'))))
    credentials=api('sts',se).assume_role(RoleArn=role['Arn'],RoleSessionName='short')['Credentials']
    with sqlite3.connect(sdb) as db:db.execute("UPDATE local_credentials SET document=json_set(document,'$.Expiration',?) WHERE id=?",[time.time()+1.5,credentials['AccessKeyId']])
    with delayed_kms(services,tmp_path,ie,action='GetFunctionUrlPolicies',service='iam') as (accepted,release),ThreadPoolExecutor() as pool:
        pending=pool.submit(api('logs',le,credentials).create_log_group,logGroupName='expired')
        assert accepted.wait(5)
        owners['logs'].create_log_group(logGroupName='not-blocked')
        time.sleep(1.6);release.set()
        with pytest.raises(ClientError,match='ExpiredToken'):pending.result(timeout=10)
    assert [g['logGroupName'] for g in owners['logs'].describe_log_groups()['logGroups']]==['not-blocked']


def test_unmask_and_subscription_passrole_are_additional_permissions(owners,services):
    from test_logs_masking import policy as masking_policy
    logs,_=caller(owners);root=owners['logs'];setup(root)
    root.put_data_protection_policy(logGroupIdentifier='application',policyDocument=masking_policy())
    put(root,'application',['ORD-123456'])
    permission(owners,grant(['logs:GetLogEvents','logs:PutSubscriptionFilter'],arn('application')+':*'))
    assert logs.get_log_events(logGroupName='application',logStreamName='app')['events'][0]['message']=='**********'
    denied(logs.get_log_events,logGroupName='application',logStreamName='app',unmask=True)
    permission(owners,grant(['logs:GetLogEvents','logs:PutSubscriptionFilter','logs:Unmask'],arn('application')+':*'))
    assert logs.get_log_events(logGroupName='application',logStreamName='app',unmask=True)['events'][0]['message']=='ORD-123456'
    endpoint=services('kinesis')[1] if owners['independent'] else root.meta.endpoint_url
    stream=api('kinesis',endpoint);stream.create_stream(StreamName='destination',ShardCount=1)
    destination=stream.describe_stream_summary(StreamName='destination')['StreamDescriptionSummary']['StreamARN']
    role=owners['iam'].create_role(RoleName='log-subscription',AssumeRolePolicyDocument=policy({'Effect':'Allow','Principal':{'Service':'logs.amazonaws.com'},'Action':'sts:AssumeRole'}))['Role']['Arn']
    request=dict(logGroupName='application',filterName='forward',filterPattern='',destinationArn=destination,roleArn=role)
    denied(logs.put_subscription_filter,**request)
    permission(owners,grant('logs:PutSubscriptionFilter',arn('application')+':*'),grant('iam:PassRole',role,{'StringEquals':{'iam:PassedToService':'logs.amazonaws.com'}}))
    logs.put_subscription_filter(**request)
    assert root.describe_subscription_filters(logGroupName='application')['subscriptionFilters'][0]['roleArn']==role


@pytest.mark.parametrize('region,partition',[('us-east-1','aws'),('cn-north-1','aws-cn'),('us-gov-west-1','aws-us-gov')])
def test_partition_region_and_account_scope(owners,region,partition):
    iam=api('iam',owners['iam'].meta.endpoint_url,region=region)
    iam.create_user(UserName='scoped');key=iam.create_access_key(UserName='scoped')['AccessKey']
    iam.put_user_policy(UserName='scoped',PolicyName='region',PolicyDocument=policy(grant('logs:CreateLogGroup',arn('scoped',region,partition),{'StringEquals':{'aws:RequestedRegion':region}})))
    logs=api('logs',owners['logs'].meta.endpoint_url,key,region=region)
    logs.create_log_group(logGroupName='scoped')
    denied(logs.create_log_group,logGroupName='other')
    foreign=api('logs',logs.meta.endpoint_url,account='444455556666',region=region)
    assert foreign.describe_log_groups()['logGroups']==[]
    wrong='cn-northwest-1' if partition=='aws-cn' else 'us-gov-east-1' if partition=='aws-us-gov' else 'eu-west-1'
    denied(api('logs',logs.meta.endpoint_url,key,region=wrong).create_log_group,logGroupName='scoped')


def test_native_runtime_capture_survives_an_application_without_logs_grants(owners,services):
    from test_lambda_runtime import deployment,invoke
    logs,key=caller(owners);iam=owners['iam'];root=owners['logs']
    endpoint=services('lambda','--docker','/missing-docker')[1] if owners['independent'] else root.meta.endpoint_url
    role=iam.create_role(RoleName='native-runtime',AssumeRolePolicyDocument=policy({'Effect':'Allow','Principal':{'Service':'lambda.amazonaws.com'},'Action':'sts:AssumeRole'}))['Role']
    function=api('lambda',endpoint,key)
    function.create_function(FunctionName='captured',Runtime='python3.12',Handler='app.handler',Role=role['Arn'],Code={'ZipFile':deployment("def handler(event, context):\n print('automatic-without-logging-grants',flush=True)\n return 'ok'\n")})
    assert invoke(function,'captured')[1]=='ok'
    group='/aws/lambda/captured'
    until(lambda:root.describe_log_groups(logGroupNamePrefix=group)['logGroups'] and any('automatic-without-logging-grants' in e['message'] for e in root.filter_log_events(logGroupName=group)['events']))
    denied(logs.filter_log_events,logGroupName=group)
    permission(owners,grant('logs:FilterLogEvents',arn(group)+':*'))
    assert any('automatic-without-logging-grants' in e['message'] for e in logs.filter_log_events(logGroupName=group)['events'])
    function.delete_function(FunctionName='captured')


def test_resource_tags_rechecked_after_remote_encryption(services,tmp_path):
    _,ie,_=services('iam');_,ke,_=services('kms');_,le,_=services('logs')
    owners=dict(iam=api('iam',ie),logs=api('logs',le));logs,_=caller(owners);root=owners['logs']
    key=api('kms',ke).create_key()['KeyMetadata']['Arn']
    root.create_log_group(logGroupName='application',kmsKeyId=key,tags={'Team':'dev'});root.create_log_stream(logGroupName='application',logStreamName='app')
    permission(owners,grant('logs:PutLogEvents',arn('application')+':*',{'StringEquals':{'aws:ResourceTag/Team':'dev'}}))
    with delayed_kms(services,tmp_path,ke,action='EncryptLogEvents') as (accepted,release),ThreadPoolExecutor() as pool:
        pending=pool.submit(put,logs,'application',['never-stored'])
        assert accepted.wait(5)
        root.tag_resource(resourceArn=arn('application'),tags={'Team':'prod'})
        release.set()
        with pytest.raises(ClientError,match='AccessDeniedException'):pending.result(timeout=10)
    assert root.get_log_events(logGroupName='application',logStreamName='app')['events']==[]


def test_remote_policy_owner_survives_module_addition_and_discovery_removal(emulator,services,tmp_path):
    _,ie,_=services('iam');iam=api('iam',ie)
    process,le,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_LOGS_BINARY'])
    owners=dict(iam=iam,logs=api('logs',le));logs,key=caller(owners)
    permission(owners,grant('logs:CreateLogGroup',arn('original')));logs.create_log_group(logGroupName='original')
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=os.environ['AWS_MOCK_LOGS_FULL_BINARY'])
    shadow=api('iam',le);shadow.create_user(UserName='writer');shadow.put_user_policy(UserName='writer',PolicyName='admin',PolicyDocument=policy(grant('logs:*')))
    denied(logs.create_log_group,logGroupName='shadow-grant')
    permission(owners,grant('logs:CreateLogGroup',arn('remote')));logs.create_log_group(logGroupName='remote')
    process.kill();process.wait(timeout=10)
    # A missing discovery file cannot fall back to the unrelated local IAM catalog.
    (tmp_path/'endpoints.json').unlink();emulator(executable=os.environ['AWS_MOCK_LOGS_FULL_BINARY'])
    with pytest.raises(ClientError):logs.create_log_group(logGroupName='no-owner')


def test_local_catalog_survives_removing_iam_and_retains_denies(emulator,services,tmp_path):
    _,ie,_=services('iam')
    process,le,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'))
    owners=dict(iam=api('iam',le),logs=api('logs',le));logs,_=caller(owners)
    permission(owners,grant('logs:*'));logs.create_log_group(logGroupName='local')
    owners['iam'].put_user_policy(UserName='writer',PolicyName='deny',PolicyDocument=policy(grant('logs:DeleteLogGroup','*',effect='Deny')))
    process.kill();process.wait(timeout=10)
    # Earlier databases had no policy-owner binding table.
    with sqlite3.connect(database) as db:db.execute('DROP TABLE logs_iam_sources')
    emulator(executable=os.environ['AWS_MOCK_LOGS_BINARY'])
    denied(logs.delete_log_group,logGroupName='local')
    logs.create_log_group(logGroupName='preserved-grant')


def test_failed_policy_binding_and_failed_mutation_leave_no_resources(services):
    _,ie,_=services('iam');_,le,db=services('logs')
    owners=dict(iam=api('iam',ie),logs=api('logs',le));logs,_=caller(owners)
    permission(owners,grant('logs:CreateLogGroup',arn('application')))
    for table in ['logs_iam_sources','logs_groups']:
        with sqlite3.connect(db) as sql:sql.execute(f"CREATE TRIGGER reject_write BEFORE INSERT ON {table} BEGIN SELECT RAISE(FAIL,'injected write failure'); END")
        with pytest.raises(ClientError):logs.create_log_group(logGroupName='application')
        assert owners['logs'].describe_log_groups()['logGroups']==[]
        with sqlite3.connect(db) as sql:sql.execute('DROP TRIGGER reject_write')
    logs.create_log_group(logGroupName='application')



def test_conditions_use_real_peer_and_service_supplied_context(owners):
    logs,_=caller(owners)
    logs.meta.events.register('before-send',lambda request,**kwargs:request.headers.__setitem__('X-Forwarded-For','10.0.0.1'))
    permission(owners,grant('logs:CreateLogGroup',arn('application'),{'IpAddress':{'aws:SourceIp':'10.0.0.0/8'}}))
    denied(logs.create_log_group,logGroupName='application')
    permission(owners,grant('logs:CreateLogGroup',arn('application'),{'IpAddress':{'aws:SourceIp':'127.0.0.0/8'},'Bool':{'aws:SecureTransport':'false'}}))
    logs.create_log_group(logGroupName='application')



def test_stream_wildcards_match_unicode_characters(owners):
    logs,_=caller(owners);owners['logs'].create_log_group(logGroupName='application')
    permission(owners,grant('logs:CreateLogStream',arn('application')+':log-stream:?'))
    logs.create_log_stream(logGroupName='application',logStreamName='🚀')
    denied(logs.create_log_stream,logGroupName='application',logStreamName='🚀🚀')
    assert owners['logs'].describe_log_streams(logGroupName='application')['logStreams'][0]['logStreamName']=='🚀'


def test_destination_policy_permissions_follow_destination_arn(owners):
    root = owners['logs']
    logs, _ = caller(owners)
    destinations = [root.put_delivery_destination(
        name=name, deliveryDestinationConfiguration={'destinationResourceArn': 'arn:aws:s3:::' + name}
    )['deliveryDestination'] for name in ('central', 'other')]
    arn = destinations[0]['arn']
    document = policy({'Effect': 'Allow', 'Principal': {'AWS': '444455556666'},
                       'Action': 'logs:CreateDelivery', 'Resource': arn})
    args = {'deliveryDestinationName': 'central'}
    denied(logs.put_delivery_destination_policy, **args, deliveryDestinationPolicy=document)
    permission(owners, grant(['logs:PutDeliveryDestinationPolicy', 'logs:GetDeliveryDestinationPolicy'], arn))
    logs.put_delivery_destination_policy(**args, deliveryDestinationPolicy=document)
    assert logs.get_delivery_destination_policy(**args)['policy']['deliveryDestinationPolicy'] == document
    denied(logs.put_delivery_destination_policy, deliveryDestinationName='other', deliveryDestinationPolicy=document)
    denied(logs.delete_delivery_destination_policy, **args)
    permission(owners, grant('logs:DeleteDeliveryDestinationPolicy', arn))
    logs.delete_delivery_destination_policy(**args)


def test_delivery_requires_both_source_and_destination_grants(owners):
    root = owners['logs']
    logs, _ = caller(owners)
    owner = api('logs', root.meta.endpoint_url, account='444455556666')
    root.put_delivery_source(name='orders', logType='ERROR_LOGS',
                             resourceArn=f'arn:aws:events:us-east-1:{ACCOUNT}:event-bus/orders')
    destination = owner.put_delivery_destination(
        name='central', deliveryDestinationConfiguration={'destinationResourceArn': 'arn:aws:s3:::central'}
    )['deliveryDestination']['arn']
    request = dict(deliverySourceName='orders', deliveryDestinationArn=destination)
    permission(owners, grant('logs:CreateDelivery'))
    denied(logs.create_delivery, **request)
    owner.put_delivery_destination_policy(
        deliveryDestinationName='central', deliveryDestinationPolicy=policy({
            'Effect': 'Allow', 'Principal': {'AWS': ACCOUNT}, 'Action': 'logs:CreateDelivery',
            'Resource': destination, 'Condition': {'StringEquals': {'aws:PrincipalAccount': ACCOUNT}},
        }))
    permission(owners, grant('logs:CreateDelivery', f'arn:aws:logs:us-east-1:{ACCOUNT}:*'))
    denied(logs.create_delivery, **request)
    permission(owners, grant('logs:CreateDelivery'))
    assert logs.create_delivery(**request)['delivery']['deliveryDestinationArn'] == destination


def test_insights_unmask_checks_all_sources_and_saved_pages(owners):
    from test_logs_masking import policy as masking_policy

    logs, _ = caller(owners)
    root = owners['logs']
    groups = ['orders-east', 'orders-west']
    for name in groups:
        setup(root, name)
        root.put_data_protection_policy(logGroupIdentifier=name, policyDocument=masking_policy())
        put(root, name, [name + ' ORD-123456'])
    resources = [arn(name) + ':*' for name in groups]
    read = grant(['logs:StartQuery', 'logs:GetQueryResults'], resources)
    permission(owners, read, grant('logs:Unmask', resources[0]))
    request = dict(startTime=0, endTime=int(time.time()) + 3600,
                   queryString="SOURCE logGroups(namePrefix: ['orders-']) | fields @message | UnMaSk")
    denied(logs.start_query, **request)
    denied(logs.start_query, logGroupNames=groups, **dict(request, queryString='fields @message | unmask'))
    masked = start(logs, groups[1], "fields @message | filter @message != 'text | unmask'")
    assert rows(wait(logs, masked))[0]['@message'] == 'orders-west **********'
    permission(owners, read, grant('logs:Unmask', resources))
    identifier = logs.start_query(**request)['queryId']
    assert {r['@message'] for r in rows(wait(logs, identifier))} == {g + ' ORD-123456' for g in groups}
    page = logs.get_query_results(queryId=identifier, maxItems=1)
    permission(owners, read)
    denied(logs.get_query_results, queryId=identifier)
    denied(logs.get_query_results, queryId=identifier, maxItems=1, nextToken=page['nextToken'])
    assert rows(logs.get_query_results(queryId=masked))[0]['@message'] == 'orders-west **********'
