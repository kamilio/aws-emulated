"""SNS authorization follows topic grants and subscription ownership across IAM owners.

https://docs.aws.amazon.com/service-authorization/latest/reference/list_amazonsns.html
https://docs.aws.amazon.com/sns/latest/dg/sns-access-policy-language-api-permissions-reference.html
"""
import json
import sqlite3

import pytest
from botocore.exceptions import ClientError
from test_discovered_credentials import api, ACCOUNT
from test_discovered_logs import services
from test_iam_authorization import policy, grant
from test_sts import trust
from test_sns import messages, queue


@pytest.fixture(params=['combined','independent'])
def owners(request, emulator, services):
    if request.param == 'combined':
        process, endpoint, db = emulator()
        endpoints = dict.fromkeys(['sns','iam','sts','sqs'],endpoint)
    else:
        endpoints = {}
        for name in ['iam','sts','sqs','sns']:
            p, endpoint, database = services(name)
            endpoints[name] = endpoint
            if name == 'sns': process,db=p,database
    iam=api('iam',endpoints['iam']);root=api('sns',endpoints['sns'])
    user=iam.create_user(UserName='publisher',Tags=[{'Key':'Team','Value':'dev'}])['User']
    key=iam.create_access_key(UserName='publisher')['AccessKey']
    topics=[root.create_topic(Name=name,Tags=[{'Key':'Team','Value':'dev'}])['TopicArn'] for name in ['first','second']]
    sqs=api('sqs',endpoints['sqs']);url,arn=queue(sqs,'deliveries')
    root.subscribe(TopicArn=topics[0],Protocol='sqs',Endpoint=arn,Attributes={'RawMessageDelivery':'true'})
    return dict(iam=iam,root=root,client=api('sns',endpoints['sns'],key),key=key,user=user,topics=topics,
        sqs=sqs,queue=url,endpoints=endpoints,process=process,database=db,mode=request.param)


def allow(o,*statements):
    o['iam'].put_user_policy(UserName='publisher',PolicyName='access',PolicyDocument=policy(*statements))


def denied(call,**kwargs):
    with pytest.raises(ClientError) as caught:call(**kwargs)
    assert caught.value.response['Error']['Code']=='AuthorizationError',caught.value.response
    assert caught.value.response['ResponseMetadata']['HTTPStatusCode']==403


def topic_policy(o,arn,*statements):
    o['root'].set_topic_attributes(TopicArn=arn,AttributeName='Policy',AttributeValue=policy(*statements))


def resource(principal,action,arn,**kwargs):return dict(grant(action,arn,**kwargs),Principal={'AWS':principal})


def test_default_deny_prevents_mutations_and_publish_batch_uses_publish_grant(owners):
    o=owners;c=o['client'];arn=o['topics'][0]
    for call,args in [(c.list_topics,{}),(c.create_topic,{'Name':'forbidden'}),(c.delete_topic,{'TopicArn':arn}),
        (c.get_topic_attributes,{'TopicArn':arn}),(c.publish,{'TopicArn':arn,'Message':'denied'}),
        (c.publish_batch,{'TopicArn':arn,'PublishBatchRequestEntries':[{'Id':'entry','Message':'denied'}]})]:denied(call,**args)
    assert o['sqs'].receive_message(QueueUrl=o['queue']).get('Messages',[])==[]
    assert len(o['root'].list_topics()['Topics'])==2
    allow(o,grant('sns:Publish',arn))
    c.publish(TopicArn=arn,Message='single')
    assert c.publish_batch(TopicArn=arn,PublishBatchRequestEntries=[{'Id':'entry','Message':'batch'}])['Successful'][0]['Id']=='entry'
    assert [m['Body'] for m in messages(o['sqs'],o['queue'],count=2)]==['single','batch']
    denied(c.publish,TopicArn=o['topics'][1],Message='wrong resource')
    denied(c.set_topic_attributes,TopicArn=arn,AttributeName='DisplayName',AttributeValue='forbidden')


def test_legacy_receive_action_allows_restoring_terraform_default_policy(owners):
    o=owners;arn=o['topics'][0]
    default=json.loads(o['root'].get_topic_attributes(TopicArn=arn)['Attributes']['Policy'])
    # Terraform restores this AWS legacy action when deleting aws_sns_topic_policy.
    default['Statement'][0]['Action'].append('SNS:Receive')
    topic_policy(o,arn,resource('*','sns:Publish',arn))
    o['root'].set_topic_attributes(TopicArn=arn,AttributeName='Policy',AttributeValue=json.dumps(default))
    assert json.loads(o['root'].get_topic_attributes(TopicArn=arn)['Attributes']['Policy'])==default
    o['root'].delete_topic(TopicArn=arn)


def test_topic_grants_and_explicit_denies_apply_to_users_and_root(owners):
    o=owners;arn=o['topics'][0]
    topic_policy(o,arn,resource(o['user']['Arn'],'sns:Publish',arn))
    assert o['client'].publish(TopicArn=arn,Message='direct user grant')['MessageId']
    boundary=o['iam'].create_policy(PolicyName='boundary',PolicyDocument=policy(grant('sns:ListTopics')))['Policy']['Arn']
    o['iam'].put_user_permissions_boundary(UserName='publisher',PermissionsBoundary=boundary)
    assert o['client'].publish(TopicArn=arn,Message='direct grant bypasses implicit boundary')['MessageId']
    o['iam'].create_policy_version(PolicyArn=boundary,SetAsDefault=True,PolicyDocument=policy(grant('*'),grant('sns:Publish',effect='Deny')))
    denied(o['client'].publish,TopicArn=arn,Message='explicit boundary deny')
    topic_policy(o,arn,resource('*','sns:Publish',arn,effect='Deny'))
    denied(o['root'].publish,TopicArn=arn,Message='root also denied')


def test_session_policies_constrain_role_grants_but_not_direct_session_grants(owners):
    o=owners;iam=o['iam'];arn=o['topics'][0]
    role=iam.create_role(RoleName='session',AssumeRolePolicyDocument=json.dumps(trust(f'arn:aws:iam::{ACCOUNT}:root')))['Role']
    iam.put_role_policy(RoleName='session',PolicyName='base',PolicyDocument=policy(grant('sns:*')))
    sts=api('sts',o['endpoints']['sts'])
    result=sts.assume_role(RoleArn=role['Arn'],RoleSessionName='scoped',Policy=policy(grant('sns:GetTopicAttributes',arn)))
    caller=api('sns',o['endpoints']['sns'],result['Credentials'])
    assert caller.get_topic_attributes(TopicArn=arn)['Attributes']
    for principal in [role['Arn'],result['AssumedRoleUser']['Arn']]:
        topic_policy(o,arn,resource(principal,'sns:Publish',arn))
        if principal==role['Arn']:denied(caller.publish,TopicArn=arn,Message='constrained role')
        else:assert caller.publish(TopicArn=arn,Message='direct session grant')['MessageId']
    denied_session=sts.assume_role(RoleArn=role['Arn'],RoleSessionName='scoped',Policy=policy(grant('*'),grant('sns:Publish',effect='Deny')))
    denied(api('sns',o['endpoints']['sns'],denied_session['Credentials']).publish,TopicArn=arn,Message='explicit deny')


def test_cross_account_topics_require_both_grants_and_keep_admin_operations_private(owners):
    o=owners;arn=o['topics'][0];account='444455556666'
    iam=api('iam',o['endpoints']['iam'],account=account);iam.create_user(UserName='foreign')
    key=iam.create_access_key(UserName='foreign')['AccessKey'];caller=api('sns',o['endpoints']['sns'],key)
    iam.put_user_policy(UserName='foreign',PolicyName='access',PolicyDocument=policy(grant('sns:*',arn)))
    denied(caller.publish,TopicArn=arn,Message='no topic grant')
    topic_policy(o,arn,resource(f'arn:aws:iam::{account}:root','sns:*',arn))
    assert caller.publish(TopicArn=arn,Message='cross account')['MessageId']
    assert caller.get_topic_attributes(TopicArn=arn)['Attributes']['Owner']==ACCOUNT
    assert caller.list_subscriptions_by_topic(TopicArn=arn)['Subscriptions']
    denied(caller.delete_topic,TopicArn=arn)
    denied(caller.set_topic_attributes,TopicArn=arn,AttributeName='DisplayName',AttributeValue='forbidden')
    iam.delete_user_policy(UserName='foreign',PolicyName='access')
    denied(caller.publish,TopicArn=arn,Message='no identity grant')


def test_cross_account_subscription_owner_controls_attributes_and_listing(owners):
    o=owners;arn=o['topics'][0];account='444455556666'
    foreign=api('sns',o['endpoints']['sns'],account=account)
    sqs=api('sqs',o['endpoints']['sqs'],account=account);url,target=queue(sqs,'foreign')
    topic_policy(o,arn,resource(f'arn:aws:iam::{account}:root','sns:Subscribe',arn))
    sub=foreign.subscribe(TopicArn=arn,Protocol='sqs',Endpoint=target)['SubscriptionArn']
    assert foreign.get_subscription_attributes(SubscriptionArn=sub)['Attributes']['Owner']==account
    assert foreign.list_subscriptions()['Subscriptions'][0]['SubscriptionArn']==sub
    assert sub not in [v['SubscriptionArn'] for v in o['root'].list_subscriptions()['Subscriptions']]
    foreign.set_subscription_attributes(SubscriptionArn=sub,AttributeName='RawMessageDelivery',AttributeValue='true')
    denied(o['root'].set_subscription_attributes,SubscriptionArn=sub,AttributeName='RawMessageDelivery',AttributeValue='false')
    denied(o['root'].subscribe,TopicArn=arn,Protocol='sqs',Endpoint=target,Attributes={'RawMessageDelivery':'false'})
    o['root'].publish(TopicArn=arn,Message='owned subscription')
    assert messages(sqs,url)[0]['Body']=='owned subscription'
    o['root'].unsubscribe(SubscriptionArn=sub)
    assert foreign.list_subscriptions()['Subscriptions']==[]


def test_tags_protocol_endpoint_and_passrole_conditions(owners):
    o=owners;c=o['client'];arn=o['topics'][0]
    allow(o,grant('sns:CreateTopic','*',{'StringEquals':{'aws:RequestTag/Team':'dev'}}))
    denied(c.create_topic,Name='tagged',Tags=[{'Key':'Team','Value':'dev'}])
    allow(o,grant(['sns:CreateTopic','sns:TagResource'],'*',{'StringEquals':{'aws:RequestTag/Team':'dev'}}))
    assert c.create_topic(Name='tagged',Tags=[{'Key':'Team','Value':'dev'}])['TopicArn']
    denied(c.create_topic,Name='wrong-tag',Tags=[{'Key':'Team','Value':'other'}])
    target=f'arn:aws:sqs:us-east-1:{ACCOUNT}:filtered'
    allow(o,grant('sns:Subscribe',arn,{'StringEquals':{'sns:Protocol':'sqs','sns:Endpoint':target,'aws:ResourceTag/Team':'dev'}}))
    assert c.subscribe(TopicArn=arn,Protocol='sqs',Endpoint=target)['SubscriptionArn']
    denied(c.subscribe,TopicArn=arn,Protocol='sqs',Endpoint=target+'-other')
    role=f'arn:aws:iam::{ACCOUNT}:role/feedback'
    stream=f'arn:aws:firehose:us-east-1:{ACCOUNT}:deliverystream/target'
    allow(o,grant('sns:Subscribe',arn))
    denied(c.subscribe,TopicArn=arn,Protocol='firehose',Endpoint=stream,Attributes={'SubscriptionRoleArn':role})
    allow(o,grant('sns:Subscribe',arn),grant('iam:PassRole',role,{'StringEquals':{'iam:PassedToService':'sns.amazonaws.com'}}))
    assert c.subscribe(TopicArn=arn,Protocol='firehose',Endpoint=stream,Attributes={'SubscriptionRoleArn':role})['SubscriptionArn']


def test_current_managed_versions_and_deleted_users_survive_restart(owners,emulator,services):
    o=owners;arn=o['topics'][0]
    managed=o['iam'].create_policy(PolicyName='publish',PolicyDocument=policy(grant('sns:Publish',arn)))['Policy']['Arn']
    o['iam'].attach_user_policy(UserName='publisher',PolicyArn=managed)
    assert o['client'].publish(TopicArn=arn,Message='granted')['MessageId']
    o['iam'].create_policy_version(PolicyArn=managed,SetAsDefault=True,PolicyDocument=policy(grant('sns:ListTopics')))
    denied(o['client'].publish,TopicArn=arn,Message='new version')
    o['process'].kill();o['process'].wait(timeout=10)
    if o['mode']=='combined':emulator()
    else:services('sns')
    denied(o['client'].publish,TopicArn=arn,Message='after restart')
    o['iam'].detach_user_policy(UserName='publisher',PolicyArn=managed)
    o['iam'].delete_access_key(UserName='publisher',AccessKeyId=o['key']['AccessKeyId'])
    o['iam'].delete_user(UserName='publisher')
    with pytest.raises(ClientError):o['client'].publish(TopicArn=arn,Message='deleted')


def test_private_service_handoff_cannot_bypass_user_permissions(owners):
    from test_dynamodb_authorization import signed
    o=owners
    response=signed({'endpoint':o['endpoints']['sns'],'key':o['key']},'AwsEmulatedSns.PublishServiceEvent',{'TopicArn':o['topics'][0],'Message':'forged','ChainDepth':0},'sns')
    assert response.status_code==403,response.text
    assert o['sqs'].receive_message(QueueUrl=o['queue']).get('Messages',[])==[]


def test_invalid_topic_policies_leave_previous_policy_and_can_repair_legacy_state(owners):
    o=owners;arn=o['topics'][0]
    before=o['root'].get_topic_attributes(TopicArn=arn)['Attributes']['Policy']
    malformed=[policy(grant('sns:Publish',arn)),policy(resource('*','sns:ListTopics',arn)),
        policy(resource('*','sns:Publish',o['topics'][1])),
        policy(dict(resource('*','sns:Publish',arn),Condition={'StringEquals':{'aws:SourceArn':[]}})),
        policy(dict(resource('*','sns:Publish',arn),Sid='duplicate'),dict(resource('*','sns:Publish',arn),Sid='duplicate')),
        policy(resource('*','sns:Publish',arn))+' '*30720]
    for document in malformed:
        with pytest.raises(ClientError) as caught:o['root'].set_topic_attributes(TopicArn=arn,AttributeName='Policy',AttributeValue=document)
        assert caught.value.response['Error']['Code']=='InvalidParameter'
        assert o['root'].get_topic_attributes(TopicArn=arn)['Attributes']['Policy']==before
    with sqlite3.connect(o['database']) as db:
        document=json.loads(db.execute('SELECT document FROM sns_topics WHERE arn=?',[arn]).fetchone()[0])
        document['Attributes']['Policy']='{"Statement":"legacy-malformed"}'
        db.execute('UPDATE sns_topics SET document=? WHERE arn=?',[json.dumps(document),arn])
    allow(o,grant('sns:*'))
    with pytest.raises(ClientError):o['client'].set_topic_attributes(TopicArn=arn,AttributeName='Policy',AttributeValue=before)
    o['root'].set_topic_attributes(TopicArn=arn,AttributeName='Policy',AttributeValue=before)
    assert o['client'].publish(TopicArn=arn,Message='repaired')['MessageId']


@pytest.mark.parametrize('mutation,code',[('expiry','ExpiredToken'),('topic-deny','AuthorizationError'),('tag','AuthorizationError')])
def test_delayed_iam_lookup_rechecks_expiry_and_topic_state(services,tmp_path,mutation,code):
    import time
    from concurrent.futures import ThreadPoolExecutor
    from test_secretsmanager_discovered_writes import delayed_kms
    _,ie,_=services('iam');_,ste,stdb=services('sts');_,se,sdb=services('sns')
    iam=api('iam',ie);root=api('sns',se)
    arn=root.create_topic(Name='delayed',Tags=[{'Key':'Team','Value':'dev'}])['TopicArn']
    iam.create_user(UserName='caller');key=iam.create_access_key(UserName='caller')['AccessKey']
    iam.put_user_policy(UserName='caller',PolicyName='publish',PolicyDocument=policy(grant('sns:Publish',arn,{'StringEquals':{'aws:ResourceTag/Team':'dev'}})))
    creds=api('sts',ste,key).get_session_token()['Credentials']
    expiry=time.time()+2
    if mutation=='expiry':
        with sqlite3.connect(stdb) as db:
            db.execute("UPDATE local_credentials SET document=json_set(document,'$.Expiration',?) WHERE id=?",[expiry,creds['AccessKeyId']])
    caller=api('sns',se,creds)
    with delayed_kms(services,tmp_path,ie,action='GetFunctionUrlPolicies',service='iam') as (accepted,release):
        with ThreadPoolExecutor() as pool:
            future=pool.submit(caller.publish,TopicArn=arn,Message='not committed')
            try:
                assert accepted.wait(5)
                # SNS mutations must stay responsive while another request waits on IAM.
                root.create_topic(Name='responsive')
                if mutation=='expiry':time.sleep(max(0,expiry-time.time())+.1)
                elif mutation=='tag':root.tag_resource(ResourceArn=arn,Tags=[{'Key':'Team','Value':'other'}])
                else:root.set_topic_attributes(TopicArn=arn,AttributeName='Policy',AttributeValue=policy(resource('*','sns:Publish',arn,effect='Deny')))
            finally:release.set()
            with pytest.raises(ClientError) as caught:future.result(timeout=10)
            assert caught.value.response['Error']['Code']==code,caught.value.response
    with sqlite3.connect(sdb) as db:assert db.execute('SELECT count(*) FROM sns_deliveries').fetchone()[0]==0


def test_remote_owner_outage_and_binding_failure_do_not_allow_mutation(services):
    ip,ie,_=services('iam');_,se,dbpath=services('sns')
    iam=api('iam',ie);root=api('sns',se)
    iam.create_user(UserName='caller');key=iam.create_access_key(UserName='caller')['AccessKey']
    iam.put_user_policy(UserName='caller',PolicyName='manage',PolicyDocument=policy(grant('sns:*')))
    caller=api('sns',se,key)
    with sqlite3.connect(dbpath) as db:db.execute("CREATE TRIGGER reject_binding BEFORE INSERT ON sns_iam_sources BEGIN SELECT RAISE(ABORT,'injected'); END")
    with pytest.raises(ClientError):caller.create_topic(Name='failed')
    assert root.list_topics()['Topics']==[]
    with sqlite3.connect(dbpath) as db:db.execute('DROP TRIGGER reject_binding')
    caller.create_topic(Name='allowed')
    ip.kill();ip.wait(timeout=10)
    with pytest.raises(ClientError):caller.create_topic(Name='unavailable')
    assert len(root.list_topics()['Topics'])==1
    services('iam');iam.delete_user_policy(UserName='caller',PolicyName='manage')
    denied(caller.create_topic,Name='revoked')


def test_subscription_operations_authorize_the_topic_resource(owners):
    o=owners;arn=o['topics'][0];c=o['client']
    sub=o['root'].list_subscriptions_by_topic(TopicArn=arn)['Subscriptions'][0]['SubscriptionArn']
    denied(c.get_subscription_attributes,SubscriptionArn=sub)
    denied(c.set_subscription_attributes,SubscriptionArn=sub,AttributeName='RawMessageDelivery',AttributeValue='false')
    denied(c.unsubscribe,SubscriptionArn=sub)
    allow(o,grant('sns:GetSubscriptionAttributes',sub))
    denied(c.get_subscription_attributes,SubscriptionArn=sub)
    allow(o,grant('sns:GetSubscriptionAttributes',arn))
    assert c.get_subscription_attributes(SubscriptionArn=sub)['Attributes']['TopicArn']==arn
    denied(c.unsubscribe,SubscriptionArn=sub)
    allow(o,grant(['sns:SetSubscriptionAttributes','sns:Unsubscribe'],arn))
    c.set_subscription_attributes(SubscriptionArn=sub,AttributeName='RawMessageDelivery',AttributeValue='false')
    c.unsubscribe(SubscriptionArn=sub)
    assert o['root'].list_subscriptions_by_topic(TopicArn=arn)['Subscriptions']==[]


def test_retained_iam_policies_still_apply_when_running_sns_only(emulator,services,tmp_path):
    import os
    _,ie,_=services('iam')
    remote=api('iam',ie);remote.create_user(UserName='publisher')
    remote.put_user_policy(UserName='publisher',PolicyName='all',PolicyDocument=policy(grant('*')))
    process,endpoint,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'))
    iam=api('iam',endpoint);root=api('sns',endpoint)
    arn=root.create_topic(Name='retained')['TopicArn']
    iam.create_user(UserName='publisher');key=iam.create_access_key(UserName='publisher')['AccessKey']
    iam.put_user_policy(UserName='publisher',PolicyName='access',PolicyDocument=policy(grant('sns:Publish',arn)))
    caller=api('sns',endpoint,key)
    assert caller.publish(TopicArn=arn,Message='local grant')['MessageId']
    process.kill();process.wait(timeout=10)
    process,_,_=emulator(executable=os.environ['AWS_MOCK_SNS_BINARY'])
    assert caller.publish(TopicArn=arn,Message='retained local grant')['MessageId']
    process.kill();process.wait(timeout=10);process,_,_=emulator()
    iam.put_user_policy(UserName='publisher',PolicyName='access',PolicyDocument=policy(grant('sns:Publish',arn,effect='Deny')))
    process.kill();process.wait(timeout=10);emulator(executable=os.environ['AWS_MOCK_SNS_BINARY'])
    denied(caller.publish,TopicArn=arn,Message='remote policy cannot override local deny')
