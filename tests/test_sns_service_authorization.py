"""SNS evaluates the source service and resource instead of an account-root substitute.

https://docs.aws.amazon.com/sns/latest/dg/sns-access-policy-use-cases.html
https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-use-resource-based.html
https://docs.aws.amazon.com/AmazonCloudWatch/latest/monitoring/Notify_Users_Alarm_Changes.html
"""
import json
import sqlite3

import pytest
from botocore.exceptions import ClientError
from test_discovered_credentials import api, ACCOUNT
from test_discovered_logs import services, until
from test_sns import queue, messages
from test_cloudwatch_alarms import request


def policy(sns,topic,*statements):
    sns.set_topic_attributes(TopicArn=topic,AttributeName='Policy',AttributeValue=json.dumps({'Version':'2012-10-17','Statement':statements}))


def grant(topic,service,source=None,account=ACCOUNT,effect='Allow'):
    statement={'Effect':effect,'Principal':{'Service':service+'.amazonaws.com'},'Action':'sns:Publish','Resource':topic}
    if source:statement['Condition']={'ArnEquals':{'aws:SourceArn':source},'StringEquals':{'aws:SourceAccount':account}}
    return statement


@pytest.fixture(params=['combined','independent'])
def stack(request,emulator,services):
    if request.param=='combined':
        process,endpoint,db=emulator();endpoints=dict.fromkeys(['sns','sqs','s3','cloudwatch','events'],endpoint)
        databases=dict.fromkeys(endpoints,db)
        processes=dict.fromkeys(endpoints,process)
    else:
        endpoints={};databases={};processes={}
        for service in ['sns','sqs','s3','cloudwatch','events']:
            process,endpoint,db=services(service);endpoints[service]=endpoint;databases[service]=db;processes[service]=process
    sns=api('sns',endpoints['sns']);sqs=api('sqs',endpoints['sqs'])
    topic=sns.create_topic(Name='events')['TopicArn'];url,target=queue(sqs,'events')
    sns.subscribe(TopicArn=topic,Protocol='sqs',Endpoint=target,Attributes={'RawMessageDelivery':'true'})
    return dict(sns=sns,sqs=sqs,topic=topic,url=url,endpoints=endpoints,databases=databases,processes=processes,mode=request.param)


def source(s,service,topic=None):
    topic=topic or s['topic'];client=api(service,s['endpoints'][service])
    if service=='s3':
        client.create_bucket(Bucket='source-bucket')
        client.put_bucket_notification_configuration(Bucket='source-bucket',NotificationConfiguration={'TopicConfigurations':[{'TopicArn':topic,'Events':['s3:ObjectCreated:*']}]},SkipDestinationValidation=True)
        return 'arn:aws:s3:::source-bucket',lambda:client.put_object(Bucket='source-bucket',Key='object',Body=b'value')
    if service=='cloudwatch':
        client.put_metric_alarm(**request(AlarmActions=[topic],TreatMissingData='ignore'))
        def send():
            client.set_alarm_state(AlarmName='requests',StateValue='OK',StateReason='reset')
            client.set_alarm_state(AlarmName='requests',StateValue='ALARM',StateReason='service publication')
        return f'arn:aws:cloudwatch:us-east-1:{ACCOUNT}:alarm:requests',send
    arn=client.put_rule(Name='source',EventPattern='{"source":["application"]}')['RuleArn']
    assert client.put_targets(Rule='source',Targets=[{'Id':'topic','Arn':topic}])['FailedEntryCount']==0
    return arn,lambda:client.put_events(Entries=[{'Source':'application','DetailType':'test','Detail':'{}'}])


@pytest.mark.parametrize('service',['s3','cloudwatch','events'])
def test_explicit_topic_deny_applies_to_source_services(stack,service):
    s=stack;arn,send=source(s,service)
    policy(s['sns'],s['topic'],{'Effect':'Deny','Principal':'*','Action':'sns:Publish','Resource':s['topic']})
    send()
    assert messages(s['sqs'],s['url'],wait=1)==[]


@pytest.mark.parametrize('service',['s3','cloudwatch','events'])
@pytest.mark.parametrize('selection',['match','wrong_source','wrong_account','wrong_service','not_principal'])
def test_source_principal_and_conditions_control_delivery(stack,service,selection):
    s=stack;arn,send=source(s,service)
    statement=grant(s['topic'],service,arn)
    if selection=='wrong_source':statement['Condition']['ArnEquals']['aws:SourceArn']=arn+'-wrong'
    if selection=='wrong_account':statement['Condition']['StringEquals']['aws:SourceAccount']='999900001111'
    if selection=='wrong_service':statement['Principal']['Service']='lambda.amazonaws.com'
    statements=[statement]
    if selection=='not_principal':
        statements.append({'Effect':'Deny','NotPrincipal':{'Service':service+'.amazonaws.com'},'Action':'sns:Publish','Resource':s['topic']})
    policy(s['sns'],s['topic'],*statements)
    send()
    received=messages(s['sqs'],s['url'],wait=3 if selection in ['match','not_principal'] else 1)
    assert bool(received)==(selection in ['match','not_principal'])


@pytest.mark.parametrize('service',['s3','cloudwatch'])
def test_cross_account_topic_requires_source_account_grant(stack,service):
    s=stack;owner='444455556666'
    sns=api('sns',s['endpoints']['sns'],account=owner);sqs=api('sqs',s['endpoints']['sqs'],account=owner)
    topic=sns.create_topic(Name='foreign')['TopicArn'];url,target=queue(sqs,'foreign')
    sns.subscribe(TopicArn=topic,Protocol='sqs',Endpoint=target,Attributes={'RawMessageDelivery':'true'})
    arn,send=source(s,service,topic)
    policy(sns,topic,grant(topic,service,arn))
    send()
    assert len(messages(sqs,url))==1


def test_cross_account_composite_alarm_uses_its_own_source_arn(stack):
    s=stack;owner='444455556666'
    sns=api('sns',s['endpoints']['sns'],account=owner);sqs=api('sqs',s['endpoints']['sqs'],account=owner)
    topic=sns.create_topic(Name='composite')['TopicArn'];url,target=queue(sqs,'composite')
    sns.subscribe(TopicArn=topic,Protocol='sqs',Endpoint=target,Attributes={'RawMessageDelivery':'true'})
    source_arn=f'arn:aws:cloudwatch:us-east-1:{ACCOUNT}:alarm:parent'
    policy(sns,topic,grant(topic,'cloudwatch',source_arn))
    api('cloudwatch',s['endpoints']['cloudwatch']).put_composite_alarm(AlarmName='parent',AlarmRule='TRUE',AlarmActions=[topic])
    body=json.loads(messages(sqs,url,wait=3)[0]['Body'])
    assert body['AlarmArn']==source_arn and body['NewStateValue']=='ALARM'


def test_s3_destination_validation_checks_policy_and_rolls_back_config(stack):
    s=stack;s3=api('s3',s['endpoints']['s3']);s3.create_bucket(Bucket='validate-bucket')
    config={'TopicConfigurations':[{'TopicArn':s['topic'],'Events':['s3:ObjectCreated:*']}]}
    with pytest.raises(ClientError,match='Unable to validate'):
        s3.put_bucket_notification_configuration(Bucket='validate-bucket',NotificationConfiguration=config)
    assert 'TopicConfigurations' not in s3.get_bucket_notification_configuration(Bucket='validate-bucket')
    assert messages(s['sqs'],s['url'],wait=1)==[]
    policy(s['sns'],s['topic'],grant(s['topic'],'s3','arn:aws:s3:::validate-bucket'))
    s3.put_bucket_notification_configuration(Bucket='validate-bucket',NotificationConfiguration=config)
    assert json.loads(messages(s['sqs'],s['url'])[0]['Body'])['Event']=='s3:TestEvent'


@pytest.mark.parametrize('service',['s3','cloudwatch','events'])
def test_default_policy_only_allows_services_that_supply_source_owner(stack,service):
    s=stack;_,send=source(s,service);send()
    assert bool(messages(s['sqs'],s['url'],wait=3 if service=='cloudwatch' else 1))==(service=='cloudwatch')


def test_service_principal_exclusion_does_not_exempt_an_iam_caller(stack):
    s=stack
    policy(s['sns'],s['topic'],{'Effect':'Deny','NotPrincipal':{'Service':'s3.amazonaws.com'},'Action':'sns:Publish','Resource':s['topic']})
    with pytest.raises(ClientError,match='AuthorizationError'):s['sns'].publish(TopicArn=s['topic'],Message='denied')


@pytest.mark.parametrize('service',['s3','cloudwatch'])
def test_revoked_grant_retains_source_identity_through_deletion_and_restart(stack,service,emulator,services):
    s=stack;arn,send=source(s,service);allowed=grant(s['topic'],service,arn)
    policy(s['sns'],s['topic'],allowed);send()
    assert len(messages(s['sqs'],s['url'],wait=3))==1
    policy(s['sns'],s['topic'],dict(allowed,Effect='Deny'));send()
    table='s3_notifications' if service=='s3' else 'cloudwatch_alarm_actions'
    def failed():
        with sqlite3.connect(s['databases'][service]) as db:return db.execute(f"SELECT last_error FROM {table} WHERE last_error LIKE '%AuthorizationError%'").fetchone()
    until(failed)
    assert messages(s['sqs'],s['url'],wait=1)==[]
    client=api(service,s['endpoints'][service])
    if service=='s3':
        client.delete_object(Bucket='source-bucket',Key='object');client.delete_bucket(Bucket='source-bucket')
    else:client.delete_alarms(AlarmNames=['requests'])
    for process in set(s['processes'][name] for name in ['sns',service]):process.kill();process.wait(timeout=10)
    if s['mode']=='combined':emulator()
    else:services('sns');services(service)
    assert messages(s['sqs'],s['url'],wait=1)==[]
    policy(s['sns'],s['topic'],allowed)
    with sqlite3.connect(s['databases'][service]) as db:db.execute(f'UPDATE {table} SET available=0')
    assert len(messages(s['sqs'],s['url'],wait=5))==1
    assert messages(s['sqs'],s['url'],wait=1)==[]


def test_denied_eventbridge_publication_goes_to_dead_letter_without_retry(stack):
    s=stack;arn,send=source(s,'events')
    url,target=queue(s['sqs'],'denied-events')
    api('events',s['endpoints']['events']).put_targets(Rule='source',Targets=[{'Id':'topic','Arn':s['topic'],'DeadLetterConfig':{'Arn':target}}])
    policy(s['sns'],s['topic'],grant(s['topic'],'events',arn,effect='Deny'))
    event=send()['Entries'][0]['EventId'];message=messages(s['sqs'],url,wait=3)[0]
    assert json.loads(message['Body'])['id']==event
    attrs={key:value['StringValue'] for key,value in message['MessageAttributes'].items()}
    assert attrs['ERROR_CODE']=='NO_PERMISSIONS' and attrs['RETRY_ATTEMPTS']=='0'
    assert attrs['RULE_ARN']==arn and attrs['TARGET_ARN']==s['topic']
    assert 'EXHAUSTED_RETRY_CONDITION' not in attrs
    assert messages(s['sqs'],s['url'],wait=1)==[]
