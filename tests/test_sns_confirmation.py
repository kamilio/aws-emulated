"""Cross-account SQS endpoints confirm ownership through real, signed queue messages.

https://docs.aws.amazon.com/sns/latest/dg/sns-send-message-to-sqs-cross-account.html
https://docs.aws.amazon.com/sns/latest/api/API_ConfirmSubscription.html
"""
import json
import os
import sqlite3
import requests
import pytest
from botocore.exceptions import ClientError
from test_discovered_credentials import api, ACCOUNT
from test_discovered_logs import services, until
from test_sns import queue, messages
from test_sns_signatures import verify
from test_iam_authorization import policy, grant
from test_secretsmanager_discovered_writes import delayed_kms

QUEUE_ACCOUNT='444455556666'


@pytest.fixture(params=['combined','independent'])
def stack(request,emulator,services):
    if request.param=='combined':
        process,endpoint,db=emulator();endpoints=dict.fromkeys(['sns','sqs','kms'],endpoint)
    else:
        endpoints={}
        for service in ['sqs','kms','sns']:
            p,endpoint,database=services(service);endpoints[service]=endpoint
            if service=='sns':process,db=p,database
    return dict(sns=api('sns',endpoints['sns']),sqs=api('sqs',endpoints['sqs'],account=QUEUE_ACCOUNT),
        endpoints=endpoints,process=process,database=db,mode=request.param)


def setup(s,fifo=False,**attrs):
    suffix='.fifo' if fifo else ''
    topic=s['sns'].create_topic(Name='topic'+suffix,Attributes={'FifoTopic':'true'} if fifo else {})['TopicArn']
    url,arn=queue(s['sqs'],'endpoint'+suffix)
    response=s['sns'].subscribe(TopicArn=topic,Protocol='sqs',Endpoint=arn,Attributes=attrs,ReturnSubscriptionArn=True)
    return topic,url,arn,response['SubscriptionArn']


def received(s,url,kind='SubscriptionConfirmation'):
    body=json.loads(messages(s['sqs'],url)[0]['Body'])
    assert body['Type']==kind,body
    verify(body)
    return body


def count(s):
    with sqlite3.connect(s['database']) as db:return db.execute('SELECT count(*) FROM sns_http_deliveries').fetchone()[0]


def publish(s,topic,message='event',fifo=False):
    return s['sns'].publish(TopicArn=topic,Message=message,**({'MessageGroupId':'events','MessageDeduplicationId':message} if fifo else {}))


@pytest.mark.parametrize('fifo',[False,True])
@pytest.mark.parametrize('raw',['false','true'])
def test_non_queue_owner_must_confirm_before_notifications(stack,fifo,raw):
    s=stack;topic,url,target,sub=setup(s,fifo,RawMessageDelivery=raw,FilterPolicy='{"kind":["wanted"]}')
    pending=s['sns'].get_subscription_attributes(SubscriptionArn=sub)['Attributes']
    assert pending['PendingConfirmation']=='true' and pending['ConfirmationWasAuthenticated']=='false'
    assert s['sns'].list_subscriptions_by_topic(TopicArn=topic)['Subscriptions'][0]['SubscriptionArn']=='PendingConfirmation'
    confirmation=received(s,url)
    assert confirmation['TopicArn']==topic and confirmation['Token']
    publish(s,topic,'before-confirmation',fifo)
    assert s['sqs'].receive_message(QueueUrl=url).get('Messages',[])==[]
    with requests.Session() as http:
        http.trust_env=False
        response=http.get(confirmation['SubscribeURL'],timeout=5)
    assert response.status_code==200,response.text
    assert s['sns'].confirm_subscription(TopicArn=topic,Token=confirmation['Token'])['SubscriptionArn']==sub
    attrs=s['sns'].get_subscription_attributes(SubscriptionArn=sub)['Attributes']
    assert attrs['PendingConfirmation']=='false' and attrs['Owner']==ACCOUNT
    s['sns'].set_subscription_attributes(SubscriptionArn=sub,AttributeName='FilterPolicy',AttributeValue='{}')
    result=publish(s,topic,'confirmed',fifo)
    message=messages(s['sqs'],url)[0]
    if raw=='true':assert message['Body']=='confirmed'
    else:
        body=json.loads(message['Body']);assert body['Message']=='confirmed' and body['MessageId']==result['MessageId'];verify(body)
    attrs=s['sns'].get_topic_attributes(TopicArn=topic)['Attributes']
    assert attrs['SubscriptionsConfirmed']=='1' and attrs['SubscriptionsPending']=='0'


def test_queue_owner_can_subscribe_to_foreign_topic_without_confirmation(stack):
    s=stack;topic=s['sns'].create_topic(Name='owned')['TopicArn'];url,target=queue(s['sqs'],'owned')
    s['sns'].set_topic_attributes(TopicArn=topic,AttributeName='Policy',AttributeValue=policy(dict(grant('sns:Subscribe',topic),Principal={'AWS':f'arn:aws:iam::{QUEUE_ACCOUNT}:root'})))
    owner=api('sns',s['endpoints']['sns'],account=QUEUE_ACCOUNT)
    sub=owner.subscribe(TopicArn=topic,Protocol='sqs',Endpoint=target,Attributes={'RawMessageDelivery':'true'})['SubscriptionArn']
    assert owner.get_subscription_attributes(SubscriptionArn=sub)['Attributes']['PendingConfirmation']=='false'
    assert s['sqs'].receive_message(QueueUrl=url).get('Messages',[])==[]
    publish(s,topic)
    assert messages(s['sqs'],url)[0]['Body']=='event'


def test_tokens_are_topic_bound_expire_and_can_be_renewed_after_restart(stack,emulator,services):
    s=stack;topic,url,target,sub=setup(s)
    old=received(s,url);other=s['sns'].create_topic(Name='other')['TopicArn']
    with pytest.raises(ClientError):s['sns'].confirm_subscription(TopicArn=other,Token=old['Token'])
    with sqlite3.connect(s['database']) as db:db.execute('UPDATE sns_http_confirmations SET expires=0 WHERE subscription=?',[sub])
    with pytest.raises(ClientError):s['sns'].confirm_subscription(TopicArn=topic,Token=old['Token'])
    s['process'].kill();s['process'].wait(timeout=10)
    if s['mode']=='combined':emulator()
    else:services('sns')
    assert s['sns'].subscribe(TopicArn=topic,Protocol='sqs',Endpoint=target)['SubscriptionArn']=='pending confirmation'
    renewed=received(s,url);assert renewed['Token']!=old['Token']
    with pytest.raises(ClientError):s['sns'].confirm_subscription(TopicArn=topic,Token=old['Token'])
    assert s['sns'].confirm_subscription(TopicArn=topic,Token=renewed['Token'])['SubscriptionArn']==sub


@pytest.mark.parametrize('signed',[False,True])
def test_nonowner_unsubscribe_sends_signed_resubscribe_message(stack,signed):
    s=stack;topic,url,target,sub=setup(s,RawMessageDelivery='true')
    confirmation=received(s,url);s['sns'].confirm_subscription(TopicArn=topic,Token=confirmation['Token'])
    if signed:api('sns',s['endpoints']['sns'],account=QUEUE_ACCOUNT).unsubscribe(SubscriptionArn=sub)
    else:
        with requests.Session() as http:
            http.trust_env=False
            response=http.get(s['endpoints']['sns'],params={'Action':'Unsubscribe','Version':'2010-03-31','SubscriptionArn':sub},timeout=5)
        assert response.status_code==200,response.text
    assert s['sns'].list_subscriptions_by_topic(TopicArn=topic)['Subscriptions']==[]
    cancellation=received(s,url,'UnsubscribeConfirmation')
    with requests.Session() as http:
        http.trust_env=False
        response=http.get(cancellation['SubscribeURL'],timeout=5)
    assert response.status_code==200,response.text
    new=s['sns'].list_subscriptions_by_topic(TopicArn=topic)['Subscriptions'][0]['SubscriptionArn'];assert new!=sub
    publish(s,topic)
    assert messages(s['sqs'],url)[0]['Body']=='event'


def test_authenticated_unsubscribe_requires_owner_and_preserves_state_on_failure(stack):
    s=stack;topic,url,target,sub=setup(s)
    confirmation=received(s,url)
    with requests.Session() as http:
        http.trust_env=False
        assert http.get(confirmation['SubscribeURL']+'&AuthenticateOnUnsubscribe=true',timeout=5).status_code!=200
    s['sns'].confirm_subscription(TopicArn=topic,Token=confirmation['Token'],AuthenticateOnUnsubscribe='true')
    with requests.Session() as http:
        http.trust_env=False
        assert http.get(s['endpoints']['sns'],params={'Action':'Unsubscribe','Version':'2010-03-31','SubscriptionArn':sub},timeout=5).status_code==403
    foreign=api('sns',s['endpoints']['sns'],account=QUEUE_ACCOUNT)
    with pytest.raises(ClientError):foreign.unsubscribe(SubscriptionArn=sub)
    assert s['sns'].get_subscription_attributes(SubscriptionArn=sub)['Attributes']['PendingConfirmation']=='false'
    s['sns'].unsubscribe(SubscriptionArn=sub)
    assert s['sns'].list_subscriptions_by_topic(TopicArn=topic)['Subscriptions']==[]
    assert s['sqs'].receive_message(QueueUrl=url).get('Messages',[])==[]


def test_confirmation_and_failed_subscribe_commit_atomically(stack):
    s=stack;topic=s['sns'].create_topic(Name='atomic')['TopicArn'];url,target=queue(s['sqs'],'atomic')
    with sqlite3.connect(s['database']) as db:db.execute("CREATE TRIGGER reject_confirmation BEFORE INSERT ON sns_http_confirmations BEGIN SELECT RAISE(ABORT,'injected'); END")
    with pytest.raises(ClientError):s['sns'].subscribe(TopicArn=topic,Protocol='sqs',Endpoint=target)
    assert s['sns'].list_subscriptions_by_topic(TopicArn=topic)['Subscriptions']==[]
    assert s['sqs'].receive_message(QueueUrl=url).get('Messages',[])==[]
    with sqlite3.connect(s['database']) as db:db.execute('DROP TRIGGER reject_confirmation')
    sub=s['sns'].subscribe(TopicArn=topic,Protocol='sqs',Endpoint=target,ReturnSubscriptionArn=True)['SubscriptionArn']
    confirmation=received(s,url)
    with sqlite3.connect(s['database']) as db:db.execute("CREATE TRIGGER reject_confirm BEFORE UPDATE ON sns_subscriptions BEGIN SELECT RAISE(ABORT,'injected'); END")
    with pytest.raises(ClientError):s['sns'].confirm_subscription(TopicArn=topic,Token=confirmation['Token'])
    assert s['sns'].get_subscription_attributes(SubscriptionArn=sub)['Attributes']['PendingConfirmation']=='true'
    with sqlite3.connect(s['database']) as db:db.execute('DROP TRIGGER reject_confirm')
    s['sns'].confirm_subscription(TopicArn=topic,Token=confirmation['Token'])


def test_unavailable_encrypted_queue_retries_same_confirmation_after_restart(stack,emulator,services):
    s=stack;topic=s['sns'].create_topic(Name='retry',Attributes={'SignatureVersion':'2'})['TopicArn'];target=f'arn:aws:sqs:us-east-1:{QUEUE_ACCOUNT}:later'
    sub=s['sns'].subscribe(TopicArn=topic,Protocol='sqs',Endpoint=target,ReturnSubscriptionArn=True)['SubscriptionArn']
    def failed():
        with sqlite3.connect(s['database']) as db:
            row=db.execute('SELECT document,last_error FROM sns_http_deliveries WHERE subscription=?',[sub]).fetchone()
            return json.loads(row[0]) if row and row[1] else None
    pending=until(failed);original=json.loads(pending['MessageBody'])
    s['process'].kill();s['process'].wait(timeout=10)
    if s['mode']=='combined':emulator()
    else:services('sns')
    kms=api('kms',s['endpoints']['kms'],account=QUEUE_ACCOUNT);key=kms.create_key()['KeyMetadata']['Arn']
    url=s['sqs'].create_queue(QueueName='later',Attributes={'KmsMasterKeyId':key})['QueueUrl']
    confirmation=received(s,url)
    assert confirmation['SignatureVersion']=='2'
    assert confirmation['MessageId']==original['MessageId'] and confirmation['Token']==original['Token']
    assert s['sns'].confirm_subscription(TopicArn=topic,Token=confirmation['Token'])['SubscriptionArn']==sub
    until(lambda:count(s)==0)
    publish(s,topic)
    assert json.loads(messages(s['sqs'],url)[0]['Body'])['Message']=='event'


@pytest.mark.parametrize('stop',['expiry','delete'])
def test_pending_confirmation_cannot_deliver_after_expiry_or_topic_deletion(stack,stop):
    s=stack;topic=s['sns'].create_topic(Name='cancel')['TopicArn'];target=f'arn:aws:sqs:us-east-1:{QUEUE_ACCOUNT}:later'
    s['sns'].subscribe(TopicArn=topic,Protocol='sqs',Endpoint=target)
    def failed():
        with sqlite3.connect(s['database']) as db:return db.execute('SELECT last_error FROM sns_http_deliveries WHERE last_error IS NOT NULL').fetchone()
    until(failed)
    if stop=='expiry':
        with sqlite3.connect(s['database']) as db:db.execute('UPDATE sns_http_confirmations SET expires=0')
    else:s['sns'].delete_topic(TopicArn=topic)
    until(lambda:count(s)==0)
    url=s['sqs'].create_queue(QueueName='later')['QueueUrl']
    assert s['sqs'].receive_message(QueueUrl=url,WaitTimeSeconds=1).get('Messages',[])==[]


@pytest.mark.parametrize('stop',['expiry','delete','confirm'])
def test_inflight_confirmation_rechecks_state_after_remote_kms(emulator,services,tmp_path,stop):
    binary=os.environ.get('AWS_MOCK_SNS_SQS_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_SNS_SQS_BINARY to an SNS/SQS executable without KMS')
    _,key_endpoint,_=services('kms')
    _,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=binary)
    sns=api('sns',endpoint);sqs=api('sqs',endpoint,account=QUEUE_ACCOUNT)
    key=api('kms',key_endpoint,account=QUEUE_ACCOUNT).create_key()['KeyMetadata']['Arn']
    url=sqs.create_queue(QueueName='inflight',Attributes={'KmsMasterKeyId':key})['QueueUrl']
    target=sqs.get_queue_attributes(QueueUrl=url,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    topic=sns.create_topic(Name='inflight')['TopicArn']
    with delayed_kms(services,tmp_path,key_endpoint,action='EncryptSqsMessages') as (accepted,release):
        sns.subscribe(TopicArn=topic,Protocol='sqs',Endpoint=target)
        assert accepted.wait(5),'Confirmation did not reach independent KMS'
        if stop=='expiry':
            with sqlite3.connect(database) as db:db.execute('UPDATE sns_http_confirmations SET expires=0')
        elif stop=='delete':sns.delete_topic(TopicArn=topic)
        else:
            with sqlite3.connect(database) as db:token=db.execute('SELECT token FROM sns_http_confirmations').fetchone()[0]
            sns.confirm_subscription(TopicArn=topic,Token=token)
        release.set()
    until(lambda:count({'database':database})==0)
    assert sqs.receive_message(QueueUrl=url,WaitTimeSeconds=1).get('Messages',[])==[]


@pytest.mark.parametrize('failure',['enqueue','ack'])
def test_local_confirmation_enqueue_and_ack_roll_back_together(emulator,failure):
    _,endpoint,database=emulator()
    s=dict(sns=api('sns',endpoint),sqs=api('sqs',endpoint,account=QUEUE_ACCOUNT),database=database)
    sql=("BEFORE INSERT ON messages" if failure=='enqueue' else "BEFORE DELETE ON sns_http_deliveries")
    with sqlite3.connect(database) as db:db.execute(f"CREATE TRIGGER reject_delivery {sql} BEGIN SELECT RAISE(ABORT,'injected'); END")
    topic,url,_,sub=setup(s)
    def failed():
        with sqlite3.connect(database) as db:return db.execute('SELECT last_error FROM sns_http_deliveries WHERE last_error IS NOT NULL').fetchone()
    until(failed)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM messages').fetchone()[0]==0
        assert db.execute('SELECT count(*) FROM sns_http_deliveries').fetchone()[0]==1
        db.execute('DROP TRIGGER reject_delivery')
    confirmation=received(s,url)
    until(lambda:count(s)==0)
    assert s['sns'].confirm_subscription(TopicArn=topic,Token=confirmation['Token'])['SubscriptionArn']==sub
    assert s['sqs'].receive_message(QueueUrl=url).get('Messages',[])==[]
