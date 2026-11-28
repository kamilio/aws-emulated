import base64
import gzip
import json
import os
import sqlite3

import pytest
from botocore.exceptions import ClientError
from test_sns import client, queue, messages
from test_sns_http import wait
from test_sns_signatures import verify
from test_eventbridge import rule, event
from test_firehose import ROLE, create, update
from test_firehose_kinesis import wait_sql


def start(emulator):return emulator(executable=os.environ.get('AWS_MOCK_FANOUT_BINARY'))
def stream_arn(name):return 'arn:aws:firehose:us-east-1:000000000000:deliverystream/'+name


def setup(emulator,names=('events',)):
    process,endpoint,database=start(emulator)
    s3,firehose,sns,events=[client(endpoint,name) for name in ['s3','firehose','sns','events']]
    s3.create_bucket(Bucket='fanout-delivery')
    for name in names:create(firehose,'fanout-delivery',name=name,Prefix=name+'/',CompressionFormat='GZIP',BufferingHints={'IntervalInSeconds':900,'SizeInMBs':1})
    return process,endpoint,database,s3,firehose,sns,events


def subscribe(sns,topic,name,**attributes):
    return sns.subscribe(TopicArn=topic,Protocol='firehose',Endpoint=stream_arn(name),Attributes={'SubscriptionRoleArn':ROLE,**attributes})['SubscriptionArn']


def buffered(database,name):
    with sqlite3.connect(database) as db:return [r[0] for r in db.execute('SELECT r.data FROM firehose_records r JOIN firehose_streams f ON r.stream=f.id WHERE f.name=? ORDER BY r.id',[name])]


def output(s3,name):
    return b''.join(gzip.decompress(s3.get_object(Bucket='fanout-delivery',Key=o['Key'])['Body'].read()) for o in s3.list_objects_v2(Bucket='fanout-delivery',Prefix=name+'/').get('Contents',[]))


def test_sns_firehose_envelope_raw_filters_protocol_payload_and_restart(emulator):
    process,endpoint,database,s3,firehose,sns,_=setup(emulator,['wrapped','raw'])
    topic=sns.create_topic(Name='fanout',Attributes={'SignatureVersion':'2'})['TopicArn']
    wrapped=subscribe(sns,topic,'wrapped',FilterPolicy=json.dumps({'kind':['accepted']}))
    raw=subscribe(sns,topic,'raw',RawMessageDelivery='true',FilterPolicyScope='MessageBody',FilterPolicy=json.dumps({'accepted':[True]}))
    assert subscribe(sns,topic,'wrapped')==wrapped
    assert sns.get_subscription_attributes(SubscriptionArn=raw)['Attributes']['PendingConfirmation']=='false'
    attributes={'kind':{'DataType':'String','StringValue':'accepted'},'bytes':{'DataType':'Binary','BinaryValue':b'\x00payload\xff'}}
    body=json.dumps({'accepted':True,'text':'café'})
    published=sns.publish(TopicArn=topic,Message=body,Subject='archived',MessageAttributes=attributes)
    wait(lambda:len(buffered(database,'wrapped'))==1 and len(buffered(database,'raw'))==1)
    envelope=json.loads(buffered(database,'wrapped')[0]);verify(envelope)
    assert envelope['MessageId']==published['MessageId'] and envelope['Message']==body and envelope['Subject']=='archived'
    assert envelope['MessageAttributes']['bytes']=={'Type':'Binary','Value':base64.b64encode(b'\x00payload\xff').decode()}
    assert buffered(database,'raw')==[body.encode()]
    sns.publish(TopicArn=topic,Message='{"accepted":false}',MessageAttributes={'kind':{'DataType':'String','StringValue':'ignored'}})
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM sns_deliveries').fetchone()[0]==0
    assert len(buffered(database,'wrapped'))==len(buffered(database,'raw'))==1
    process.kill();process.wait(timeout=15);start(emulator)
    sns.set_subscription_attributes(SubscriptionArn=raw,AttributeName='SubscriptionRoleArn',AttributeValue=ROLE+'-updated')
    sns.set_subscription_attributes(SubscriptionArn=raw,AttributeName='FilterPolicy',AttributeValue='{}')
    sns.publish(TopicArn=topic,MessageStructure='json',Message=json.dumps({'default':'fallback','firehose':'selected\n'}))
    wait(lambda:buffered(database,'raw')==[body.encode(),b'selected\n'])
    sns.publish(TopicArn=topic,MessageStructure='json',Message=json.dumps({'default':'fallback','firehose':''}))
    wait(lambda:buffered(database,'raw')==[body.encode(),b'selected\n',b''])
    assert sns.get_subscription_attributes(SubscriptionArn=raw)['Attributes']['SubscriptionRoleArn']==ROLE+'-updated'
    for name in ['raw','wrapped']:update(firehose,name=name,BufferingHints={'IntervalInSeconds':0})
    wait(lambda:output(s3,'raw')==body.encode()+b'selected\n')
    wait(lambda:bool(output(s3,'wrapped')));assert json.loads(output(s3,'wrapped'))==envelope
    sns.unsubscribe(SubscriptionArn=raw);sns.delete_topic(TopicArn=topic)


def test_sns_role_scope_standard_topic_and_five_subscription_limit_are_atomic(emulator):
    _,endpoint,database,_,_,sns,_=setup(emulator)
    topic=sns.create_topic(Name='validation')['TopicArn']
    with pytest.raises(ClientError,match='SubscriptionRoleArn'):sns.subscribe(TopicArn=topic,Protocol='firehose',Endpoint=stream_arn('events'))
    for endpoint_arn in [stream_arn('bad/name'),stream_arn('events').replace('us-east-1','eu-west-1'),stream_arn('events').replace('000000000000','111111111111')]:
        with pytest.raises(ClientError,match='InvalidParameter'):sns.subscribe(TopicArn=topic,Protocol='firehose',Endpoint=endpoint_arn,Attributes={'SubscriptionRoleArn':ROLE})
    for role in ['',ROLE.replace('000000000000','111111111111'),'arn:aws:iam::000000000000:user/not-a-role']:
        with pytest.raises(ClientError,match='InvalidParameter'):subscribe(sns,topic,'events',SubscriptionRoleArn=role)
    assert sns.list_subscriptions_by_topic(TopicArn=topic)['Subscriptions']==[]
    fifo=sns.create_topic(Name='forbidden.fifo',Attributes={'FifoTopic':'true'})['TopicArn']
    with pytest.raises(ClientError,match='standard topic'):subscribe(sns,fifo,'events')
    subscriptions=[subscribe(sns,topic,'target-'+str(i)) for i in range(5)]
    assert subscribe(sns,topic,'target-0')==subscriptions[0]
    with pytest.raises(ClientError,match='SubscriptionLimitExceeded') as caught:subscribe(sns,topic,'sixth')
    assert caught.value.response['ResponseMetadata']['HTTPStatusCode']==403
    with pytest.raises(ClientError,match='InvalidParameter'):sns.set_subscription_attributes(SubscriptionArn=subscriptions[0],AttributeName='SubscriptionRoleArn',AttributeValue='broken')
    assert sns.get_subscription_attributes(SubscriptionArn=subscriptions[0])['Attributes']['SubscriptionRoleArn']==ROLE
    sns.unsubscribe(SubscriptionArn=subscriptions[0]);subscribe(sns,topic,'sixth')
    assert len(sns.list_subscriptions_by_topic(TopicArn=topic)['Subscriptions'])==5
    sns.delete_topic(TopicArn=topic);sns.delete_topic(TopicArn=fifo)


def test_eventbridge_firehose_input_variants_scope_and_snapshot_retry(emulator):
    process,endpoint,database,s3,firehose,_,events=setup(emulator,['original','path','fixed','mapped'])
    rule(events)
    targets=[{'Id':'original','Arn':stream_arn('original'),'RoleArn':ROLE},
        {'Id':'path','Arn':stream_arn('path'),'RoleArn':ROLE,'InputPath':'$.detail'},
        {'Id':'fixed','Arn':stream_arn('fixed'),'RoleArn':ROLE,'Input':'{"fixed":true}'},
        {'Id':'mapped','Arn':stream_arn('mapped'),'RoleArn':ROLE,'InputTransformer':{'InputPathsMap':{'order':'$.detail.order'},'InputTemplate':'{"order":<order>,"snapshot":1}'}}]
    assert events.put_targets(Rule='orders',Targets=targets)['FailedEntryCount']==0
    for target in [{'Id':'invalid','Arn':stream_arn('original')},{'Id':'invalid','Arn':stream_arn('bad/name'),'RoleArn':ROLE},
                   {'Id':'invalid','Arn':stream_arn('original').replace('us-east-1','eu-west-1'),'RoleArn':ROLE}]:
        assert events.put_targets(Rule='orders',Targets=[target])['FailedEntryCount']==1
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER fail_fanout BEFORE INSERT ON firehose_records WHEN NEW.stream=(SELECT id FROM firehose_streams WHERE name='mapped') BEGIN SELECT RAISE(ABORT,'transient Firehose write'); END")
    eid=event(events)
    wait_sql(database,'SELECT attempts>0 FROM eventbridge_deliveries',1)
    wait(lambda:len(buffered(database,'original'))==len(buffered(database,'path'))==len(buffered(database,'fixed'))==1)
    assert json.loads(buffered(database,'original')[0])['id']==eid
    assert json.loads(buffered(database,'path')[0])=={'order':42} and json.loads(buffered(database,'fixed')[0])=={'fixed':True}
    targets[3]['InputTransformer']['InputTemplate']='{"changed":true}'
    assert events.put_targets(Rule='orders',Targets=[targets[3]])['FailedEntryCount']==0
    events.remove_targets(Rule='orders',Ids=[t['Id'] for t in targets]);events.delete_rule(Name='orders')
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER fail_fanout');db.execute('UPDATE eventbridge_deliveries SET available=0')
    start(emulator);wait(lambda:len(buffered(database,'mapped'))==1)
    assert json.loads(buffered(database,'mapped')[0])=={'order':42,'snapshot':1}
    for name in ['original','path','fixed','mapped']:update(firehose,name=name,BufferingHints={'IntervalInSeconds':0})
    wait(lambda:bool(output(s3,'mapped')));assert json.loads(output(s3,'mapped'))=={'order':42,'snapshot':1}
    wait_sql(database,'SELECT count(*) FROM eventbridge_deliveries',0)


@pytest.mark.parametrize('origin',['sns','eventbridge'])
def test_fanout_acknowledgement_failure_rolls_back_firehose_buffer_across_restart(emulator,origin):
    process,endpoint,database,_,_,sns,events=setup(emulator)
    table=origin+'_deliveries'
    with sqlite3.connect(database) as db:db.execute(f"CREATE TRIGGER fail_ack BEFORE DELETE ON {table} BEGIN SELECT RAISE(ABORT,'injected fanout acknowledgement failure'); END")
    if origin=='sns':
        topic=sns.create_topic(Name='atomic')['TopicArn'];subscribe(sns,topic,'events',RawMessageDelivery='true');sns.publish(TopicArn=topic,Message='atomic bytes')
    else:
        rule(events);events.put_targets(Rule='orders',Targets=[{'Id':'atomic','Arn':stream_arn('events'),'RoleArn':ROLE,'Input':'"atomic bytes"'}]);event(events)
    log=database.parent/'server.log';wait(lambda:'injected fanout acknowledgement failure' in log.read_text())
    assert buffered(database,'events')==[]
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(database) as db:
        assert db.execute(f'SELECT count(*) FROM {table}').fetchone()[0]==1
        db.execute('DROP TRIGGER fail_ack')
    start(emulator);wait(lambda:len(buffered(database,'events'))==1)
    assert buffered(database,'events')==[b'atomic bytes' if origin=='sns' else b'"atomic bytes"']
    wait_sql(database,f'SELECT count(*) FROM {table}',0)


def test_firehose_failures_reach_sns_and_eventbridge_dead_letters(emulator):
    _,endpoint,database,_,_,sns,events=setup(emulator)
    sqs=client(endpoint,'sqs');url,dlq=queue(sqs,'fanout-failures')
    topic=sns.create_topic(Name='failed')['TopicArn'];subscribe(sns,topic,'missing',RawMessageDelivery='true',RedrivePolicy=json.dumps({'deadLetterTargetArn':dlq}))
    sns.publish(TopicArn=topic,Message='SNS failed')
    # Keep the ordinary retry implementation, shortening only this test's clock wait.
    wait_sql(database,'SELECT attempts>0 FROM sns_deliveries',1)
    with sqlite3.connect(database) as db:db.execute('UPDATE sns_deliveries SET attempts=4,available=0')
    assert messages(sqs,url,wait=5)[0]['Body']=='SNS failed'
    rule_arn=rule(events);events.put_targets(Rule='orders',Targets=[{'Id':'failed','Arn':stream_arn('missing'),'RoleArn':ROLE,'Input':'"transformed"','DeadLetterConfig':{'Arn':dlq}}])
    eid=event(events);message,=messages(sqs,url,wait=5)
    assert json.loads(message['Body'])['id']==eid
    attrs={k:v['StringValue'] for k,v in message['MessageAttributes'].items()}
    assert attrs['ERROR_CODE']=='NO_RESOURCE' and attrs['RULE_ARN']==rule_arn and attrs['TARGET_ARN']==stream_arn('missing')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM sns_deliveries').fetchone()[0]==0
        assert db.execute('SELECT count(*) FROM eventbridge_deliveries').fetchone()[0]==0


def test_missing_firehose_module_preserves_both_sources_without_consuming_retries(emulator):
    reduced=os.environ.get('AWS_MOCK_FANOUT_NO_FIREHOSE_BINARY')
    if not reduced:pytest.skip('Set AWS_MOCK_FANOUT_NO_FIREHOSE_BINARY')
    process,endpoint,database,_,_,sns,events=setup(emulator)
    topic=sns.create_topic(Name='modular')['TopicArn'];subscribe(sns,topic,'events',RawMessageDelivery='true')
    rule(events);events.put_targets(Rule='orders',Targets=[{'Id':'modular','Arn':stream_arn('events'),'RoleArn':ROLE,'Input':'"event"'}])
    process.kill();process.wait(timeout=15);process,_,_=emulator(executable=reduced)
    sns.publish(TopicArn=topic,Message='sns');event(events)
    for table in ['sns_deliveries','eventbridge_deliveries']:
        wait_sql(database,f"SELECT last_error LIKE '%ServiceDisabled%' FROM {table}",1)
        with sqlite3.connect(database) as db:assert db.execute(f'SELECT attempts FROM {table}').fetchone()[0]==0
    assert buffered(database,'events')==[]
    process.kill();process.wait(timeout=15);start(emulator)
    wait(lambda:sorted(buffered(database,'events'))==[b'"event"',b'sns'])
