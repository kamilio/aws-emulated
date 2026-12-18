import datetime as dt
import json
import os
import sqlite3
import time

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError
from test_sns import client as service, queue, messages


def client(endpoint, account='test', region='us-east-1'):
    return boto3.client('events',endpoint_url=endpoint,region_name=region,aws_access_key_id=account,aws_secret_access_key='test',config=Config(retries={'max_attempts':0},parameter_validation=False))


def rule(api, name='orders', bus='default', pattern=None, **kwargs):
    return api.put_rule(Name=name,EventBusName=bus,EventPattern=json.dumps(pattern or {'source':['application']}),**kwargs)['RuleArn']


def event(api, bus='default', detail=None, **changes):
    entry=dict(Source='application',DetailType='OrderCreated',Detail=json.dumps(detail or {'order':42}),EventBusName=bus)
    entry.update(changes)
    result=api.put_events(Entries=[entry])
    assert result['FailedEntryCount']==0,result
    return result['Entries'][0]['EventId']


def pending(state_file, predicate=lambda rows: rows):
    deadline=time.monotonic()+5
    while time.monotonic()<deadline:
        with sqlite3.connect(state_file) as db:
            rows=db.execute('SELECT id,attempts,last_error,terminal_error FROM eventbridge_deliveries ORDER BY id').fetchall()
        if predicate(rows):return rows
        time.sleep(.05)
    raise AssertionError(rows)


def test_buses_rules_tags_policy_pagination_scope_and_restart(emulator):
    process,endpoint,_=emulator();api=client(endpoint)
    assert [b['Name'] for b in api.list_event_buses()['EventBuses']]==['default']
    arn=api.create_event_bus(Name='custom',Description='initial',Tags=[{'Key':'Owner','Value':'team'}])['EventBusArn']
    with pytest.raises(ClientError,match='ResourceAlreadyExistsException'):api.create_event_bus(Name='custom')
    api.update_event_bus(Name=arn,Description='updated')
    api.tag_resource(ResourceARN=arn,Tags=[{'Key':'Environment','Value':'dev'}])
    api.untag_resource(ResourceARN=arn,TagKeys=['Owner'])
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags']==[{'Key':'Environment','Value':'dev'}]
    rule_arn=rule(api,'a',arn,Tags=[{'Key':'Owner','Value':'original'}])
    rule(api,'a',arn,Tags=[{'Key':'Owner','Value':'ignored'}])
    assert api.list_tags_for_resource(ResourceARN=rule_arn)['Tags']==[{'Key':'Owner','Value':'original'}]
    for name in ['b','c']:rule(api,name,arn)
    pages=list(api.get_paginator('list_rules').paginate(EventBusName='custom',PaginationConfig={'PageSize':1}))
    assert [r['Name'] for p in pages for r in p['Rules']]==['a','b','c']
    with pytest.raises(ClientError):api.list_rules(NextToken=pages[0]['NextToken'])
    api.disable_rule(Name='a',EventBusName=arn)
    assert api.describe_rule(Name='a',EventBusName=arn)['State']=='DISABLED'
    api.enable_rule(Name='a',EventBusName=arn)
    api.put_permission(EventBusName='custom',StatementId='local',Principal='123456789012',Action='events:PutEvents')
    policy=json.loads(api.describe_event_bus(Name=arn)['Policy'])
    assert policy['Statement'][0]['Principal']['AWS']=='arn:aws:iam::123456789012:root'
    process.kill();process.wait(timeout=10);emulator()
    assert api.describe_event_bus(Name=arn)['Description']=='updated'
    assert api.describe_rule(Name='a',EventBusName=arn)['State']=='ENABLED'
    for other in [client(endpoint,account='123456789012'),client(endpoint,region='eu-west-1')]:
        assert other.list_rules()['Rules']==[]
        with pytest.raises(ClientError):other.describe_event_bus(Name=arn)
        with pytest.raises(ClientError):other.list_tags_for_resource(ResourceARN=rule_arn)
    with pytest.raises(ClientError):api.delete_event_bus(Name='custom')
    api.remove_permission(EventBusName=arn,StatementId='local')
    assert 'Policy' not in api.describe_event_bus(Name=arn)
    for name in ['a','b','c']:api.delete_rule(Name=name,EventBusName=arn)
    api.delete_event_bus(Name='custom');api.delete_event_bus(Name='custom')
    with pytest.raises(ClientError):api.delete_event_bus(Name='default')


def test_pattern_operators_arrays_dotted_fields_and_validation(emulator):
    _,endpoint,_=emulator();api=client(endpoint)
    cases=[
      ({'value':['a']},'a',True),({'value':['a']},['b','a'],True),
      ({'value':[None]},None,True),({'value':[True]},True,True),
      ({'value':[300]},300.0,False),({'value':[{'numeric':['>',2,'<=',3]}]},3,True),
      ({'value':[{'numeric':['>',2]}]},'3',False),
      ({'value':[{'prefix':{'equals-ignore-case':'App'}}]},'application',True),
      ({'value':[{'suffix':'end'}]},'weekend',True),
      ({'value':[{'equals-ignore-case':'READY'}]},'ready',True),
      ({'value':[{'wildcard':'foo*bar'}]},'foo\nbar',True),
      ({'value':[{'wildcard':r'foo\*bar'}]},'foo*bar',True),
      ({'value':[{'anything-but':{'wildcard':['bad*','*wrong']}}]},'good',True),
      ({'value':[{'anything-but':['bad','wrong']}]},'bad',False),
      ({'value':[{'cidr':'10.0.0.0/8'}]},'10.2.3.4',True),
      ({'value':[{'exists':True}]},None,True),({'value':[{'exists':True}]},{'child':1},False),
      ({'value':[{'exists':False}]},[],True),
    ]
    for pattern,value,expected in cases:
        result=api.test_event_pattern(EventPattern=json.dumps({'detail':pattern}),Event=json.dumps({'detail':{'value':value}}))['Result']
        assert result==expected,(pattern,value,result)
    for pattern,event_value in [
        ({'detail':{'state':{'status':['running']}}},{'detail':{'state.status':'running'}}),
        ({'detail.state.status':['running']},{'detail':{'state':{'status':'running'}}}),
        ({'$or':[{'source':['a']},{'source':['b']}],'detail':{'gone':[{'exists':False}]}},{'source':'b','detail':{}}),
    ]:assert api.test_event_pattern(EventPattern=json.dumps(pattern),Event=json.dumps(event_value))['Result']
    for pattern in ['{','[]','{"detail":[]}','{"detail":{"n":[{"numeric":[">",3,4]}]}}','{"detail":{"n":[{"wildcard":"a**b"}]}}']:
        with pytest.raises(ClientError,match='InvalidEventPatternException'):api.test_event_pattern(EventPattern=pattern,Event='{}')


@pytest.mark.parametrize('operand,expected', [
    ({'prefix': ''}, {'empty', 'text', 'blank', 'upper'}),
    ({'suffix': ''}, {'empty', 'text', 'blank', 'upper'}),
    ({'prefix': {'equals-ignore-case': ''}}, {'empty', 'text', 'blank', 'upper'}),
    ({'suffix': {'equals-ignore-case': ''}}, {'empty', 'text', 'blank', 'upper'}),
    ({'equals-ignore-case': ''}, {'empty'}),
    ({'wildcard': ''}, {'empty'}),
])
def test_empty_string_operands_match_the_same_events_in_preview_and_sqs_delivery(emulator, operand, expected):
    _, endpoint, _ = emulator()
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    api.create_event_bus(Name='empty-operands')
    pattern = {'source': ['application'], 'detail': {'value': [operand]}}
    rule(api, bus='empty-operands', pattern=pattern)
    url, arn = queue(sqs, 'matched')
    api.put_targets(Rule='orders', EventBusName='empty-operands', Targets=[{'Id': 'queue', 'Arn': arn}])
    control_url, control_arn = queue(sqs, 'control')
    rule(api, name='control', bus='empty-operands')
    api.put_targets(Rule='control', EventBusName='empty-operands', Targets=[{'Id': 'queue', 'Arn': control_arn}])
    values = {'empty': '', 'text': 'word', 'blank': ' ', 'upper': 'WORD', 'number': 1, 'null': None, 'boolean': True}
    details = [{'case': name, 'value': value} for name, value in values.items()] + [{'case': 'absent'}]
    for detail in details:
        preview = api.test_event_pattern(EventPattern=json.dumps(pattern), Event=json.dumps({'source': 'application', 'detail': detail}))
        assert preview['Result'] == (detail['case'] in expected), detail
    response = api.put_events(Entries=[{'Source': 'application', 'DetailType': 'EmptyOperands',
        'Detail': json.dumps(detail), 'EventBusName': 'empty-operands'} for detail in details])
    assert response['FailedEntryCount'] == 0
    control = messages(sqs, control_url, count=len(details), wait=5)
    assert {json.loads(message['Body'])['detail']['case'] for message in control} == set(values) | {'absent'}
    received = messages(sqs, url, count=len(expected), wait=5)
    assert {json.loads(message['Body'])['detail']['case'] for message in received} == expected
    assert len(received) == len(expected)
    assert not messages(sqs, url, wait=1)


@pytest.mark.parametrize('fifo',[False,True])
def test_real_sqs_delivery_event_shape_target_changes_and_fifo(emulator,fifo):
    process,endpoint,_=emulator();api,sqs=client(endpoint),service(endpoint,'sqs')
    api.create_event_bus(Name='custom');rule_arn=rule(api,bus='custom')
    url,arn=queue(sqs,'orders.fifo' if fifo else 'orders')
    params={}
    if fifo:
        sqs.set_queue_attributes(QueueUrl=url,Attributes={'ContentBasedDeduplication':'true'})
        params={'SqsParameters':{'MessageGroupId':'orders'}}
    assert api.put_targets(Rule='orders',EventBusName='custom',Targets=[{'Id':'queue','Arn':arn,**params}])['FailedEntryCount']==0
    assert api.list_rule_names_by_target(EventBusName='custom',TargetArn=arn)['RuleNames']==['orders']
    stamp=dt.datetime(2026,1,1,tzinfo=dt.timezone.utc)
    eid=event(api,bus='custom',Time=stamp,Resources=['arn:example:order'])
    received=messages(sqs,url,wait=5);assert len(received)==1
    body=json.loads(received[0]['Body'])
    assert body=={'version':'0','id':eid,'detail-type':'OrderCreated','source':'application','account':'000000000000','region':'us-east-1','time':'2026-01-01T00:00:00Z','resources':['arn:example:order'],'detail':{'order':42}}
    if fifo:assert received[0]['Attributes']['MessageGroupId']=='orders'
    api.disable_rule(Name='orders',EventBusName='custom');event(api,bus='custom')
    assert messages(sqs,url,wait=1)==[]
    api.enable_rule(Name='orders',EventBusName='custom')
    api.put_targets(Rule='orders',EventBusName='custom',Targets=[{'Id':'queue','Arn':arn,'InputPath':'$.detail',**params}])
    event(api,bus='custom',detail={'order':43});assert json.loads(messages(sqs,url,wait=5)[0]['Body'])=={'order':43}
    process.kill();process.wait(timeout=10);emulator()
    assert messages(sqs,url,wait=1)==[]
    with pytest.raises(ClientError):api.delete_rule(Name='orders',EventBusName='custom',Force=True)
    api.remove_targets(Rule='orders',EventBusName='custom',Ids=['queue']);api.delete_rule(Name='orders',EventBusName='custom')


def test_sns_delivery_input_transformer_and_partial_target_failures(emulator):
    _,endpoint,_=emulator();api,sns,sqs=client(endpoint),service(endpoint,'sns'),service(endpoint,'sqs')
    rule_arn=rule(api);topic=sns.create_topic(Name='events')['TopicArn'];url,qarn=queue(sqs,'events')
    sns.set_topic_attributes(TopicArn=topic,AttributeName='Policy',AttributeValue=json.dumps({'Statement':[{'Effect':'Allow','Principal':{'Service':'events.amazonaws.com'},'Action':'sns:Publish','Resource':topic}]}))
    sns.subscribe(TopicArn=topic,Protocol='sqs',Endpoint=qarn)
    transform={'InputPathsMap':{'id':'$.detail.order','details':'$.detail','source':'$.source'},
        'InputTemplate':'{"order":<id>,"details":<details>,"text":"from <source>","rule":<aws.events.rule-arn>}'}
    result=api.put_targets(Rule='orders',Targets=[{'Id':'topic','Arn':topic,'InputTransformer':transform},{'Id':'unsupported','Arn':'arn:aws:ecs:us-east-1:000000000000:cluster/test'}])
    assert result['FailedEntryCount']==1 and result['FailedEntries'][0]['TargetId']=='unsupported'
    event(api,detail={'order':42,'text':'quoted " content'})
    received=messages(sqs,url,wait=5);payload=json.loads(json.loads(received[0]['Body'])['Message'])
    assert payload=={'order':42,'details':{'order':42,'text':'quoted " content'},'text':'from application','rule':rule_arn}
    result=api.put_targets(Rule='orders',Targets=[{'Id':'topic','Arn':topic,'Input':'{}','InputPath':'$.detail'}])
    assert result['FailedEntryCount']==1
    assert api.list_targets_by_rule(Rule='orders')['Targets'][0]['InputTransformer']==transform


def test_put_events_partial_failures_and_nonexistent_bus(emulator):
    _,endpoint,_=emulator();api=client(endpoint)
    base={'Source':'application','DetailType':'Test','Detail':'{}'}
    result=api.put_events(Entries=[base,dict(base,Detail='{'),dict(base,Source='aws.ec2'),dict(base,EventBusName='missing'),{'Source':'application'}])
    assert result['FailedEntryCount']==3
    assert 'EventId' in result['Entries'][0] and 'EventId' in result['Entries'][3]
    assert result['Entries'][1]['ErrorCode']=='MalformedDetail'
    assert result['Entries'][2]['ErrorCode']=='NotAuthorizedForSourceException'
    assert result['Entries'][4]['ErrorCode']=='InvalidArgument'
    with pytest.raises(ClientError):api.put_events(Entries=[dict(base,Detail=json.dumps({'value':'x'*(1024*1024)}))])


def test_pending_snapshot_retry_restart_and_rule_deletion(emulator):
    process,endpoint,state_file=emulator();api,sqs=client(endpoint),service(endpoint,'sqs');rule(api)
    url,arn=queue(sqs,'temporarily-failing')
    with sqlite3.connect(state_file) as db:db.execute("CREATE TRIGGER transient_send BEFORE INSERT ON messages BEGIN SELECT RAISE(ABORT,'temporary delivery error'); END")
    api.put_targets(Rule='orders',Targets=[{'Id':'later','Arn':arn,'Input':'{"snapshot":1}'}])
    event(api);pending(state_file,lambda rows:rows and rows[0][1]>0)
    api.put_targets(Rule='orders',Targets=[{'Id':'later','Arn':arn,'Input':'{"snapshot":2}'}])
    api.remove_targets(Rule='orders',Ids=['later']);api.delete_rule(Name='orders')
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(state_file) as db:
        db.execute('DROP TRIGGER transient_send')
        db.execute('UPDATE eventbridge_deliveries SET available=?',(time.time()+1,))
    emulator()
    assert json.loads(messages(sqs,url,wait=5)[0]['Body'])=={'snapshot':1}
    assert messages(sqs,url,wait=1)==[]


def test_exhausted_retry_dead_letters_keep_original_event_and_reason(emulator):
    _,endpoint,state_file=emulator();api,sqs=client(endpoint),service(endpoint,'sqs');rule_arn=rule(api)
    url,dlq=queue(sqs,'dead-letters');target='arn:aws:sqs:us-east-1:000000000000:missing'
    api.put_targets(Rule='orders',Targets=[{'Id':'missing','Arn':target,'Input':'{"transformed":true}',
        'RetryPolicy':{'MaximumRetryAttempts':0},'DeadLetterConfig':{'Arn':dlq}}])
    eid=event(api);received=messages(sqs,url,wait=5);assert len(received)==1
    assert json.loads(received[0]['Body'])['id']==eid
    attrs={k:v['StringValue'] for k,v in received[0]['MessageAttributes'].items()}
    assert attrs['RULE_ARN']==rule_arn and attrs['TARGET_ARN']==target
    assert attrs['ERROR_CODE']=='NO_RESOURCE'
    assert attrs['RETRY_ATTEMPTS']=='0' and attrs['EXHAUSTED_RETRY_CONDITION']=='MaximumRetryAttempts'
    with sqlite3.connect(state_file) as db:assert db.execute('SELECT count(*) FROM eventbridge_deliveries').fetchone()[0]==0


def test_target_insertion_and_delivery_acknowledgement_roll_back_together(emulator):
    process,endpoint,state_file=emulator();api,sqs=client(endpoint),service(endpoint,'sqs');rule(api)
    url,arn=queue(sqs,'atomic-events');api.put_targets(Rule='orders',Targets=[{'Id':'queue','Arn':arn}])
    with sqlite3.connect(state_file) as db:db.execute("CREATE TRIGGER fail_event_ack BEFORE DELETE ON eventbridge_deliveries BEGIN SELECT RAISE(ABORT,'injected event acknowledgement failure'); END")
    eid=event(api)
    log=state_file.parent/'server.log';deadline=time.monotonic()+5
    while 'injected event acknowledgement failure' not in log.read_text() and time.monotonic()<deadline:time.sleep(.05)
    assert 'injected event acknowledgement failure' in log.read_text()
    assert messages(sqs,url,wait=1)==[]
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(state_file) as db:
        assert db.execute('SELECT count(*) FROM eventbridge_deliveries').fetchone()[0]==1
        assert db.execute('SELECT count(*) FROM messages').fetchone()[0]==0
        db.execute('DROP TRIGGER fail_event_ack')
    emulator();assert json.loads(messages(sqs,url,wait=5)[0]['Body'])['id']==eid
    assert messages(sqs,url,wait=1)==[]


def test_eventbridge_only_build_preserves_pending_targets_and_other_modules(emulator):
    binary=os.environ.get('AWS_MOCK_EVENTBRIDGE_ONLY_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_EVENTBRIDGE_ONLY_BINARY')
    process,endpoint,state_file=emulator();api,sqs=client(endpoint),service(endpoint,'sqs')
    url,arn=queue(sqs,'module-events');process.terminate();process.wait(timeout=15)
    process,_,_=emulator(executable=binary)
    import requests
    assert requests.get(endpoint+'/health',timeout=5).json()['services']=={'events':'running'}
    rule(api);api.put_targets(Rule='orders',Targets=[{'Id':'queue','Arn':arn}]);eid=event(api)
    pending(state_file,lambda rows:rows and rows[0][2] and 'ServiceDisabled' in rows[0][2])
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=binary)
    assert api.describe_rule(Name='orders')['State']=='ENABLED'
    process.terminate();process.wait(timeout=15);emulator()
    assert json.loads(messages(sqs,url,wait=5)[0]['Body'])['id']==eid
    assert messages(sqs,url,wait=1)==[]


def test_failed_dead_letter_retains_terminal_state_after_restart(emulator):
    process,endpoint,state_file=emulator();api,sqs=client(endpoint),service(endpoint,'sqs');rule(api)
    target='arn:aws:sqs:us-east-1:000000000000:late-target'
    dlq='arn:aws:sqs:us-east-1:000000000000:late-dead-letter'
    api.put_targets(Rule='orders',Targets=[{'Id':'late','Arn':target,'DeadLetterConfig':{'Arn':dlq}}])
    eid=event(api);pending(state_file,lambda rows:rows and rows[0][3])
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(state_file) as db:db.execute('UPDATE eventbridge_deliveries SET available=?',(time.time()+3,))
    emulator();target_url,_=queue(sqs,'late-target');dlq_url,_=queue(sqs,'late-dead-letter')
    result=messages(sqs,dlq_url,wait=5);assert len(result)==1 and json.loads(result[0]['Body'])['id']==eid
    assert messages(sqs,target_url,wait=1)==[]


def test_expired_pending_event_goes_to_dead_letter_without_invoking_target(emulator):
    process,endpoint,state_file=emulator();api,sqs=client(endpoint),service(endpoint,'sqs');rule(api)
    url,arn=queue(sqs,'age-target');dlq_url,dlq=queue(sqs,'age-dead')
    api.put_targets(Rule='orders',Targets=[{'Id':'old','Arn':arn,'RetryPolicy':{'MaximumEventAgeInSeconds':60},'DeadLetterConfig':{'Arn':dlq}}])
    # Fail the first handoff transiently so the event is definitely still pending.
    with sqlite3.connect(state_file) as db:db.execute("CREATE TRIGGER transient_age BEFORE INSERT ON messages BEGIN SELECT RAISE(ABORT,'temporary handoff failure'); END")
    eid=event(api);pending(state_file,lambda rows:rows and rows[0][1]>0)
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(state_file) as db:
        db.execute('DROP TRIGGER transient_age')
        db.execute('UPDATE eventbridge_deliveries SET created=?,available=0',(time.time()-61,))
    emulator();received=messages(sqs,dlq_url,wait=5);assert len(received)==1
    assert json.loads(received[0]['Body'])['id']==eid
    assert received[0]['MessageAttributes']['EXHAUSTED_RETRY_CONDITION']['StringValue']=='MaximumEventAgeInSeconds'
    assert messages(sqs,url,wait=1)==[]


def test_eventbridge_only_fresh_database_has_only_eventbridge_tables(emulator):
    binary=os.environ.get('AWS_MOCK_EVENTBRIDGE_ONLY_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_EVENTBRIDGE_ONLY_BINARY')
    _,endpoint,state_file=emulator(executable=binary)
    client(endpoint).create_event_bus(Name='standalone')
    with sqlite3.connect(state_file) as db:
        tables={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert tables=={'eventbridge_connections','eventbridge_api_destinations','eventbridge_xray_receipts','eventbridge_endpoints','eventbridge_partner_sources','eventbridge_archives','eventbridge_archived_events','eventbridge_replays','eventbridge_buses','eventbridge_rules','eventbridge_targets','eventbridge_deliveries','eventbridge_schedules','eventbridge_v2_rules','discovered_credentials','sqlite_sequence'}
