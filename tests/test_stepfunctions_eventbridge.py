import json
import os
import sqlite3
import time

import pytest

from test_stepfunctions import client, machine, start, finished, ROLE
from test_stepfunctions_express import stored
from test_eventbridge import client as events, rule, event, pending
from test_sns import client as service, queue, messages


def executions(api, arn, count=1):
    deadline = time.monotonic()+5
    while time.monotonic()<deadline:
        rows = api.list_executions(stateMachineArn=arn)['executions']
        if len(rows)>=count: return rows
        time.sleep(.05)
    raise AssertionError(rows)


def status_target(ev, sqs, name='status', pattern=None):
    url, arn = queue(sqs, name)
    rule(ev, name, pattern=pattern or {'source': ['aws.states']})
    assert ev.put_targets(Rule=name, Targets=[{'Id': 'queue', 'Arn': arn}])['FailedEntryCount'] == 0
    return url


def status_events(sqs, url, count, timeout=10):
    result=[]; deadline=time.monotonic()+timeout
    while len(result)<count and time.monotonic()<deadline:
        result.extend(json.loads(message['Body']) for message in messages(sqs, url, wait=1))
    assert len(result)==count, result
    return result


def event_target_role(endpoint, *machines):
    iam = service(endpoint, 'iam')
    role = iam.create_role(RoleName='events', AssumeRolePolicyDocument=json.dumps({
        'Version': '2012-10-17', 'Statement': [{'Effect': 'Allow', 'Action': 'sts:AssumeRole',
        'Principal': {'Service': 'events.amazonaws.com'}}]}))['Role']['Arn']
    iam.put_role_policy(RoleName='events', PolicyName='start', PolicyDocument=json.dumps({
        'Version': '2012-10-17', 'Statement': [{'Effect': 'Allow', 'Action': 'states:StartExecution',
        'Resource': list(machines)}]}))
    return role


def test_eventbridge_targets_start_standard_and_express_versions_with_transformed_input(emulator):
    _, endpoint, database=emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_EVENTS_BINARY'))
    api, ev=client(endpoint),events(endpoint)
    standard=machine(api, name='standard')['stateMachineArn']
    created=machine(api, name='express', type='EXPRESS', publish=True)
    express,version=created['stateMachineArn'],created['stateMachineVersionArn']
    alias=api.create_state_machine_alias(name='live',routingConfiguration=[{'stateMachineVersionArn':version,'weight':100}])['stateMachineAliasArn']
    rule(ev)
    role = event_target_role(endpoint, standard, express, alias)
    targets=[{'Id':'standard','Arn':standard,'RoleArn':role,'InputPath':'$.detail'},
        {'Id':'express','Arn':alias,'RoleArn':role,'InputTransformer':{'InputPathsMap':{'order':'$.detail.order'},'InputTemplate':'{"order":<order>,"source":"event"}'}}]
    assert ev.put_targets(Rule='orders',Targets=targets)['FailedEntryCount']==0
    event(ev,detail={'order':42})
    row=executions(api,standard)[0]
    assert json.loads(finished(api,row['executionArn'])['output'])=={'order':42}
    deadline=time.monotonic()+5
    while time.monotonic()<deadline:
        with sqlite3.connect(database) as db: children=db.execute('SELECT arn FROM stepfunctions_executions WHERE machine=?',(express,)).fetchall()
        if children:break
        time.sleep(.05)
    assert len(children)==1
    result=stored(database,children[0][0])
    assert result['status']=='SUCCEEDED' and json.loads(result['output'])=={'order':42,'source':'event'}
    assert result['stateMachineVersionArn']==version and result['stateMachineAliasArn']==alias


def test_status_events_are_scoped_ordered_and_not_repeated_for_idempotent_calls(emulator):
    _, endpoint, _=emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_EVENTS_BINARY'))
    api,ev,sqs=client(endpoint),events(endpoint),service(endpoint,'sqs')
    url=status_target(ev,sqs)
    arn=machine(api,{'Wait':{'Type':'Wait','Seconds':1,'End':True}},publish=True)['stateMachineArn']
    execution=start(api,arn,{'value':1},name='same')
    assert start(api,arn,{'value':1},name='same')==execution
    result=finished(api,execution)
    emitted=status_events(sqs,url,2)
    assert [item['detail']['status'] for item in emitted]==['RUNNING','SUCCEEDED']
    assert len({item['id'] for item in emitted})==2
    for item in emitted:
        assert item['source']=='aws.states' and item['detail-type']=='Step Functions Execution Status Change'
        assert item['account']=='000000000000' and item['region']=='us-east-1' and item['resources']==[execution]
        assert item['detail']['executionArn']==execution and item['detail']['stateMachineArn']==arn
        assert item['detail']['startDate']==round(result['startDate'].timestamp()*1000)
        assert json.loads(item['detail']['input'])=={'value':1} and item['detail']['inputDetails']=={'included':True}
    assert emitted[0]['detail']['stopDate'] is None and emitted[0]['detail']['output'] is None
    assert emitted[1]['detail']['stopDate']==round(result['stopDate'].timestamp()*1000)
    assert json.loads(emitted[1]['detail']['output'])=={'value':1}
    api.stop_execution(executionArn=execution)
    express=machine(api,name='express',type='EXPRESS')['stateMachineArn']
    start(api,express)
    assert messages(sqs,url,wait=1)==[]


def test_failed_aborted_and_timed_out_events_include_failure_details(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_EVENTS_BINARY'))
    api,ev,sqs=client(endpoint),events(endpoint),service(endpoint,'sqs')
    url=status_target(ev,sqs,pattern={'source':['aws.states'],'detail':{'status':['FAILED','ABORTED','TIMED_OUT']}})
    failed=machine(api,{'Fail':{'Type':'Fail','Error':'Rejected','Cause':'bad order'}},name='failed')['stateMachineArn']
    failed_execution=start(api,failed);finished(api,failed_execution,'FAILED')
    waiting=machine(api,{'Wait':{'Type':'Wait','Seconds':60,'End':True}},name='waiting')['stateMachineArn']
    aborted=start(api,waiting);api.stop_execution(executionArn=aborted,error='Cancelled',cause='user stopped');api.stop_execution(executionArn=aborted)
    definition={'StartAt':'Wait','TimeoutSeconds':1,'States':{'Wait':{'Type':'Wait','Seconds':60,'End':True}}}
    timed=api.create_state_machine(name='timed',definition=json.dumps(definition),roleArn=ROLE)['stateMachineArn']
    timed_execution=start(api,timed);finished(api,timed_execution,'TIMED_OUT')
    received={item['detail']['status']:item['detail'] for item in status_events(sqs,url,3)}
    assert received['FAILED']['error']=='Rejected' and received['FAILED']['cause']=='bad order'
    assert received['ABORTED']['error']=='Cancelled' and received['ABORTED']['cause']=='user stopped'
    assert received['TIMED_OUT']['error']=='States.Timeout'
    assert all(item['output'] is None for item in received.values())


def test_status_payload_limits_use_escaped_bytes_and_output_priority(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_EVENTS_BINARY'))
    api,ev,sqs=client(endpoint),events(endpoint),service(endpoint,'sqs')
    url=status_target(ev,sqs)
    arn=machine(api)['stateMachineArn']
    for value, included_input, included_output in [('x'*140000,False,True),('x'*255000,False,False),('"'*70000,False,False)]:
        execution=start(api,arn,value);result=finished(api,execution)
        changes=status_events(sqs,url,2)
        assert len(json.dumps(changes[1],ensure_ascii=False).encode())<256*1024
        detail=changes[1]['detail']
        assert detail['inputDetails']['included']==included_input
        assert detail['outputDetails']['included']==included_output
        if included_output:assert json.loads(detail['output'])==value
        else:assert detail.get('output') is None
        if not included_input:assert detail.get('input') is None
        assert json.loads(result['input'])==json.loads(result['output'])==value


def test_target_validation_dead_letters_and_delivery_checkpoint_rollback(emulator):
    process,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_EVENTS_BINARY'))
    api,ev,sqs=client(endpoint),events(endpoint),service(endpoint,'sqs')
    arn=machine(api)['stateMachineArn']
    rule(ev)
    role = event_target_role(endpoint, arn, arn+'-missing')
    for target in [{'Id':'no-role','Arn':arn},{'Id':'foreign','Arn':arn.replace('us-east-1','us-west-2'),'RoleArn':role}]:
        assert ev.put_targets(Rule='orders',Targets=[target])['FailedEntryCount']==1
    url,qarn=queue(sqs,'dead-letter')
    missing={'Id':'missing','Arn':arn+'-missing','RoleArn':role,'DeadLetterConfig':{'Arn':qarn}}
    assert ev.put_targets(Rule='orders',Targets=[missing])['FailedEntryCount']==0
    event_id=event(ev)
    record=messages(sqs,url,wait=5)[0]
    assert json.loads(record['Body'])['id']==event_id
    assert record['MessageAttributes']['ERROR_CODE']['StringValue']=='NO_RESOURCE'
    ev.remove_targets(Rule='orders',Ids=['missing'])
    assert ev.put_targets(Rule='orders',Targets=[{'Id':'work','Arn':arn,'RoleArn':role}])['FailedEntryCount']==0
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_event_ack BEFORE DELETE ON eventbridge_deliveries BEGIN SELECT RAISE(ABORT,'injected acknowledgement failure'); END")
    event(ev);time.sleep(.3)
    assert api.list_executions(stateMachineArn=arn)['executions']==[]
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_event_ack')
    emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_EVENTS_BINARY'))
    row=executions(api,arn)[0];finished(api,row['executionArn'])
    time.sleep(.3)
    assert len(api.list_executions(stateMachineArn=arn)['executions'])==1


def test_status_outbox_checkpoint_is_atomic_and_survives_restart(emulator):
    process,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_EVENTS_BINARY'))
    api,ev,sqs=client(endpoint),events(endpoint),service(endpoint,'sqs')
    url=status_target(ev,sqs)
    arn=machine(api)['stateMachineArn']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_status_ack BEFORE DELETE ON stepfunctions_events BEGIN SELECT RAISE(ABORT,'injected status acknowledgement failure'); END")
    execution=start(api,arn);finished(api,execution)
    time.sleep(.3)
    assert messages(sqs,url,wait=1)==[]
    with sqlite3.connect(database) as db:
        events_before=[json.loads(row[0]) for row in db.execute('SELECT document FROM stepfunctions_events ORDER BY id')]
    assert len(events_before)==2
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_status_ack')
    emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_EVENTS_BINARY'))
    received=status_events(sqs,url,2)
    assert received==events_before
    assert messages(sqs,url,wait=1)==[]


def test_status_events_survive_running_with_eventbridge_removed(emulator):
    binary=os.environ.get('AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    process,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_EVENTS_BINARY'))
    api,ev,sqs=client(endpoint),events(endpoint),service(endpoint,'sqs')
    url=status_target(ev,sqs)
    arn=machine(api)['stateMachineArn']
    process.kill();process.wait(timeout=10)
    process,_,_=emulator(executable=binary)
    execution=start(api,arn,{'saved':True});finished(api,execution)
    with sqlite3.connect(database) as db:
        saved=[json.loads(row[0]) for row in db.execute('SELECT document FROM stepfunctions_events ORDER BY id')]
    assert len(saved)==2
    api.delete_state_machine(stateMachineArn=arn)
    process.kill();process.wait(timeout=10);emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_EVENTS_BINARY'))
    received=status_events(sqs,url,2)
    assert received==saved and json.loads(received[-1]['detail']['output'])=={'saved':True}


def test_incoming_events_wait_for_stepfunctions_module_without_spending_retries(emulator):
    binary=os.environ.get('AWS_MOCK_EVENTBRIDGE_ONLY_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_EVENTBRIDGE_ONLY_BINARY')
    process,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_EVENTS_BINARY'))
    api,ev=client(endpoint),events(endpoint)
    arn=machine(api)['stateMachineArn'];rule(ev)
    role = event_target_role(endpoint, arn)
    assert ev.put_targets(Rule='orders',Targets=[{'Id':'work','Arn':arn,'RoleArn':role}])['FailedEntryCount']==0
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=binary)
    event(ev,detail={'saved':True})
    rows=pending(database,lambda rows:bool(rows and rows[0][2]))
    assert rows[0][1]==0 and 'ServiceDisabled' in rows[0][2]
    process.kill();process.wait(timeout=10);emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_EVENTS_BINARY'))
    row=executions(api,arn)[0]
    assert json.loads(finished(api,row['executionArn'])['output'])['detail']=={'saved':True}


def test_status_events_stay_in_execution_account_region_and_default_bus(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_EVENTS_BINARY'))
    api,ev,sqs=client(endpoint),events(endpoint),service(endpoint,'sqs')
    local=status_target(ev,sqs,'local')
    ev.create_event_bus(Name='custom');rule(ev,'custom',bus='custom',pattern={'source':['aws.states']})
    custom,qarn=queue(sqs,'custom')
    assert ev.put_targets(Rule='custom',EventBusName='custom',Targets=[{'Id':'queue','Arn':qarn}])['FailedEntryCount']==0
    foreign=[]
    for index,(account,region) in enumerate([('123456789012','us-east-1'),('test','us-west-2')]):
        other_ev,other_sqs=events(endpoint,account=account,region=region),service(endpoint,'sqs',account=account,region=region)
        foreign.append((other_sqs,status_target(other_ev,other_sqs,'foreign-'+str(index))))
    arn=machine(api)['stateMachineArn'];finished(api,start(api,arn))
    status_events(sqs,local,2)
    assert messages(sqs,custom,wait=1)==[]
    for other_sqs,url in foreign:assert messages(other_sqs,url,wait=1)==[]


def test_execution_and_status_outbox_write_commit_together(emulator):
    from botocore.exceptions import ClientError
    process,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_EVENTS_BINARY'))
    api,ev,sqs=client(endpoint),events(endpoint),service(endpoint,'sqs')
    url=status_target(ev,sqs)
    arn=machine(api)['stateMachineArn']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_status_insert BEFORE INSERT ON stepfunctions_events BEGIN SELECT RAISE(ABORT,'injected status write failure'); END")
    with pytest.raises(ClientError):start(api,arn,name='retryable')
    assert api.list_executions(stateMachineArn=arn)['executions']==[]
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM stepfunctions_history').fetchone()[0]==0
        db.execute('DROP TRIGGER fail_status_insert')
    execution=start(api,arn,name='retryable');finished(api,execution)
    assert [value['detail']['status'] for value in status_events(sqs,url,2)]==['RUNNING','SUCCEEDED']


def test_nested_cancellation_emits_one_status_change_for_each_standard_execution(emulator):
    from test_stepfunctions import wait_for_history
    from test_stepfunctions_nested import nested
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_EVENTS_BINARY'))
    api,ev,sqs=client(endpoint),events(endpoint),service(endpoint,'sqs')
    url=status_target(ev,sqs,pattern={'source':['aws.states'],'detail':{'status':['ABORTED']}})
    leaf=machine(api,{'Wait':{'Type':'Wait','Seconds':60,'End':True}},name='leaf')['stateMachineArn']
    child=machine(api,{'Child':nested(leaf)},name='child')['stateMachineArn']
    parent=machine(api,{'Child':nested(child)},name='parent')['stateMachineArn']
    execution=start(api,parent)
    leaf_execution=executions(api,leaf)[0]['executionArn']
    child_execution=executions(api,child)[0]['executionArn']
    wait_for_history(api,leaf_execution,'WaitStateEntered')
    api.stop_execution(executionArn=execution,error='Cancelled')
    changes=status_events(sqs,url,3)
    assert {item['detail']['executionArn'] for item in changes}=={execution,child_execution,leaf_execution}
    assert all(item['detail']['status']=='ABORTED' for item in changes)
    assert messages(sqs,url,wait=1)==[]


def test_optimized_put_events_serializes_detail_and_appends_execution_resources(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_EVENTS_BINARY'))
    api,ev,sqs=client(endpoint),events(endpoint),service(endpoint,'sqs')
    url=status_target(ev,sqs,'published',pattern={'source':['application']})
    resources=['arn:aws:s3:::orders','arn:aws:s3:::invoices']
    entries=[{'Source':'application','DetailType':'Order','Detail':{'order':7,'nested':{'text':'quoted " 界'}},'Resources':resources},
        {'Source':'application','DetailType':'Order','Detail':{'order':8}}]
    arn=machine(api,{'Publish':{'Type':'Task','Resource':'arn:aws:states:::events:putEvents',
        'Parameters':{'Entries':entries},'End':True}})['stateMachineArn']
    execution=start(api,arn)
    result=json.loads(finished(api,execution)['output'])
    assert result['FailedEntryCount']==0 and len(result['Entries'])==2
    received=status_events(sqs,url,2)
    by_id={item['id']:item for item in received}
    for index,entry in enumerate(entries):
        delivered=by_id[result['Entries'][index]['EventId']]
        assert delivered['detail']==entry['Detail']
        assert delivered['source']=='application' and delivered['detail-type']=='Order'
        assert delivered['resources']==entry.get('Resources',[])+[execution,arn]
    assert messages(sqs,url,wait=1)==[]


@pytest.mark.parametrize('retries',[0,1])
def test_optimized_put_events_catches_partial_failure_and_retries_entire_batch(emulator,retries):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_EVENTS_BINARY'))
    api,ev,sqs=client(endpoint),events(endpoint),service(endpoint,'sqs')
    url=status_target(ev,sqs,'published',pattern={'source':['application']})
    resource='arn:aws:s3:::orders'
    entries=[{'Source':'application','DetailType':'Order','Detail':{'order':7},'Resources':[resource]},
        {'Source':'aws.application','DetailType':'Order','Detail':{'order':8}}]
    task={'Type':'Task','Resource':'arn:aws:states:::events:putEvents','Parameters':{'Entries':entries},
        'Retry':[{'ErrorEquals':['EventBridge.FailedEntry'],'IntervalSeconds':1,'MaxAttempts':retries}],
        'Catch':[{'ErrorEquals':['EventBridge.FailedEntry'],'ResultPath':'$.failure','Next':'Caught'}],
        'Next':'UnexpectedSuccess'}
    arn=machine(api,{'Publish':task,'Caught':{'Type':'Pass','End':True},
        'UnexpectedSuccess':{'Type':'Fail','Error':'ExpectedPartialFailure'}})['stateMachineArn']
    execution=start(api,arn,{'preserved':True})
    result=json.loads(finished(api,execution)['output'])
    assert result['preserved'] is True and result['failure']['Error']=='EventBridge.FailedEntry'
    received=status_events(sqs,url,retries+1)
    assert len({item['id'] for item in received})==retries+1
    for item in received:
        assert item['detail']=={'order':7}
        assert item['resources']==[resource,execution,arn]
    assert messages(sqs,url,wait=1)==[]


def test_sdk_put_events_returns_partial_failure_without_injecting_resources(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_EVENTS_BINARY'))
    api,ev,sqs=client(endpoint),events(endpoint),service(endpoint,'sqs')
    url=status_target(ev,sqs,'published',pattern={'source':['application']})
    resources=['arn:aws:s3:::orders']
    entries=[{'Source':'application','DetailType':'Order','Detail':json.dumps({'order':7}),'Resources':resources},
        {'Source':'aws.application','DetailType':'Order','Detail':json.dumps({'order':8})},
        {'Source':'application','DetailType':'Order','Detail':json.dumps({'order':9})}]
    arn=machine(api,{'Publish':{'Type':'Task','Resource':'arn:aws:states:::aws-sdk:eventbridge:putEvents',
        'Parameters':{'Entries':entries},
        'Retry':[{'ErrorEquals':['EventBridge.FailedEntry'],'IntervalSeconds':1,'MaxAttempts':1}],
        'Catch':[{'ErrorEquals':['States.ALL'],'Next':'UnexpectedFailure'}],'End':True},
        'UnexpectedFailure':{'Type':'Fail','Error':'ExpectedPartialResult'}})['stateMachineArn']
    result=json.loads(finished(api,start(api,arn))['output'])
    assert result['FailedEntryCount']==1 and len(result['Entries'])==3
    assert result['Entries'][1]['ErrorCode']=='NotAuthorizedForSourceException'
    assert result['Entries'][1]['ErrorMessage'] and 'EventId' not in result['Entries'][1]
    received=status_events(sqs,url,2)
    by_id={item['id']:item for item in received}
    for index in [0,2]:
        delivered=by_id[result['Entries'][index]['EventId']]
        assert delivered['detail']==json.loads(entries[index]['Detail'])
        assert delivered['resources']==entries[index].get('Resources',[])
    assert messages(sqs,url,wait=1)==[]


def test_sdk_custom_bus_and_optimized_callback_survive_restart(emulator):
    process, endpoint, _ = emulator()
    api, ev, sqs = client(endpoint), events(endpoint), service(endpoint, 'sqs')
    url, target = queue(sqs, 'cleanup')
    sdk = 'arn:aws:states:::aws-sdk:eventbridge:'
    states = {
        'Bus': {'Type': 'Task', 'Resource': sdk + 'createEventBus',
                'Parameters': {'Name': 'cleanup'}, 'Next': 'Route'},
        'Route': {'Type': 'Task', 'Resource': sdk + 'putRule',
                  'Parameters': {'Name': 'jobs', 'EventBusName': 'cleanup',
                                 'EventPattern': json.dumps({'source': ['cleanup']})}, 'Next': 'Target'},
        'Target': {'Type': 'Task', 'Resource': sdk + 'putTargets',
                   'Parameters': {'Rule': 'jobs', 'EventBusName': 'cleanup',
                                  'Targets': [{'Id': 'worker', 'Arn': target}]}, 'Next': 'Dispatch'},
        'Dispatch': {'Type': 'Task', 'Resource': 'arn:aws:states:::events:putEvents.waitForTaskToken',
                     'Parameters': {'Entries': [{'EventBusName': 'cleanup', 'Source': 'cleanup',
                        'DetailType': 'Expired', 'Time.$': '$$.State.EnteredTime',
                        'Detail': {'token.$': '$$.Task.Token', 'batch.$': '$$.Execution.Input.batch'}}]},
                     'HeartbeatSeconds': 30, 'TimeoutSeconds': 60, 'End': True},
    }
    arn = machine(api, states)['stateMachineArn']
    execution = start(api, arn, {'batch': 17})
    item, = status_events(sqs, url, 1)
    assert item['resources'] == [execution, arn]
    assert item['detail']['batch'] == 17
    assert api.describe_execution(executionArn=execution)['status'] == 'RUNNING'
    token = item['detail']['token']
    api.send_task_heartbeat(taskToken=token)
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert ev.describe_rule(Name='jobs', EventBusName='cleanup')['State'] == 'ENABLED'
    api.send_task_success(taskToken=token, output='{"deleted": 17}')
    assert json.loads(finished(api, execution)['output']) == {'deleted': 17}
    assert messages(sqs, url, wait=1) == []


def test_sdk_eventbridge_operation_names(emulator):
    _, endpoint, _ = emulator()
    states = {}
    for op in events(endpoint).meta.service_model.operation_names:
        if op.endswith(('Connection', 'Connections', 'ApiDestination', 'ApiDestinations')):
            continue
        if states:
            states[next(reversed(states))]['Next'] = op
        states[op] = {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:eventbridge:' + op[0].lower() + op[1:]}
    states[next(reversed(states))]['End'] = True
    definition = json.dumps({'StartAt': next(iter(states)), 'States': states})
    result = client(endpoint).validate_state_machine_definition(definition=definition)
    assert result['result'] == 'OK', result


def test_express_publication_and_standard_callback_checkpoint_rollback(emulator):
    from test_scheduler import wait

    _, endpoint, database = emulator()
    api, ev, sqs = client(endpoint), events(endpoint), service(endpoint, 'sqs')
    url = status_target(ev, sqs, 'report', pattern={'source': ['cleanup']})
    task = {'Type': 'Task', 'Resource': 'arn:aws:states:::events:putEvents',
            'Parameters': {'Entries': [{'Source': 'cleanup', 'DetailType': 'Completed',
                                        'Detail': {'removed': 2}}]}, 'End': True}
    arn = machine(api, {'Report': task}, type='EXPRESS')['stateMachineArn']
    result = api.start_sync_execution(stateMachineArn=arn)
    item, = status_events(sqs, url, 1)
    assert item['resources'] == [result['executionArn'], arn]
    assert item['id'] == json.loads(result['output'])['Entries'][0]['EventId']

    task['Resource'] += '.waitForTaskToken'
    task['Parameters']['Entries'][0]['Detail'] = {'token.$': '$$.Task.Token'}
    arn = machine(api, {'Report': task}, name='callback')['stateMachineArn']
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER reject_token BEFORE INSERT ON stepfunctions_callbacks
                      BEGIN SELECT RAISE(ABORT,'reject event callback'); END""")
    execution = start(api, arn)
    wait(lambda: 'reject event callback' in (database.parent / 'server.log').read_text())
    assert messages(sqs, url, wait=1) == []
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_token')
    item, = status_events(sqs, url, 1)
    api.send_task_success(taskToken=item['detail']['token'], output='true')
    assert json.loads(finished(api, execution)['output']) is True
    assert messages(sqs, url, wait=1) == []
