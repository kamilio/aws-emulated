"""Workflow execution logging through the AWS Logs APIs."""
import json
import sqlite3
import time

import pytest
import requests
from botocore.exceptions import ClientError

from test_stepfunctions import client, machine, start, finished, history
from test_logs import client as logs_client
from test_logs_cli import cli


def group(logs,name='workflow-logs'):
    logs.create_log_group(logGroupName=name)
    return logs.describe_log_groups(logGroupNamePrefix=name)['logGroups'][0]['arn']


def config(arn,level='ALL',data=True):
    return {'level':level,'includeExecutionData':data,'destinations':[{'cloudWatchLogsLogGroup':{'logGroupArn':arn}}]}


def read(logs,group,execution=None):
    try: events=[v for page in logs.get_paginator('filter_log_events').paginate(logGroupName=group) for v in page['events']]
    except ClientError as error:
        if error.response['Error']['Code']=='ResourceNotFoundException': return []
        raise
    rows=[json.loads(v['message']) for v in events]
    return [v for v in rows if execution is None or v['execution_arn']==execution]


def logged(logs,group,execution,terminal='ExecutionSucceeded',timeout=15):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        rows=read(logs,group,execution)
        if any(v['type']==terminal for v in rows): return rows
        time.sleep(.05)
    raise AssertionError(rows)


def pending(database):
    with sqlite3.connect(database) as db:
        return db.execute('SELECT execution,attempts,last_error FROM stepfunctions_execution_logs WHERE attempts>0').fetchall()


def until(check):
    deadline=time.monotonic()+15
    while time.monotonic()<deadline:
        value=check()
        if value: return value
        time.sleep(.05)
    raise AssertionError('Workflow log delivery did not settle')


@pytest.mark.parametrize('kind',['STANDARD','EXPRESS'])
def test_default_capture_is_visible_in_cli_without_changing_api_configuration(emulator,kind):
    process,endpoint,database=emulator();api=client(endpoint);logs=logs_client(endpoint)
    created=machine(api,type=kind,publish=True);arn=created['stateMachineArn']
    version=created['stateMachineVersionArn']
    for reference in [arn,version]:
        response=api.describe_state_machine(stateMachineArn=reference)
        assert response['loggingConfiguration']=={'level':'OFF','includeExecutionData':False}
        assert 'defaultLogging' not in response
        raw=requests.post(endpoint,headers={'x-amz-target':'AWSStepFunctions.DescribeStateMachine'},json={'stateMachineArn':reference},timeout=5)
        assert raw.status_code==200 and 'defaultLogging' not in raw.json()
    execution=start(api,version,{'private':'not logged by default'})
    if kind=='STANDARD': finished(api,execution)
    name='/aws/vendedlogs/states/workflow';rows=logged(logs,name,execution)
    assert [v['type'] for v in rows]==['ExecutionStarted','PassStateEntered','PassStateExited','ExecutionSucceeded']
    assert [v['id'] for v in rows]==['1','2','3','4']
    assert [v['previous_event_id'] for v in rows]==['0','1','2','3']
    assert all(v['redrive_count']=='0' and int(v['event_timestamp'])>0 for v in rows)
    assert 'private' not in json.dumps(rows)
    assert 'not logged by default' not in cli(endpoint,'logs','filter-log-events','--log-group-name',name)
    if kind=='EXPRESS':
        with pytest.raises(ClientError,match='InvalidArn|UnsupportedOperation|Express'):
            api.get_execution_history(executionArn=execution)
        with sqlite3.connect(database) as db:
            assert db.execute('SELECT count(*) FROM stepfunctions_history WHERE execution=?',(execution,)).fetchone()==(0,)
    else:
        assert [v['type'] for v in history(api,execution)]==[v['type'] for v in rows]
        assert 'defaultLogging' not in api.describe_state_machine_for_execution(executionArn=execution)
    process.kill();process.wait(timeout=10);emulator()
    assert read(logs,name,execution)==rows
    logs.delete_log_group(logGroupName=name)
    next_execution=start(api,arn)
    if kind=='STANDARD': finished(api,next_execution)
    assert logged(logs,name,next_execution)[-1]['type']=='ExecutionSucceeded'


@pytest.mark.parametrize('kind',['STANDARD','EXPRESS'])
@pytest.mark.parametrize('level,expected',[
    ('ALL',['ExecutionStarted','FailStateEntered','ExecutionFailed']),
    ('ERROR',['FailStateEntered','ExecutionFailed']),('FATAL',['ExecutionFailed']),('OFF',[])])
def test_levels_and_payload_exclusion(emulator,kind,level,expected):
    _,endpoint,_=emulator();api=client(endpoint);logs=logs_client(endpoint)
    destination=group(logs)
    arn=machine(api,{'Fail':{'Type':'Fail','Error':'Rejected','Cause':'bad order 界'}},type=kind,loggingConfiguration=config(destination,level,False))['stateMachineArn']
    if kind=='EXPRESS':
        result=api.start_sync_execution(stateMachineArn=arn,input=json.dumps({'secret':'hidden'}))
        execution=result['executionArn'];assert result['status']=='FAILED'
    else:
        execution=start(api,arn,{'secret':'hidden'});finished(api,execution,'FAILED')
    if expected:
        rows=logged(logs,'workflow-logs',execution,terminal='ExecutionFailed')
        assert [v['type'] for v in rows]==expected
        assert rows[-1]['details']=={'error':'Rejected','cause':'bad order 界'}
        assert 'hidden' not in json.dumps(rows)
        if level=='FATAL': assert rows[0]['id']=='3' and rows[0]['previous_event_id']=='2'
    else:
        time.sleep(.3)
        assert read(logs,'workflow-logs')==[]
    assert read(logs,'/aws/vendedlogs/states/workflow')==[]


def test_explicit_destinations_versions_and_running_snapshots(emulator):
    _,endpoint,_=emulator();api=client(endpoint);logs=logs_client(endpoint)
    first,second=group(logs,'one'),group(logs,'two')
    created=machine(api,{'Wait':{'Type':'Wait','Seconds':1,'End':True}},publish=True,loggingConfiguration=config(first))
    arn,version=created['stateMachineArn'],created['stateMachineVersionArn']
    execution=start(api,arn,{'location':'old'})
    api.update_state_machine(stateMachineArn=arn,loggingConfiguration=config(second,data=False),publish=True)
    finished(api,execution)
    rows=logged(logs,'one',execution)
    assert json.loads(rows[0]['details']['input'])=={'location':'old'}
    assert json.loads(rows[-1]['details']['output'])=={'location':'old'}
    for reference,name in [(version,'one'),(arn,'two')]:
        run=start(api,reference,{'location':name});finished(api,run)
        rows=logged(logs,name,run)
        assert ('input' in rows[0]['details'])==(name=='one')
    api.update_state_machine(stateMachineArn=arn,loggingConfiguration={'level':'OFF'})
    run=start(api,arn);finished(api,run);time.sleep(.3)
    assert read(logs,'one',run)==read(logs,'two',run)==[]


@pytest.mark.parametrize('value',['界'*87000,'"'*70000,'\n'*70000])
def test_payload_truncation_keeps_utf8_and_full_execution_data(emulator,value):
    _,endpoint,_=emulator();api=client(endpoint);logs=logs_client(endpoint)
    arn=machine(api,loggingConfiguration=config(group(logs)))['stateMachineArn']
    raw=json.dumps(value,ensure_ascii=False)
    execution=api.start_execution(stateMachineArn=arn,input=raw)['executionArn'];result=finished(api,execution)
    rows=logged(logs,'workflow-logs',execution)
    assert json.loads(result['input'])==json.loads(result['output'])==value
    for row,field in [(rows[0],'input'),(rows[-1],'output')]:
        full=result[field]
        logged_value=row['details'][field]
        assert full.startswith(logged_value)
        assert row['details'][field+'Details']['truncated']==(logged_value!=full)
        assert len(json.dumps(row,ensure_ascii=False,separators=(',',':')).encode())<256*1024
        logged_value.encode().decode('utf-8')
    assert all('ExecutionData' not in row for row in rows)


def test_explicit_group_deletion_does_not_recreate_it_and_pending_logs_survive_machine_delete(emulator):
    process,endpoint,database=emulator();api=client(endpoint);logs=logs_client(endpoint)
    destination=group(logs);arn=machine(api,loggingConfiguration=config(destination))['stateMachineArn']
    logs.delete_log_group(logGroupName='workflow-logs')
    execution=start(api,arn);finished(api,execution)
    until(lambda:pending(database))
    assert logs.describe_log_groups()['logGroups']==[]
    api.delete_state_machine(stateMachineArn=arn)
    process.kill();process.wait(timeout=10);emulator()
    group(logs)
    assert logged(logs,'workflow-logs',execution)[-1]['type']=='ExecutionSucceeded'


def test_logging_validation_and_failed_updates_are_atomic(emulator):
    _,endpoint,_=emulator();api=client(endpoint);logs=logs_client(endpoint)
    destination=group(logs);arn=machine(api,loggingConfiguration=config(destination))['stateMachineArn']
    original=api.describe_state_machine(stateMachineArn=arn);original.pop('ResponseMetadata')
    for invalid in [{'level':'debug'}, {'level':'ALL'}, {'level':'ERROR','destinations':[]},
                    {'level':'OFF','includeExecutionData':'yes'}, {'level':'OFF','destinations':{}},
                    config(destination[:-2]), config(destination.replace('000000000000','111111111111')),
                    config(destination.replace('us-east-1','eu-west-1')),
                    {'level':'ALL','destinations':config(destination)['destinations']*2}]:
        rejected=requests.post(endpoint,headers={'x-amz-target':'AWSStepFunctions.UpdateStateMachine'},json={'stateMachineArn':arn,'loggingConfiguration':invalid},timeout=5)
        assert rejected.status_code==400 and rejected.json()['__type']=='InvalidLoggingConfiguration', (invalid,rejected.text)
        response=api.describe_state_machine(stateMachineArn=arn);response.pop('ResponseMetadata')
        assert response==original
    api.update_state_machine(stateMachineArn=arn,loggingConfiguration={'level':'OFF'})
    assert api.describe_state_machine(stateMachineArn=arn)['loggingConfiguration']=={'level':'OFF','includeExecutionData':False}


def test_capture_failure_rolls_back_start_and_delivery_ack_replays_same_events(emulator):
    _,endpoint,database=emulator();api=client(endpoint);logs=logs_client(endpoint)
    arn=machine(api,loggingConfiguration=config(group(logs)))['stateMachineArn']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_capture BEFORE INSERT ON stepfunctions_log_events BEGIN SELECT RAISE(ABORT,'capture failure'); END")
    with pytest.raises(ClientError): start(api,arn,name='first')
    assert api.list_executions(stateMachineArn=arn)['executions']==[]
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM stepfunctions_execution_logs').fetchone()==(0,)
        db.execute('DROP TRIGGER fail_capture')
        db.execute("CREATE TRIGGER fail_log_ack BEFORE DELETE ON stepfunctions_log_events BEGIN SELECT RAISE(ABORT,'ack failure'); END")
    execution=start(api,arn,name='first');finished(api,execution)
    first=logged(logs,'workflow-logs',execution)
    until(lambda:pending(database))
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_log_ack')
    until(lambda:len(read(logs,'workflow-logs',execution))>len(first))
    rows=read(logs,'workflow-logs',execution)
    by_id={}
    for row in rows:
        assert by_id.setdefault(row['id'],row)==row
    assert list(sorted(by_id))==['1','2','3','4']


def test_default_groups_handle_valid_non_ascii_machine_names_without_collisions(emulator):
    _,endpoint,_=emulator();api=client(endpoint);logs=logs_client(endpoint)
    executions=[]
    for name in ['ä','_c3_a4','界'*80]:
        arn=machine(api,name=name)['stateMachineArn'];execution=start(api,arn);finished(api,execution);executions.append(execution)
    groups=until(lambda: logs.describe_log_groups()['logGroups'] if len(logs.describe_log_groups()['logGroups'])==3 else None)
    observed=[]
    for item in groups:
        name=item['logGroupName'];assert len(name)<=512 and name.startswith('/aws/vendedlogs/states/')
        rows=until(lambda:read(logs,name))
        execution=rows[0]['execution_arn'];observed.append(execution)
        logged(logs,name,execution)
    assert sorted(observed)==sorted(executions)


def test_shared_group_keeps_distinct_execution_streams_and_batches_large_events(emulator):
    _,endpoint,database=emulator();api=client(endpoint);logs=logs_client(endpoint);destination=group(logs)
    executions=[]
    for name,execution_name in [('a_b','c'),('a','b_c')]:
        arn=machine(api,name=name,loggingConfiguration=config(destination))['stateMachineArn']
        run=start(api,arn,{'name':name},name=execution_name);finished(api,run);logged(logs,'workflow-logs',run);executions.append(run)
    streams=logs.describe_log_streams(logGroupName='workflow-logs')['logStreams']
    assert len(streams)==2
    assert len({v['logStreamName'] for v in streams})==2
    # Capture enough large history entries to require several legal Logs batches.
    states={f'Step{i}':{'Type':'Pass',**({'Next':f'Step{i+1}'} if i<5 else {'End':True})} for i in range(6)}
    arn=machine(api,states,name='large',loggingConfiguration=config(destination))['stateMachineArn']
    run=start(api,arn,'x'*200000);finished(api,run)
    rows=logged(logs,'workflow-logs',run)
    assert len(rows)==14 and [v['id'] for v in rows]==[str(i) for i in range(1,15)]
    assert len({v['id'] for v in rows})==len(rows)
    def acknowledged():
        with sqlite3.connect(database) as db: return db.execute('SELECT count(*) FROM stepfunctions_log_events WHERE execution=?',(run,)).fetchone()==(0,)
    until(acknowledged)
