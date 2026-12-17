"""AWS-documented universal sfn:startExecution shares Scheduler's workflow delivery."""
import json
import time

import pytest
from botocore.exceptions import ClientError
from test_scheduler import boot,config,execute,records,wait
from test_sns import client,queue,messages
from test_stepfunctions import machine,finished

TARGET='arn:aws:scheduler:::aws-sdk:sfn:startExecution'


def universal(name,arn,**fields):
    request=config(name,target=TARGET)
    request['Target']['Input']=json.dumps({'StateMachineArn':arn,**fields})
    return request


def test_universal_workflow_name_nested_context_defaults_and_restart(emulator):
    process,endpoint,_=boot(emulator)
    scheduler=client(endpoint,'scheduler');states=client(endpoint,'stepfunctions')
    arn=machine(states)['stateMachineArn']
    nested=json.dumps({'schedule':'<aws.scheduler.schedule-arn>','execution':'<aws.scheduler.execution-id>','attempt':'<aws.scheduler.attempt-number>','time':'<aws.scheduler.scheduled-time>','large':9007199254740993}).replace('<','\\u003c').replace('>','\\u003e')
    request=universal('universal',arn,Name='cleanup-<aws.scheduler.execution-id>',Input=nested,TraceHeader='Root=1-local')
    schedule=scheduler.create_schedule(**request)['ScheduleArn']
    execution=wait(lambda:states.list_executions(stateMachineArn=arn)['executions'])[0]
    result=finished(states,execution['executionArn'])
    payload=json.loads(result['input'])
    assert execution['name']=='cleanup-'+payload['execution']
    assert payload['schedule']==schedule and payload['attempt']=='1'
    assert payload['time'].endswith('Z') and payload['large']==9007199254740993
    assert json.loads(result['output'])==payload
    assert result['traceHeader']=='Root=1-local'
    assert scheduler.get_schedule(Name='universal')['Target']['Arn']==TARGET
    assert scheduler.get_schedule(Name='universal')['Target']['Input']==request['Target']['Input']
    # Universal omission keeps StartExecution's native default input and generated name.
    scheduler.create_schedule(**universal('default',arn))
    wait(lambda:len(states.list_executions(stateMachineArn=arn)['executions'])==2)
    runs=states.list_executions(stateMachineArn=arn)['executions']
    default=next(run for run in runs if run['executionArn']!=execution['executionArn'])
    assert json.loads(finished(states,default['executionArn'])['output'])=={}
    process.terminate();process.wait(timeout=30);boot(emulator)
    assert len(states.list_executions(stateMachineArn=arn)['executions'])==2
    assert scheduler.get_schedule(Name='universal')['Target']['Input']==request['Target']['Input']


def test_universal_workflow_validation_does_not_create_schedules(emulator):
    _,endpoint,_=boot(emulator);scheduler=client(endpoint,'scheduler')
    arn='arn:aws:states:us-east-1:000000000000:stateMachine:workflow'
    invalid=[[],None,{}, {'StateMachineArn':3},{'StateMachineArn':TARGET}, {'StateMachineArn':'arn:aws:sqs:us-east-1:000000000000:q'}, {'StateMachineArn':arn,'Name':3}, {'StateMachineArn':arn,'Name':''}, {'StateMachineArn':arn,'Name':'x'*81}, {'StateMachineArn':arn,'Input':{}}, {'StateMachineArn':arn,'Input':'broken'}, {'StateMachineArn':arn,'TraceHeader':True}, {'StateMachineArn':arn,'TraceHeader':'Root=é'}, {'StateMachineArn':arn,'unknown':True}, {'stateMachineArn':arn}]
    for fields in invalid:
        request=universal('invalid',arn);request['State']='DISABLED';request['Target']['Input']=json.dumps(fields)
        with pytest.raises(ClientError):scheduler.create_schedule(**request)
    for target in ('arn:aws:scheduler:::aws-sdk:stepfunctions:startExecution','arn:aws:scheduler:::aws-sdk:sfn:StartExecution','arn:aws:scheduler:::aws-sdk:sfn:startSyncExecution'):
        request=universal('invalid',arn);request['Target']['Arn']=target
        with pytest.raises(ClientError):scheduler.create_schedule(**request)
    request=universal('invalid',arn);request['Target'].pop('Input')
    with pytest.raises(ClientError):scheduler.create_schedule(**request)
    assert scheduler.list_schedules()['Schedules']==[]


def test_universal_workflow_retry_restart_and_dead_letter(emulator):
    process,endpoint,database=boot(emulator)
    scheduler=client(endpoint,'scheduler');states=client(endpoint,'stepfunctions');sqs=client(endpoint,'sqs')
    arn='arn:aws:states:us-east-1:000000000000:stateMachine:later'
    request=universal('retry',arn,Name='attempt-<aws.scheduler.attempt-number>',Input=json.dumps({'attempt':'<aws.scheduler.attempt-number>'}))
    scheduler.create_schedule(**request)
    wait(lambda:records(database,"SELECT attempts FROM scheduler_deliveries WHERE schedule LIKE '%/retry' AND attempts=1"))
    execute(database,"UPDATE scheduler_deliveries SET available=? WHERE schedule LIKE '%/retry'",(time.time()+3600,))
    process.terminate();process.wait(timeout=30);boot(emulator)
    assert machine(states,name='later')['stateMachineArn']==arn
    execute(database,"UPDATE scheduler_deliveries SET available=? WHERE schedule LIKE '%/retry'",(time.time()-1,))
    execution=wait(lambda:states.list_executions(stateMachineArn=arn)['executions'])[0]
    assert execution['name']=='attempt-2'
    assert json.loads(finished(states,execution['executionArn'])['input'])=={'attempt':'2'}
    wait(lambda:not records(database,"SELECT id FROM scheduler_deliveries WHERE schedule LIKE '%/retry'"))
    dead,dead_arn=queue(sqs,'universal-dead')
    request=universal('dead',arn+'-missing',Name='failed-<aws.scheduler.attempt-number>',Input='{}')
    request['Target'].update(DeadLetterConfig={'Arn':dead_arn},RetryPolicy={'MaximumRetryAttempts':1})
    scheduler.create_schedule(**request)
    result=messages(sqs,dead,wait=10)[0]
    body=json.loads(result['Body'])
    assert body['stateMachineArn']==arn+'-missing' and body['name']=='failed-2'
    assert result['MessageAttributes']['TARGET_ARN']['StringValue']==TARGET
    assert result['MessageAttributes']['EXHAUSTED_RETRY_CONDITION']['StringValue']=='MaximumRetryAttempts'
    assert result['MessageAttributes']['RETRY_ATTEMPTS']['StringValue']=='1'
    assert len(states.list_executions(stateMachineArn=arn)['executions'])==1


def test_templated_workflow_keeps_application_input_unchanged(emulator):
    _,endpoint,_=boot(emulator)
    scheduler=client(endpoint,'scheduler');states=client(endpoint,'stepfunctions')
    arn=machine(states)['stateMachineArn']
    payload={'StateMachineArn':'application data','Name':'application name','Input':{'unchanged':True}}
    request=config('templated',target=arn);request['Target']['Input']=json.dumps(payload)
    scheduler.create_schedule(**request)
    execution=wait(lambda:states.list_executions(stateMachineArn=arn)['executions'])[0]
    assert json.loads(finished(states,execution['executionArn'])['output'])==payload
