import json
import os
import sqlite3
import time

import pytest

from test_applicationautoscaling import SCOPE, start, count
from test_applicationautoscaling_schedule import wait
from test_iam_service_linked import client, error
from test_cloudwatch_alarms import request, datapoint, state, recent


def policy(api,name='scale',**config):
    configuration={'AdjustmentType':'ChangeInCapacity','StepAdjustments':[{'MetricIntervalLowerBound':0,'ScalingAdjustment':1}]}
    configuration.update(config)
    return api.put_scaling_policy(**SCOPE,PolicyName=name,PolicyType='StepScaling',StepScalingPolicyConfiguration=configuration)['PolicyARN']


def policies(api,**filters):
    return api.describe_scaling_policies(ServiceNamespace='ecs',**filters)['ScalingPolicies']


def activities(api,**kwargs):
    return api.describe_scaling_activities(**SCOPE,**kwargs)['ScalingActivities']


def repeat(database):
    with sqlite3.connect(database) as db:db.execute('UPDATE cloudwatch_scaling_firings SET last=?',(time.time()-61,))


def alarm(cw,arn,**kw):
    cw.put_metric_alarm(**dict(request(AlarmActions=[arn],TreatMissingData='ignore'),Threshold=10,**kw))


def fire(cw,value=15):
    cw.set_alarm_state(AlarmName='requests',StateValue='OK',StateReason='reset')
    cw.set_alarm_state(AlarmName='requests',StateValue='ALARM',StateReason='test breach',StateReasonData=json.dumps({'recentDatapoints':[value]}))


def test_policy_defaults_partial_updates_scope_pagination_associations_restart_and_delete(emulator):
    process,endpoint,database,ecs,api=start(emulator)
    error('ObjectNotFoundException',lambda:policy(api))
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=5)
    arn=policy(api)
    original=policies(api)[0]
    assert original['PolicyARN']==arn and original['Alarms']==[]
    assert original['StepScalingPolicyConfiguration']['Cooldown']==300
    assert original['StepScalingPolicyConfiguration']['MetricAggregationType']=='Average'
    api.put_scaling_policy(**SCOPE,PolicyName='scale',StepScalingPolicyConfiguration={'Cooldown':10})
    updated=policies(api)[0]
    assert updated['PolicyARN']==arn and updated['CreationTime']==original['CreationTime']
    assert updated['StepScalingPolicyConfiguration']['StepAdjustments']==original['StepScalingPolicyConfiguration']['StepAdjustments']
    cw=client(endpoint,'cloudwatch');alarm(cw,arn)
    linked=policies(api)[0]['Alarms'];assert linked==[{'AlarmName':'requests','AlarmARN':cw.describe_alarms()['MetricAlarms'][0]['AlarmArn']}]
    assert api.put_scaling_policy(**SCOPE,PolicyName='scale')['Alarms']==linked
    policy(api,'z-other')
    page=api.describe_scaling_policies(ServiceNamespace='ecs',MaxResults=1)
    assert len(page['ScalingPolicies'])==1
    assert api.describe_scaling_policies(ServiceNamespace='ecs',NextToken=page['NextToken'])['ScalingPolicies'][0]['PolicyName']=='z-other'
    error('InvalidNextTokenException',api.describe_scaling_policies,**SCOPE,NextToken=page['NextToken'])
    assert policies(api,PolicyNames=['missing'])==[] and policies(api,ResourceId='service/app/missing')==[]
    assert policies(client(endpoint,'application-autoscaling',account='123456789012'))==[]
    assert policies(client(endpoint,'application-autoscaling',region='eu-west-1'))==[]
    process.kill();process.wait(timeout=10);emulator(executable=os.environ.get('AWS_MOCK_APPLICATION_SCALING_BINARY'))
    assert policies(api)[0]['PolicyARN']==arn and policies(api)[0]['Alarms']==linked
    api.delete_scaling_policy(**SCOPE,PolicyName='scale')
    assert len(cw.describe_alarms()['MetricAlarms'])==1
    assert cw.describe_alarms()['MetricAlarms'][0]['AlarmActions']==[]
    error('ObjectNotFoundException',api.delete_scaling_policy,**SCOPE,PolicyName='scale')
    remaining=policies(api)[0]['PolicyARN'];alarm(cw,remaining)
    api.deregister_scalable_target(**SCOPE)
    assert policies(api)==[] and cw.describe_alarms()['MetricAlarms'][0]['AlarmActions']==[]


def test_policy_validation_and_failed_update_are_atomic(emulator):
    _,endpoint,database,ecs,api=start(emulator)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=5)
    policy(api);original=policies(api)
    for config in [
        {'AdjustmentType':'invalid'}, {'AdjustmentType':'ExactCapacity','StepAdjustments':[{'MetricIntervalLowerBound':0,'ScalingAdjustment':-1}]},
        {'Cooldown':-1}, {'MetricAggregationType':'Sum'}, {'MinAdjustmentMagnitude':1},
        {'StepAdjustments':[]}, {'StepAdjustments':[{'ScalingAdjustment':1}]},
        {'StepAdjustments':[{'MetricIntervalLowerBound':0,'MetricIntervalUpperBound':0,'ScalingAdjustment':1}]},
        {'StepAdjustments':[{'MetricIntervalLowerBound':0,'MetricIntervalUpperBound':10,'ScalingAdjustment':1}]},
        {'StepAdjustments':[{'MetricIntervalLowerBound':-10,'MetricIntervalUpperBound':0,'ScalingAdjustment':-1}]},
        {'StepAdjustments':[{'MetricIntervalLowerBound':0,'MetricIntervalUpperBound':10,'ScalingAdjustment':1},{'MetricIntervalLowerBound':11,'ScalingAdjustment':2}]},
        {'StepAdjustments':[{'MetricIntervalLowerBound':0,'MetricIntervalUpperBound':10,'ScalingAdjustment':1},{'MetricIntervalLowerBound':9,'ScalingAdjustment':2}]},
    ]:
        error('ValidationException',lambda **kw:policy(api,**kw),**config)
        assert policies(api)==original
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER fail_policy BEFORE UPDATE ON application_scaling_policies BEGIN SELECT RAISE(ABORT,'injected policy write failure'); END")
    error('InternalError',lambda:policy(api,Cooldown=0))
    assert policies(api)==original and activities(api)==[]


def test_actual_metrics_step_boundary_cooldown_restart_and_disabled_actions(emulator):
    process,endpoint,database,ecs,api=start(emulator)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=5)
    arn=policy(api,StepAdjustments=[{'MetricIntervalLowerBound':0,'MetricIntervalUpperBound':10,'ScalingAdjustment':1},{'MetricIntervalLowerBound':10,'ScalingAdjustment':2}])
    timestamp=recent()
    cw=client(endpoint,'cloudwatch');datapoint(cw,15,timestamp);alarm(cw,arn)
    state(cw,'ALARM');wait(lambda:count(ecs)==1)
    assert len(activities(api))==1
    repeat(database);wait(lambda:len(activities(api,IncludeNotScaledActivities=True))==2)
    assert count(ecs)==1 and len(activities(api))==1
    process.kill();process.wait(timeout=10);emulator(executable=os.environ.get('AWS_MOCK_APPLICATION_SCALING_BINARY'))
    repeat(database);wait(lambda:len(activities(api,IncludeNotScaledActivities=True))==3)
    assert count(ecs)==1
    # Keep both values in the same observation period across a wall-clock minute change.
    datapoint(cw,25,timestamp) # Average is 20, exactly the second interval's lower bound.
    wait(lambda:json.loads(cw.describe_alarms()['MetricAlarms'][0]['StateReasonData'])['recentDatapoints']==[20])
    repeat(database);wait(lambda:count(ecs)==2)
    assert len(activities(api))==2
    with sqlite3.connect(database) as db:
        internal=json.loads(db.execute('SELECT internal FROM ecs_services').fetchone()[0])
        assert internal['endpoint']==endpoint
    cw.disable_alarm_actions(AlarmNames=['requests']);before=len(activities(api,IncludeNotScaledActivities=True))
    repeat(database);time.sleep(.3)
    assert len(activities(api,IncludeNotScaledActivities=True))==before
    cw.enable_alarm_actions(AlarmNames=['requests'])
    wait(lambda:len(activities(api,IncludeNotScaledActivities=True))==before+1)


def test_policy_execution_failure_rolls_back_capacity_and_retries_original_metric_snapshot(emulator):
    process,endpoint,database,ecs,api=start(emulator)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=5)
    arn=policy(api)
    cw=client(endpoint,'cloudwatch');alarm(cw,arn)
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER fail_decision BEFORE INSERT ON application_scaling_decisions BEGIN SELECT RAISE(ABORT,'injected scaling decision failure'); END")
    fire(cw)
    def failed():
        with sqlite3.connect(database) as db:return db.execute('SELECT attempts FROM cloudwatch_alarm_actions').fetchone()
    wait(lambda:failed() and failed()[0]>0)
    assert count(ecs)==0 and activities(api)==[]
    cw.set_alarm_state(AlarmName='requests',StateValue='OK',StateReason='metric recovered')
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER fail_decision');db.execute('UPDATE cloudwatch_alarm_actions SET available=0')
    emulator(executable=os.environ.get('AWS_MOCK_APPLICATION_SCALING_BINARY'))
    wait(lambda:count(ecs)==1)
    assert len(activities(api))==1
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM cloudwatch_alarm_actions').fetchone()[0]==0


def test_dynamic_suspension_and_inflight_tasks_do_not_runaway(emulator):
    _,endpoint,database,ecs,api=start(emulator)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=5,SuspendedState={'DynamicScalingOutSuspended':True})
    arn=policy(api,Cooldown=0);cw=client(endpoint,'cloudwatch');alarm(cw,arn)
    fire(cw);wait(lambda:activities(api,IncludeNotScaledActivities=True))
    assert count(ecs)==0 and activities(api)==[]
    api.register_scalable_target(**SCOPE,SuspendedState={'DynamicScalingOutSuspended':False})
    repeat(database);wait(lambda:count(ecs)==1)
    repeat(database);wait(lambda:len(activities(api,IncludeNotScaledActivities=True))>=3)
    assert count(ecs)==1 # A failed Docker launch has not produced another running task.


def test_pending_alarm_actions_survive_removing_scaling_module(emulator):
    binary=os.environ.get('AWS_MOCK_CLOUDWATCH_ONLY_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_CLOUDWATCH_ONLY_BINARY')
    process,endpoint,database,ecs,api=start(emulator)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=5)
    arn=policy(api)
    process.kill();process.wait(timeout=10)
    process,_,_=emulator('--endpoint',endpoint,executable=binary)
    cw=client(endpoint,'cloudwatch');alarm(cw,arn);fire(cw)
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM cloudwatch_alarm_actions').fetchone()[0]==1
    process.kill();process.wait(timeout=10)
    emulator('--docker','/usr/bin/false',executable=os.environ.get('AWS_MOCK_APPLICATION_SCALING_BINARY'))
    wait(lambda:count(ecs)==1)
    assert len(activities(api))==1


def test_repeated_scaling_actions_do_not_repeat_sns_notifications(emulator):
    if os.environ.get('AWS_MOCK_APPLICATION_SCALING_NO_SNS')=='1':pytest.skip('SNS omitted from reduced build')
    from test_sns import queue, messages
    _,endpoint,database,ecs,api=start(emulator)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=5)
    arn=policy(api)
    sns=client(endpoint,'sns');sqs=client(endpoint,'sqs');cw=client(endpoint,'cloudwatch')
    topic=sns.create_topic(Name='policy-notices')['TopicArn']
    url,queue_arn=queue(sqs,'policy-notices');sns.subscribe(TopicArn=topic,Protocol='sqs',Endpoint=queue_arn)
    alarm(cw,arn,AlarmActions=[arn,topic]);fire(cw)
    wait(lambda:count(ecs)==1)
    received=messages(sqs,url,wait=5);assert len(received)==1
    payload=json.loads(json.loads(received[0]['Body'])['Message'])
    assert payload['NewStateValue']=='ALARM' and 'StateReasonData' not in payload
    repeat(database);wait(lambda:len(activities(api,IncludeNotScaledActivities=True))==2)
    assert messages(sqs,url,wait=1)==[]


def test_alarm_repeats_scaling_on_a_real_minute_interval(emulator):
    _,endpoint,_,ecs,api=start(emulator)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=5)
    arn=policy(api);cw=client(endpoint,'cloudwatch');alarm(cw,arn);fire(cw)
    wait(lambda:count(ecs)==1)
    first=activities(api)[0]['StartTime']
    deadline=time.monotonic()+70
    while time.monotonic()<deadline:
        rows=activities(api,IncludeNotScaledActivities=True)
        if len(rows)>=2:break
        time.sleep(.2)
    assert len(rows)==2
    assert (rows[0]['StartTime']-first).total_seconds()>=59
    assert count(ecs)==1 and rows[0]['StatusCode']=='Unfulfilled'


@pytest.mark.parametrize('status,field',[('OK','OKActions'),('INSUFFICIENT_DATA','InsufficientDataActions')])
def test_scaling_actions_repeat_for_each_configured_alarm_state(emulator,status,field):
    _,endpoint,database,ecs,api=start(emulator)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=5)
    arn=policy(api,AdjustmentType='ExactCapacity',StepAdjustments=[{'MetricIntervalUpperBound':0,'ScalingAdjustment':1}])
    cw=client(endpoint,'cloudwatch');alarm(cw,arn,AlarmActions=[],**{field:[arn]})
    cw.set_alarm_state(AlarmName='requests',StateValue='ALARM',StateReason='reset')
    cw.set_alarm_state(AlarmName='requests',StateValue=status,StateReason='invoke action',StateReasonData=json.dumps({'recentDatapoints':[5]}))
    wait(lambda:count(ecs)==1)
    repeat(database);wait(lambda:len(activities(api,IncludeNotScaledActivities=True))==2)
    assert count(ecs)==1


@pytest.mark.parametrize('metric,expected',[(0,1),(5,2),(10,2)])
def test_lower_threshold_step_intervals_include_the_upper_boundary(emulator,metric,expected):
    _,endpoint,_,ecs,api=start(emulator)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=5)
    arn=policy(api,AdjustmentType='ExactCapacity',StepAdjustments=[{'MetricIntervalUpperBound':-10,'ScalingAdjustment':1},{'MetricIntervalLowerBound':-10,'MetricIntervalUpperBound':0,'ScalingAdjustment':2}])
    cw=client(endpoint,'cloudwatch');alarm(cw,arn,ComparisonOperator='LessThanOrEqualToThreshold')
    fire(cw,metric);wait(lambda:count(ecs)==expected)


def test_policy_deletion_removes_only_its_actions_atomically(emulator):
    _,endpoint,database,ecs,api=start(emulator)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=5)
    first=policy(api,'first');second=policy(api,'second');cw=client(endpoint,'cloudwatch')
    sns='arn:aws:sns:us-east-1:000000000000:keep'
    alarm(cw,first,AlarmActions=[first,second,sns],OKActions=[first],InsufficientDataActions=[second],ActionsEnabled=False)
    original=cw.describe_alarms()['MetricAlarms'][0]
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER fail_delete BEFORE DELETE ON application_scaling_policies BEGIN SELECT RAISE(ABORT,'injected policy deletion failure'); END")
    error('InternalError',api.delete_scaling_policy,**SCOPE,PolicyName='first')
    assert cw.describe_alarms()['MetricAlarms'][0]==original and len(policies(api))==2
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_delete')
    api.delete_scaling_policy(**SCOPE,PolicyName='first')
    current=cw.describe_alarms()['MetricAlarms'][0]
    assert current['AlarmActions']==[second,sns] and current['OKActions']==[] and current['InsufficientDataActions']==[second]
    api.deregister_scalable_target(**SCOPE)
    current=cw.describe_alarms()['MetricAlarms'][0]
    assert current['AlarmActions']==[sns] and current['InsufficientDataActions']==[]
    assert policies(api)==[]


def test_delete_with_cloudwatch_omitted_removes_pending_actions(emulator):
    cloudwatch=os.environ.get('AWS_MOCK_CLOUDWATCH_ONLY_BINARY')
    scaling=os.environ.get('AWS_MOCK_APPLICATION_SCALING_ONLY_BINARY')
    if not cloudwatch or not scaling:pytest.skip('Set CloudWatch-only and scaling-only binaries')
    process,endpoint,database,ecs,api=start(emulator)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=5)
    arn=policy(api)
    process.kill();process.wait(timeout=10)
    process,_,_=emulator('--endpoint',endpoint,executable=cloudwatch)
    cw=client(endpoint,'cloudwatch');alarm(cw,arn);fire(cw)
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM cloudwatch_alarm_actions').fetchone()[0]==1
    process.kill();process.wait(timeout=10)
    process,_,_=emulator('--docker','/usr/bin/false',executable=scaling)
    api.delete_scaling_policy(**SCOPE,PolicyName='scale')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM cloudwatch_alarm_actions').fetchone()[0]==0
        assert json.loads(db.execute('SELECT document FROM cloudwatch_alarms').fetchone()[0])['AlarmActions']==[]
    process.kill();process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_APPLICATION_SCALING_BINARY'))
    assert cw.describe_alarms()['MetricAlarms'][0]['AlarmActions']==[]
    assert count(ecs)==0 and policies(api)==[]
