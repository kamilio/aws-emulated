import json
import os
import sqlite3

import pytest

from test_applicationautoscaling import SCOPE, count
from test_applicationautoscaling_runtime import service
from test_applicationautoscaling_schedule import wait
from test_applicationautoscaling_policy import policy, alarm, fire, repeat, activities
from test_iam_service_linked import client
from test_ecs_runtime import runtime, docker, empty
from test_ecs_services import settled
from test_ecs_service_runtime import running
from test_cloudwatch_alarms import datapoint, state

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1',reason='Requires Docker and the Python 3.11 Lambda image')


def expire(database):
    with sqlite3.connect(database) as db:
        db.execute("UPDATE application_scaling_decisions SET document=json_set(document,'$.until',0)")
        db.execute("UPDATE application_scaling_policies SET movement=json_set(movement,'$.until',0)")


def test_metrics_scale_real_tasks_cooldowns_crash_and_scale_in(runtime,emulator):
    process,endpoint,database,owner=runtime
    ecs=client(endpoint,'ecs');api=client(endpoint,'application-autoscaling');cw=client(endpoint,'cloudwatch')
    service(ecs);settled(ecs)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=5)
    arn=policy(api,StepAdjustments=[{'MetricIntervalLowerBound':0,'MetricIntervalUpperBound':10,'ScalingAdjustment':1},{'MetricIntervalLowerBound':10,'ScalingAdjustment':2}])
    datapoint(cw,15);alarm(cw,arn);state(cw,'ALARM')
    wait(lambda:count(ecs)==1);settled(ecs)
    assert len(running(ecs))==1
    task=running(ecs)[0]
    assert json.loads(docker('exec',task['containers'][0]['runtimeId'],'python3','-c',"import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').read().decode())"))['environment']=='scaled'
    process.kill();process.wait(timeout=15);emulator(executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    settled(ecs);assert running(ecs)[0]['containers'][0]['runtimeId']==task['containers'][0]['runtimeId']
    datapoint(cw,25);fire(cw,25);wait(lambda:count(ecs)==2);settled(ecs)
    assert len(running(ecs))==2
    repeat(database);wait(lambda:len(activities(api,IncludeNotScaledActivities=True))>=3)
    assert count(ecs)==2
    expire(database);repeat(database);wait(lambda:count(ecs)==4);settled(ecs)
    assert len(running(ecs))==4
    # Scale-in is held during cooldown, then allowed after its expiry.
    down=policy(api,'down',AdjustmentType='ExactCapacity',Cooldown=300,StepAdjustments=[{'MetricIntervalUpperBound':0,'ScalingAdjustment':1}])
    alarm(cw,down,ComparisonOperator='LessThanThreshold')
    expire(database);fire(cw,5);wait(lambda:count(ecs)==1);settled(ecs)
    assert len(running(ecs))==1
    # A new scale-out cancels the scale-in wait and starts from current capacity.
    datapoint(cw,15,metric='Small');alarm(cw,arn,MetricName='Small');fire(cw,15);wait(lambda:count(ecs)==2);settled(ecs)
    assert len(running(ecs))==2
    short=policy(api,'short',Cooldown=0,StepAdjustments=[{'MetricIntervalLowerBound':0,'ScalingAdjustment':2}])
    alarm(cw,short,MetricName='Small');fire(cw,15);wait(lambda:count(ecs)==3);settled(ecs)
    before=len(activities(api,IncludeNotScaledActivities=True))
    alarm(cw,arn,MetricName='Small');fire(cw,15)
    wait(lambda:len(activities(api,IncludeNotScaledActivities=True))>before)
    assert count(ecs)==3 # A different policy's shorter cooldown does not reset this one's wait.
    api.delete_scaling_policy(**SCOPE,PolicyName='short')
    before=len(activities(api,IncludeNotScaledActivities=True));fire(cw,15)
    wait(lambda:len(activities(api,IncludeNotScaledActivities=True))>before)
    assert count(ecs)==3 # Deleting the competing policy must also preserve this one's cooldown.
    cw.delete_alarms(AlarmNames=['requests']);api.deregister_scalable_target(**SCOPE)
    ecs.delete_service(cluster='app',service='web',force=True)
    settled(ecs,inactive=True);empty(owner)


def test_simultaneous_zero_cooldown_policies_choose_largest_capacity(runtime):
    _,endpoint,database,owner=runtime
    ecs=client(endpoint,'ecs');api=client(endpoint,'application-autoscaling');cw=client(endpoint,'cloudwatch')
    service(ecs)
    api.register_scalable_target(**SCOPE,MinCapacity=2,MaxCapacity=5);settled(ecs)
    api.register_scalable_target(**SCOPE,MinCapacity=0)
    higher=policy(api,'higher',AdjustmentType='ExactCapacity',Cooldown=0,StepAdjustments=[{'MetricIntervalUpperBound':0,'ScalingAdjustment':1}])
    lower=policy(api,'lower',AdjustmentType='ExactCapacity',Cooldown=0,StepAdjustments=[{'MetricIntervalUpperBound':0,'ScalingAdjustment':0}])
    alarm(cw,higher,AlarmActions=[higher,lower],ComparisonOperator='LessThanThreshold')
    fire(cw,5)
    wait(lambda:len(activities(api,IncludeNotScaledActivities=True))>=3)
    settled(ecs)
    assert count(ecs)==1 and len(running(ecs))==1
    cw.delete_alarms(AlarmNames=['requests']);api.deregister_scalable_target(**SCOPE)
    ecs.delete_service(cluster='app',service='web',force=True)
    settled(ecs,inactive=True);empty(owner)
