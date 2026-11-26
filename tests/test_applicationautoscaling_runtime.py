import json
import os

import pytest
from test_iam_service_linked import client
from test_applicationautoscaling import SCOPE
from test_ecs import definition
from test_ecs_runtime import runtime,SERVER,docker,empty
from test_ecs_services import settled
from test_ecs_service_runtime import running

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1',reason='Requires Docker and cached Python 3.11 Lambda image')


def service(ecs):
    ecs.create_cluster(clusterName='app')
    definition(ecs,networkMode='bridge',containerDefinitions=[{'name':'web','image':'public.ecr.aws/lambda/python:3.11','memory':64,'stopTimeout':1,
        'entryPoint':['python3','-u','-c'],'command':[SERVER],
        'environment':[{'name':'ENVIRONMENT','value':'scaled'}],
        # Keep the HTTP probe cheap enough for several tasks under QEMU TCG.
        'healthCheck':{'command':['CMD','bash','-c', 'exec 3<>/dev/tcp/127.0.0.1/8080; printf "GET / HTTP/1.0\\r\\n\\r\\n" >&3; read -r status <&3; [[ "$status" == *" 200 "* ]]'],'interval':5,'timeout':2,'retries':2}}])
    ecs.create_service(cluster='app',serviceName='web',taskDefinition='app',desiredCount=0)


def test_target_bounds_scale_actual_containers_and_deregister_preserves_capacity(runtime,emulator):
    process,endpoint,database,owner=runtime
    ecs=client(endpoint,'ecs');api=client(endpoint,'application-autoscaling')
    service(ecs)
    arn=api.register_scalable_target(**SCOPE,MinCapacity=2,MaxCapacity=3)['ScalableTargetARN']
    settled(ecs)
    deployed=running(ecs);assert len(deployed)==2
    for task in deployed:
        response=docker('exec',task['containers'][0]['runtimeId'],'python3','-c',"import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').read().decode())")
        assert json.loads(response)['environment']=='scaled'
    before={v['taskArn']:v['containers'][0]['runtimeId'] for v in deployed}
    process.kill();process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    settled(ecs)
    assert {v['taskArn']:v['containers'][0]['runtimeId'] for v in running(ecs)}==before
    assert api.describe_scalable_targets(ServiceNamespace='ecs')['ScalableTargets'][0]['ScalableTargetARN']==arn
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=1)
    settled(ecs);assert len(running(ecs))==1
    api.deregister_scalable_target(**SCOPE)
    settled(ecs);assert len(running(ecs))==1
    assert len(api.describe_scaling_activities(**SCOPE)['ScalingActivities'])==2
    ecs.delete_service(cluster='app',service='web',force=True)
    settled(ecs,inactive=True);empty(owner)


def test_schedules_change_real_http_containers_before_and_after_restart(runtime,emulator):
    import datetime as dt
    from test_applicationautoscaling_schedule import wait, count, due
    process,endpoint,database,owner=runtime
    ecs=client(endpoint,'ecs');api=client(endpoint,'application-autoscaling')
    service(ecs)
    api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=3)
    stamp=dt.datetime.now(dt.timezone.utc)+dt.timedelta(seconds=3)
    api.put_scheduled_action(**SCOPE,ScheduledActionName='scheduled',Schedule=stamp.strftime('at(%Y-%m-%dT%H:%M:%S)'),ScalableTargetAction={'MinCapacity':1,'MaxCapacity':1})
    wait(lambda:count(ecs)==1);settled(ecs)
    task=running(ecs)[0]
    response=docker('exec',task['containers'][0]['runtimeId'],'python3','-c',"import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').read().decode())")
    assert json.loads(response)['environment']=='scaled' and due(database) is None
    process.kill();process.wait(timeout=15);emulator(executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    settled(ecs);assert running(ecs)[0]['containers'][0]['runtimeId']==task['containers'][0]['runtimeId']
    api.put_scheduled_action(**SCOPE,ScheduledActionName='stop',Schedule='cron(0 0 1 JAN ? 2099)',StartTime=dt.datetime.now(dt.timezone.utc)+dt.timedelta(seconds=3),ScalableTargetAction={'MinCapacity':0,'MaxCapacity':0})
    wait(lambda:count(ecs)==0);settled(ecs);empty(owner)
    assert len(api.describe_scaling_activities(**SCOPE)['ScalingActivities'])==2
    api.deregister_scalable_target(**SCOPE)
    ecs.delete_service(cluster='app',service='web',force=True)
    settled(ecs,inactive=True)
