import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_ecs_runtime import runtime, empty
from test_ecs_services import settled
from test_ecs_service_runtime import running
from test_iam_service_linked import client
from test_applicationautoscaling import SCOPE, count
from test_applicationautoscaling_schedule import wait
from test_applicationautoscaling_policy import fire
from test_cloudwatch_alarms import datapoint, state

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1',reason='Requires Docker and cached Python 3.11 Lambda image')


def test_terraform_policy_alarm_real_scaling_import_updates_restart_and_destroy(runtime,emulator,tmp_path):
    process,endpoint,database,owner=runtime
    ecs=client(endpoint,'ecs');api=client(endpoint,'application-autoscaling');cw=client(endpoint,'cloudwatch')
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/applicationautoscaling-policy',work)
    terraform=str(Path('.tools/terraform').resolve())
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    variables=['-var=endpoint='+endpoint]
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    assert count(ecs)==0
    datapoint(cw,15);state(cw,'ALARM');wait(lambda:count(ecs)==1);settled(ecs)
    assert len(running(ecs))==1
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    subprocess.run([terraform,'state','rm','aws_appautoscaling_policy.app'],cwd=work,check=True,capture_output=True)
    run('import',*variables,'aws_appautoscaling_policy.app','ecs/service/app/web/ecs:service:DesiredCount/scale')
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=increment=2','-var=cooldown=1']
    run('apply','-auto-approve',*variables)
    fire(cw,15);wait(lambda:count(ecs)==3);settled(ecs)
    assert len(running(ecs))==3
    cw.disable_alarm_actions(AlarmNames=['requests'])
    before={v['taskArn']:v['containers'][0]['runtimeId'] for v in running(ecs)}
    process.kill();process.wait(timeout=15);emulator(executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    settled(ecs);assert {v['taskArn']:v['containers'][0]['runtimeId'] for v in running(ecs)}==before
    cw.enable_alarm_actions(AlarmNames=['requests'])
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy','-auto-approve',*variables)
    empty(owner)
    assert api.describe_scaling_policies(ServiceNamespace='ecs')['ScalingPolicies']==[]
    assert cw.describe_alarms()['MetricAlarms']==[]
