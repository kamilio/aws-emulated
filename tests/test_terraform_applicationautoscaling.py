import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_ecs_runtime import runtime,empty,docker
from test_ecs_services import settled
from test_ecs_service_runtime import running
from test_iam_service_linked import client
from test_applicationautoscaling import SCOPE

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1',reason='Requires Docker and cached Python 3.11 Lambda image')


def test_terraform_scalable_target_actual_capacity_import_tags_restart_and_destroy(runtime,emulator,tmp_path):
    process,endpoint,database,owner=runtime
    ecs=client(endpoint,'ecs');api=client(endpoint,'application-autoscaling')
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/applicationautoscaling',work)
    terraform=str(Path('.tools/terraform').resolve())
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    variables=['-var=endpoint='+endpoint]
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    settled(ecs);assert len(running(ecs))==2
    for task in running(ecs):
        assert docker('exec',task['containers'][0]['runtimeId'],'python3','-c',"import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').status)").strip()=='200'
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    subprocess.run([terraform,'state','rm','aws_appautoscaling_target.app'],cwd=work,check=True,capture_output=True)
    run('import',*variables,'aws_appautoscaling_target.app','ecs/service/app/web/ecs:service:DesiredCount')
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=capacity=1','-var=environment=staging','-var=schedule=cron(0 10 * * ? *)','-var=timezone=Asia/Kathmandu','-var=schedule_start=2099-02-01T00:00:00Z']
    run('apply','-auto-approve',*variables)
    settled(ecs);assert len(running(ecs))==1
    scheduled=api.describe_scheduled_actions(**SCOPE)['ScheduledActions'][0]
    assert scheduled['Schedule']=='cron(0 10 * * ? *)' and scheduled['Timezone']=='Asia/Kathmandu'
    assert scheduled['ScalableTargetAction']=={'MinCapacity':2,'MaxCapacity':2}
    assert scheduled['StartTime'].isoformat()=='2099-02-01T00:00:00+00:00'
    target=api.describe_scalable_targets(ServiceNamespace='ecs')['ScalableTargets'][0]
    assert api.list_tags_for_resource(ResourceARN=target['ScalableTargetARN'])['Tags']=={'Environment':'staging','ManagedBy':'Terraform'}
    before=running(ecs)[0]['containers'][0]['runtimeId']
    process.kill();process.wait(timeout=15);emulator(executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    settled(ecs);assert running(ecs)[0]['containers'][0]['runtimeId']==before
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy','-auto-approve',*variables)
    empty(owner)
    assert api.describe_scalable_targets(ServiceNamespace='ecs')['ScalableTargets']==[]
    assert api.describe_scheduled_actions(ServiceNamespace='ecs')['ScheduledActions']==[]
