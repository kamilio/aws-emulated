import os
import json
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
from test_discovered_logs import services
from test_service_discovery import publish

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1',reason='Requires Docker and cached Python 3.11 Lambda image')


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
@pytest.mark.parametrize('independent', [False, True], ids=['combined', 'independent'])
def test_terraform_policy_alarm_real_scaling_import_updates_restart_and_destroy(runtime,emulator,tmp_path,services,version,independent):
    process,endpoint,database,owner=runtime
    cloudwatch_endpoint=endpoint
    if independent:
        cp,cloudwatch_endpoint,cd=services('cloudwatch')
        services.endpoints.update({'ecs':endpoint,'application-autoscaling':endpoint})
        publish(tmp_path,services.endpoints)
        process.terminate();process.wait(timeout=15)
        process,_,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    ecs=client(endpoint,'ecs');api=client(endpoint,'application-autoscaling');cw=client(cloudwatch_endpoint,'cloudwatch')
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/applicationautoscaling-policy',work)
    main=work/'main.tf';main.write_text(main.read_text().replace('= 6.70.0','= '+version))
    shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
    if independent:(work/'endpoints.auto.tfvars.json').write_text(json.dumps({'service_endpoints':{'cloudwatch':cloudwatch_endpoint}}))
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
    process.kill();process.wait(timeout=15)
    if independent:
        cp.kill();cp.wait(timeout=15);services('cloudwatch')
    emulator(executable=os.environ.get('AWS_MOCK_ECS_BINARY'))
    settled(ecs);assert {v['taskArn']:v['containers'][0]['runtimeId'] for v in running(ecs)}==before
    cw.enable_alarm_actions(AlarmNames=['requests'])
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy','-auto-approve',*variables)
    empty(owner)
    assert api.describe_scaling_policies(ServiceNamespace='ecs')['ScalingPolicies']==[]
    assert cw.describe_alarms()['MetricAlarms']==[]
