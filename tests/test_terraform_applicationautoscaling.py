import os
import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_ecs_runtime import runtime,empty,docker
from test_ecs_services import settled
from test_ecs_service_runtime import running
from test_iam_service_linked import client
from test_applicationautoscaling import SCOPE
from test_discovered_logs import services,until
from test_applicationautoscaling_discovered_role import ROLE,usage
from test_iam_service_linked import delete
from test_rds_discovered_network import count

pytestmark=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1',reason='Requires Docker and cached Python 3.11 Lambda image')


@pytest.mark.parametrize('independent',[False,True],ids=['combined','independent'])
@pytest.mark.parametrize('version',['6.74.0','5.100.0'])
def test_terraform_scalable_target_actual_capacity_import_tags_restart_and_destroy(runtime,emulator,tmp_path,services,independent,version):
    process,endpoint,database,owner=runtime
    scaling_endpoint=endpoint;scaling_database=database;iam_endpoint=endpoint
    if independent:
        services.endpoints['ecs']=endpoint
        ip,iam_endpoint,_=services('iam')
        sp,scaling_endpoint,scaling_database=services('application-autoscaling')
    ecs=client(endpoint,'ecs');api=client(scaling_endpoint,'application-autoscaling');iam=client(iam_endpoint,'iam')
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/applicationautoscaling',work)
    main=work/'main.tf';main.write_text(main.read_text().replace('= 6.70.0','= '+version))
    shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
    if independent:(work/'endpoints.auto.tfvars.json').write_text(json.dumps({'service_endpoints':{'application-autoscaling':scaling_endpoint,'iam':iam_endpoint}}))
    terraform=str(Path('.tools/terraform').resolve())
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    variables=['-var=endpoint='+endpoint,'-var=verify_roles=true']
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    settled(ecs);assert len(running(ecs))==2
    arn=api.describe_scalable_targets(ServiceNamespace='ecs')['ScalableTargets'][0]['ScalableTargetARN']
    identity=iam.get_role(RoleName=ROLE)['Role']['RoleId'];usage(iam,[arn])
    assert json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work))['scaling_role_id']['value']==identity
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
    if independent:
        sp.kill();sp.wait(timeout=15);services('application-autoscaling')
        ip.kill();ip.wait(timeout=15);services('iam')
    settled(ecs);assert running(ecs)[0]['containers'][0]['runtimeId']==before
    assert iam.get_role(RoleName=ROLE)['Role']['RoleId']==identity;usage(iam,[arn])
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy','-auto-approve',*variables)
    empty(owner)
    assert api.describe_scalable_targets(ServiceNamespace='ecs')['ScalableTargets']==[]
    assert api.describe_scheduled_actions(ServiceNamespace='ecs')['ScheduledActions']==[]

    if independent:until(lambda:count(scaling_database,'application_scaling_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'
