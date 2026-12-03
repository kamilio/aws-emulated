import json
import os
import shutil
import subprocess
from pathlib import Path
import pytest
from test_discovered_logs import services, until
from test_rds_discovered_network import count

from test_iam_service_linked import client,delete


@pytest.mark.parametrize('independent,version',[(False,'6.70.0'),(True,'5.100.0'),(True,'6.74.0')])
def test_terraform_discovers_automatic_service_role_through_import_restart_and_destroy(emulator,tmp_path,services,independent,version):
    if independent:
        iam_process,iam_endpoint,_=services('iam');services('sts')
        process,endpoint,database=services('ecs','--docker','/does-not-exist')
        def restart():
            process.kill();process.wait(timeout=15);services('ecs','--docker','/does-not-exist')
            iam_process.kill();iam_process.wait(timeout=15);services('iam')
    else:
        process,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_ECS_IAM_BINARY'))
        iam_endpoint=endpoint
        def restart():
            process.kill();process.wait(timeout=15);emulator(executable=os.environ.get('AWS_MOCK_ECS_IAM_BINARY'))
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/iam-auto-ecs',work)
    if version!='6.70.0':
        main=work/'main.tf';main.write_text(main.read_text().replace('= 6.70.0','= '+version))
        shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
    terraform=str(Path('.tools/terraform').resolve())
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    variables=['-var=endpoint='+endpoint]
    if independent:variables+=['-var=service_endpoints='+json.dumps(services.endpoints)]
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    outputs={k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    assert outputs['role_arn']=='arn:aws:iam::000000000000:role/aws-service-role/ecs.amazonaws.com/AWSServiceRoleForECS'
    api=client(iam_endpoint)
    result=delete(api,'AWSServiceRoleForECS')[1]
    assert result['Status']=='FAILED' and result['Reason']['RoleUsageList']==[{'Region':'us-east-1','Resources':['arn:aws:ecs:us-east-1:000000000000:cluster/automatic-role']}]
    subprocess.run([terraform,'state','rm','aws_ecs_cluster.app'],cwd=work,check=True,capture_output=True)
    run('import',*variables,'aws_ecs_cluster.app','automatic-role')
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=environment=staging'];run('apply','-auto-approve',*variables)
    assert client(endpoint,'ecs').list_tags_for_resource(resourceArn='arn:aws:ecs:us-east-1:000000000000:cluster/automatic-role')['tags']==[{'key':'Environment','value':'staging'}]
    restart()
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    assert api.get_role(RoleName='AWSServiceRoleForECS')['Role']['RoleId']==outputs['role_id']
    run('destroy','-auto-approve',*variables)
    assert api.get_role(RoleName='AWSServiceRoleForECS')['Role']['RoleId']==outputs['role_id']
    if independent:until(lambda:count(database,'ecs_cluster_roles')==0)
    _,result=delete(api,'AWSServiceRoleForECS');assert result['Status']=='SUCCEEDED'
