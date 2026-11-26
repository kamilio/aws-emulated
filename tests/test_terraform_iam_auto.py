import json
import os
import shutil
import subprocess
from pathlib import Path

from test_iam_service_linked import client,delete


def test_terraform_discovers_automatic_service_role_through_import_restart_and_destroy(emulator,tmp_path):
    process,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_ECS_IAM_BINARY'))
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/iam-auto-ecs',work)
    terraform=str(Path('.tools/terraform').resolve())
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    variables=['-var=endpoint='+endpoint]
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    outputs={k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    assert outputs['role_arn']=='arn:aws:iam::000000000000:role/aws-service-role/ecs.amazonaws.com/AWSServiceRoleForECS'
    subprocess.run([terraform,'state','rm','aws_ecs_cluster.app'],cwd=work,check=True,capture_output=True)
    run('import',*variables,'aws_ecs_cluster.app','automatic-role')
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    process.kill();process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_ECS_IAM_BINARY'))
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    api=client(endpoint)
    assert api.get_role(RoleName='AWSServiceRoleForECS')['Role']['RoleId']==outputs['role_id']
    run('destroy','-auto-approve',*variables)
    assert api.get_role(RoleName='AWSServiceRoleForECS')['Role']['RoleId']==outputs['role_id']
    _,result=delete(api,'AWSServiceRoleForECS');assert result['Status']=='SUCCEEDED'
