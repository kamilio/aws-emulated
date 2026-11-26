import json
import os
import shutil
import subprocess
from pathlib import Path

from test_iam_service_linked import client


def test_terraform_service_linked_roles_import_update_restart_and_destroy(emulator,tmp_path):
    process,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_IAM_BINARY'))
    api=client(endpoint)
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/iam-service-linked',work)
    terraform=str(Path('.tools/terraform').resolve())
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout
    variables=['-var=endpoint='+endpoint]
    run('init','-lockfile=readonly')
    run('apply','-auto-approve',*variables)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    outputs={k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    ids={v['RoleName']:v['RoleId'] for v in api.list_roles()['Roles']}
    for resource in ['autoscaling','ecs']:
        address='aws_iam_service_linked_role.'+resource
        subprocess.run([terraform,'state','rm',address],cwd=work,check=True,capture_output=True)
        run('import',*variables,address,outputs[resource+'_arn'])
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=description=Changed service role','-var=environment=staging']
    run('apply','-auto-approve',*variables)
    assert all(v['Description']=='Changed service role' for v in api.list_roles()['Roles'])
    assert {v['RoleName']:v['RoleId'] for v in api.list_roles()['Roles']}==ids
    for name in ids:
        assert {v['Key']:v['Value'] for v in api.list_role_tags(RoleName=name)['Tags']}=={'ManagedBy':'Terraform','Environment':'staging'}
    process.kill();process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_IAM_BINARY'))
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy','-auto-approve',*variables)
    assert api.list_roles()['Roles']==[]
