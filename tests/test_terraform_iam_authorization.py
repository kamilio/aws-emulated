"""The IAM Terraform lifecycle runs with a scoped issued key, including denial and recovery."""
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest

from test_discovered_credentials import api
from test_discovered_logs import services
from test_iam_authorization import policy,grant,denied


@pytest.mark.parametrize('version',['5.100.0','6.74.0'])
def test_scoped_iam_terraform_lifecycle(services,tmp_path,version):
    process,endpoint,_=services('iam');iam=api('iam',endpoint)
    _,sts_endpoint,_=services('sts')
    iam.create_user(UserName='terraform-operator')
    key=iam.create_access_key(UserName='terraform-operator')['AccessKey']
    resources=[f'arn:aws:iam::111122223333:{kind}/application/*' for kind in ['user','role','group','instance-profile','policy']]
    document=policy(grant('iam:*',resources),grant(['iam:GetPolicy','iam:GetPolicyVersion'],'arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole'))
    iam.put_user_policy(UserName='terraform-operator',PolicyName='scope',PolicyDocument=document)
    boundary=iam.create_policy(PolicyName='terraform-boundary',PolicyDocument=document)['Policy']['Arn']
    iam.put_user_permissions_boundary(UserName='terraform-operator',PermissionsBoundary=boundary)
    caller=api('iam',endpoint,key);denied(caller.get_user,UserName='terraform-operator')
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/iam',work)
    config=work/'main.tf';text=config.read_text().replace('= 6.70.0','= '+version)
    text=text.replace('  access_key                  = "test"\n','').replace('  secret_key                  = "test"\n','')
    text=text.replace('sts = var.endpoint','sts = '+json.dumps(sts_endpoint));config.write_text(text)
    shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
    variables={'endpoint':endpoint};terraform=str(Path('.tools/terraform').resolve())
    environment=dict(os.environ,AWS_ACCESS_KEY_ID=key['AccessKeyId'],AWS_SECRET_ACCESS_KEY=key['SecretAccessKey'],AWS_DEFAULT_REGION='us-east-1')
    environment.pop('AWS_SESSION_TOKEN',None)
    def run(*args,success=True):
        (work/'settings.auto.tfvars.json').write_text(json.dumps(variables))
        flags=[] if args[0]=='state' else ['-input=false','-no-color']
        result=subprocess.run([terraform,args[0],*flags,*args[1:]],cwd=work,env=environment,text=True,capture_output=True,timeout=180)
        output=result.stdout+result.stderr
        if success:assert result.returncode==0,output[-18000:]
        else:assert result.returncode!=0 and 'AccessDenied' in output,output[-18000:]
        return output
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    for resource,identity in [('aws_iam_role.app','rust-terraform-app-role'),('aws_iam_user.app','rust-terraform-developer'),('aws_iam_instance_profile.app','rust-terraform-profile'),('aws_iam_policy.app','arn:aws:iam::111122223333:policy/application/rust-terraform-app-policy')]:
        run('state','rm',resource);run('import',resource,identity)
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables.update(description='Updated scoped role',action='s3:PutObject');run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    iam.put_user_policy(UserName='terraform-operator',PolicyName='refuse',PolicyDocument=policy(grant('iam:GetRole',effect='Deny')))
    run('plan',success=False)
    iam.delete_user_policy(UserName='terraform-operator',PolicyName='refuse')
    process.kill();process.wait(timeout=10);services('iam')
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert caller.get_role(RoleName='rust-terraform-app-role')['Role']['Description']=='Updated scoped role'
    run('destroy','-auto-approve')
    assert iam.list_roles()['Roles']==[] and iam.list_groups()['Groups']==[] and iam.list_instance_profiles()['InstanceProfiles']==[]
    assert [u['UserName'] for u in iam.list_users()['Users']]==['terraform-operator']
    assert [p['Arn'] for p in iam.list_policies(Scope='Local')['Policies']]==[boundary]
