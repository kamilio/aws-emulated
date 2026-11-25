import json
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_instances import AMI, vm_tools, ec2_client, wait_application
from test_sns import client


def test_terraform_instance_profile_updates_metadata_restart_and_destroy(emulator,vm_tools,tmp_path):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    qemu,qemu_img,image=vm_tools
    process,endpoint,_=emulator('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}')
    ec2=ec2_client(endpoint)
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/instance-profile',work)
    def run(*args):
        result=subprocess.run([terraform,*args,'-input=false','-no-color'],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def output():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    variables=['-var=endpoint='+endpoint]
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    first=output();iid=first['instance_id']
    assert wait_application(first['public_ip'],ec2,iid).startswith('Terraform launched')
    session=requests.Session();session.trust_env=False
    assert session.get('http://'+first['public_ip']+':8080/identity.json',timeout=5).json()['instanceId']==iid
    assert ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['IamInstanceProfile']['Arn']==first['profile']
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=profile=second','-var=tokens=optional']
    run('apply','-auto-approve',*variables);second=output()
    assert second['instance_id']==iid and second['profile']!=first['profile']
    described=ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
    assert described['MetadataOptions']['HttpTokens']=='optional'
    assert described['IamInstanceProfile']['Arn']==second['profile']
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    process.kill();process.wait(timeout=10);emulator()
    assert wait_application(first['public_ip'],ec2,iid).startswith('Terraform launched')
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy','-auto-approve',*variables)
    assert ec2.describe_iam_instance_profile_associations()['IamInstanceProfileAssociations']==[]
    assert client(endpoint,'iam').list_instance_profiles()['InstanceProfiles']==[]
