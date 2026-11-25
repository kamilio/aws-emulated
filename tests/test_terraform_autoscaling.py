import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_autoscaling import client,wait_for
from test_instances import AMI,ec2_client,vm_tools,wait_application


def test_terraform_asg_actual_guests_versions_capacity_restart_and_destroy(emulator,vm_tools,tmp_path):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    qemu,qemu_img,image=vm_tools
    process,endpoint,_=emulator('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}')
    ec2=ec2_client(endpoint);api=client(endpoint)
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/autoscaling',work)
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,text=True,capture_output=True,timeout=240)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def output():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    def members(name,count):
        return wait_for(lambda:api.describe_auto_scaling_groups(AutoScalingGroupNames=[name])['AutoScalingGroups'][0]['Instances'],lambda rows:len(rows)==count and all(i['LifecycleState']=='InService' for i in rows),timeout=120)
    def application(iid):
        info=ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
        return wait_application(info['PublicIpAddress'],ec2,iid).strip()
    variables=['-var=endpoint='+endpoint]
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables)
    first=output();assert first['version']==1
    initial=members(first['group_name'],1)[0]['InstanceId']
    assert application(initial)=='version-one'
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=greeting=version-two','-var=capacity=2']
    run('apply','-auto-approve',*variables);second=output()
    assert second['template_id']==first['template_id'] and second['version']==2
    current=members(first['group_name'],2)
    assert initial in {i['InstanceId'] for i in current}
    assert {application(i['InstanceId']) for i in current}=={'version-one','version-two'}
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    process.kill();process.wait(timeout=10);emulator()
    assert {i['InstanceId'] for i in members(first['group_name'],2)}=={i['InstanceId'] for i in current}
    for item in current:assert application(item['InstanceId']) in ['version-one','version-two']
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables[-1]='-var=capacity=1'
    run('apply','-auto-approve',*variables)
    assert len(members(first['group_name'],1))==1
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy','-auto-approve',*variables)
    assert api.describe_auto_scaling_groups()['AutoScalingGroups']==[]
    assert ec2.describe_volumes()['Volumes']==[]
    assert ec2.describe_network_interfaces()['NetworkInterfaces']==[]
