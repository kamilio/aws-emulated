import json
import shutil
import subprocess
from pathlib import Path

import pytest
import requests

from test_autoscaling import client as scaling_client,wait_for
from test_elbv2 import client,free_port
from test_instances import AMI,ec2_client,vm_tools


def test_terraform_scaling_private_apps_through_load_balancer(emulator,vm_tools,tmp_path):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    qemu,qemu_img,image=vm_tools
    process,endpoint,_=emulator('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}')
    api=client(endpoint);asg=scaling_client(endpoint);ec2=ec2_client(endpoint);port=free_port()
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/autoscaling-elbv2',work)
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,text=True,capture_output=True,timeout=240)
        assert result.returncode==0,(result.stdout+result.stderr)[-8000:]
        return result.stdout+result.stderr
    def output():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    variables=['-var=endpoint='+endpoint,f'-var=listener_port={port}'];session=requests.Session();session.trust_env=False
    def ready(tg,count):return wait_for(lambda:api.describe_target_health(TargetGroupArn=tg)['TargetHealthDescriptions'],lambda rows:len(rows)==count and all(t['TargetHealth']['State']=='healthy' for t in rows),timeout=150)
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables);first=output();url=f'http://{first["address"]}:{port}';tg=first['target_group_arn'];name=first['group_name']
    initial=ready(tg,1)[0]['Target']['Id'];assert session.get(url,timeout=5).text.strip()=='version-one'
    assert 'PublicIpAddress' not in ec2.describe_instances(InstanceIds=[initial])['Reservations'][0]['Instances'][0]
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=greeting=version-two','-var=capacity=2'];run('apply','-auto-approve',*variables);ready(tg,2)
    assert {session.get(url,timeout=5).text.strip() for _ in range(4)}=={'version-one','version-two'}
    before={i['InstanceId'] for i in asg.describe_auto_scaling_groups(AutoScalingGroupNames=[name])['AutoScalingGroups'][0]['Instances']}
    assert initial in before
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    process.kill();process.wait(timeout=10);emulator();ready(tg,2)
    # Old health survives restart briefly; wait until applications actually answer.
    def greetings():
        try:
            responses=[session.get(url,timeout=3) for _ in range(4)]
            return {r.text.strip() for r in responses if r.status_code==200}
        except requests.RequestException:return set()
    wait_for(greetings,lambda values:values=={'version-one','version-two'},timeout=150)
    assert {i['InstanceId'] for i in asg.describe_auto_scaling_groups(AutoScalingGroupNames=[name])['AutoScalingGroups'][0]['Instances']}==before
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables[-1]='-var=capacity=1';run('apply','-auto-approve',*variables);ready(tg,1)
    wait_for(lambda:asg.describe_auto_scaling_groups(AutoScalingGroupNames=[name])['AutoScalingGroups'][0]['Instances'],lambda rows:len(rows)==1,timeout=120)
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy','-auto-approve',*variables)
    assert asg.describe_auto_scaling_groups()['AutoScalingGroups']==[]
    assert api.describe_load_balancers()['LoadBalancers']==[] and api.describe_target_groups()['TargetGroups']==[]
    assert ec2.describe_network_interfaces()['NetworkInterfaces']==[] and ec2.describe_volumes()['Volumes']==[]
