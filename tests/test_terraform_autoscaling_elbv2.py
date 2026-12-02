import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import requests

from test_autoscaling import client as scaling_client,wait_for
from test_elbv2 import client,free_port
from test_instances import AMI,ec2_client,vm_tools
from test_discovered_logs import services


@pytest.mark.parametrize('independent',[False,True],ids=['combined','independent'])
@pytest.mark.parametrize('version',['6.70.0','5.100.0','6.74.0'])
def test_terraform_scaling_private_apps_through_load_balancer(emulator,vm_tools,tmp_path,services,independent,version):
    terraform=shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():pytest.skip('Terraform is required')
    qemu,qemu_img,image=vm_tools
    args=('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}')
    binary=os.environ.get('AWS_MOCK_AUTOSCALING_FULL_BINARY')
    if independent:
        binary=os.environ.get('AWS_MOCK_AUTOSCALING_BINARY')
        if not binary:pytest.skip('Set AWS_MOCK_AUTOSCALING_BINARY')
        ep,ee,_=services('ec2',*args)
        lp,le,_=services('elasticloadbalancing')
        process,endpoint,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=binary)
    else:
        process,endpoint,_=emulator(*args,executable=binary);ee=le=endpoint
    api=client(le);asg=scaling_client(endpoint);ec2=ec2_client(ee);port=free_port()
    work=tmp_path/'terraform';shutil.copytree('tests/terraform/autoscaling-elbv2',work)
    if version!='6.70.0':
        main=work/'main.tf';main.write_text(main.read_text().replace('= 6.70.0','= '+version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/(version+'.lock.hcl'),work/'.terraform.lock.hcl')
    def run(*args):
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*args[1:]],cwd=work,env=dict(os.environ,TMPDIR=str(tmp_path.parent.resolve())),text=True,capture_output=True,timeout=240)
        assert result.returncode==0,(result.stdout+result.stderr)[-8000:]
        return result.stdout+result.stderr
    def output():return {k:v['value'] for k,v in json.loads(subprocess.check_output([terraform,'output','-json'],cwd=work)).items()}
    variables=['-var=endpoint='+endpoint,f'-var=listener_port={port}'];session=requests.Session();session.trust_env=False
    if independent:variables+=['-var=service_endpoints='+json.dumps({'ec2':ee,'elasticloadbalancing':le,'autoscaling':endpoint})]
    def ready(tg,count):return wait_for(lambda:api.describe_target_health(TargetGroupArn=tg)['TargetHealthDescriptions'],lambda rows:len(rows)==count and all(t['TargetHealth']['State']=='healthy' for t in rows),timeout=150)
    run('init','-lockfile=readonly');run('apply','-auto-approve',*variables);first=output();url=f'http://{first["address"]}:{port}';tg=first['target_group_arn'];name=first['group_name']
    initial=ready(tg,1)[0]['Target']['Id'];assert session.get(url,timeout=5).text.strip()=='version-one'
    assert 'PublicIpAddress' not in ec2.describe_instances(InstanceIds=[initial])['Reservations'][0]['Instances'][0]
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    lb=api.describe_load_balancers()['LoadBalancers'][0]['LoadBalancerArn']
    listener=api.describe_listeners(LoadBalancerArn=lb)['Listeners'][0]['ListenerArn']
    for resource,identifier in [('aws_autoscaling_group.app',name),('aws_launch_template.app',first['template_id']),('aws_lb.app',lb),('aws_lb_target_group.app',tg),('aws_lb_listener.app',listener)]:
        subprocess.run([terraform,'state','rm',resource],cwd=work,check=True,capture_output=True)
        run('import',*variables,resource,identifier)
    run('plan','-out=import.tfplan',*variables)
    plan=json.loads(subprocess.check_output([terraform,'show','-json','import.tfplan'],cwd=work))
    changes={r['address']:r['change'] for r in plan['resource_changes'] if r['change']['actions']!=['no-op']}
    assert set(changes)=={'aws_autoscaling_group.app','aws_launch_template.app'},changes
    allowed={'aws_autoscaling_group.app':{'force_delete','force_delete_warm_pool','ignore_failed_scaling_activities','wait_for_capacity_timeout','capacity_reservation_specification'},'aws_launch_template.app':{'update_default_version','default_version'}}
    for address,change in changes.items():
        assert change['actions']==['update'],change
        fields={key for key in change['before'].keys()|change['after'].keys() if change['before'].get(key)!=change['after'].get(key)}
        assert fields and fields<=allowed[address],fields
        if 'capacity_reservation_specification' in fields:
            assert change['before']['capacity_reservation_specification']==[{'capacity_reservation_preference':None,'capacity_reservation_target':[]}]
            assert change['after']['capacity_reservation_specification']==[{'capacity_reservation_preference':'','capacity_reservation_target':[]}]
    run('apply','-auto-approve','import.tfplan')
    assert ready(tg,1)[0]['Target']['Id']==initial
    assert ec2.describe_launch_templates(LaunchTemplateIds=[first['template_id']])['LaunchTemplates'][0]['LatestVersionNumber']==1
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    variables+=['-var=greeting=version-two','-var=capacity=2'];run('apply','-auto-approve',*variables);ready(tg,2)
    assert {session.get(url,timeout=5).text.strip() for _ in range(4)}=={'version-one','version-two'}
    before={i['InstanceId'] for i in asg.describe_auto_scaling_groups(AutoScalingGroupNames=[name])['AutoScalingGroups'][0]['Instances']}
    assert initial in before
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    if independent:
        lp.kill();lp.wait(timeout=15);services('elasticloadbalancing')
        ep.kill();ep.wait(timeout=15);services('ec2',*args)
    ready(tg,2)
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
