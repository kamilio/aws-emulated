import base64
import os
import json
import sqlite3

import pytest

import requests
from botocore.exceptions import ClientError

from test_autoscaling import client as scaling_client,wait_for
from test_elbv2 import client,free_port,network
from test_instances import AMI,ec2_client,vm_tools
from test_discovered_logs import services

SCRIPT=r'''#!/bin/sh
set -eu
mkdir -p /srv/app
cat > /srv/app/server.py <<'APP'
import json,urllib.request
from http.server import BaseHTTPRequestHandler,HTTPServer
request=urllib.request.Request('http://169.254.169.254/latest/api/token',method='PUT',headers={'X-aws-ec2-metadata-token-ttl-seconds':'60'})
token=urllib.request.urlopen(request,timeout=5).read().decode()
request=urllib.request.Request('http://169.254.169.254/latest/meta-data/instance-id',headers={'X-aws-ec2-metadata-token':token})
iid=urllib.request.urlopen(request,timeout=5).read().decode()
class Handler(BaseHTTPRequestHandler):
    healthy=True
    def do_GET(self):
        if self.path=='/unhealthy':Handler.healthy=False
        self.send_response(503 if self.path=='/health' and not Handler.healthy else 200)
        self.send_header('Content-Type','application/json');self.end_headers()
        self.wfile.write(json.dumps({'instance':iid}).encode())
HTTPServer(('0.0.0.0',8080),Handler).serve_forever()
APP
cat > /etc/systemd/system/local-app.service <<'UNIT'
[Unit]
After=network.target
[Service]
ExecStart=/usr/bin/python3 /srv/app/server.py
Restart=always
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable local-app.service
sync
systemctl start local-app.service
'''


@pytest.mark.parametrize('independent',[False,True,'services'],ids=['combined','independent-ec2','independent-services'])
def test_autoscaling_registers_drains_recovers_and_replaces_unhealthy_app(emulator,vm_tools,services,tmp_path,independent):
    qemu,qemu_img,image=vm_tools
    args=('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}')
    binary=None
    if independent:
        binary=os.environ.get('AWS_MOCK_AUTOSCALING_BINARY' if independent=='services' else 'AWS_MOCK_AUTOSCALING_ELBV2_BINARY')
        if not binary:pytest.skip('Set AWS_MOCK_AUTOSCALING_ELBV2_BINARY to cli,autoscaling,elbv2')
        ep,ee,_=services('ec2',*args)
        if independent=='services': lp,le,_=services('elasticloadbalancing')
        args=('--service-endpoints',str(tmp_path/'endpoints.json'))
    process,endpoint,database=emulator(*args,executable=binary)
    ec2=ec2_client(ee if independent else endpoint);api=client(le if independent=='services' else endpoint);asg=scaling_client(endpoint)
    vpc,subnets=network(ec2)
    lb=api.create_load_balancer(Name='scaling-app',Subnets=subnets)['LoadBalancers'][0]
    tg=api.create_target_group(Name='scaling-app',Protocol='HTTP',Port=8080,VpcId=vpc,HealthCheckPath='/health',HealthCheckIntervalSeconds=5,HealthCheckTimeoutSeconds=2,HealthyThresholdCount=2,UnhealthyThresholdCount=2)['TargetGroups'][0]['TargetGroupArn']
    api.modify_target_group_attributes(TargetGroupArn=tg,Attributes=[{'Key':'deregistration_delay.timeout_seconds','Value':'5'}])
    port=free_port();api.create_listener(LoadBalancerArn=lb['LoadBalancerArn'],Port=port,Protocol='HTTP',DefaultActions=[{'Type':'forward','TargetGroupArn':tg}])
    template=ec2.create_launch_template(LaunchTemplateName='scaling-app',LaunchTemplateData={'ImageId':AMI,'InstanceType':'t3.micro','UserData':base64.b64encode(SCRIPT.encode()).decode()})['LaunchTemplate']['LaunchTemplateId']
    name='scaling-app';url=f'http://{lb["DNSName"]}:{port}';session=requests.Session();session.trust_env=False
    def groups():return asg.describe_auto_scaling_groups(AutoScalingGroupNames=[name])['AutoScalingGroups']
    def members(count):return wait_for(lambda:groups()[0]['Instances'],lambda rows:len(rows)==count and all(r['LifecycleState']=='InService' for r in rows),timeout=120)
    def targets():return api.describe_target_health(TargetGroupArn=tg)['TargetHealthDescriptions']
    def ready(count):return wait_for(targets,lambda rows:len(rows)==count and all(t['TargetHealth']['State']=='healthy' for t in rows),timeout=150)
    def instance(iid):return ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
    asg.create_auto_scaling_group(AutoScalingGroupName=name,MinSize=0,MaxSize=2,DesiredCapacity=1,VPCZoneIdentifier=','.join(subnets),LaunchTemplate={'LaunchTemplateId':template},TargetGroupARNs=[tg],HealthCheckType='ELB',HealthCheckGracePeriod=120)
    try:
        first=members(1)[0]['InstanceId'];ready(1)
        assert session.get(url,timeout=5).json()['instance']==first and 'PublicIpAddress' not in instance(first)
        if independent=='services':
            lp.kill();lp.wait(timeout=15);services('elasticloadbalancing');ready(1)
            process.kill();process.wait(timeout=15);process,_,_=emulator(*args,executable=binary)
            assert members(1)[0]['InstanceId']==first
            assert session.get(url,timeout=5).json()['instance']==first
            with sqlite3.connect(database) as db:
                assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('ec2_resources','elbv2_resources')").fetchall()
        asg.set_desired_capacity(AutoScalingGroupName=name,DesiredCapacity=2)
        two={i['InstanceId'] for i in members(2)};ready(2)
        assert {session.get(url,timeout=5).json()['instance'] for _ in range(4)}==two
        asg.detach_load_balancer_target_groups(AutoScalingGroupName=name,TargetGroupARNs=[tg])
        wait_for(lambda:asg.describe_load_balancer_target_groups(AutoScalingGroupName=name)['LoadBalancerTargetGroups'],lambda rows:any(r['State']=='Removing' for r in rows))
        assert session.get(url,timeout=5).status_code==503
        if independent=='services':
            wait_for(lambda:asg.describe_load_balancer_target_groups(AutoScalingGroupName=name)['LoadBalancerTargetGroups'],lambda rows:not rows)
            def released():
                with sqlite3.connect(database) as db:return db.execute('SELECT count(*) FROM autoscaling_target_references').fetchone()[0]==0
            wait_for(released,bool)
        asg.attach_load_balancer_target_groups(AutoScalingGroupName=name,TargetGroupARNs=[tg]);ready(2)
        assert asg.describe_load_balancer_target_groups(AutoScalingGroupName=name)['LoadBalancerTargetGroups'][0]['State']=='InService'
        asg.set_instance_protection(AutoScalingGroupName=name,InstanceIds=[first],ProtectedFromScaleIn=True)
        asg.set_desired_capacity(AutoScalingGroupName=name,DesiredCapacity=1)
        draining=wait_for(targets,lambda rows:any(t['TargetHealth']['State']=='draining' for t in rows))
        removed=next(t['Target']['Id'] for t in draining if t['TargetHealth']['State']=='draining')
        assert instance(removed)['State']['Name']=='running'
        assert {session.get(url,timeout=5).json()['instance'] for _ in range(3)}=={first}
        with sqlite3.connect(database) as db:
            before=json.loads(db.execute('SELECT internal FROM autoscaling_groups').fetchone()[0])
        if independent:
            # Keep Auto Scaling running while EC2 restores the existing guests.
            ep.kill();ep.wait(timeout=15);services('ec2','--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}')
        else:
            process.kill();process.wait(timeout=10);emulator(executable=binary)
        assert members(1)[0]['InstanceId']==first
        def recovered():
            assert any(m['InstanceId']==first for m in groups()[0]['Instances']),groups()
            try:return session.get(url,timeout=1).json().get('instance')==first
            except (requests.RequestException,ValueError):return False
        wait_for(recovered,bool,timeout=150);ready(1)
        with sqlite3.connect(database) as db:
            after=json.loads(db.execute('SELECT internal FROM autoscaling_groups').fetchone()[0])
        assert after['memberTimes'][first]==before['memberTimes'][first]
        assert (after.get('memberWarmups') or {}).get(first)==(before.get('memberWarmups') or {}).get(first)
        if independent:assert after['ec2Generation']!=before['ec2Generation'] and after['healthStarts'][first]>before['memberTimes'][first]
        assert instance(removed)['State']['Name']=='terminated'
        asg.update_auto_scaling_group(AutoScalingGroupName=name,HealthCheckGracePeriod=0)
        asg.suspend_processes(AutoScalingGroupName=name,ScalingProcesses=['Launch'])
        assert session.get(url+'/unhealthy',timeout=5).json()['instance']==first
        wait_for(lambda:groups()[0]['Instances'],lambda rows:any(i['InstanceId']==first and i['LifecycleState']=='Terminating' for i in rows),timeout=25)
        assert instance(first)['State']['Name']=='running'
        asg.update_auto_scaling_group(AutoScalingGroupName=name,HealthCheckGracePeriod=120)
        asg.resume_processes(AutoScalingGroupName=name,ScalingProcesses=['Launch'])
        replacement=wait_for(lambda:members(1),lambda rows:rows[0]['InstanceId']!=first,timeout=150)[0]['InstanceId']
        ready(1);assert session.get(url,timeout=5).json()['instance']==replacement
        assert instance(first)['State']['Name']=='terminated'
    finally:
        api.modify_target_group_attributes(TargetGroupArn=tg,Attributes=[{'Key':'deregistration_delay.timeout_seconds','Value':'0'}])
        asg.delete_auto_scaling_group(AutoScalingGroupName=name,ForceDelete=True)
        wait_for(groups,lambda rows:not rows,timeout=120)
        api.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn']);wait_for(lambda:delete_target_group(api,tg),bool)
        ec2.delete_launch_template(LaunchTemplateId=template)
        for subnet in subnets:wait_for(lambda:delete_subnet(ec2,subnet),bool)
        ec2.delete_vpc(VpcId=vpc)



def delete_target_group(api,arn):
    try:api.delete_target_group(TargetGroupArn=arn);return True
    except ClientError as error:
        if error.response['Error']['Code']!='ResourceInUse':raise
        return False


def delete_subnet(ec2,subnet):
    try:ec2.delete_subnet(SubnetId=subnet);return True
    except ClientError as error:
        if error.response['Error']['Code']!='DependencyViolation':raise
        return False


def test_target_group_references_survive_disabled_modules(emulator):
    import os
    import pytest
    from test_launch_templates import error
    asg_binary=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY')
    elb_binary=os.environ.get('AWS_MOCK_ELBV2_ONLY_BINARY')
    if not asg_binary or not elb_binary:pytest.skip('Set standalone Auto Scaling and ELBv2 binary paths')
    process,endpoint,_=emulator();ec2=ec2_client(endpoint);api=client(endpoint);asg=scaling_client(endpoint)
    vpc,subnets=network(ec2)
    tg=api.create_target_group(Name='module-group',Protocol='HTTP',Port=8080,VpcId=vpc)['TargetGroups'][0]['TargetGroupArn']
    template=ec2.create_launch_template(LaunchTemplateName='module-group',LaunchTemplateData={'ImageId':AMI,'InstanceType':'t3.micro'})['LaunchTemplate']['LaunchTemplateId']
    asg.create_auto_scaling_group(AutoScalingGroupName='module-group',MinSize=0,MaxSize=1,DesiredCapacity=0,VPCZoneIdentifier=','.join(subnets),LaunchTemplate={'LaunchTemplateId':template},TargetGroupARNs=[tg])
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=asg_binary)
    assert asg.describe_auto_scaling_groups()['AutoScalingGroups'][0]['TargetGroupARNs']==[tg]
    error('NotImplemented',asg.attach_load_balancer_target_groups,AutoScalingGroupName='module-group',TargetGroupARNs=[tg])
    error('NotImplemented',asg.detach_load_balancer_target_groups,AutoScalingGroupName='module-group',TargetGroupARNs=[tg])
    assert asg.describe_auto_scaling_groups()['AutoScalingGroups'][0]['TargetGroupARNs']==[tg]
    asg.set_desired_capacity(AutoScalingGroupName='module-group',DesiredCapacity=1)
    wait_for(lambda:asg.describe_scaling_activities(AutoScalingGroupName='module-group')['Activities'],lambda rows:rows and rows[0]['StatusCode']=='Failed')
    asg.set_desired_capacity(AutoScalingGroupName='module-group',DesiredCapacity=0)
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=elb_binary)
    error('NotImplemented',asg.describe_auto_scaling_groups)
    error('ResourceInUse',api.delete_target_group,TargetGroupArn=tg)
    process.kill();process.wait(timeout=10);emulator()
    assert asg.describe_auto_scaling_groups()['AutoScalingGroups'][0]['TargetGroupARNs']==[tg]
    asg.detach_load_balancer_target_groups(AutoScalingGroupName='module-group',TargetGroupARNs=[tg])
    api.delete_target_group(TargetGroupArn=tg)
    asg.delete_auto_scaling_group(AutoScalingGroupName='module-group',ForceDelete=True)
    wait_for(lambda:asg.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows)
    ec2.delete_launch_template(LaunchTemplateId=template)
    for subnet in subnets:wait_for(lambda:delete_subnet(ec2,subnet),bool)
    ec2.delete_vpc(VpcId=vpc)
