import base64
import os
from pathlib import Path

import pytest
import requests

from test_instances import AMI, ec2_client, vm_tools, wait_application
from test_ec2_ssm import PUBLIC_AMI, parameter, error
from test_ssm import client
from test_ebs_attachments import network
from test_autoscaling import client as scaling_client, wait_for


def start(emulator, vm_tools, executable=None, arguments=()):
    qemu,qemu_img,image=vm_tools
    amazon=Path(os.environ.get('AWS_MOCK_TEST_AMAZON_LINUX_IMAGE','.tools/images/al2023-kvm-2023.12.20261127.0-kernel-6.1-x86_64.xfs.gpt.qcow2')).resolve()
    if not amazon.is_file():pytest.skip('Requires the Amazon Linux 2023 x86_64 KVM image')
    return emulator('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}','--ec2-image',f'{PUBLIC_AMI}={amazon}',*arguments,executable=executable or os.environ.get('AWS_MOCK_AMI_SSM_BINARY'))


def script():
    return Path('tests/terraform/ec2-ssm/user-data.sh').read_text()


def app(ec2, instance):
    body=wait_application(instance['PublicIpAddress'],ec2,instance['InstanceId'])
    assert body.startswith('Terraform launched a real Linux application\n')
    http=requests.Session();http.trust_env=False
    url='http://'+instance['PublicIpAddress']+':8080/'
    assert http.get(url+'identity.json',timeout=5).json()['instanceId']==instance['InstanceId']
    return body,http.get(url+'os-release',timeout=5).text


def test_native_alias_rotation_pins_idempotency_and_recovery_without_ssm(emulator,vm_tools):
    process,endpoint,database=start(emulator,vm_tools);ec2=ec2_client(endpoint);ssm=client(endpoint)
    vpc,subnet,group=network(ec2);parameter(ssm)
    tid=ec2.create_launch_template(LaunchTemplateName='native-ssm',LaunchTemplateData={
        'ImageId':'resolve:ssm:/app/image','InstanceType':'t3.micro','SecurityGroupIds':[group],
        'UserData':base64.b64encode(script().encode()).decode(),
        'BlockDeviceMappings':[{'DeviceName':'/dev/vda','Ebs':{'VolumeSize':25,'VolumeType':'gp3'}}]
    })['LaunchTemplate']['LaunchTemplateId']
    ec2.create_launch_template_version(LaunchTemplateId=tid,SourceVersion='1',LaunchTemplateData={'ImageId':'resolve:ssm:/app/image:1'})
    request=dict(ImageId='resolve:ssm:/app/image',InstanceType='t3.micro',MinCount=1,MaxCount=1,SubnetId=subnet,SecurityGroupIds=[group],UserData=script(),ClientToken='alias-retry')
    instances=[]
    try:
        old=ec2.run_instances(**request)['Instances'][0];instances.append(old['InstanceId'])
        initial,release=app(ec2,old);assert 'ID=debian' in release and old['ImageId']==AMI
        parameter(ssm,value=PUBLIC_AMI,Overwrite=True)
        assert ec2.run_instances(**request)['Instances'][0]['InstanceId']==old['InstanceId']
        process.kill();process.wait(timeout=15)
        binary=os.environ.get('AWS_MOCK_EC2_ONLY_BINARY')
        if binary:
            process,_,_=start(emulator,vm_tools,executable=binary)
            assert ec2.run_instances(**request)['Instances'][0]['InstanceId']==old['InstanceId']
            error('NotImplemented',ec2.run_instances,**dict(request,ClientToken='new-without-ssm'))
            assert app(ec2,old)[0]==initial
            process.kill();process.wait(timeout=15)
        process,_,_=start(emulator,vm_tools)
        assert ec2.run_instances(**request)['Instances'][0]['InstanceId']==old['InstanceId']
        assert app(ec2,old)[0]==initial
        launched=[]
        for version in ['1','2']:
            instance=ec2.run_instances(LaunchTemplate={'LaunchTemplateId':tid,'Version':version},MinCount=1,MaxCount=1,SubnetId=subnet)['Instances'][0]
            instances.append(instance['InstanceId']);launched.append(instance)
        current,pinned=launched
        assert current['ImageId']==PUBLIC_AMI and pinned['ImageId']==AMI
        assert 'ID="amzn"' in app(ec2,current)[1]
        assert 'ID=debian' in app(ec2,pinned)[1]
        assert app(ec2,old)[0]==initial
        ssm.delete_parameter(Name='/app/image')
        error('InvalidAMIID.NotFound',ec2.run_instances,LaunchTemplate={'LaunchTemplateId':tid},MinCount=1,MaxCount=1,SubnetId=subnet)
        ec2.delete_launch_template(LaunchTemplateId=tid)
        assert ec2.run_instances(**request)['Instances'][0]['InstanceId']==old['InstanceId']
    finally:
        for iid in instances:ec2.terminate_instances(InstanceIds=[iid],Force=True)
        for lt in ec2.describe_launch_templates()['LaunchTemplates']:ec2.delete_launch_template(LaunchTemplateId=lt['LaunchTemplateId'])
        ec2.delete_security_group(GroupId=group);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)
    assert ec2.describe_volumes()['Volumes']==[]
    assert not list(database.with_suffix('.ec2').iterdir())


def test_autoscaling_resolves_updated_parameter_only_for_new_members(emulator,vm_tools):
    process,endpoint,database=start(emulator,vm_tools);ec2=ec2_client(endpoint);ssm=client(endpoint);asg=scaling_client(endpoint)
    if 'autoscaling' not in requests.get(endpoint+'/health',timeout=5).json()['services']:pytest.skip('Requires autoscaling')
    vpc,subnet,group=network(ec2);parameter(ssm)
    tid=ec2.create_launch_template(LaunchTemplateName='asg-ssm',LaunchTemplateData={
        'ImageId':'resolve:ssm:/app/image','InstanceType':'t3.micro','SecurityGroupIds':[group],
        'UserData':base64.b64encode(script().encode()).decode(),
        'BlockDeviceMappings':[{'DeviceName':'/dev/vda','Ebs':{'VolumeSize':25,'VolumeType':'gp3'}}]
    })['LaunchTemplate']['LaunchTemplateId']
    def members(count):
        rows=wait_for(lambda:asg.describe_auto_scaling_groups(AutoScalingGroupNames=['ssm-group'])['AutoScalingGroups'][0]['Instances'],lambda rows:len(rows)==count and all(r['LifecycleState']=='InService' for r in rows),timeout=90)
        return {r['InstanceId']:ec2.describe_instances(InstanceIds=[r['InstanceId']])['Reservations'][0]['Instances'][0] for r in rows}
    asg.create_auto_scaling_group(AutoScalingGroupName='ssm-group',MinSize=0,MaxSize=2,DesiredCapacity=1,VPCZoneIdentifier=subnet,LaunchTemplate={'LaunchTemplateId':tid,'Version':'1'})
    try:
        first=members(1);old=next(iter(first.values()));initial,release=app(ec2,old)
        assert old['ImageId']==AMI and 'ID=debian' in release
        parameter(ssm,value=PUBLIC_AMI,Overwrite=True)
        asg.set_desired_capacity(AutoScalingGroupName='ssm-group',DesiredCapacity=2)
        second=members(2);new=next(v for k,v in second.items() if k not in first)
        assert new['ImageId']==PUBLIC_AMI and 'ID="amzn"' in app(ec2,new)[1]
        assert app(ec2,old)[0]==initial
        assert {r['LaunchTemplate']['Version'] for r in asg.describe_auto_scaling_groups()['AutoScalingGroups'][0]['Instances']}=={'1'}
        process.kill();process.wait(timeout=15);start(emulator,vm_tools)
        restored=members(2);assert set(restored)==set(second)
        assert app(ec2,restored[old['InstanceId']])[0]==initial
        assert 'ID="amzn"' in app(ec2,restored[new['InstanceId']])[1]
    finally:
        asg.delete_auto_scaling_group(AutoScalingGroupName='ssm-group',ForceDelete=True)
        wait_for(lambda:asg.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows,timeout=90)
        ec2.delete_launch_template(LaunchTemplateId=tid)
        ec2.delete_security_group(GroupId=group);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)
    assert not ec2.describe_volumes()['Volumes']
    assert not list(database.with_suffix('.ec2').iterdir())
