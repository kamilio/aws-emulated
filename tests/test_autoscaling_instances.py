import base64

import pytest
from pathlib import Path

from test_autoscaling import client,wait_for
from test_instances import AMI,ec2_client,vm_tools,wait_application
from test_launch_templates import error


def test_real_autoscaling_capacity_protection_health_versions_and_restart(emulator,vm_tools):
    qemu,qemu_img,image=vm_tools
    process,endpoint,database=emulator('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}')
    ec2=ec2_client(endpoint);api=client(endpoint)
    vpc=ec2.create_vpc(CidrBlock='10.87.0.0/16')['Vpc']['VpcId']
    subnets=[ec2.create_subnet(VpcId=vpc,CidrBlock=f'10.87.{index}.0/24',AvailabilityZone=f'us-east-1{zone}')['Subnet']['SubnetId'] for index,zone in enumerate(['a','b'])]
    group=ec2.create_security_group(GroupName='autoscaling-http',Description='ASG guest HTTP',VpcId=vpc)['GroupId']
    ec2.authorize_security_group_ingress(GroupId=group,IpPermissions=[{'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'127.0.0.0/8'}]}])
    script=Path('tests/terraform/instance-profile/user-data.sh').read_text().replace('Terraform launched a real Linux application','autoscaling-version-one')
    template=ec2.create_launch_template(LaunchTemplateName='autoscaling-live-template',LaunchTemplateData={'ImageId':AMI,'InstanceType':'t3.micro','UserData':base64.b64encode(script.encode()).decode(),'NetworkInterfaces':[{'DeviceIndex':0,'SubnetId':subnets[0],'Groups':[group],'AssociatePublicIpAddress':True}],'TagSpecifications':[{'ResourceType':'instance','Tags':[{'Key':'Name','Value':'template-name'}]}]})['LaunchTemplate']['LaunchTemplateId']
    name='real-guest-group'
    def members():
        groups=api.describe_auto_scaling_groups(AutoScalingGroupNames=[name])['AutoScalingGroups']
        return groups[0]['Instances'] if groups else []
    def stable(count,exclude=()):
        return wait_for(members,lambda rows:len(rows)==count and all(i['LifecycleState']=='InService' and i['HealthStatus']=='Healthy' and i['InstanceId'] not in exclude for i in rows),timeout=120)
    def instance(iid):return ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
    def application(iid):return wait_application(instance(iid)['PublicIpAddress'],ec2,iid).strip()
    try:
        api.create_auto_scaling_group(AutoScalingGroupName=name,MinSize=0,MaxSize=3,DesiredCapacity=2,VPCZoneIdentifier=','.join(subnets),LaunchTemplate={'LaunchTemplateId':template,'Version':'$Latest'},Tags=[{'Key':'Name','Value':'group-name','PropagateAtLaunch':True},{'Key':'GroupOnly','Value':'hidden','PropagateAtLaunch':False}])
        first=stable(2);ids=[i['InstanceId'] for i in first]
        assert {i['AvailabilityZone'] for i in first}=={'us-east-1a','us-east-1b'}
        for iid in ids:
            tags={t['Key']:t['Value'] for t in instance(iid)['Tags']}
            assert tags['Name']=='group-name' and tags['aws:autoscaling:groupName']==name
            assert 'GroupOnly' not in tags
            assert application(iid)=='autoscaling-version-one'
        error('ResourceInUse',api.delete_auto_scaling_group,AutoScalingGroupName=name)
        api.set_instance_protection(AutoScalingGroupName=name,InstanceIds=[ids[0]],ProtectedFromScaleIn=True)
        api.set_desired_capacity(AutoScalingGroupName=name,DesiredCapacity=1)
        one=stable(1)
        assert one[0]['InstanceId']==ids[0] and one[0]['ProtectedFromScaleIn']
        assert instance(ids[1])['State']['Name']=='terminated'
        updated=script.replace('autoscaling-version-one','autoscaling-version-two')
        ec2.create_launch_template_version(LaunchTemplateId=template,SourceVersion='1',LaunchTemplateData={'UserData':base64.b64encode(updated.encode()).decode()})
        api.set_desired_capacity(AutoScalingGroupName=name,DesiredCapacity=2)
        second=stable(2)
        new=next(i for i in second if i['InstanceId']!=ids[0])
        assert new['LaunchTemplate']['Version']=='2'
        api.set_instance_health(InstanceId=ids[0],HealthStatus='Unhealthy',ShouldRespectGracePeriod=False)
        replaced=stable(2,exclude=[ids[0]])
        assert all(i['LaunchTemplate']['Version']=='2' for i in replaced)
        assert instance(ids[0])['State']['Name']=='terminated'
        for item in replaced:assert application(item['InstanceId'])=='autoscaling-version-two'
        before={i['InstanceId'] for i in replaced}
        process.kill();process.wait(timeout=10);emulator()
        assert {i['InstanceId'] for i in stable(2)}==before
        for iid in before:assert application(iid)=='autoscaling-version-two'
        activities=api.describe_scaling_activities(AutoScalingGroupName=name)['Activities']
        assert len(activities)>=6 and all(a['StatusCode']=='Successful' for a in activities)
        listed=api.describe_auto_scaling_instances(InstanceIds=list(before))['AutoScalingInstances']
        assert {i['AutoScalingGroupName'] for i in listed}=={name}
    finally:
        if api.describe_auto_scaling_groups(AutoScalingGroupNames=[name])['AutoScalingGroups']:
            api.delete_auto_scaling_group(AutoScalingGroupName=name,ForceDelete=True)
        wait_for(lambda:api.describe_auto_scaling_groups(AutoScalingGroupNames=[name])['AutoScalingGroups'],lambda rows:not rows,timeout=120)
        ec2.delete_launch_template(LaunchTemplateId=template)
        ec2.delete_security_group(GroupId=group)
        for subnet in subnets:ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
    assert ec2.describe_network_interfaces()['NetworkInterfaces']==[]
    assert ec2.describe_volumes()['Volumes']==[]
    assert not list(database.with_suffix('.ec2').iterdir())


def test_autoscaling_tries_another_subnet_after_address_exhaustion(emulator,vm_tools):
    qemu,qemu_img,image=vm_tools
    process,endpoint,_=emulator('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}')
    ec2=ec2_client(endpoint);api=client(endpoint)
    vpc=ec2.create_vpc(CidrBlock='10.85.0.0/16')['Vpc']['VpcId']
    subnets=sorted(ec2.create_subnet(VpcId=vpc,CidrBlock=f'10.85.{index}.0/28',AvailabilityZone=f'us-east-1{zone}')['Subnet']['SubnetId'] for index,zone in enumerate(['a','b']))
    full=ec2.create_network_interface(SubnetId=subnets[0],SecondaryPrivateIpAddressCount=10)['NetworkInterface']['NetworkInterfaceId']
    template=ec2.create_launch_template(LaunchTemplateName='capacity-failover',LaunchTemplateData={'ImageId':AMI,'InstanceType':'t3.micro'})['LaunchTemplate']['LaunchTemplateId']
    name='capacity-failover'
    try:
        api.create_auto_scaling_group(AutoScalingGroupName=name,MinSize=0,MaxSize=1,DesiredCapacity=1,VPCZoneIdentifier=','.join(subnets),LaunchTemplate={'LaunchTemplateId':template},AvailabilityZoneDistribution={'CapacityDistributionStrategy':'balanced-best-effort'})
        failed=wait_for(lambda:api.describe_scaling_activities(AutoScalingGroupName=name)['Activities'],lambda rows:any(a['StatusCode']=='Failed' for a in rows))
        assert 'InsufficientFreeAddressesInSubnet' in failed[0]['StatusMessage']
        # The remembered failure and pending capacity also survive a restart.
        process.kill();process.wait(timeout=10);emulator()
        members=wait_for(lambda:api.describe_auto_scaling_groups(AutoScalingGroupNames=[name])['AutoScalingGroups'][0]['Instances'],lambda rows:len(rows)==1 and rows[0]['LifecycleState']=='InService',timeout=120)
        instance=ec2.describe_instances(InstanceIds=[members[0]['InstanceId']])['Reservations'][0]['Instances'][0]
        assert instance['SubnetId']==subnets[1] and instance['State']['Name']=='running'
        activities=api.describe_scaling_activities(AutoScalingGroupName=name)['Activities']
        assert [a['StatusCode'] for a in activities]==['Successful','Failed']
    finally:
        api.delete_auto_scaling_group(AutoScalingGroupName=name,ForceDelete=True)
        wait_for(lambda:api.describe_auto_scaling_groups(AutoScalingGroupNames=[name])['AutoScalingGroups'],lambda rows:not rows,timeout=120)
        ec2.delete_network_interface(NetworkInterfaceId=full)
        ec2.delete_launch_template(LaunchTemplateId=template)
        for subnet in subnets:ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
    assert ec2.describe_network_interfaces()['NetworkInterfaces']==[]
    assert ec2.describe_volumes()['Volumes']==[]


@pytest.mark.parametrize('policies,health_roundtrip', [(['Default'],True), (['OldestInstance','NewestInstance'],False)])
def test_health_grace_and_termination_policy_order(emulator,vm_tools,policies,health_roundtrip):
    from test_autoscaling import network
    qemu,qemu_img,image=vm_tools
    _,endpoint,_=emulator('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}')
    ec2=ec2_client(endpoint);api=client(endpoint)
    vpc,subnet,template=network(ec2);name='health-age-order'
    def stable(count):
        return wait_for(lambda:api.describe_auto_scaling_groups(AutoScalingGroupNames=[name])['AutoScalingGroups'][0]['Instances'],lambda rows:len(rows)==count and all(i['LifecycleState']=='InService' for i in rows),timeout=120)
    try:
        api.create_auto_scaling_group(AutoScalingGroupName=name,MinSize=0,MaxSize=2,DesiredCapacity=1,HealthCheckGracePeriod=3600,VPCZoneIdentifier=subnet,LaunchTemplate={'LaunchTemplateId':template},TerminationPolicies=policies)
        oldest=stable(1)[0]['InstanceId']
        api.set_desired_capacity(AutoScalingGroupName=name,DesiredCapacity=2)
        newest=next(i['InstanceId'] for i in stable(2) if i['InstanceId']!=oldest)
        if health_roundtrip:
            api.suspend_processes(AutoScalingGroupName=name,ScalingProcesses=['ReplaceUnhealthy'])
            api.set_instance_health(InstanceId=newest,HealthStatus='Unhealthy',ShouldRespectGracePeriod=False)
            api.set_instance_health(InstanceId=newest,HealthStatus='Healthy')
            api.resume_processes(AutoScalingGroupName=name,ScalingProcesses=['ReplaceUnhealthy'])
        api.set_desired_capacity(AutoScalingGroupName=name,DesiredCapacity=1)
        assert stable(1)[0]['InstanceId']==newest
        # Bypassing grace still replaces unhealthy capacity immediately.
        api.set_instance_health(InstanceId=newest,HealthStatus='Unhealthy',ShouldRespectGracePeriod=False)
        wait_for(lambda:stable(1),lambda rows:rows[0]['InstanceId']!=newest,timeout=120)
    finally:
        api.delete_auto_scaling_group(AutoScalingGroupName=name,ForceDelete=True)
        wait_for(lambda:api.describe_auto_scaling_groups(AutoScalingGroupNames=[name])['AutoScalingGroups'],lambda rows:not rows,timeout=120)
        ec2.delete_launch_template(LaunchTemplateId=template);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)
