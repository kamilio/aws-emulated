import time

import boto3
import pytest
from botocore.config import Config
from test_launch_templates import error
from test_instances import AMI,ec2_client


def client(endpoint,region='us-east-1',key='test'):
    return boto3.client('autoscaling',endpoint_url=endpoint,region_name=region,aws_access_key_id=key,aws_secret_access_key='test',config=Config(retries={'max_attempts':0}))


def wait_for(method,check,timeout=30):
    deadline=time.monotonic()+timeout
    while True:
        value=method()
        if check(value):return value
        assert time.monotonic()<deadline,value
        time.sleep(.1)


def network(ec2):
    vpc=ec2.create_vpc(CidrBlock='10.89.0.0/16')['Vpc']['VpcId']
    subnet=ec2.create_subnet(VpcId=vpc,CidrBlock='10.89.0.0/24')['Subnet']['SubnetId']
    template=ec2.create_launch_template(LaunchTemplateName='autoscaling-template',LaunchTemplateData={'ImageId':AMI,'InstanceType':'t3.micro'})['LaunchTemplate']['LaunchTemplateId']
    return vpc,subnet,template


def test_autoscaling_configuration_tags_pagination_validation_and_restart(emulator):
    process,endpoint,_=emulator();ec2=ec2_client(endpoint);api=client(endpoint)
    vpc,subnet,template=network(ec2)
    try:
        for name in ['first-group','second-group','third-group']:
            api.create_auto_scaling_group(AutoScalingGroupName=name,MinSize=0,MaxSize=3,DesiredCapacity=0,VPCZoneIdentifier=subnet,LaunchTemplate={'LaunchTemplateId':template,'Version':'1'},Tags=[{'Key':'Environment','Value':'local','PropagateAtLaunch':True}])
        first=api.describe_auto_scaling_groups(AutoScalingGroupNames=['first-group'])['AutoScalingGroups'][0]
        assert first['LaunchTemplate']=={'LaunchTemplateId':template,'LaunchTemplateName':'autoscaling-template','Version':'1'}
        assert first['AvailabilityZones']==['us-east-1a']
        assert first['Instances']==[] and first['HealthCheckType']=='EC2'
        assert first['AvailabilityZoneDistribution']=={'CapacityDistributionStrategy':'balanced-best-effort'}
        api.update_auto_scaling_group(AutoScalingGroupName='first-group',AvailabilityZoneDistribution={'CapacityDistributionStrategy':'balanced-best-effort'})
        error('NotImplemented',api.update_auto_scaling_group,AutoScalingGroupName='first-group',AvailabilityZoneDistribution={'CapacityDistributionStrategy':'balanced-only'})
        assert 'DefaultInstanceWarmup' not in first and 'DesiredCapacityType' not in first
        api.update_auto_scaling_group(AutoScalingGroupName='first-group',DefaultInstanceWarmup=25)
        assert api.describe_auto_scaling_groups(AutoScalingGroupNames=['first-group'])['AutoScalingGroups'][0]['DefaultInstanceWarmup']==25
        api.update_auto_scaling_group(AutoScalingGroupName='first-group',DefaultInstanceWarmup=-1)
        assert 'DefaultInstanceWarmup' not in api.describe_auto_scaling_groups(AutoScalingGroupNames=['first-group'])['AutoScalingGroups'][0]
        assert first['Tags'][0]['PropagateAtLaunch']
        missing='subnet-00000000000000000'
        before=api.describe_auto_scaling_groups(AutoScalingGroupNames=['first-group'])['AutoScalingGroups'][0]
        error('ValidationError',api.update_auto_scaling_group,AutoScalingGroupName='first-group',VPCZoneIdentifier=missing,MaxSize=8)
        assert api.describe_auto_scaling_groups(AutoScalingGroupNames=['first-group'])['AutoScalingGroups'][0]==before
        other=ec2.create_subnet(VpcId=vpc,CidrBlock='10.89.1.0/24',AvailabilityZone='us-east-1b')['Subnet']['SubnetId']
        try:
            api.update_auto_scaling_group(AutoScalingGroupName='first-group',VPCZoneIdentifier=f'{subnet}, {other}')
            placed=api.describe_auto_scaling_groups(AutoScalingGroupNames=['first-group'])['AutoScalingGroups'][0]
            assert placed['VPCZoneIdentifier']==f'{subnet},{other}' and placed['AvailabilityZones']==['us-east-1a','us-east-1b']
            api.update_auto_scaling_group(AutoScalingGroupName='first-group',VPCZoneIdentifier=subnet)
            assert api.describe_auto_scaling_groups(AutoScalingGroupNames=['first-group'])['AutoScalingGroups'][0]['AvailabilityZones']==['us-east-1a']
        finally:ec2.delete_subnet(SubnetId=other)
        error('AlreadyExists',api.create_auto_scaling_group,AutoScalingGroupName='first-group',MinSize=0,MaxSize=0,LaunchTemplate={'LaunchTemplateId':template},VPCZoneIdentifier=subnet)
        error('ValidationError',api.update_auto_scaling_group,AutoScalingGroupName='first-group',MinSize=5,MaxSize=2)
        assert api.describe_auto_scaling_groups(AutoScalingGroupNames=['first-group'])['AutoScalingGroups'][0]['MinSize']==0
        api.update_auto_scaling_group(AutoScalingGroupName='first-group',DefaultCooldown=10,NewInstancesProtectedFromScaleIn=True)
        page=api.describe_auto_scaling_groups(MaxRecords=1)
        assert len(page['AutoScalingGroups'])==1
        next_page=api.describe_auto_scaling_groups(MaxRecords=1,NextToken=page['NextToken'])
        assert page['AutoScalingGroups'][0]['AutoScalingGroupName']!=next_page['AutoScalingGroups'][0]['AutoScalingGroupName']
        error('ValidationError',client(endpoint,key='111122223333').describe_auto_scaling_groups,MaxRecords=1,NextToken=page['NextToken'])
        assert client(endpoint,region='eu-west-1').describe_auto_scaling_groups()['AutoScalingGroups']==[]
        api.create_or_update_tags(Tags=[{'ResourceId':'first-group','ResourceType':'auto-scaling-group','Key':'Environment','Value':'updated','PropagateAtLaunch':False}])
        selected=api.describe_auto_scaling_groups(Filters=[{'Name':'tag:Environment','Values':['updated']}])['AutoScalingGroups']
        assert [g['AutoScalingGroupName'] for g in selected]==['first-group']
        api.suspend_processes(AutoScalingGroupName='first-group',ScalingProcesses=['Launch'])
        assert api.describe_auto_scaling_groups(AutoScalingGroupNames=['first-group'])['AutoScalingGroups'][0]['SuspendedProcesses'][0]['ProcessName']=='Launch'
        process.kill();process.wait(timeout=10);emulator()
        group=api.describe_auto_scaling_groups(AutoScalingGroupNames=['first-group'])['AutoScalingGroups'][0]
        assert group['DefaultCooldown']==10 and group['NewInstancesProtectedFromScaleIn']
        api.resume_processes(AutoScalingGroupName='first-group')
        api.delete_tags(Tags=[{'ResourceId':'first-group','ResourceType':'auto-scaling-group','Key':'Environment'}])
        assert api.describe_auto_scaling_groups(AutoScalingGroupNames=['first-group'])['AutoScalingGroups'][0]['Tags']==[]
    finally:
        for group in api.describe_auto_scaling_groups()['AutoScalingGroups']:
            api.delete_auto_scaling_group(AutoScalingGroupName=group['AutoScalingGroupName'],ForceDelete=True)
        wait_for(lambda:api.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows)
        ec2.delete_launch_template(LaunchTemplateId=template);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)


def test_autoscaling_failed_launch_is_reported_and_does_not_leak_resources(emulator):
    _,endpoint,_=emulator();ec2=ec2_client(endpoint);api=client(endpoint)
    vpc,subnet,template=network(ec2)
    api.create_auto_scaling_group(AutoScalingGroupName='unmapped-ami',MinSize=0,MaxSize=1,DesiredCapacity=0,VPCZoneIdentifier=subnet,LaunchTemplate={'LaunchTemplateId':template})
    api.suspend_processes(AutoScalingGroupName='unmapped-ami',ScalingProcesses=['Launch'])
    api.set_desired_capacity(AutoScalingGroupName='unmapped-ami',DesiredCapacity=1)
    time.sleep(.4)
    assert api.describe_scaling_activities(AutoScalingGroupName='unmapped-ami')['Activities']==[]
    api.resume_processes(AutoScalingGroupName='unmapped-ami',ScalingProcesses=['Launch'])
    activities=wait_for(lambda:api.describe_scaling_activities(AutoScalingGroupName='unmapped-ami')['Activities'],lambda rows:rows and rows[0]['StatusCode']=='Failed')
    assert 'AMI' in activities[0]['StatusMessage']
    assert ec2.describe_instances()['Reservations']==[]
    assert ec2.describe_network_interfaces()['NetworkInterfaces']==[]
    api.delete_auto_scaling_group(AutoScalingGroupName='unmapped-ami',ForceDelete=True)
    wait_for(lambda:api.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows)
    assert api.describe_scaling_activities(AutoScalingGroupName='unmapped-ami')['Activities']==[]
    assert api.describe_scaling_activities(AutoScalingGroupName='unmapped-ami',IncludeDeletedGroups=True)['Activities'][0]['StatusCode']=='Failed'
    ec2.delete_launch_template(LaunchTemplateId=template);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)


@pytest.mark.parametrize("use_configuration", [False, True])
def test_autoscaling_state_survives_disabled_module_and_standalone_build(emulator, use_configuration):
    import os
    ec2_binary=os.environ.get('AWS_MOCK_EC2_ONLY_BINARY')
    asg_binary=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY')
    if not ec2_binary or not asg_binary:pytest.skip('Set standalone EC2 and Auto Scaling binary paths')
    process,endpoint,_=emulator();ec2=ec2_client(endpoint);api=client(endpoint)
    vpc,subnet,template=network(ec2)
    source = {'LaunchTemplate': {'LaunchTemplateId': template}}
    if use_configuration:
        api.create_launch_configuration(LaunchConfigurationName='local', ImageId=AMI, InstanceType='t3.micro')
        source = {'LaunchConfigurationName': 'local'}
    api.create_auto_scaling_group(AutoScalingGroupName='modular-group',MinSize=0,MaxSize=1,DesiredCapacity=0,VPCZoneIdentifier=subnet,**source)
    api.suspend_processes(AutoScalingGroupName='modular-group',ScalingProcesses=['Launch'])
    api.set_desired_capacity(AutoScalingGroupName='modular-group',DesiredCapacity=1)
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=ec2_binary)
    error('NotImplemented',api.describe_auto_scaling_groups)
    assert ec2.describe_launch_templates()['LaunchTemplates'][0]['LaunchTemplateId']==template
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=asg_binary)
    group=api.describe_auto_scaling_groups()['AutoScalingGroups'][0]
    assert group['DesiredCapacity']==1 and group['SuspendedProcesses'][0]['ProcessName']=='Launch'
    api.resume_processes(AutoScalingGroupName='modular-group')
    wait_for(lambda:api.describe_scaling_activities(AutoScalingGroupName='modular-group')['Activities'],lambda rows:rows and rows[0]['StatusCode']=='Failed')
    api.delete_auto_scaling_group(AutoScalingGroupName='modular-group',ForceDelete=True)
    wait_for(lambda:api.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows)
    if use_configuration:
        api.delete_launch_configuration(LaunchConfigurationName='local')
    process.kill();process.wait(timeout=10);emulator(executable=ec2_binary)
    ec2.delete_launch_template(LaunchTemplateId=template);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)


def test_deleted_subnet_does_not_stall_other_groups_and_can_be_repaired(emulator):
    process,endpoint,_=emulator();ec2=ec2_client(endpoint);api=client(endpoint)
    vpc,subnet,template=network(ec2)
    other=ec2.create_subnet(VpcId=vpc,CidrBlock='10.89.2.0/24')['Subnet']['SubnetId']
    for name,placement in [('a-deleted-subnet',subnet),('b-working-subnet',other)]:
        api.create_auto_scaling_group(AutoScalingGroupName=name,MinSize=0,MaxSize=1,DesiredCapacity=0,VPCZoneIdentifier=placement,LaunchTemplate={'LaunchTemplateId':template})
    ec2.delete_subnet(SubnetId=subnet)
    try:
        for name in ['a-deleted-subnet','b-working-subnet']:
            api.set_desired_capacity(AutoScalingGroupName=name,DesiredCapacity=1)
        for name,reason in [('a-deleted-subnet','subnet'),('b-working-subnet','AMI')]:
            failed=wait_for(lambda:api.describe_scaling_activities(AutoScalingGroupName=name)['Activities'],lambda rows:rows and rows[0]['StatusCode']=='Failed',timeout=5)
            assert reason.lower() in failed[0]['StatusMessage'].lower()
        api.update_auto_scaling_group(AutoScalingGroupName='a-deleted-subnet',VPCZoneIdentifier=other)
        wait_for(lambda:api.describe_scaling_activities(AutoScalingGroupName='a-deleted-subnet')['Activities'],lambda rows:rows and 'AMI' in rows[0].get('StatusMessage',''),timeout=15)
        process.kill();process.wait(timeout=10);emulator()
        assert len(api.describe_auto_scaling_groups()['AutoScalingGroups'])==2
    finally:
        for name in ['a-deleted-subnet','b-working-subnet']:
            api.delete_auto_scaling_group(AutoScalingGroupName=name,ForceDelete=True)
        wait_for(lambda:api.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows)
        ec2.delete_launch_template(LaunchTemplateId=template);ec2.delete_subnet(SubnetId=other);ec2.delete_vpc(VpcId=vpc)


def test_describe_tags_filters_pagination_isolation_and_restart(emulator):
    process,endpoint,_=emulator();ec2=ec2_client(endpoint);api=client(endpoint)
    vpc,subnet,template=network(ec2)
    for name in ['first-group','second-group']:
        api.create_auto_scaling_group(AutoScalingGroupName=name,MinSize=0,MaxSize=0,DesiredCapacity=0,VPCZoneIdentifier=subnet,LaunchTemplate={'LaunchTemplateId':template},Tags=[{'Key':'Environment','Value':'local','PropagateAtLaunch':True},{'Key':'Owner','Value':name,'PropagateAtLaunch':False}])
    tags=api.describe_tags()['Tags']
    assert len(tags)==4
    assert all(t['ResourceType']=='auto-scaling-group' for t in tags)
    filters=[{'Name':'auto-scaling-group','Values':['first-group']},{'Name':'key','Values':['Environment','Owner']},{'Name':'propagate-at-launch','Values':['false']}]
    assert api.describe_tags(Filters=filters)['Tags']==[{'ResourceId':'first-group','ResourceType':'auto-scaling-group','Key':'Owner','Value':'first-group','PropagateAtLaunch':False}]
    assert len(api.describe_tags(Filters=[{'Name':'value','Values':['local']}])['Tags'])==2
    assert api.describe_tags(Filters=[{'Name':'key','Values':['environment']}])['Tags']==[]
    assert api.describe_tags(Filters=[{'Name':'auto-scaling-group','Values':['missing']}])['Tags']==[]
    assert client(endpoint,region='eu-west-1').describe_tags()['Tags']==[]
    assert client(endpoint,key='111122223333').describe_tags()['Tags']==[]
    # The same Query action must still route to EC2 when signed for EC2.
    ec2.create_tags(Resources=[vpc],Tags=[{'Key':'EC2-only','Value':'network'}])
    assert ec2.describe_tags(Filters=[{'Name':'resource-id','Values':[vpc]}])['Tags']==[{'Key':'EC2-only','ResourceId':vpc,'ResourceType':'vpc','Value':'network'}]
    first=api.describe_tags(MaxRecords=1)
    assert first['Tags']==tags[:1]
    token=first['NextToken']
    for kwargs in [{'Filters':filters},{'NextToken':'bad'},{'MaxRecords':101}]:
        error('ValidationError',api.describe_tags,**({'NextToken':token}|kwargs))
    error('ValidationError',client(endpoint,key='111122223333').describe_tags,NextToken=token)
    error('ValidationError',client(endpoint,region='eu-west-1').describe_tags,NextToken=token)
    error('ValidationError',api.describe_auto_scaling_groups,NextToken=token)
    for filters in [[{'Name':'tag:Environment','Values':['local']}],[{'Name':'key'}],[{'Values':['local']}],[{'Name':'propagate-at-launch','Values':['tru e']}]]:
        error('ValidationError',api.describe_tags,Filters=filters)
    for name in ['KEY', 'Key']:
        assert [tag['Key'] for tag in api.describe_tags(Filters=[{'Name':name,'Values':['Environment']}])['Tags']] == ['Environment', 'Environment']
    for value in ['TrUe', '\tTRUE\n']:
        assert [tag['Key'] for tag in api.describe_tags(Filters=[{'Name':'propagate-at-launch','Values':[value]}])['Tags']] == ['Environment', 'Environment']
    assert [tag['Key'] for tag in api.describe_tags(Filters=[{'Name':'propagate-at-launch','Values':[' false ']}])['Tags']] == ['Owner', 'Owner']
    for name in ['key', 'propagate-at-launch']:
        assert api.describe_tags(Filters=[{'Name':name,'Values':[]}])['Tags'] == tags
    raw = boto3.client('autoscaling', endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='test', aws_secret_access_key='test', config=Config(parameter_validation=False, retries={'max_attempts':0}))
    for value in ['abc', '', '1.5']:
        error('MalformedInput', raw.describe_tags, MaxRecords=value)
    for value in [0, -1, 101]:
        error('ValidationError', raw.describe_tags, MaxRecords=value)
    raw.close()
    process.kill();process.wait(timeout=10);emulator()
    collected=first['Tags']
    while token:
        page=api.describe_tags(MaxRecords=1,NextToken=token)
        collected+=page['Tags'];token=page.get('NextToken')
    assert collected==tags
    api.create_or_update_tags(Tags=[{'ResourceId':'first-group','ResourceType':'auto-scaling-group','Key':'Environment','Value':'updated','PropagateAtLaunch':False}])
    assert api.describe_tags(Filters=[{'Name':'value','Values':['updated']}])['Tags'][0]['PropagateAtLaunch'] is False
    api.delete_tags(Tags=[{'ResourceId':'first-group','ResourceType':'auto-scaling-group','Key':'Environment'}])
    assert api.describe_tags(Filters=[{'Name':'value','Values':['updated']}])['Tags']==[]
    for name in ['first-group','second-group']:
        api.delete_auto_scaling_group(AutoScalingGroupName=name,ForceDelete=True)
    wait_for(lambda:api.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows)
    assert api.describe_tags()['Tags']==[]
    ec2.delete_launch_template(LaunchTemplateId=template);ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)


def test_tag_pagination_resumes_after_deleted_tags_and_groups(emulator):
    process, endpoint, _ = emulator()
    ec2 = ec2_client(endpoint); api = client(endpoint)
    vpc, subnet, template = network(ec2)
    for name in ['first-group', 'second-group']:
        api.create_auto_scaling_group(AutoScalingGroupName=name, MinSize=0, MaxSize=0,
            DesiredCapacity=0, VPCZoneIdentifier=subnet, LaunchTemplate={'LaunchTemplateId':template},
            Tags=[{'Key':key, 'Value':'local', 'PropagateAtLaunch':False} for key in ['A', 'B']])
    filters = [{'Name':'value', 'Values':['local']}]
    first = api.describe_tags(MaxRecords=1, Filters=filters)
    assert [(tag['ResourceId'], tag['Key']) for tag in first['Tags']] == [('first-group', 'A')]
    api.delete_tags(Tags=[{'ResourceId':'first-group', 'ResourceType':'auto-scaling-group', 'Key':'A'}])
    process.kill(); process.wait(timeout=10); emulator()
    second = api.describe_tags(MaxRecords=1, Filters=filters, NextToken=first['NextToken'])
    assert [(tag['ResourceId'], tag['Key']) for tag in second['Tags']] == [('first-group', 'B')]
    # A new tag before the cursor must not repeat the tag on the previous page.
    api.create_or_update_tags(Tags=[{'ResourceId':'first-group', 'ResourceType':'auto-scaling-group', 'Key':'0', 'Value':'local', 'PropagateAtLaunch':False}])
    after_insert = api.describe_tags(MaxRecords=1, Filters=filters, NextToken=second['NextToken'])
    assert [(tag['ResourceId'], tag['Key']) for tag in after_insert['Tags']] == [('second-group', 'A')]
    api.delete_auto_scaling_group(AutoScalingGroupName='first-group', ForceDelete=True)
    wait_for(lambda:api.describe_auto_scaling_groups(AutoScalingGroupNames=['first-group'])['AutoScalingGroups'], lambda rows:not rows)
    final = api.describe_tags(MaxRecords=2, Filters=filters, NextToken=second['NextToken'])
    assert [(tag['ResourceId'], tag['Key']) for tag in final['Tags']] == [('second-group', 'A'), ('second-group', 'B')]
    assert 'NextToken' not in final
    api.delete_auto_scaling_group(AutoScalingGroupName='second-group', ForceDelete=True)
    wait_for(lambda:api.describe_auto_scaling_groups()['AutoScalingGroups'], lambda rows:not rows)
    assert api.describe_tags(Filters=filters, NextToken=second['NextToken'])['Tags'] == []
    ec2.delete_launch_template(LaunchTemplateId=template); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)
