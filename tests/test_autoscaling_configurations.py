import base64
from datetime import datetime

from test_autoscaling import client, wait_for
from test_instances import AMI, ec2_client
from test_launch_templates import error


def test_launch_configurations_fields_pagination_counts_isolation_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    data = {
        'ImageId': AMI,
        'InstanceType': 't3.micro',
        'KeyName': 'workers',
        'SecurityGroups': ['sg-00000000000000001', 'sg-00000000000000002'],
        'UserData': base64.b64encode(b'#!/bin/sh\necho worker').decode(),
        'IamInstanceProfile': 'worker-profile',
        'AssociatePublicIpAddress': False,
        'EbsOptimized': True,
        'InstanceMonitoring': {'Enabled': False},
        'MetadataOptions': {'HttpTokens': 'required', 'HttpEndpoint': 'enabled', 'HttpPutResponseHopLimit': 2},
        'BlockDeviceMappings': [
            {'DeviceName': '/dev/sda1', 'Ebs': {'VolumeSize': 16, 'VolumeType': 'gp3', 'Iops': 3000, 'Throughput': 125, 'Encrypted': True, 'DeleteOnTermination': False}},
            {'DeviceName': '/dev/sdb', 'VirtualName': 'ephemeral0'},
            {'DeviceName': '/dev/sdc', 'NoDevice': True},
        ],
    }
    assert api.describe_account_limits()['NumberOfLaunchConfigurations'] == 0
    api.create_launch_configuration(LaunchConfigurationName='first', **data)
    for name in ['second', 'third']:
        api.create_launch_configuration(LaunchConfigurationName=name, ImageId=AMI, InstanceType='t3.small')
    first = api.describe_launch_configurations(LaunchConfigurationNames=['first'])['LaunchConfigurations'][0]
    assert {key: first[key] for key in data} == data
    assert first['LaunchConfigurationName'] == 'first'
    assert first['LaunchConfigurationARN'].startswith('arn:aws:autoscaling:us-east-1:')
    assert first['LaunchConfigurationARN'].endswith(':launchConfigurationName/first')
    assert isinstance(first['CreatedTime'], datetime)
    assert api.describe_launch_configurations(LaunchConfigurationNames=['missing'])['LaunchConfigurations'] == []
    error('AlreadyExists', api.create_launch_configuration, LaunchConfigurationName='first', ImageId=AMI, InstanceType='t3.large')
    assert api.describe_launch_configurations(LaunchConfigurationNames=['first'])['LaunchConfigurations'] == [first]
    assert api.describe_account_limits()['NumberOfLaunchConfigurations'] == 3
    page = api.describe_launch_configurations(MaxRecords=1)
    assert len(page['LaunchConfigurations']) == 1
    token = page['NextToken']
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, key='111122223333')]:
        assert other.describe_launch_configurations()['LaunchConfigurations'] == []
        assert other.describe_account_limits()['NumberOfLaunchConfigurations'] == 0
        error('ValidationError', other.describe_launch_configurations, NextToken=token)
        other.create_launch_configuration(LaunchConfigurationName='first', ImageId=AMI, InstanceType='t3.nano')
        assert other.describe_launch_configurations()['LaunchConfigurations'][0]['InstanceType'] == 't3.nano'
        other.delete_launch_configuration(LaunchConfigurationName='first')
    error('ValidationError', api.describe_launch_configurations, NextToken='invalid')
    process.kill(); process.wait(timeout=10); emulator()
    assert api.describe_launch_configurations(LaunchConfigurationNames=['first'])['LaunchConfigurations'] == [first]
    assert api.describe_account_limits()['NumberOfLaunchConfigurations'] == 3
    rows = page['LaunchConfigurations']
    while token:
        page = api.describe_launch_configurations(MaxRecords=1, NextToken=token)
        rows += page['LaunchConfigurations']
        token = page.get('NextToken')
    assert sorted(row['LaunchConfigurationName'] for row in rows) == ['first', 'second', 'third']
    selected = api.describe_launch_configurations(LaunchConfigurationNames=['first', 'third'])['LaunchConfigurations']
    assert sorted(row['LaunchConfigurationName'] for row in selected) == ['first', 'third']
    for name in ['first', 'second', 'third']:
        api.delete_launch_configuration(LaunchConfigurationName=name)
    assert api.describe_launch_configurations()['LaunchConfigurations'] == []
    assert api.describe_account_limits()['NumberOfLaunchConfigurations'] == 0


def test_launch_configuration_group_reference_update_and_in_use_protection(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    ec2 = ec2_client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.89.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.89.0.0/24')['Subnet']['SubnetId']
    for name in ['first', 'second']:
        api.create_launch_configuration(LaunchConfigurationName=name, ImageId=AMI, InstanceType='t3.micro')
    group = dict(AutoScalingGroupName='workers', MinSize=0, MaxSize=0, DesiredCapacity=0, VPCZoneIdentifier=subnet)
    error('ValidationError', api.create_auto_scaling_group, **group, LaunchConfigurationName='missing')
    assert api.describe_auto_scaling_groups()['AutoScalingGroups'] == []
    api.create_auto_scaling_group(**group, LaunchConfigurationName='first')
    before = api.describe_auto_scaling_groups()['AutoScalingGroups'][0]
    assert before['LaunchConfigurationName'] == 'first'
    assert before['Instances'] == []
    error('ResourceInUse', api.delete_launch_configuration, LaunchConfigurationName='first')
    assert api.describe_account_limits()['NumberOfLaunchConfigurations'] == 2
    error('ValidationError', api.update_auto_scaling_group, AutoScalingGroupName='workers', LaunchConfigurationName='missing')
    assert api.describe_auto_scaling_groups()['AutoScalingGroups'][0] == before
    api.update_auto_scaling_group(AutoScalingGroupName='workers', LaunchConfigurationName='second')
    assert api.describe_auto_scaling_groups()['AutoScalingGroups'][0]['LaunchConfigurationName'] == 'second'
    api.delete_launch_configuration(LaunchConfigurationName='first')
    error('ResourceInUse', api.delete_launch_configuration, LaunchConfigurationName='second')
    assert api.describe_account_limits()['NumberOfLaunchConfigurations'] == 1
    api.delete_auto_scaling_group(AutoScalingGroupName='workers')
    wait_for(lambda: api.describe_auto_scaling_groups()['AutoScalingGroups'], lambda rows: not rows)
    api.delete_launch_configuration(LaunchConfigurationName='second')
    assert api.describe_account_limits()['NumberOfLaunchConfigurations'] == 0
    assert ec2.describe_instances()['Reservations'] == []
    ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=vpc)
