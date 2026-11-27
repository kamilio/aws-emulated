import base64
import json
from pathlib import Path

import requests

from test_autoscaling import client as scaling, wait_for
from test_applicationautoscaling_tracking import pair
from test_cloudwatch_metrics import client as cloudwatch
from test_ec2_metrics import binary, ready
from test_instances import AMI, ec2_client, vm_tools


def test_actual_guest_cpu_drives_predefined_target_tracking(emulator, vm_tools):
    qemu, qemu_img, image = vm_tools
    process, endpoint, database = emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', executable=binary())
    ec2, api, cw = ec2_client(endpoint), scaling(endpoint), cloudwatch(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.93.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.93.0.0/24')['Subnet']['SubnetId']
    security = ec2.create_security_group(GroupName='cpu-scaling', Description='CPU workload', VpcId=vpc)['GroupId']
    ec2.authorize_security_group_ingress(GroupId=security, IpPermissions=[{'IpProtocol': 'tcp', 'FromPort': 8080, 'ToPort': 8080, 'IpRanges': [{'CidrIp': '127.0.0.0/8'}]}])
    template = ec2.create_launch_template(LaunchTemplateName='cpu-scaling', LaunchTemplateData={'ImageId': AMI, 'InstanceType': 't3.micro', 'Monitoring': {'Enabled': True}, 'MetadataOptions': {'HttpEndpoint': 'disabled'}, 'UserData': base64.b64encode(Path('tests/terraform/ec2-metrics/user-data.sh').read_bytes()).decode(), 'NetworkInterfaces': [{'DeviceIndex': 0, 'AssociatePublicIpAddress': True, 'DeleteOnTermination': True, 'Groups': [security]}]})['LaunchTemplate']['LaunchTemplateId']
    api.create_auto_scaling_group(AutoScalingGroupName='cpu-workers', MinSize=1, MaxSize=2, DesiredCapacity=1, DefaultInstanceWarmup=0, VPCZoneIdentifier=subnet, LaunchTemplate={'LaunchTemplateId': template})
    session = requests.Session(); session.trust_env = False
    def group(): return api.describe_auto_scaling_groups(AutoScalingGroupNames=['cpu-workers'])['AutoScalingGroups'][0]
    try:
        first = wait_for(lambda: group()['Instances'], lambda rows: len(rows) == 1 and rows[0]['LifecycleState'] == 'InService', timeout=180)[0]['InstanceId']
        instance = ec2.describe_instances(InstanceIds=[first])['Reservations'][0]['Instances'][0]
        assert instance['Monitoring']['State'] == 'enabled'
        ready(session, instance)
        assert session.get('http://' + instance['PublicIpAddress'] + ':8080/busy', timeout=5).json()['busy']
        arn = api.put_scaling_policy(AutoScalingGroupName='cpu-workers', PolicyName='cpu', PolicyType='TargetTrackingScaling', EstimatedInstanceWarmup=0, TargetTrackingConfiguration={'TargetValue': 50, 'DisableScaleIn': True, 'PredefinedMetricSpecification': {'PredefinedMetricType': 'ASGAverageCPUUtilization'}})['PolicyARN']
        # No injected measurements or shifted timestamps: three real completed minutes of guest CPU.
        wait_for(group, lambda g: g['DesiredCapacity'] == 2, timeout=310)
        rows = wait_for(lambda: group()['Instances'], lambda rows: len(rows) == 2 and all(r['LifecycleState'] == 'InService' for r in rows), timeout=180)
        guests = [i for r in ec2.describe_instances(InstanceIds=[r['InstanceId'] for r in rows])['Reservations'] for i in r['Instances']]
        for guest in guests:
            assert guest['Monitoring']['State'] == 'enabled'
            ready(session, guest)
        high = pair(cw, arn)['high']['AlarmName']
        history = cw.describe_alarm_history(AlarmName=high, HistoryItemType='StateUpdate')['AlarmHistoryItems']
        assert any(json.loads(h['HistoryData'])['newState']['stateValue'] == 'ALARM' for h in history)
        process.kill(); process.wait(timeout=10); emulator(executable=binary())
        for guest in guests: ready(session, guest)
        assert group()['DesiredCapacity'] == 2
        assert {r['InstanceId'] for r in group()['Instances']} == {g['InstanceId'] for g in guests}
    finally:
        api.delete_auto_scaling_group(AutoScalingGroupName='cpu-workers', ForceDelete=True)
        wait_for(lambda: api.describe_auto_scaling_groups()['AutoScalingGroups'], lambda rows: not rows, timeout=180)
        ec2.delete_launch_template(LaunchTemplateId=template)
        ec2.delete_security_group(GroupId=security)
        ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
        session.close()
    assert not cw.describe_alarms()['MetricAlarms']
    assert not ec2.describe_volumes()['Volumes'] and not ec2.describe_network_interfaces()['NetworkInterfaces']
    assert not list(database.with_suffix('.ec2').iterdir())
