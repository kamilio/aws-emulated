import base64
import datetime as dt
import json
import os
from pathlib import Path

import pytest
import requests

from test_autoscaling import client as scaling, wait_for
from test_applicationautoscaling_tracking import pair
from test_cloudwatch_metrics import client as cloudwatch
from test_ec2_metrics import binary, ready, sample
from test_instances import AMI, ec2_client, vm_tools
from test_discovered_logs import services
from test_service_discovery import publish


@pytest.mark.parametrize('independent', [False, True], ids=['combined', 'independent'])
@pytest.mark.parametrize('monitoring,metric', [(False, 'CPUUtilization'), (True, 'CPUUtilization'), (False, 'NetworkOut'), (False, 'NetworkIn')], ids=['basic-cpu', 'detailed-cpu', 'basic-network', 'basic-network-in'])
def test_actual_guest_measurements_drive_predefined_target_tracking(emulator, vm_tools, monitoring, metric, independent, services, tmp_path):
    qemu, qemu_img, image = vm_tools
    args=('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}')
    selected=binary()
    if independent:
        ep,ee,ed=services('ec2',*args)
        cp,ce,cd=services('cloudwatch')
        selected=os.environ.get('AWS_MOCK_AUTOSCALING_BINARY')
        if not selected:pytest.skip('Set AWS_MOCK_AUTOSCALING_BINARY')
        process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=selected)
        services.endpoints['autoscaling']=endpoint;publish(tmp_path,services.endpoints)
    else:
        process,endpoint,database=emulator(*args,executable=selected)
        ee=ce=endpoint;ed=cd=database
    ec2, api, cw = ec2_client(ee), scaling(endpoint), cloudwatch(ce)
    vpc = ec2.create_vpc(CidrBlock='10.93.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.93.0.0/24')['Subnet']['SubnetId']
    security = ec2.create_security_group(GroupName='cpu-scaling', Description='CPU workload', VpcId=vpc)['GroupId']
    ec2.authorize_security_group_ingress(GroupId=security, IpPermissions=[{'IpProtocol': 'tcp', 'FromPort': 8080, 'ToPort': 8080, 'IpRanges': [{'CidrIp': '127.0.0.0/8'}]}])
    template = ec2.create_launch_template(LaunchTemplateName='cpu-scaling', LaunchTemplateData={'ImageId': AMI, 'InstanceType': 't3.micro', 'Monitoring': {'Enabled': monitoring}, 'MetadataOptions': {'HttpEndpoint': 'disabled'}, 'UserData': base64.b64encode(Path('tests/terraform/ec2-metrics/user-data.sh').read_bytes()).decode(), 'NetworkInterfaces': [{'DeviceIndex': 0, 'AssociatePublicIpAddress': True, 'DeleteOnTermination': True, 'Groups': [security]}]})['LaunchTemplate']['LaunchTemplateId']
    api.create_auto_scaling_group(AutoScalingGroupName='cpu-workers', MinSize=1, MaxSize=2, DesiredCapacity=1, DefaultInstanceWarmup=0, VPCZoneIdentifier=subnet, LaunchTemplate={'LaunchTemplateId': template})
    session = requests.Session(); session.trust_env = False
    def group(): return api.describe_auto_scaling_groups(AutoScalingGroupNames=['cpu-workers'])['AutoScalingGroups'][0]
    try:
        first = wait_for(lambda: group()['Instances'], lambda rows: len(rows) == 1 and rows[0]['LifecycleState'] == 'InService', timeout=180)[0]['InstanceId']
        instance = ec2.describe_instances(InstanceIds=[first])['Reservations'][0]['Instances'][0]
        assert instance['Monitoring']['State'] == ('enabled' if monitoring else 'disabled')
        ready(session, instance)
        url = 'http://' + instance['PublicIpAddress'] + ':8080'
        target = 50 if metric == 'CPUUtilization' else 512 * 1024
        arn = api.put_scaling_policy(AutoScalingGroupName='cpu-workers', PolicyName='load', PolicyType='TargetTrackingScaling', EstimatedInstanceWarmup=0, TargetTrackingConfiguration={'TargetValue': target, 'DisableScaleIn': True, 'PredefinedMetricSpecification': {'PredefinedMetricType': 'ASGAverage' + metric}})['PolicyARN']
        if metric == 'CPUUtilization':
            assert session.get(url + '/busy', timeout=5).json()['busy']
        else:
            wait_for(lambda: sample(ed, first), bool)
            def transfer(count):
                for _ in range(count):
                    if metric == 'NetworkOut':
                        assert len(session.get(url + '/bytes', timeout=10).content) == 1048576
                    else:
                        assert session.post(url, data=b'x' * 1048576, timeout=10).json()['received'] == 1048576
            transfer(1)
            def network():
                return cw.get_metric_statistics(Namespace='AWS/EC2', MetricName=metric, Dimensions=[{'Name': 'AutoScalingGroupName', 'Value': 'cpu-workers'}], StartTime=dt.datetime.now(dt.timezone.utc)-dt.timedelta(hours=1), EndTime=dt.datetime.now(dt.timezone.utc)+dt.timedelta(minutes=1), Period=60, Statistics=['Average', 'Sum', 'SampleCount'])['Datapoints']
            # One MiB over five minutes is below a 512 KiB/minute target. Treating
            # the whole five-minute total as one minute would incorrectly scale out.
            values = wait_for(network, lambda values: sum(p['Sum'] for p in values) >= 1048576, timeout=660)
            assert all(p['Average'] < target and p['SampleCount'] == 5 for p in values)
            wait_for(lambda: pair(cw, arn)['high']['StateValue'], lambda value: value == 'OK')
            assert group()['DesiredCapacity'] == 1
            transfer(4)
        # Real five-minute basic or one-minute detailed measurements, with no shifted timestamps.
        wait_for(group, lambda g: g['DesiredCapacity'] == 2, timeout=310 if monitoring else 660)
        rows = wait_for(lambda: group()['Instances'], lambda rows: len(rows) == 2 and all(r['LifecycleState'] == 'InService' for r in rows), timeout=180)
        guests = [i for r in ec2.describe_instances(InstanceIds=[r['InstanceId'] for r in rows])['Reservations'] for i in r['Instances']]
        for guest in guests:
            assert guest['Monitoring']['State'] == ('enabled' if monitoring else 'disabled')
            ready(session, guest)
        high = pair(cw, arn)['high']['AlarmName']
        history = cw.describe_alarm_history(AlarmName=high, HistoryItemType='StateUpdate')['AlarmHistoryItems']
        assert any(json.loads(h['HistoryData'])['newState']['stateValue'] == 'ALARM' for h in history)
        process.kill(); process.wait(timeout=10); emulator(executable=selected)
        if independent:
            cp.kill();cp.wait(timeout=15);services('cloudwatch')
            ep.kill();ep.wait(timeout=15);services('ec2',*args)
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
    wait_for(lambda:cw.describe_alarms()['MetricAlarms'],lambda rows:not rows)
    assert not ec2.describe_volumes()['Volumes'] and not ec2.describe_network_interfaces()['NetworkInterfaces']
    assert not list(ed.with_suffix('.ec2').iterdir())
