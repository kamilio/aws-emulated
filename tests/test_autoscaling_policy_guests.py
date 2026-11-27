import base64
import os
from pathlib import Path

from test_autoscaling_schedules import setup, group, cleanup
from test_autoscaling_policies import policy, history
from test_autoscaling import client, wait_for
from test_instances import AMI, ec2_client, vm_tools, wait_application
from test_cloudwatch_metrics import client as cloudwatch
from test_cloudwatch_alarms import request, datapoint, state


def test_metrics_launch_restart_and_terminate_a_real_guest(emulator, vm_tools):
    qemu, qemu_img, image = vm_tools
    process, endpoint, database, api, ec2, resources = setup(emulator, '--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    vpc, subnet, template = resources
    security = ec2.create_security_group(GroupName='policy-http', Description='Policy guest', VpcId=vpc)['GroupId']
    ec2.authorize_security_group_ingress(GroupId=security, IpPermissions=[{'IpProtocol': 'tcp', 'FromPort': 8080, 'ToPort': 8080, 'IpRanges': [{'CidrIp': '127.0.0.0/8'}]}])
    ec2.create_launch_template_version(LaunchTemplateId=template, SourceVersion='1', LaunchTemplateData={'UserData': base64.b64encode(Path('tests/terraform/ami-copy/user-data.sh').read_bytes()).decode(), 'NetworkInterfaces': [{'DeviceIndex': 0, 'AssociatePublicIpAddress': True, 'DeleteOnTermination': True, 'Groups': [security]}]})
    ec2.modify_launch_template(LaunchTemplateId=template, DefaultVersion='2')
    api.resume_processes(AutoScalingGroupName='first', ScalingProcesses=['Launch'])
    cw = cloudwatch(endpoint)
    up = policy(api, Cooldown=0)
    datapoint(cw, 10)
    cw.put_metric_alarm(**request(AlarmActions=[up], TreatMissingData='ignore'))
    state(cw, 'ALARM')
    wait_for(lambda: group(api), lambda g: g['DesiredCapacity'] == 1)
    cw.disable_alarm_actions(AlarmNames=['requests'])
    members = wait_for(lambda: group(api)['Instances'], lambda rows: len(rows) == 1 and rows[0]['LifecycleState'] == 'InService', timeout=180)
    iid = members[0]['InstanceId']
    guest = ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
    payload = wait_application(guest['PublicIpAddress'], ec2, iid)
    assert payload.startswith('Terraform launched a real Linux application')
    process.kill(); process.wait(timeout=10); emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2, cw = client(endpoint), ec2_client(endpoint), cloudwatch(endpoint)
    assert wait_application(guest['PublicIpAddress'], ec2, iid) == payload
    assert [i['InstanceId'] for i in group(api)['Instances']] == [iid]
    down = api.put_scaling_policy(AutoScalingGroupName='first', PolicyName='down', AdjustmentType='ExactCapacity', ScalingAdjustment=0, Cooldown=0)['PolicyARN']
    datapoint(cw, 0, metric='Idle')
    cw.put_metric_alarm(**{**request('idle', AlarmActions=[down], TreatMissingData='ignore'), 'MetricName': 'Idle', 'ComparisonOperator': 'LessThanThreshold'})
    state(cw, 'ALARM', name='idle')
    wait_for(lambda: group(api), lambda row: not row['Instances'] and row['DesiredCapacity'] == 0, timeout=180)
    assert ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['State']['Name'] == 'terminated'
    assert not ec2.describe_volumes()['Volumes'] and not ec2.describe_network_interfaces()['NetworkInterfaces']
    events = history(api)
    assert len(events) == 4 and all(a['StatusCode'] == 'Successful' for a in events)
    cw.delete_alarms(AlarmNames=['requests', 'idle'])
    ec2.delete_security_group(GroupId=security)
    cleanup(api, ec2, resources)
    assert not list(database.with_suffix('.ec2').iterdir())
