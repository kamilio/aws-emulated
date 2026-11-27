import base64
import json
import os
import sqlite3
from pathlib import Path

from test_autoscaling_schedules import setup, group, cleanup
from test_autoscaling_policies import history
from test_autoscaling_tracking import tracking, custom, points, pair
from test_autoscaling import client, wait_for
from test_instances import AMI, ec2_client, vm_tools, wait_application
from test_cloudwatch_metrics import client as cloudwatch
from test_cloudwatch_alarms import state
from test_applicationautoscaling_policy import repeat


def test_target_tracking_native_warmup_restart_and_scale_in_agreement(emulator, vm_tools):
    qemu, qemu_img, image = vm_tools
    process, endpoint, database, api, ec2, resources = setup(emulator, '--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    vpc, subnet, template = resources
    security = ec2.create_security_group(GroupName='tracking-http', Description='Target tracking guests', VpcId=vpc)['GroupId']
    ec2.authorize_security_group_ingress(GroupId=security, IpPermissions=[{'IpProtocol': 'tcp', 'FromPort': 8080, 'ToPort': 8080, 'IpRanges': [{'CidrIp': '127.0.0.0/8'}]}])
    ec2.create_launch_template_version(LaunchTemplateId=template, SourceVersion='1', LaunchTemplateData={'UserData': base64.b64encode(Path('tests/terraform/ami-copy/user-data.sh').read_bytes()).decode(), 'NetworkInterfaces': [{'DeviceIndex': 0, 'AssociatePublicIpAddress': True, 'DeleteOnTermination': True, 'Groups': [security]}]})
    ec2.modify_launch_template(LaunchTemplateId=template, DefaultVersion='2')
    api.resume_processes(AutoScalingGroupName='first', ScalingProcesses=['Launch'])
    cw = cloudwatch(endpoint)
    arn = tracking(api, EstimatedInstanceWarmup=600)['PolicyARN']
    points(cw, 100)
    state(cw, 'ALARM', name=pair(cw, arn)['high']['AlarmName'])
    wait_for(lambda: group(api), lambda g: g['DesiredCapacity'] == 1)
    first = wait_for(lambda: group(api)['Instances'], lambda rows: len(rows) == 1 and rows[0]['LifecycleState'] == 'InService', timeout=180)[0]['InstanceId']
    guest = ec2.describe_instances(InstanceIds=[first])['Reservations'][0]['Instances'][0]
    assert wait_application(guest['PublicIpAddress'], ec2, first).startswith('Terraform launched a real Linux application')
    before = len(history(api)); repeat(database)
    wait_for(lambda: history(api), lambda rows: len(rows) > before)
    assert group(api)['DesiredCapacity'] == 1
    # Advance this guest's saved warmup deadline, preserving real launch/recovery behavior.
    with sqlite3.connect(database) as db:
        db.execute("UPDATE autoscaling_groups SET internal=json_set(internal,'$.memberWarmups',json(?)) WHERE name='first'", (json.dumps({first: 0}),))
    repeat(database)
    members = wait_for(lambda: group(api)['Instances'], lambda rows: len(rows) == 2 and all(i['LifecycleState'] == 'InService' for i in rows), timeout=180)
    second = next(i['InstanceId'] for i in members if i['InstanceId'] != first)
    guests = {i['InstanceId']: i for r in ec2.describe_instances(InstanceIds=[first, second])['Reservations'] for i in r['Instances']}
    for iid, instance in guests.items(): assert wait_application(instance['PublicIpAddress'], ec2, iid).startswith('Terraform launched a real Linux application')
    with sqlite3.connect(database) as db:
        private = json.loads(db.execute("SELECT internal FROM autoscaling_groups WHERE name='first'").fetchone()[0])
        assert private['memberWarmups'][second] - private['memberTimes'][second] == 600
    process.kill(); process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2, cw = client(endpoint), ec2_client(endpoint), cloudwatch(endpoint)
    for iid, instance in guests.items(): assert wait_application(instance['PublicIpAddress'], ec2, iid).startswith('Terraform launched a real Linux application')
    assert group(api)['DesiredCapacity'] == 2
    # Low utilization on one metric cannot scale in while another tracking policy lacks data.
    other = tracking(api, 'other', {'TargetValue': 50, 'CustomizedMetricSpecification': custom('Other')}, EstimatedInstanceWarmup=0)['PolicyARN']
    assert tracking(api, configuration={'TargetValue': 50, 'CustomizedMetricSpecification': custom('Idle')}, EstimatedInstanceWarmup=0)['PolicyARN'] == arn
    points(cw, 0, name='Idle')
    state(cw, 'ALARM', name=pair(cw, arn)['low']['AlarmName'])
    with sqlite3.connect(database) as db:
        db.execute("UPDATE autoscaling_groups SET internal=json_set(internal,'$.memberWarmups',json(?)) WHERE name='first'", (json.dumps({first: 0, second: 0}),))
    before = len(history(api)); repeat(database)
    wait_for(lambda: history(api), lambda rows: len(rows) > before)
    assert group(api)['DesiredCapacity'] == 2
    points(cw, 20, name='Other')
    state(cw, 'ALARM', name=pair(cw, other)['low']['AlarmName'])
    repeat(database)
    wait_for(lambda: group(api), lambda g: g['DesiredCapacity'] == 1 and len(g['Instances']) == 1, timeout=180)
    before = len(history(api)); repeat(database)
    wait_for(lambda: history(api), lambda rows: len(rows) > before)
    assert group(api)['DesiredCapacity'] == 1  # ceil(1 * 20 / 50) retains the last guest.
    tracking(api, 'other', {'TargetValue': 50, 'CustomizedMetricSpecification': custom('Other'), 'DisableScaleIn': True})
    assert pair(cw, other).keys() == {'high'}
    repeat(database)
    wait_for(lambda: group(api), lambda g: g['DesiredCapacity'] == 0 and not g['Instances'], timeout=180)
    assert not ec2.describe_volumes()['Volumes'] and not ec2.describe_network_interfaces()['NetworkInterfaces']
    ec2.delete_security_group(GroupId=security)
    cleanup(api, ec2, resources)
    assert not cw.describe_alarms()['MetricAlarms']
    assert not list(database.with_suffix('.ec2').iterdir())
