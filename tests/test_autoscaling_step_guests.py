import base64
import json
import os
import sqlite3
from pathlib import Path

from test_autoscaling_schedules import setup, group, cleanup
from test_autoscaling_policies import history
from test_autoscaling_steps import step_policy
from test_autoscaling import client, wait_for
from test_instances import AMI, ec2_client, vm_tools, wait_application
from test_cloudwatch_metrics import client as cloudwatch
from test_cloudwatch_alarms import request, datapoint, state, info
from test_applicationautoscaling_policy import repeat


def test_step_warmup_larger_breach_restart_and_scale_in_with_real_guests(emulator, vm_tools):
    qemu, qemu_img, image = vm_tools
    process, endpoint, database, api, ec2, resources = setup(emulator, '--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    vpc, subnet, template = resources
    security = ec2.create_security_group(GroupName='step-http', Description='Step scaling guests', VpcId=vpc)['GroupId']
    ec2.authorize_security_group_ingress(GroupId=security, IpPermissions=[{'IpProtocol': 'tcp', 'FromPort': 8080, 'ToPort': 8080, 'IpRanges': [{'CidrIp': '127.0.0.0/8'}]}])
    ec2.create_launch_template_version(LaunchTemplateId=template, SourceVersion='1', LaunchTemplateData={'UserData': base64.b64encode(Path('tests/terraform/ami-copy/user-data.sh').read_bytes()).decode(), 'NetworkInterfaces': [{'DeviceIndex': 0, 'AssociatePublicIpAddress': True, 'DeleteOnTermination': True, 'Groups': [security]}]})
    ec2.modify_launch_template(LaunchTemplateId=template, DefaultVersion='2')
    api.resume_processes(AutoScalingGroupName='first', ScalingProcesses=['Launch'])
    cw = cloudwatch(endpoint)
    up = step_policy(api, EstimatedInstanceWarmup=300)
    datapoint(cw, 15)
    cw.put_metric_alarm(**{**request(AlarmActions=[up], TreatMissingData='ignore'), 'Threshold': 10})
    state(cw, 'ALARM')
    wait_for(lambda: group(api), lambda g: g['DesiredCapacity'] == 1)
    cw.disable_alarm_actions(AlarmNames=['requests'])
    first = wait_for(lambda: group(api)['Instances'], lambda rows: len(rows) == 1 and rows[0]['LifecycleState'] == 'InService', timeout=180)[0]['InstanceId']
    guest = ec2.describe_instances(InstanceIds=[first])['Reservations'][0]['Instances'][0]
    assert wait_application(guest['PublicIpAddress'], ec2, first).startswith('Terraform launched a real Linux application')
    before = len(history(api))
    cw.enable_alarm_actions(AlarmNames=['requests']); repeat(database)
    wait_for(lambda: history(api), lambda rows: len(rows) > before)
    assert group(api)['DesiredCapacity'] == 1 and history(api)[0]['StatusCode'] == 'Cancelled'
    cw.disable_alarm_actions(AlarmNames=['requests'])
    step_policy(api, EstimatedInstanceWarmup=600)
    datapoint(cw, 30, metric='Bigger')
    cw.put_metric_alarm(**{**request(AlarmActions=[up], TreatMissingData='ignore', ActionsEnabled=False), 'MetricName': 'Bigger', 'Threshold': 10})
    wait_for(lambda: info(cw), lambda a: json.loads(a.get('StateReasonData', '{}')).get('recentDatapoints') == [30])
    cw.enable_alarm_actions(AlarmNames=['requests']); repeat(database)
    wait_for(lambda: group(api), lambda g: g['DesiredCapacity'] == 2)
    cw.disable_alarm_actions(AlarmNames=['requests'])
    members = wait_for(lambda: group(api)['Instances'], lambda rows: len(rows) == 2 and all(i['LifecycleState'] == 'InService' for i in rows), timeout=180)
    second = next(i['InstanceId'] for i in members if i['InstanceId'] != first)
    guests = {i['InstanceId']: i for r in ec2.describe_instances(InstanceIds=[first, second])['Reservations'] for i in r['Instances']}
    for iid, instance in guests.items(): assert wait_application(instance['PublicIpAddress'], ec2, iid).startswith('Terraform launched a real Linux application')
    with sqlite3.connect(database) as db:
        private = json.loads(db.execute("SELECT internal FROM autoscaling_groups WHERE name='first'").fetchone()[0])
        deadlines = private['memberWarmups']
        assert deadlines[first] - private['memberTimes'][first] == 300
        assert deadlines[second] - private['memberTimes'][second] == 600
    down = step_policy(api, name='down', EstimatedInstanceWarmup=0, StepAdjustments=[{'MetricIntervalUpperBound': 0, 'ScalingAdjustment': -1}])
    aggressive = step_policy(api, name='aggressive', AdjustmentType='ExactCapacity', EstimatedInstanceWarmup=0, StepAdjustments=[{'MetricIntervalUpperBound': 0, 'ScalingAdjustment': 0}])
    datapoint(cw, 0, metric='Idle')
    before = len(history(api))
    cw.put_metric_alarm(**{**request('idle', AlarmActions=[down, aggressive], TreatMissingData='ignore'), 'MetricName': 'Idle', 'ComparisonOperator': 'LessThanThreshold'})
    state(cw, 'ALARM', name='idle')
    wait_for(lambda: history(api), lambda rows: len(rows) > before)
    assert group(api)['DesiredCapacity'] == 2
    process.kill(); process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_AUTOSCALING_ONLY_BINARY'))
    api, ec2, cw = client(endpoint), ec2_client(endpoint), cloudwatch(endpoint)
    for iid, instance in guests.items(): assert wait_application(instance['PublicIpAddress'], ec2, iid).startswith('Terraform launched a real Linux application')
    with sqlite3.connect(database) as db:
        assert json.loads(db.execute("SELECT internal FROM autoscaling_groups WHERE name='first'").fetchone()[0])['memberWarmups'] == deadlines
    before = len(history(api)); repeat(database)
    wait_for(lambda: history(api), lambda rows: len(rows) > before)
    assert group(api)['DesiredCapacity'] == 2
    api.suspend_processes(AutoScalingGroupName='first', ScalingProcesses=['Terminate'])
    # Advance only the saved warmup deadlines to exercise expiration without waiting ten minutes.
    with sqlite3.connect(database) as db:
        db.execute("UPDATE autoscaling_groups SET internal=json_set(internal,'$.memberWarmups',json(?)) WHERE name='first'", (json.dumps({first: 0, second: 0}),))
    repeat(database)
    wait_for(lambda: group(api), lambda g: g['DesiredCapacity'] == 1)
    assert len(group(api)['Instances']) == 2
    before = len(history(api)); repeat(database)
    wait_for(lambda: history(api), lambda rows: len(rows) > before)
    assert group(api)['DesiredCapacity'] == 1  # Pending removals count toward current capacity.
    cw.disable_alarm_actions(AlarmNames=['idle'])
    api.set_desired_capacity(AutoScalingGroupName='first', DesiredCapacity=2)
    cw.put_metric_alarm(**{**request('idle', AlarmActions=[aggressive, down], TreatMissingData='ignore'), 'MetricName': 'Idle', 'ComparisonOperator': 'LessThanThreshold'})
    repeat(database)
    wait_for(lambda: group(api), lambda g: g['DesiredCapacity'] == 1)
    api.resume_processes(AutoScalingGroupName='first', ScalingProcesses=['Terminate'])
    wait_for(lambda: group(api), lambda g: g['DesiredCapacity'] == 1 and len(g['Instances']) == 1, timeout=180)
    repeat(database)
    wait_for(lambda: group(api), lambda g: g['DesiredCapacity'] == 0 and not g['Instances'], timeout=180)
    assert not ec2.describe_volumes()['Volumes'] and not ec2.describe_network_interfaces()['NetworkInterfaces']
    with sqlite3.connect(database) as db:
        assert json.loads(db.execute("SELECT internal FROM autoscaling_groups WHERE name='first'").fetchone()[0])['memberWarmups'] == {}
    cw.delete_alarms(AlarmNames=['requests', 'idle'])
    ec2.delete_security_group(GroupId=security)
    cleanup(api, ec2, resources)
    assert not list(database.with_suffix('.ec2').iterdir())
