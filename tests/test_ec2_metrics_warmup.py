import base64
import datetime as dt
import json
import os
import sqlite3
import time
from pathlib import Path

import pytest
import requests

from test_autoscaling import client as scaling, wait_for
from test_cloudwatch_metrics import client as cloudwatch
from test_ec2_metrics import binary, points, ready, sample
from test_instances import AMI, ec2_client, vm_tools
from test_discovered_logs import services
from test_service_discovery import publish


@pytest.mark.parametrize('independent',[False,True],ids=['combined','independent'])
@pytest.mark.parametrize('omit_autoscaling', [False, True])
def test_native_group_warmup_preserves_instance_metrics_restart_and_module_switch(emulator, vm_tools, omit_autoscaling, independent, services, tmp_path):
    reduced = os.environ.get('AWS_MOCK_EC2_CLOUDWATCH_ONLY_BINARY')
    if omit_autoscaling and not independent and not reduced:
        pytest.skip('Set AWS_MOCK_EC2_CLOUDWATCH_ONLY_BINARY to an EC2/CloudWatch build without Auto Scaling')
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
        ee=ce=endpoint;ed=database
    ec2, api, cw = ec2_client(ee), scaling(endpoint), cloudwatch(ce)
    vpc = ec2.create_vpc(CidrBlock='10.94.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.94.0.0/24')['Subnet']['SubnetId']
    security = ec2.create_security_group(GroupName='warmup', Description='Warmup workload', VpcId=vpc)['GroupId']
    ec2.authorize_security_group_ingress(GroupId=security, IpPermissions=[{'IpProtocol': 'tcp', 'FromPort': 8080, 'ToPort': 8080, 'IpRanges': [{'CidrIp': '127.0.0.0/8'}]}])
    template = ec2.create_launch_template(LaunchTemplateName='warmup', LaunchTemplateData={'ImageId': AMI, 'InstanceType': 't3.micro', 'Monitoring': {'Enabled': True}, 'UserData': base64.b64encode(Path('tests/terraform/ec2-metrics/user-data.sh').read_bytes()).decode(), 'NetworkInterfaces': [{'DeviceIndex': 0, 'AssociatePublicIpAddress': True, 'DeleteOnTermination': True, 'Groups': [security]}]})['LaunchTemplate']['LaunchTemplateId']
    api.create_auto_scaling_group(AutoScalingGroupName='warming', MinSize=1, MaxSize=1, DesiredCapacity=1, DefaultInstanceWarmup=600, VPCZoneIdentifier=subnet, LaunchTemplate={'LaunchTemplateId': template})
    session = requests.Session(); session.trust_env = False
    missing = False
    def group(): return api.describe_auto_scaling_groups(AutoScalingGroupNames=['warming'])['AutoScalingGroups'][0]
    def shared(name):
        return cw.get_metric_statistics(Namespace='AWS/EC2', MetricName=name, Dimensions=[{'Name': 'AutoScalingGroupName', 'Value': 'warming'}], StartTime=dt.datetime.now(dt.timezone.utc)-dt.timedelta(hours=1), EndTime=dt.datetime.now(dt.timezone.utc)+dt.timedelta(minutes=1), Period=60, Statistics=['Average', 'Sum', 'SampleCount'])['Datapoints']
    def deadline(iid):
        with sqlite3.connect(database) as db:
            return json.loads(db.execute("SELECT internal FROM autoscaling_groups WHERE name='warming'").fetchone()[0])['memberWarmups'][iid]
    try:
        iid = wait_for(lambda: group()['Instances'], lambda rows: len(rows) == 1 and rows[0]['LifecycleState'] == 'InService', timeout=180)[0]['InstanceId']
        instance = ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
        first = ready(session, instance)
        saved_deadline = deadline(iid)
        wait_for(lambda: points(cw, iid, 'CPUUtilization'), bool, timeout=100)
        for name in ['CPUUtilization', 'NetworkIn', 'NetworkOut']:
            assert points(cw, iid, name) and not shared(name)
        # Updating the group's default does not shorten an existing member's saved warmup.
        api.update_auto_scaling_group(AutoScalingGroupName='warming', DefaultInstanceWarmup=0)
        assert deadline(iid) == saved_deadline
        process.kill(); process.wait(timeout=10)
        if independent:
            if not omit_autoscaling:process,_,_=emulator(executable=selected)
            cp.kill();cp.wait(timeout=15);services('cloudwatch')
            ep.kill();ep.wait(timeout=15);services('ec2',*args)
        else:
            process, _, _ = emulator(executable=reduced if omit_autoscaling else selected)
        missing = omit_autoscaling
        second = ready(session, instance)
        assert second['boot'] != first['boot']
        wait_for(lambda: sample(ed, iid), lambda v: v and v['boot'] == second['boot'])
        assert deadline(iid) == saved_deadline and saved_deadline > time.time()
        # Wait for real post-restart measurements while the group contribution remains excluded.
        boundary = int(time.time() // 60) * 60 + 60
        wait_for(lambda: points(cw, iid, 'CPUUtilization'), lambda values: any(p['Timestamp'].timestamp() >= boundary for p in values), timeout=160)
        assert not shared('CPUUtilization') and not shared('NetworkIn') and not shared('NetworkOut')
        saved = {p['Timestamp']: p for p in points(cw, iid, 'NetworkIn')}
        # Advance only the ten-minute warmup deadline, retaining real guest measurements and UTC windows.
        expires = int(time.time()) + 10
        with sqlite3.connect(database) as db:
            internal = json.loads(db.execute("SELECT internal FROM autoscaling_groups WHERE name='warming'").fetchone()[0])
            internal['memberWarmups'][iid] = expires
            db.execute("UPDATE autoscaling_groups SET internal=? WHERE name='warming'", (json.dumps(internal),))
        if independent and missing:
            process,_,_=emulator(executable=selected);missing=False
        for name in ['CPUUtilization', 'NetworkIn', 'NetworkOut']:
            values = wait_for(lambda: shared(name), bool, timeout=140 if independent else 100)
            assert all(p['Timestamp'].timestamp() >= expires // 60 * 60 for p in values)
        current = {p['Timestamp']: p for p in points(cw, iid, 'NetworkIn')}
        assert all(current[stamp] == value for stamp, value in saved.items())
    finally:
        if missing:
            if process.poll() is None:process.kill();process.wait(timeout=10)
            emulator(executable=selected)
        api.delete_auto_scaling_group(AutoScalingGroupName='warming', ForceDelete=True)
        wait_for(lambda: api.describe_auto_scaling_groups()['AutoScalingGroups'], lambda rows: not rows, timeout=180)
        ec2.delete_launch_template(LaunchTemplateId=template)
        ec2.delete_security_group(GroupId=security)
        ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
        session.close()
    assert not ec2.describe_volumes()['Volumes'] and not ec2.describe_network_interfaces()['NetworkInterfaces']
    assert not list(ed.with_suffix('.ec2').iterdir())
