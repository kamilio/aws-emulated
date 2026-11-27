from test_ebs_snapshots import snapshot, wait_until, stopped
import os
import sys
import time

import pytest
from test_autoscaling import client, wait_for
from test_instances import AMI, ec2_client, vm_tools
from test_ebs_attachments import network


@pytest.mark.parametrize('failure', [False, True], ids=['running', 'failed'])
def test_autoscaling_tracks_pending_snapshot_launch_across_restart(emulator, vm_tools, tmp_path, failure):
    qemu_bin, qemu_img, image = vm_tools
    binary = os.environ.get('AWS_MOCK_AUTOSCALING_EC2_BINARY')
    wrapper, gate, started = [tmp_path / name for name in ['copy-wrapper', 'gate', 'started']]
    wrapper.write_text(f'#!{sys.executable}\nimport os,sys,time\nfrom pathlib import Path\nif "convert" in sys.argv and Path({str(gate)!r}).exists():\n Path({str(started)!r}).write_text(str(os.getpid()))\n while Path({str(gate)!r}).exists(): time.sleep(.1)\n if {failure!r}: raise SystemExit(23)\nos.execv({qemu_img!r}, [{qemu_img!r}, *sys.argv[1:]])\n')
    wrapper.chmod(0o755)
    process, endpoint, database = emulator('--qemu', qemu_bin, '--qemu-img', str(wrapper), '--ec2-image', f'{AMI}={image}', executable=binary)
    ec2, asg = ec2_client(endpoint), client(endpoint)
    vpc, subnet, group = network(ec2)
    volume = ec2.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    sid = snapshot(ec2, VolumeId=volume)['SnapshotId']
    tid = ec2.create_launch_template(LaunchTemplateName='snapshot-scaling', LaunchTemplateData={'ImageId': AMI, 'InstanceType': 't3.micro', 'SecurityGroupIds': [group], 'BlockDeviceMappings': [{'DeviceName': '/dev/sdf', 'Ebs': {'SnapshotId': sid}}]})['LaunchTemplate']['LaunchTemplateId']
    gate.touch()
    asg.create_auto_scaling_group(AutoScalingGroupName='snapshots', MinSize=0, MaxSize=1, DesiredCapacity=1, VPCZoneIdentifier=subnet, LaunchTemplate={'LaunchTemplateId': tid, 'Version': '1'})
    deadline = time.monotonic() + 20
    while not started.exists():
        assert time.monotonic() < deadline
        time.sleep(.1)
    pending = ec2.describe_instances()['Reservations'][0]['Instances'][0]
    iid = pending['InstanceId']
    assert pending['State']['Name'] == 'pending'
    time.sleep(1)
    assert asg.describe_auto_scaling_groups()['AutoScalingGroups'][0]['Instances'] == []
    activities = asg.describe_scaling_activities(AutoScalingGroupName='snapshots')['Activities']
    assert len(activities) == 1 and activities[0]['StatusCode'] == 'InProgress'
    process.kill(); process.wait(timeout=10); wait_until(lambda: stopped(int(started.read_text())))
    started.unlink()
    emulator(executable=binary)
    # The saved launch task must not replace this pending guest or declare it unhealthy.
    assert ec2.describe_instances()['Reservations'][0]['Instances'][0]['InstanceId'] == iid
    assert asg.describe_auto_scaling_groups()['AutoScalingGroups'][0]['Instances'] == []
    deadline = time.monotonic() + 20
    while not started.exists():
        assert time.monotonic() < deadline
        time.sleep(.1)
    gate.unlink()
    expected = 'Failed' if failure else 'Successful'
    activities = wait_for(lambda: asg.describe_scaling_activities(AutoScalingGroupName='snapshots')['Activities'], lambda rows: rows and rows[0]['StatusCode'] == expected, timeout=45)
    assert len(activities) == 1
    if failure:
        assert 'LaunchFailure' in activities[0]['StatusMessage']
        assert not asg.describe_auto_scaling_groups()['AutoScalingGroups'][0]['Instances']
    else:
        members = asg.describe_auto_scaling_groups()['AutoScalingGroups'][0]['Instances']
        assert len(members) == 1 and members[0]['InstanceId'] == iid
        assert members[0]['HealthStatus'] == 'Healthy' and members[0]['LifecycleState'] == 'InService'
    asg.delete_auto_scaling_group(AutoScalingGroupName='snapshots', ForceDelete=True)
    wait_for(lambda: asg.describe_auto_scaling_groups()['AutoScalingGroups'], lambda rows: not rows, timeout=90)
    ec2.delete_launch_template(LaunchTemplateId=tid); ec2.delete_snapshot(SnapshotId=sid); ec2.delete_volume(VolumeId=volume)
    ec2.delete_security_group(GroupId=group); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)
    assert not list(database.with_suffix('.ec2').iterdir())
