import base64
import json
import os
import sqlite3
import time
from pathlib import Path

from test_autoscaling import client, wait_for
from test_ec2_capture import image_ready
from test_ebs_attachments import network
from test_ebs_snapshots import wait_until
from test_instances import AMI, ec2_client, vm_tools, wait_application


def test_capture_reboot_does_not_replace_autoscaling_member(emulator, vm_tools):
    qemu, qemu_img, image = vm_tools
    binary = os.environ.get('AWS_MOCK_AUTOSCALING_EC2_BINARY')
    process, endpoint, database = emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', executable=binary)
    api, asg = ec2_client(endpoint), client(endpoint)
    vpc, subnet, group = network(api)
    script = Path('tests/terraform/ebs-attachment/user-data.sh').read_bytes()
    template = api.create_launch_template(LaunchTemplateName='capture-source', LaunchTemplateData={'ImageId': AMI, 'InstanceType': 't3.micro', 'SecurityGroupIds': [group], 'UserData': base64.b64encode(script).decode()})['LaunchTemplate']['LaunchTemplateId']
    asg.create_auto_scaling_group(AutoScalingGroupName='capture-source', MinSize=0, MaxSize=1, DesiredCapacity=1, VPCZoneIdentifier=subnet, LaunchTemplate={'LaunchTemplateId': template, 'Version': '1'})
    members = wait_for(lambda: asg.describe_auto_scaling_groups()['AutoScalingGroups'][0]['Instances'], lambda rows: len(rows) == 1)
    iid = members[0]['InstanceId']
    guest = api.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
    address = guest['PublicIpAddress']
    identity = json.loads(wait_application(address, api, iid))['root_identity']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER hold_capture BEFORE UPDATE OF attributes ON ec2_resources WHEN NEW.kind='image' AND json_extract(NEW.attributes,'$.stage')='restart' BEGIN SELECT RAISE(ABORT,'injected capture checkpoint'); END")
    ami = api.create_image(InstanceId=iid, Name='asg-captured-image')['ImageId']
    wait_until(lambda: 'Image creation will retry' in (database.parent / 'server.log').read_text(), timeout=180)
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    api, asg = ec2_client(endpoint), client(endpoint)
    # Let the ASG health worker run while the capture owns an offline source.
    time.sleep(3)
    assert asg.describe_auto_scaling_groups()['AutoScalingGroups'][0]['Instances'] == members
    activities = asg.describe_scaling_activities(AutoScalingGroupName='capture-source')['Activities']
    assert len(activities) == 1 and activities[0]['StatusCode'] == 'Successful'
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER hold_capture')
    image_ready(api, ami)
    assert json.loads(wait_application(address, api, iid))['root_identity'] == identity
    assert asg.describe_auto_scaling_groups()['AutoScalingGroups'][0]['Instances'] == members
    asg.delete_auto_scaling_group(AutoScalingGroupName='capture-source', ForceDelete=True)
    wait_for(lambda: asg.describe_auto_scaling_groups()['AutoScalingGroups'], lambda rows: not rows, timeout=90)
    api.deregister_image(ImageId=ami)
    for snap in api.describe_snapshots()['Snapshots']: api.delete_snapshot(SnapshotId=snap['SnapshotId'])
    api.delete_launch_template(LaunchTemplateId=template)
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)
    assert not list(database.with_suffix('.ec2').iterdir())
