import base64
import json
import os
import subprocess
from pathlib import Path

import pytest
import requests
from botocore.exceptions import ClientError
from test_instances import ec2_client, vm_tools, wait_application
from test_ebs_snapshots import snapshot
from test_ec2_images import registration, rejected
from test_ebs_attachments import network, guest_disks, guest_request
from test_ebs_volumes import disk_io


@pytest.mark.parametrize('template', [False, True], ids=['direct', 'template'])
def test_registered_image_boots_without_mapped_ami_and_survives_deregistration(emulator, vm_tools, template):
    qemu, qemu_img, image = vm_tools
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    process, endpoint, database = emulator('--qemu', qemu, '--qemu-img', qemu_img, executable=binary)
    api = ec2_client(endpoint)
    root = database.with_suffix('.ec2')
    source = api.create_volume(AvailabilityZone='us-east-1a', Size=8)['VolumeId']
    # Seed a local root disk with the same real cloud image used by mapped AMIs.
    target = root / source / 'volume.qcow2'
    target.unlink()
    subprocess.run([qemu_img, 'convert', '-f', 'qcow2', '-O', 'qcow2', str(image), str(target)], check=True, capture_output=True)
    subprocess.run([qemu_img, 'resize', str(target), '8G'], check=True, capture_output=True)
    root_snapshot = snapshot(api, VolumeId=source)['SnapshotId']
    data = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    disk_io(qemu_img, root / data / 'volume.qcow2', 'write -P 0x73 4096 4096')
    data_snapshot = snapshot(api, VolumeId=data)['SnapshotId']
    config = registration(root_snapshot, EnaSupport=True)
    config['BlockDeviceMappings'].append({'DeviceName': '/dev/sdf', 'Ebs': {'SnapshotId': data_snapshot, 'DeleteOnTermination': True}})
    ami = api.register_image(**config)['ImageId']
    api.delete_volume(VolumeId=source); api.delete_volume(VolumeId=data)
    vpc, subnet, group = network(api)
    script = Path('tests/terraform/ebs-attachment/user-data.sh').read_text()
    arguments = dict(ImageId=ami, InstanceType='t3.micro', MinCount=1, MaxCount=1, SubnetId=subnet, SecurityGroupIds=[group], UserData=script, ClientToken='ami-launch')
    for mappings in [[{'DeviceName': '/dev/vda', 'NoDevice': ''}], [{'DeviceName': '/dev/sda1', 'Ebs': {'VolumeSize': 7}}]]:
        with pytest.raises(ClientError): api.run_instances(**{**arguments, 'BlockDeviceMappings': mappings})
    assert not api.describe_instances()['Reservations'] and not api.describe_network_interfaces()['NetworkInterfaces']
    tid = None
    if template:
        template_data = dict(ImageId=ami, InstanceType='t3.micro', UserData=base64.b64encode(script.encode()).decode(), NetworkInterfaces=[{'DeviceIndex': 0, 'SubnetId': subnet, 'Groups': [group], 'AssociatePublicIpAddress': True}], BlockDeviceMappings=[{'DeviceName': '/dev/xvda1', 'Ebs': {'VolumeSize': 9, 'VolumeType': 'gp2'}}, {'DeviceName': '/dev/xvdf', 'NoDevice': ''}, {'DeviceName': '/dev/sdg', 'Ebs': {'VolumeSize': 1}}])
        tid = api.create_launch_template(LaunchTemplateName='registered-image-template', LaunchTemplateData=template_data)['LaunchTemplate']['LaunchTemplateId']
        arguments = dict(MinCount=1, MaxCount=1, ClientToken='ami-launch', LaunchTemplate={'LaunchTemplateId': tid})
    guest = api.run_instances(**arguments)['Instances'][0]
    iid, address = guest['InstanceId'], guest['PublicIpAddress']
    assert guest['State']['Name'] == 'pending' and guest['ImageId'] == ami
    assert guest['RootDeviceName'] == ('/dev/xvda1' if template else '/dev/sda1')
    assert guest['EnaSupport'] is True
    assert api.run_instances(**arguments)['Instances'][0]['InstanceId'] == iid
    api.deregister_image(ImageId=ami)
    rejected('InvalidAMIID.NotFound', api.run_instances, **{**arguments, 'ClientToken': 'another-launch'})
    api.get_waiter('instance_running').wait(InstanceIds=[iid], WaiterConfig={'Delay': 1, 'MaxAttempts': 180})
    for sid in [root_snapshot, data_snapshot]: api.delete_snapshot(SnapshotId=sid)
    assert api.run_instances(**arguments)['Instances'][0]['InstanceId'] == iid
    identity = json.loads(wait_application(address, api, iid))['root_identity']
    mappings = {m['DeviceName']: m['Ebs']['VolumeId'] for m in guest['BlockDeviceMappings']}
    session = requests.Session(); session.trust_env = False
    guest_disks(session, address, {mappings['/dev/sdg' if template else '/dev/sdf']: 1024**3})
    if template:
        volumes = {v['VolumeId']: v for v in api.describe_volumes()['Volumes']}
        assert volumes[mappings['/dev/xvda1']]['Size'] == 9 and volumes[mappings['/dev/xvda1']]['VolumeType'] == 'gp2'
        # Persist guest writes before the hard crash; dirty guest memory is not disk state.
        disk = mappings['/dev/sdg']
        guest_request(session, address, disk, 'format')
        guest_request(session, address, disk, 'mount')
        guest_request(session, address, disk, 'write', value='registered image data')
        guest_request(session, address, disk, 'unmount')
        process.kill(); process.wait(timeout=10); emulator(executable=binary)
        api = ec2_client(endpoint)
        assert json.loads(wait_application(address, api, iid))['root_identity'] == identity
        guest_request(session, address, disk, 'mount')
        assert guest_request(session, address, disk, 'read')['value'] == 'registered image data'
        guest_request(session, address, disk, 'unmount')
    else:
        api.stop_instances(InstanceIds=[iid], Force=True)
        disk_io(qemu_img, root / mappings['/dev/sdf'] / 'volume.qcow2', 'read -P 0x73 4096 4096')
    api.terminate_instances(InstanceIds=[iid], Force=True)
    if tid: api.delete_launch_template(LaunchTemplateId=tid)
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)
    assert not list(root.iterdir()) and not api.describe_images()['Images']
