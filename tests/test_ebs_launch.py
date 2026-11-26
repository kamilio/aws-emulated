import time
from pathlib import Path

import pytest
import requests
from botocore.exceptions import ClientError
from test_instances import AMI, ec2_client, vm_tools, wait_application
from test_ebs_attachments import network, launch, qmp, qmp_disks, guest_disks, guest_request
from test_ebs_volumes import disk_io


@pytest.mark.parametrize('root_device', ['/dev/vda', '/dev/sda1', '/dev/xvda'])
def test_launch_data_disks_root_aliases_order_tags_and_retention(emulator, vm_tools, root_device):
    qemu_bin, qemu_img, image = vm_tools
    _, endpoint, database = emulator('--qemu', qemu_bin, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    options = {
        'ClientToken': 'multiple-disks',
        'BlockDeviceMappings': [
            {'DeviceName': '/dev/sdg', 'Ebs': {'VolumeSize': 2, 'VolumeType': 'gp2', 'DeleteOnTermination': False}},
            {'DeviceName': root_device, 'Ebs': {'VolumeSize': 9}},
            {'DeviceName': '/dev/sdf', 'Ebs': {'VolumeSize': 10, 'VolumeType': 'gp3', 'Iops': 5000, 'Throughput': 1000}},
        ],
        'TagSpecifications': [{'ResourceType': 'volume', 'Tags': [{'Key': 'Application', 'Value': 'launch'}]}],
    }
    instance = launch(api, subnet, group, **options)
    iid = instance['InstanceId']
    assert instance['RootDeviceName'] == root_device
    assert instance['BlockDeviceMappings'][0]['DeviceName'] == root_device
    mapping = {v['DeviceName']: v['Ebs']['VolumeId'] for v in instance['BlockDeviceMappings']}
    assert set(mapping) == {root_device, '/dev/sdf', '/dev/sdg'}
    assert launch(api, subnet, group, **options)['InstanceId'] == iid
    volumes = {v['VolumeId']: v for v in api.describe_volumes()['Volumes']}
    assert len(volumes) == 3
    assert all(v['State'] == 'in-use' and v['Tags'] == [{'Key': 'Application', 'Value': 'launch'}] for v in volumes.values())
    assert volumes[mapping[root_device]]['Size'] == 9
    assert volumes[mapping['/dev/sdf']]['Iops'] == 5000
    assert volumes[mapping['/dev/sdf']]['Throughput'] == 1000
    assert volumes[mapping['/dev/sdg']]['VolumeType'] == 'gp2'
    assert volumes[mapping['/dev/sdf']]['Attachments'][0]['DeleteOnTermination']
    assert not volumes[mapping['/dev/sdg']]['Attachments'][0]['DeleteOnTermination']
    assert qmp_disks(database, iid) == {mapping['/dev/sdf'], mapping['/dev/sdg']}
    sizes = {v['node-name']: v['image']['virtual-size'] for v in qmp(database, iid, {'execute': 'query-named-block-nodes'})}
    assert sizes['root'] == 9*1024**3
    assert sizes[mapping['/dev/sdf']] == 10*1024**3
    assert sizes[mapping['/dev/sdg']] == 2*1024**3
    api.create_tags(Resources=list(mapping.values()), Tags=[{'Key': 'Application', 'Value': 'updated'}])
    assert all(v['Tags'] == [{'Key': 'Application', 'Value': 'updated'}] for v in api.describe_volumes()['Volumes'])
    api.terminate_instances(InstanceIds=[iid], Force=True)
    kept = api.describe_volumes()['Volumes']
    assert [v['VolumeId'] for v in kept] == [mapping['/dev/sdg']]
    assert kept[0]['State'] == 'available'
    assert not (database.with_suffix('.ec2') / iid).exists()
    api.delete_volume(VolumeId=mapping['/dev/sdg'])
    assert not list(database.with_suffix('.ec2').iterdir())
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)


@pytest.mark.parametrize('mode', ['validation', 'runtime', 'image-runtime', 'qemu-error'])
def test_failed_multi_disk_launch_leaves_no_allocated_resources(emulator, vm_tools, tmp_path, mode):
    qemu_bin, qemu_img, image = vm_tools
    if mode == 'image-runtime':
        import sys
        counter, wrapper = tmp_path/'image-counter', tmp_path/'qemu-img-failing'
        wrapper.write_text(f"#!{sys.executable}\nimport os,sys\nfrom pathlib import Path\nif 'create' in sys.argv and any(arg.endswith('creating.qcow2') for arg in sys.argv):\n p=Path({str(counter)!r})\n count=int(p.read_text())+1 if p.exists() else 1\n p.write_text(str(count))\n if count==2:raise SystemExit(23)\nos.execv({qemu_img!r},[{qemu_img!r},*sys.argv[1:]])\n")
        wrapper.chmod(0o755); qemu_img = str(wrapper)
    if mode == 'qemu-error':
        wrapper = tmp_path/'qemu-exit'
        wrapper.write_text('#!/bin/sh\nprintf "host forwarding rule could not be set up\\n" >&2\nexit 23\n')
        wrapper.chmod(0o755); qemu_bin = str(wrapper)
    _, endpoint, database = emulator('--qemu', str(tmp_path / 'missing-qemu') if mode == 'runtime' else qemu_bin, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    mappings = [
        {'DeviceName': '/dev/vda', 'Ebs': {'VolumeSize': 8, 'DeleteOnTermination': False}},
        {'DeviceName': '/dev/sdf', 'Ebs': {'VolumeSize': 1, 'DeleteOnTermination': False}},
        {'DeviceName': '/dev/sdg', 'Ebs': {'VolumeSize': 2}},
    ]
    if mode == 'validation':
        invalid = [
            {'DeviceName': '/dev/xvdf', 'Ebs': {'VolumeSize': 1}},
            {'DeviceName': '/dev/sda1', 'Ebs': {'VolumeSize': 8}},
            {'DeviceName': '/dev/sdh', 'Ebs': {'VolumeSize': 1, 'Encrypted': True}},
            {'DeviceName': '/dev/sdh', 'Ebs': {'VolumeSize': 1, 'SnapshotId': 'snap-00000000000000001'}},
            {'DeviceName': '/dev/sdh', 'Ebs': {'VolumeSize': 1, 'VolumeType': 'gp3', 'Iops': 3001}},
            {'DeviceName': '/dev/sdh', 'Ebs': {}},
            {'DeviceName': '/dev/sdh', 'NoDevice': ''},
        ]
    else: invalid = [None]
    for extra in invalid:
        with pytest.raises(ClientError) as error: launch(api, subnet, group, BlockDeviceMappings=mappings + ([extra] if extra else []))
        if mode == 'qemu-error':
            assert 'host forwarding rule could not be set up' in error.value.response['Error']['Message']
            assert 'exit status: 23' in error.value.response['Error']['Message']
        assert not api.describe_volumes()['Volumes']
        assert not api.describe_instances()['Reservations']
        assert not api.describe_network_interfaces()['NetworkInterfaces']
        assert not list(database.with_suffix('.ec2').iterdir())
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)


@pytest.mark.parametrize('template', [False, True], ids=['direct', 'template'])
def test_guest_uses_launch_disks_and_preserves_files_after_restart(emulator, vm_tools, template):
    import base64
    qemu_bin, qemu_img, image = vm_tools
    process, endpoint, database = emulator('--qemu', qemu_bin, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    mappings = [{'DeviceName': '/dev/sdf', 'Ebs': {'VolumeSize': 1, 'VolumeType': 'gp3'}}, {'DeviceName': '/dev/sdg', 'Ebs': {'VolumeSize': 2, 'DeleteOnTermination': False}}]
    tid = None
    if template:
        data = {'ImageId': AMI, 'InstanceType': 't3.micro', 'UserData': base64.b64encode(Path('tests/terraform/ebs-attachment/user-data.sh').read_bytes()).decode(), 'NetworkInterfaces': [{'DeviceIndex': 0, 'SubnetId': subnet, 'Groups': [group], 'AssociatePublicIpAddress': True}], 'BlockDeviceMappings': mappings}
        tid = api.create_launch_template(LaunchTemplateName='volume-template', LaunchTemplateData=data)['LaunchTemplate']['LaunchTemplateId']
        instance = api.run_instances(MinCount=1, MaxCount=1, LaunchTemplate={'LaunchTemplateId': tid})['Instances'][0]
    else:
        instance = launch(api, subnet, group, BlockDeviceMappings=mappings)
    iid, address = instance['InstanceId'], instance['PublicIpAddress']
    mapped = {v['DeviceName']: v['Ebs']['VolumeId'] for v in instance['BlockDeviceMappings']}
    assert set(mapped) == {'/dev/vda', '/dev/sdf', '/dev/sdg'}
    disks = {mapped['/dev/sdf']: 1024**3, mapped['/dev/sdg']: 2*1024**3}
    session = requests.Session(); session.trust_env = False
    wait_application(address, api, iid)
    guest_disks(session, address, disks)
    for volume in disks:
        guest_request(session, address, volume, 'format')
        guest_request(session, address, volume, 'mount')
        guest_request(session, address, volume, 'write', value='created with the instance ' + volume)
        guest_request(session, address, volume, 'unmount')
    api.stop_instances(InstanceIds=[iid])
    api.start_instances(InstanceIds=[iid])
    wait_application(address, api, iid)
    guest_disks(session, address, disks)
    for volume in disks:
        guest_request(session, address, volume, 'mount')
        assert guest_request(session, address, volume, 'read')['value'] == 'created with the instance ' + volume
        guest_request(session, address, volume, 'unmount')
    process.kill(); process.wait(timeout=10); emulator()
    wait_application(address, api, iid)
    guest_disks(session, address, disks)
    for volume in disks:
        guest_request(session, address, volume, 'mount')
        assert guest_request(session, address, volume, 'read')['value'] == 'created with the instance ' + volume
        guest_request(session, address, volume, 'unmount')
    api.terminate_instances(InstanceIds=[iid])
    assert [v['VolumeId'] for v in api.describe_volumes()['Volumes']] == [mapped['/dev/sdg']]
    api.delete_volume(VolumeId=mapped['/dev/sdg'])
    assert not list(database.with_suffix('.ec2').iterdir())
    if tid: api.delete_launch_template(LaunchTemplateId=tid)
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)


def test_launch_crash_before_vm_start_reuses_created_disks(emulator, vm_tools, tmp_path):
    import sys
    from concurrent.futures import ThreadPoolExecutor
    from botocore.exceptions import BotoCoreError
    qemu_bin, qemu_img, image = vm_tools
    ready, release = tmp_path/'ready', tmp_path/'release'
    wrapper = tmp_path/'qemu-delayed'
    wrapper.write_text(f"#!{sys.executable}\nimport os,sys,time\nfrom pathlib import Path\nPath({str(ready)!r}).write_text('ready')\nwhile not Path({str(release)!r}).exists():time.sleep(.01)\nos.execv({qemu_bin!r},[{qemu_bin!r},*sys.argv[1:]])\n")
    wrapper.chmod(0o755)
    process, endpoint, database = emulator('--qemu', str(wrapper), '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    options = {'ClientToken': 'crashed-launch', 'BlockDeviceMappings': [{'DeviceName': '/dev/sdf', 'Ebs': {'VolumeSize': 1}}, {'DeviceName': '/dev/sdg', 'Ebs': {'VolumeSize': 2}}]}
    with ThreadPoolExecutor(max_workers=1) as pool:
        launching = pool.submit(launch, api, subnet, group, **options)
        deadline = time.monotonic()+10
        while not ready.exists():
            assert time.monotonic() < deadline
            time.sleep(.01)
        instance = api.describe_instances()['Reservations'][0]['Instances'][0]
        iid = instance['InstanceId']
        assert instance['State']['Name'] == 'pending'
        data = [v['Ebs']['VolumeId'] for v in instance['BlockDeviceMappings'][1:]]
        for volume in data: disk_io(qemu_img, database.with_suffix('.ec2')/volume/'volume.qcow2', 'write -P 0x61 4096 4096')
        process.kill(); process.wait(timeout=10)
        with pytest.raises(BotoCoreError): launching.result(timeout=10)
    release.touch(); emulator()
    assert api.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['State']['Name'] == 'running'
    assert launch(api, subnet, group, **options)['InstanceId'] == iid
    assert len(api.describe_volumes()['Volumes']) == 3
    assert qmp_disks(database, iid) == set(data)
    api.stop_instances(InstanceIds=[iid], Force=True)
    for volume in data: disk_io(qemu_img, database.with_suffix('.ec2')/volume/'volume.qcow2', 'read -P 0x61 4096 4096')
    api.terminate_instances(InstanceIds=[iid], Force=True)
    assert not api.describe_volumes()['Volumes']
    assert not list(database.with_suffix('.ec2').iterdir())
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)


def test_autoscaling_launch_template_disks_scale_restart_and_clean_up(emulator, vm_tools):
    from test_autoscaling import client, wait_for
    qemu_bin, qemu_img, image = vm_tools
    process, endpoint, database = emulator('--qemu', qemu_bin, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    ec2 = ec2_client(endpoint); api = client(endpoint)
    vpc, subnet, group = network(ec2)
    template = ec2.create_launch_template(LaunchTemplateName='scaling-disks', LaunchTemplateData={'ImageId': AMI, 'InstanceType': 't3.micro', 'SecurityGroupIds': [group], 'BlockDeviceMappings': [{'DeviceName': '/dev/sdf', 'Ebs': {'VolumeSize': 1, 'VolumeType': 'gp3'}}]})['LaunchTemplate']['LaunchTemplateId']
    api.create_auto_scaling_group(AutoScalingGroupName='disk-workers', MinSize=0, MaxSize=2, DesiredCapacity=1, VPCZoneIdentifier=subnet, LaunchTemplate={'LaunchTemplateId': template, 'Version': '1'})
    def members(): return api.describe_auto_scaling_groups(AutoScalingGroupNames=['disk-workers'])['AutoScalingGroups'][0]['Instances']
    first = wait_for(members, lambda rows: len(rows) == 1 and rows[0]['LifecycleState'] == 'InService')[0]['InstanceId']
    before = {v['VolumeId'] for v in ec2.describe_volumes()['Volumes']}
    assert len(before) == 2 and len(qmp_disks(database, first)) == 1
    process.kill(); process.wait(timeout=10); emulator()
    assert {v['VolumeId'] for v in ec2.describe_volumes()['Volumes']} == before
    assert len(qmp_disks(database, first)) == 1
    api.set_desired_capacity(AutoScalingGroupName='disk-workers', DesiredCapacity=2)
    rows = wait_for(members, lambda rows: len(rows) == 2 and all(row['LifecycleState'] == 'InService' for row in rows))
    assert len(ec2.describe_volumes()['Volumes']) == 4
    data = [next(iter(qmp_disks(database, row['InstanceId']))) for row in rows]
    assert len(set(data)) == 2
    api.set_desired_capacity(AutoScalingGroupName='disk-workers', DesiredCapacity=0)
    wait_for(members, lambda rows: not rows, timeout=100)
    assert not ec2.describe_volumes()['Volumes']
    assert not list(database.with_suffix('.ec2').iterdir())
    api.delete_auto_scaling_group(AutoScalingGroupName='disk-workers')
    wait_for(lambda: api.describe_auto_scaling_groups()['AutoScalingGroups'], lambda rows: not rows)
    ec2.delete_launch_template(LaunchTemplateId=template)
    ec2.delete_security_group(GroupId=group); ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)
