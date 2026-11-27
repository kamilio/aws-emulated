import sqlite3

import pytest
from botocore.exceptions import ClientError
from test_instances import ec2_client, vm_tools
from test_ebs_snapshots import start, snapshot
from test_sns import client


def registration(sid, name='registered-image', **options):
    return dict(Name=name, Architecture='x86_64', VirtualizationType='hvm', RootDeviceName='/dev/sda1', BlockDeviceMappings=[{'DeviceName': '/dev/sda1', 'Ebs': {'SnapshotId': sid, 'VolumeType': 'gp3', 'DeleteOnTermination': True}}], **options)


def rejected(code, action, **options):
    with pytest.raises(ClientError) as error: action(**options)
    assert error.value.response['Error']['Code'] == code, error.value.response


def test_registered_image_attributes_tags_dependencies_and_restart(emulator, vm_tools):
    _, qemu_img, _ = vm_tools
    process, endpoint, database = start(emulator, qemu_img)
    api = ec2_client(endpoint)
    volume = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    sid = snapshot(api, VolumeId=volume)['SnapshotId']
    config = registration(sid, Description='original', EnaSupport=True, TagSpecifications=[{'ResourceType': 'image', 'Tags': [{'Key': 'Name', 'Value': 'first'}]}])
    iid = api.register_image(**config)['ImageId']
    api.get_waiter('image_available').wait(ImageIds=[iid], WaiterConfig={'Delay': 1, 'MaxAttempts': 2})
    row = api.describe_images(ImageIds=[iid])['Images'][0]
    assert row['RootDeviceName'] == '/dev/sda1' and row['RootDeviceType'] == 'ebs'
    assert row['Architecture'] == 'x86_64' and row['VirtualizationType'] == 'hvm'
    assert row['BlockDeviceMappings'][0]['Ebs'] == dict(SnapshotId=sid, VolumeSize=1, VolumeType='gp3', Iops=3000, Throughput=125, DeleteOnTermination=True, Encrypted=False)
    assert api.describe_image_attribute(ImageId=iid, Attribute='blockDeviceMapping')['BlockDeviceMappings'] == row['BlockDeviceMappings']
    assert api.describe_image_attribute(ImageId=iid, Attribute='launchPermission')['LaunchPermissions'] == []
    rejected('InvalidAMIName.Duplicate', api.register_image, **config)
    rejected('InvalidSnapshot.InUse', api.delete_snapshot, SnapshotId=sid)
    api.modify_image_attribute(ImageId=iid, Description={'Value': 'changed'})
    api.create_tags(Resources=[iid], Tags=[{'Key': 'Name', 'Value': 'updated'}, {'Key': 'Environment', 'Value': 'local'}])
    api.delete_tags(Resources=[iid], Tags=[{'Key': 'Name', 'Value': 'first'}])
    assert api.describe_image_attribute(ImageId=iid, Attribute='description')['Description']['Value'] == 'changed'
    assert api.describe_images(ImageIds=[iid])['Images'][0]['EnaSupport'] is True
    assert api.describe_tags(Filters=[{'Name': 'resource-type', 'Values': ['image']}, {'Name': 'resource-id', 'Values': [iid]}])['Tags']
    process.kill(); process.wait(timeout=10); start(emulator, qemu_img)
    api = ec2_client(endpoint)
    rows = api.describe_images(Owners=['self'], Filters=[{'Name': 'tag:Name', 'Values': ['updated']}, {'Name': 'block-device-mapping.snapshot-id', 'Values': [sid]}])['Images']
    assert len(rows) == 1 and rows[0]['ImageId'] == iid and rows[0]['Description'] == 'changed'
    rejected('InvalidSnapshot.InUse', api.delete_snapshot, SnapshotId=sid)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_image_delete BEFORE DELETE ON ec2_resources WHEN OLD.kind='image' BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    rejected('InternalError', api.deregister_image, ImageId=iid)
    rejected('InvalidSnapshot.InUse', api.delete_snapshot, SnapshotId=sid)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_image_delete')
    api.deregister_image(ImageId=iid)
    rejected('InvalidAMIID.NotFound', api.describe_images, ImageIds=[iid])
    assert not api.describe_tags(Filters=[{'Name': 'resource-id', 'Values': [iid]}])['Tags']
    replacement = api.register_image(**config)['ImageId']
    assert replacement != iid
    api.deregister_image(ImageId=replacement)
    api.delete_snapshot(SnapshotId=sid); api.delete_volume(VolumeId=volume)
    assert not list(database.with_suffix('.ec2').iterdir())


def test_image_pages_filters_and_scope(emulator, vm_tools):
    _, qemu_img, _ = vm_tools
    process, endpoint, _ = start(emulator, qemu_img)
    api, west = ec2_client(endpoint), client(endpoint, 'ec2', region='us-west-2')
    volume = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    sid = snapshot(api, VolumeId=volume)['SnapshotId']
    ids = [api.register_image(**registration(sid, name=f'image-{n}'))['ImageId'] for n in range(7)]
    page = api.describe_images(MaxResults=5, Owners=['self'])
    assert len(page['Images']) == 5 and page['NextToken']
    process.kill(); process.wait(timeout=10); start(emulator, qemu_img)
    api = ec2_client(endpoint)
    tail = api.describe_images(MaxResults=5, Owners=['self'], NextToken=page['NextToken'])
    assert sorted(v['ImageId'] for v in page['Images'] + tail['Images']) == sorted(ids)
    assert len(list(api.get_paginator('describe_images').paginate(PaginationConfig={'PageSize': 5}))) == 2
    rejected('InvalidParameterValue', api.describe_images, NextToken=page['NextToken'], Owners=['000000000000'])
    rejected('InvalidParameterValue', west.describe_images, NextToken=page['NextToken'], Owners=['self'])
    rejected('InvalidAMIID.NotFound', west.describe_images, ImageIds=[ids[0]])
    other = client(endpoint, 'ec2', account='111111111111')
    rejected('InvalidAMIID.NotFound', other.describe_images, ImageIds=[ids[0]])
    rejected('InvalidSnapshot.NotFound', other.register_image, **registration(sid))
    assert not other.describe_images()['Images']
    assert not api.describe_images(Owners=['amazon'])['Images']
    assert not api.describe_images(ExecutableUsers=['all'])['Images']
    assert len(api.describe_images(Filters=[{'Name': 'name', 'Values': ['image-?']}, {'Name': 'is-public', 'Values': ['false']}])['Images']) == 7
    for iid in ids: api.deregister_image(ImageId=iid)
    api.delete_snapshot(SnapshotId=sid); api.delete_volume(VolumeId=volume)


def test_invalid_image_registration_does_not_publish_partial_resources(emulator, vm_tools):
    _, qemu_img, _ = vm_tools
    _, endpoint, _ = start(emulator, qemu_img)
    api = ec2_client(endpoint)
    volume = api.create_volume(AvailabilityZone='us-east-1a', Size=2)['VolumeId']
    sid = snapshot(api, VolumeId=volume)['SnapshotId']
    good = registration(sid)
    rejected('InvalidAMIName.Malformed', api.register_image, **{**good, 'Name': 'no:colon'})
    rejected('InvalidSnapshot.NotFound', api.register_image, **registration('snap-00000000000000000'))
    rejected('InvalidParameterValue', api.register_image, **{**good, 'BlockDeviceMappings': [{'DeviceName': '/dev/sda1', 'Ebs': {'SnapshotId': sid, 'VolumeSize': 1}}]})
    rejected('InvalidParameterValue', api.register_image, **{**good, 'BlockDeviceMappings': good['BlockDeviceMappings'] + [{'DeviceName': '/dev/xvda', 'Ebs': {'SnapshotId': sid}}]})
    rejected('NotImplemented', api.register_image, **{**good, 'BlockDeviceMappings': good['BlockDeviceMappings'] + [{'DeviceName': '/dev/sdf', 'Ebs': {'VolumeSize': 1, 'Encrypted': True}}]})
    assert not api.describe_images()['Images']
    default = dict(Name='default-image', RootDeviceName='/dev/sda1', BlockDeviceMappings=good['BlockDeviceMappings'])
    iid = api.register_image(**default)['ImageId']
    row = api.describe_images(ImageIds=[iid])['Images'][0]
    assert row['Architecture'] == 'i386' and row['VirtualizationType'] == 'paravirtual'
    with pytest.raises(ClientError): api.run_instances(ImageId=iid, MinCount=1, MaxCount=1)
    assert not api.describe_instances()['Reservations']
    assert len(api.describe_volumes()['Volumes']) == 1
    api.deregister_image(ImageId=iid); api.delete_snapshot(SnapshotId=sid); api.delete_volume(VolumeId=volume)


def test_deregistering_image_preserves_pending_launch_dependencies(emulator, vm_tools, tmp_path):
    import sys
    from test_ebs_attachments import network
    from test_ebs_snapshots import wait_until, stopped
    _, qemu_img, _ = vm_tools
    wrapper, gate, started = [tmp_path / name for name in ['copy-wrapper', 'gate', 'started']]
    wrapper.write_text(f'#!{sys.executable}\nimport os,sys,time\nfrom pathlib import Path\nif "convert" in sys.argv and Path({str(gate)!r}).exists():\n Path({str(started)!r}).write_text(str(os.getpid()))\n while True: time.sleep(.1)\nos.execv({qemu_img!r}, [{qemu_img!r}, *sys.argv[1:]])\n')
    wrapper.chmod(0o755)
    _, endpoint, database = start(emulator, str(wrapper))
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    volume = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    sid = snapshot(api, VolumeId=volume)['SnapshotId']
    ami = api.register_image(**registration(sid))['ImageId']
    gate.touch()
    arguments = dict(ImageId=ami, InstanceType='t3.micro', MinCount=1, MaxCount=1, SubnetId=subnet, SecurityGroupIds=[group], ClientToken='pending-image')
    guest = api.run_instances(**arguments)['Instances'][0]
    assert guest['State']['Name'] == 'pending'
    wait_until(started.exists)
    pid = int(started.read_text())
    rejected('NotImplemented', api.deregister_image, ImageId=ami, DeleteAssociatedSnapshots=True)
    assert api.describe_images(ImageIds=[ami])['Images'][0]['State'] == 'available'
    api.deregister_image(ImageId=ami)
    rejected('InvalidSnapshot.InUse', api.delete_snapshot, SnapshotId=sid)
    assert api.run_instances(**arguments)['Instances'][0]['InstanceId'] == guest['InstanceId']
    rejected('InvalidAMIID.NotFound', api.run_instances, **{**arguments, 'ClientToken': 'new-launch'})
    api.terminate_instances(InstanceIds=[guest['InstanceId']], Force=True)
    wait_until(lambda: stopped(pid))
    api.delete_snapshot(SnapshotId=sid); api.delete_volume(VolumeId=volume)
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)
    assert not list(database.with_suffix('.ec2').iterdir())
