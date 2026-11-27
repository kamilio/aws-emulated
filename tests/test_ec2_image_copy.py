import json
import os
import shutil
import sqlite3
import sys
from concurrent.futures import ThreadPoolExecutor

import pytest

from test_ec2_images import registration, rejected
from test_ec2_capture import image_ready
from test_ebs_snapshots import start, snapshot, wait_until, stopped
from test_ebs_volumes import disk_io, image_info
from test_instances import ec2_client, vm_tools
from test_sns import client


def test_image_copy_preserves_disks_metadata_tags_scope_and_tokens(emulator, vm_tools):
    _, qemu_img, _ = vm_tools
    process, endpoint, database = start(emulator, qemu_img)
    east, west = ec2_client(endpoint), client(endpoint, 'ec2', region='us-west-2')
    root = database.with_suffix('.ec2')
    volume = east.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    disk_io(qemu_img, root / volume / 'volume.qcow2', 'write -P 0x61 4096 4096')
    sid = snapshot(east, VolumeId=volume, TagSpecifications=[{'ResourceType': 'snapshot', 'Tags': [{'Key': 'Private', 'Value': 'source-only'}]}])['SnapshotId']
    config = registration(sid, Description='source description', EnaSupport=True, BootMode='legacy-bios', SriovNetSupport='simple', TagSpecifications=[{'ResourceType': 'image', 'Tags': [{'Key': 'Inherited', 'Value': 'yes'}, {'Key': 'Name', 'Value': 'source'}]}])
    config['BlockDeviceMappings'][0]['Ebs']['VolumeSize'] = 2
    config['BlockDeviceMappings'] += [{'DeviceName': '/dev/sdf', 'Ebs': {'SnapshotId': sid, 'DeleteOnTermination': False}}, {'DeviceName': '/dev/sdg', 'Ebs': {'VolumeSize': 3}}]
    source = east.register_image(**config)['ImageId']
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ec2_resources SET document=json_insert(document,'$.tagSet[#]',json(?)) WHERE kind='image' AND id=?", (json.dumps({'key': 'aws:internal', 'value': 'not copied'}), source))
    arguments = dict(SourceImageId=source, SourceRegion='us-east-1', Name='copied-image', ClientToken='copy-token', CopyImageTags=True, TagSpecifications=[{'ResourceType': 'image', 'Tags': [{'Key': 'Name', 'Value': 'override'}]}, {'ResourceType': 'snapshot', 'Tags': [{'Key': 'Backup', 'Value': 'copy'}]}])
    with ThreadPoolExecutor(max_workers=4) as pool:
        copies = list(pool.map(lambda _: west.copy_image(**arguments)['ImageId'], range(4)))
    copied = copies[0]
    assert copies == [copied] * 4
    row = image_ready(west, copied)
    assert row['SourceImageId'] == source and row['SourceImageRegion'] == 'us-east-1'
    for field, value in [('source-image-id', source), ('source-image-region', 'us-east-1')]:
        assert [i['ImageId'] for i in west.describe_images(Filters=[{'Name': field, 'Values': [value]}])['Images']] == [copied]
        assert not west.describe_images(Filters=[{'Name': field, 'Values': ['unrelated']}])['Images']
    assert not west.describe_images(Filters=[{'Name': 'source-instance-id', 'Values': ['*']}])['Images']
    assert row['Description'] == '' and row['Public'] is False
    assert row['Architecture'] == 'x86_64' and row['BootMode'] == 'legacy-bios' and row['SriovNetSupport'] == 'simple' and row['EnaSupport']
    assert {t['Key']: t['Value'] for t in row['Tags']} == {'Inherited': 'yes', 'Name': 'override'}
    mappings = row['BlockDeviceMappings']
    assert mappings[0]['Ebs']['VolumeSize'] == 2 and mappings[1]['Ebs']['DeleteOnTermination'] is False
    assert mappings[2]['Ebs']['VolumeSize'] == 3 and 'SnapshotId' not in mappings[2]['Ebs']
    copied_snapshots = [m['Ebs']['SnapshotId'] for m in mappings[:2]]
    assert len(set(copied_snapshots + [sid])) == 3
    for snap in west.describe_snapshots(SnapshotIds=copied_snapshots)['Snapshots']:
        assert snap['VolumeSize'] == 1 and snap['Tags'] == [{'Key': 'Backup', 'Value': 'copy'}]
        path = root / snap['SnapshotId'] / 'snapshot.qcow2'
        disk_io(qemu_img, path, 'read -P 0x61 4096 4096')
        assert image_info(qemu_img, path)['virtual-size'] == 1024**3
        rejected('InvalidSnapshot.InUse', west.delete_snapshot, SnapshotId=snap['SnapshotId'])
    for api, options, code in [(west, {'SourceRegion': 'us-west-2'}, 'InvalidAMIID.NotFound'), (client(endpoint, 'ec2', account='111111111111'), {}, 'InvalidAMIID.NotFound'), (west, {'SourceRegion': 'cn-north-1'}, 'InvalidParameterValue')]:
        rejected(code, api.copy_image, **{**arguments, 'ClientToken': 'different-scope', 'Name': 'other-image', **options})
    rejected('IdempotentParameterMismatch', west.copy_image, **{**arguments, 'Description': 'different'})
    east.deregister_image(ImageId=source); east.delete_snapshot(SnapshotId=sid); east.delete_volume(VolumeId=volume)
    process.kill(); process.wait(timeout=10); start(emulator, qemu_img)
    west = client(endpoint, 'ec2', region='us-west-2')
    assert west.copy_image(**arguments)['ImageId'] == copied
    west.deregister_image(ImageId=copied)
    for snap in copied_snapshots: west.delete_snapshot(SnapshotId=snap)
    assert west.copy_image(**arguments)['ImageId'] == copied  # A retry must not recreate a deleted AMI.
    rejected('InvalidAMIID.NotFound', west.describe_images, ImageIds=[copied])
    assert not west.describe_images()['Images'] and not west.describe_tags()['Tags']
    assert not list(root.iterdir())


def test_image_copy_validation_and_admission_rollback(emulator, vm_tools):
    _, qemu_img, _ = vm_tools
    _, endpoint, database = start(emulator, qemu_img)
    east, west = ec2_client(endpoint), client(endpoint, 'ec2', region='us-west-2')
    volume = east.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    sid = snapshot(east, VolumeId=volume)['SnapshotId']
    source = east.register_image(**registration(sid))['ImageId']
    args = dict(SourceImageId=source, SourceRegion='us-east-1', Name='atomic-copy', ClientToken='atomic-token')
    for options in [dict(Encrypted=True), dict(KmsKeyId='unavailable'), dict(DestinationOutpostArn='arn:aws:outposts:us-west-2:000000000000:outpost/op-123'), dict(SnapshotCopyCompletionDurationMinutes=15)]:
        rejected('NotImplemented', west.copy_image, **{**args, **options})
        assert not west.describe_images()['Images'] and not west.describe_snapshots()['Snapshots']
    rejected('InvalidParameterValue', west.copy_image, **{**args, 'TagSpecifications': [{'ResourceType': 'volume', 'Tags': [{'Key': 'Name', 'Value': 'wrong'}]}]})
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_image BEFORE INSERT ON ec2_resources WHEN NEW.kind='image' BEGIN SELECT RAISE(ABORT,'injected image copy admission'); END")
    rejected('InternalError', west.copy_image, **args)
    assert not west.describe_snapshots()['Snapshots']
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_image')
    copied = west.copy_image(**args)['ImageId']
    row = image_ready(west, copied)
    assert not row.get('Tags')
    west.deregister_image(ImageId=copied)
    for mapping in row['BlockDeviceMappings']: west.delete_snapshot(SnapshotId=mapping['Ebs']['SnapshotId'])
    east.deregister_image(ImageId=source); east.delete_snapshot(SnapshotId=sid); east.delete_volume(VolumeId=volume)


@pytest.mark.parametrize('deregister', [False, True])
@pytest.mark.parametrize('failure', [False, True])
def test_pending_image_copy_recovers_and_preserves_snapshot_ownership(emulator, vm_tools, tmp_path, deregister, failure):
    _, qemu_img, _ = vm_tools
    wrapper, gate, started = [tmp_path / name for name in ['copy-wrapper', 'gate', 'started']]
    wrapper.write_text(f'#!{sys.executable}\nimport os,sys,time\nfrom pathlib import Path\nif "convert" in sys.argv and Path({str(gate)!r}).exists():\n Path({str(started)!r}).write_text(str(os.getpid()))\n while Path({str(gate)!r}).exists(): time.sleep(.1)\n if {failure!r}: raise SystemExit(23)\nos.execv({qemu_img!r}, [{qemu_img!r}, *sys.argv[1:]])\n')
    wrapper.chmod(0o755)
    process, endpoint, database = start(emulator, str(wrapper))
    east, west = ec2_client(endpoint), client(endpoint, 'ec2', region='us-west-2')
    volume = east.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    sid = snapshot(east, VolumeId=volume)['SnapshotId']
    source = east.register_image(**registration(sid))['ImageId']
    gate.touch()
    args = dict(SourceImageId=source, SourceRegion='us-east-1', Name='pending-copy', ClientToken='pending-token')
    copied = west.copy_image(**args)['ImageId']
    wait_until(started.exists)
    row = west.describe_images(ImageIds=[copied])['Images'][0]
    dest_snapshot = row['BlockDeviceMappings'][0]['Ebs']['SnapshotId']
    assert row['State'] == 'pending'
    rejected('InvalidAMIID.Unavailable', west.copy_image, SourceImageId=copied, SourceRegion='us-west-2', Name='not-ready')
    east.deregister_image(ImageId=source)
    rejected('InvalidSnapshot.InUse', east.delete_snapshot, SnapshotId=sid)
    if deregister:
        west.deregister_image(ImageId=copied)
        rejected('InvalidAMIID.NotFound', west.describe_images, ImageIds=[copied])
    rejected('InvalidSnapshot.InUse', west.delete_snapshot, SnapshotId=dest_snapshot)
    assert west.copy_image(**args)['ImageId'] == copied
    pid = int(started.read_text())
    process.kill(); process.wait(timeout=10); wait_until(lambda: stopped(pid))
    started.unlink(); start(emulator, str(wrapper)); wait_until(started.exists)
    east, west = ec2_client(endpoint), client(endpoint, 'ec2', region='us-west-2')
    assert west.copy_image(**args)['ImageId'] == copied
    gate.unlink()
    def finished():
        with sqlite3.connect(database) as db:
            attrs = json.loads(db.execute("SELECT attributes FROM ec2_resources WHERE kind='image' AND id=?", (copied,)).fetchone()[0])
            return 'operation' not in attrs
    wait_until(finished, timeout=30)
    if not deregister:
        row = west.describe_images(ImageIds=[copied])['Images'][0]
        assert row['State'] == ('failed' if failure else 'available')
        if failure: assert '23' in row['StateReason']['Message']
        west.deregister_image(ImageId=copied)
    snapshot_row = west.describe_snapshots(SnapshotIds=[dest_snapshot])['Snapshots'][0]
    assert snapshot_row['State'] == ('error' if failure else 'completed')
    west.delete_snapshot(SnapshotId=dest_snapshot)
    east.delete_snapshot(SnapshotId=sid); east.delete_volume(VolumeId=volume)
    assert west.copy_image(**args)['ImageId'] == copied
    assert not list(database.with_suffix('.ec2').iterdir())


def test_mapped_and_registered_image_copies_boot_without_their_sources(emulator, vm_tools, tmp_path):
    from pathlib import Path
    from test_instances import AMI, wait_application
    qemu, qemu_img, cloud_image = vm_tools
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    mapped = tmp_path / 'mapped.qcow2'
    shutil.copyfile(cloud_image, mapped)
    process, endpoint, database = emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={mapped}', executable=binary)
    east, west = ec2_client(endpoint), client(endpoint, 'ec2', region='us-west-2')
    root = database.with_suffix('.ec2')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER hold_copy BEFORE UPDATE OF attributes ON ec2_resources WHEN NEW.kind='snapshot' AND json_extract(OLD.attributes,'$.sourceFile') IS NOT NULL AND json_extract(NEW.attributes,'$.operation') IS NULL BEGIN SELECT RAISE(ABORT,'injected mapped-copy checkpoint'); END")
    args = dict(SourceImageId=AMI, SourceRegion='us-east-1', Name='copy-mapped-image', ClientToken='copy-mapped')
    first = east.copy_image(**args)['ImageId']
    first_snapshot = east.describe_images(ImageIds=[first])['Images'][0]['BlockDeviceMappings'][0]['Ebs']['SnapshotId']
    wait_until(lambda: (root / first_snapshot / 'snapshot.qcow2').exists(), timeout=180)
    assert east.describe_snapshots(SnapshotIds=[first_snapshot])['Snapshots'][0]['State'] == 'pending'
    process.kill(); process.wait(timeout=10)
    mapped.unlink()
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER hold_copy')
    process, _, _ = emulator('--qemu', qemu, '--qemu-img', qemu_img, executable=binary)
    east, west = ec2_client(endpoint), client(endpoint, 'ec2', region='us-west-2')
    image_ready(east, first)
    assert east.copy_image(**args)['ImageId'] == first
    second = west.copy_image(SourceImageId=first, SourceRegion='us-east-1', Name='promoted-image')['ImageId']
    row = image_ready(west, second)
    second_snapshot = row['BlockDeviceMappings'][0]['Ebs']['SnapshotId']
    assert second_snapshot != first_snapshot and row['SourceImageId'] == first
    east.deregister_image(ImageId=first); east.delete_snapshot(SnapshotId=first_snapshot)
    vpc = west.create_vpc(CidrBlock='10.97.0.0/16')['Vpc']['VpcId']
    subnet = west.create_subnet(VpcId=vpc, CidrBlock='10.97.0.0/24', AvailabilityZone='us-west-2a')['Subnet']['SubnetId']
    west.modify_subnet_attribute(SubnetId=subnet, MapPublicIpOnLaunch={'Value': True})
    group = west.create_security_group(GroupName='copied-image', Description='Copied guest', VpcId=vpc)['GroupId']
    west.authorize_security_group_ingress(GroupId=group, IpPermissions=[{'IpProtocol': 'tcp', 'FromPort': 8080, 'ToPort': 8080, 'IpRanges': [{'CidrIp': '127.0.0.0/8'}]}])
    # Readiness follows a flush of application files; a hard crash loses dirty guest memory.
    script = Path('tests/terraform/ebs-attachment/user-data.sh').read_text().replace('systemctl enable --now ebs-app.service', 'systemctl enable ebs-app.service\nsync\nsystemctl start ebs-app.service')
    guest = west.run_instances(ImageId=second, InstanceType='t3.micro', MinCount=1, MaxCount=1, SubnetId=subnet, SecurityGroupIds=[group], UserData=script)['Instances'][0]
    iid, address = guest['InstanceId'], guest['PublicIpAddress']
    west.get_waiter('instance_running').wait(InstanceIds=[iid], WaiterConfig={'Delay': 1, 'MaxAttempts': 180})
    identity = json.loads(wait_application(address, west, iid))['root_identity']
    assert len(identity) == 36
    west.deregister_image(ImageId=second); west.delete_snapshot(SnapshotId=second_snapshot)
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    east, west = ec2_client(endpoint), client(endpoint, 'ec2', region='us-west-2')
    assert json.loads(wait_application(address, west, iid))['root_identity'] == identity
    west.terminate_instances(InstanceIds=[iid], Force=True)
    west.delete_security_group(GroupId=group); west.delete_subnet(SubnetId=subnet); west.delete_vpc(VpcId=vpc)
    assert not west.describe_images()['Images'] and not east.describe_images()['Images']
    assert not list(root.iterdir())
