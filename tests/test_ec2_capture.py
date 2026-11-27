import json
import os
import sqlite3
import time
import pytest
import requests

from test_instances import AMI, ec2_client, vm_tools, wait_application
from test_ebs_attachments import network, launch, guest_disks, guest_request
from test_ebs_snapshots import wait_until
from test_ec2_images import rejected


def image_ready(api, image):
    api.get_waiter('image_available').wait(ImageIds=[image], WaiterConfig={'Delay': 1, 'MaxAttempts': 180})
    return api.describe_images(ImageIds=[image])['Images'][0]


def state(api, iid):
    return api.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['State']['Name']


@pytest.mark.parametrize('mode', ['stopped', 'live', 'reboot'])
def test_capture_boots_independent_root_and_data_disks(emulator, vm_tools, mode):
    qemu, qemu_img, image = vm_tools
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    process, endpoint, database = emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', executable=binary)
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    guest = launch(api, subnet, group, BlockDeviceMappings=[{'DeviceName': '/dev/sdf', 'Ebs': {'VolumeSize': 1, 'DeleteOnTermination': True}}])
    iid, address = guest['InstanceId'], guest['PublicIpAddress']
    root_identity = json.loads(wait_application(address, api, iid))['root_identity']
    data = guest['BlockDeviceMappings'][1]['Ebs']['VolumeId']
    session = requests.Session(); session.trust_env = False
    guest_request(session, address, data, 'format'); guest_request(session, address, data, 'mount')
    guest_request(session, address, data, 'write', value='captured payload')
    guest_request(session, address, data, 'unmount')
    if mode == 'stopped': api.stop_instances(InstanceIds=[iid])
    start = time.monotonic()
    captured = api.create_image(InstanceId=iid, Name='captured-instance', NoReboot=mode == 'live', Description='native image', TagSpecifications=[{'ResourceType': 'image', 'Tags': [{'Key': 'Name', 'Value': 'capture'}]}, {'ResourceType': 'snapshot', 'Tags': [{'Key': 'Source', 'Value': iid}]}])['ImageId']
    assert time.monotonic() - start < 5
    row = api.describe_images(ImageIds=[captured])['Images'][0]
    assert row['State'] == 'pending'
    rejected('InvalidAMIID.Unavailable', api.run_instances, ImageId=captured, MinCount=1, MaxCount=1, SubnetId=subnet)
    rejected('DependencyViolation', api.terminate_instances, InstanceIds=[iid], Force=True)
    rejected('DependencyViolation', api.modify_volume, VolumeId=data, Size=2)
    rejected('DependencyViolation', api.create_image, InstanceId=iid, Name='concurrent-capture')
    snapshots = [m['Ebs']['SnapshotId'] for m in row['BlockDeviceMappings']]
    for sid in snapshots: rejected('InvalidSnapshot.InUse', api.delete_snapshot, SnapshotId=sid)
    deadline = time.monotonic() + 180
    while api.describe_images(ImageIds=[captured])['Images'][0]['State'] == 'pending':
        assert state(api, iid) == ('stopped' if mode == 'stopped' else 'running')
        assert time.monotonic() < deadline
        time.sleep(.2)
    row = image_ready(api, captured)
    assert row['SourceInstanceId'] == iid and row['Architecture'] == 'x86_64' and row['EnaSupport']
    assert row['Tags'] == [{'Key': 'Name', 'Value': 'capture'}]
    assert all(s['Tags'] == [{'Key': 'Source', 'Value': iid}] for s in api.describe_snapshots(SnapshotIds=snapshots)['Snapshots'])
    if mode != 'stopped':
        assert json.loads(wait_application(address, api, iid))['root_identity'] == root_identity
        guest_request(session, address, data, 'mount')
        guest_request(session, address, data, 'write', value='source changed after capture')
        guest_request(session, address, data, 'unmount')
    api.terminate_instances(InstanceIds=[iid], Force=True)
    clone = api.run_instances(ImageId=captured, InstanceType='t3.micro', MinCount=1, MaxCount=1, SubnetId=subnet, SecurityGroupIds=[group])['Instances'][0]
    cid, target = clone['InstanceId'], clone['PublicIpAddress']
    assert not api.describe_instance_attribute(InstanceId=cid, Attribute='userData')['UserData']
    api.get_waiter('instance_running').wait(InstanceIds=[cid], WaiterConfig={'Delay': 1, 'MaxAttempts': 180})
    assert json.loads(wait_application(target, api, cid))['root_identity'] == root_identity
    copied_data = clone['BlockDeviceMappings'][1]['Ebs']['VolumeId']
    assert copied_data != data
    guest_disks(session, target, {copied_data: 1024**3})
    guest_request(session, target, copied_data, 'mount')
    assert guest_request(session, target, copied_data, 'read')['value'] == 'captured payload'
    guest_request(session, target, copied_data, 'unmount')
    api.deregister_image(ImageId=captured)
    for sid in snapshots: api.delete_snapshot(SnapshotId=sid)
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    api = ec2_client(endpoint)
    assert json.loads(wait_application(target, api, cid))['root_identity'] == root_identity
    api.terminate_instances(InstanceIds=[cid], Force=True)
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)
    assert not list(database.with_suffix('.ec2').iterdir())


def test_capture_validation_and_mapping_overrides_are_atomic(emulator, vm_tools):
    qemu, qemu_img, image = vm_tools
    _, endpoint, database = emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    guest = launch(api, subnet, group, BlockDeviceMappings=[{'DeviceName': '/dev/sdf', 'Ebs': {'VolumeSize': 1, 'DeleteOnTermination': True}}])
    iid = guest['InstanceId']
    api.stop_instances(InstanceIds=[iid], Force=True)
    for mappings in [[{'DeviceName': '/dev/sda1', 'NoDevice': ''}], [{'DeviceName': '/dev/sdf', 'Ebs': {'VolumeSize': 2}}], [{'DeviceName': '/dev/sdh', 'Ebs': {'VolumeSize': 1}}, {'DeviceName': '/dev/sdi', 'Ebs': {'SnapshotId': 'snap-00000000000000000'}}]]:
        from botocore.exceptions import ClientError
        with pytest.raises(ClientError): api.create_image(InstanceId=iid, Name='invalid-capture', BlockDeviceMappings=mappings)
        assert not api.describe_snapshots()['Snapshots']
        assert len(api.describe_images()['Images']) == 1  # Only the mapped image.
    def invalid_boolean(params, **kwargs): params['body']['NoReboot'] = 'sometimes'
    api.meta.events.register('before-call.ec2.CreateImage', invalid_boolean)
    try: rejected('InvalidParameterValue', api.create_image, InstanceId=iid, Name='invalid-boolean', NoReboot=False)
    finally: api.meta.events.unregister('before-call.ec2.CreateImage', invalid_boolean)
    rejected('InvalidAMIID.NotFound', api.modify_image_attribute, ImageId=AMI, Description={'Value': 'cannot edit mapped images'})
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_image BEFORE INSERT ON ec2_resources WHEN NEW.kind='image' BEGIN SELECT RAISE(ABORT,'injected'); END")
    rejected('InternalError', api.create_image, InstanceId=iid, Name='failed-transaction')
    assert not api.describe_snapshots()['Snapshots']
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_image')
    captured = api.create_image(InstanceId=iid, Name='overridden-capture', BlockDeviceMappings=[{'DeviceName': '/dev/sda1', 'Ebs': {'DeleteOnTermination': False}}, {'DeviceName': '/dev/xvdf', 'NoDevice': ''}, {'DeviceName': '/dev/sdg', 'Ebs': {'VolumeSize': 1, 'DeleteOnTermination': True}}])['ImageId']
    row = image_ready(api, captured)
    assert [i['ImageId'] for i in api.describe_images(Filters=[{'Name': 'source-instance-id', 'Values': [iid]}])['Images']] == [captured]
    assert not api.describe_images(Filters=[{'Name': 'source-instance-id', 'Values': ['i-00000000000000000']}])['Images']
    assert not api.describe_images(Filters=[{'Name': 'source-image-id', 'Values': ['*']}])['Images']
    assert len(row['BlockDeviceMappings']) == 2
    root, extra = row['BlockDeviceMappings']
    assert root['DeviceName'] == '/dev/vda' and root['Ebs']['DeleteOnTermination'] is False
    assert extra['DeviceName'] == '/dev/sdg' and extra['Ebs']['VolumeSize'] == 1
    assert len(api.describe_snapshots()['Snapshots']) == 1
    assert state(api, iid) == 'stopped'
    api.deregister_image(ImageId=captured)
    api.delete_snapshot(SnapshotId=root['Ebs']['SnapshotId'])
    api.terminate_instances(InstanceIds=[iid], Force=True)
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)
    assert not list(database.with_suffix('.ec2').iterdir())


@pytest.mark.parametrize('stage', ['shutdown', 'copy', 'restart'])
def test_capture_recovers_failed_checkpoints_and_pending_deregistration(emulator, vm_tools, stage):
    qemu, qemu_img, image = vm_tools
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    process, endpoint, database = emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', executable=binary)
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    guest = launch(api, subnet, group)
    iid, address = guest['InstanceId'], guest['PublicIpAddress']
    identity = json.loads(wait_application(address, api, iid))['root_identity']
    condition = {'shutdown': "json_extract(NEW.attributes,'$.stage')='copy'", 'copy': "json_extract(NEW.attributes,'$.stage')='restart'", 'restart': "json_extract(OLD.attributes,'$.operation')='capture' AND json_extract(NEW.attributes,'$.operation') IS NULL"}[stage]
    with sqlite3.connect(database) as db:
        db.execute(f"CREATE TRIGGER fail_capture BEFORE UPDATE OF attributes ON ec2_resources WHEN NEW.kind='image' AND {condition} BEGIN SELECT RAISE(ABORT,'injected capture checkpoint'); END")
    ami = api.create_image(InstanceId=iid, Name='recoverable-capture', TagSpecifications=[{'ResourceType': 'image', 'Tags': [{'Key': 'Name', 'Value': 'pending'}]}])['ImageId']
    wait_until(lambda: 'injected capture checkpoint' in (database.parent / 'server.log').read_text(), timeout=180)
    assert api.describe_images(ImageIds=[ami])['Images'][0]['State'] == 'pending'
    assert state(api, iid) == 'running'
    snapshots = api.describe_snapshots()['Snapshots']
    assert all(s['State'] == ('pending' if stage == 'shutdown' else 'completed') for s in snapshots)
    rejected('DependencyViolation', api.stop_instances, InstanceIds=[iid], Force=True)
    root = guest['BlockDeviceMappings'][0]['Ebs']['VolumeId']
    rejected('DependencyViolation', api.modify_volume, VolumeId=root, Size=9)
    unused = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    rejected('DependencyViolation', api.attach_volume, InstanceId=iid, VolumeId=unused, Device='/dev/sdf')
    api.delete_volume(VolumeId=unused)
    if stage == 'restart':
        api.deregister_image(ImageId=ami)
        rejected('InvalidAMIID.NotFound', api.describe_images, ImageIds=[ami])
        rejected('InvalidAMIID.NotFound', api.modify_image_attribute, ImageId=ami, Description={'Value': 'hidden'})
        rejected('InvalidAMIID.NotFound', api.create_tags, Resources=[ami], Tags=[{'Key': 'Name', 'Value': 'hidden'}])
        assert not api.describe_tags(Filters=[{'Name': 'resource-id', 'Values': [ami]}])['Tags']
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_capture')
    emulator(executable=binary)
    api = ec2_client(endpoint)
    if stage != 'restart': image_ready(api, ami)
    else:
        def removed():
            with sqlite3.connect(database) as db:
                return not db.execute("SELECT 1 FROM ec2_resources WHERE kind='image' AND id=?", (ami,)).fetchone()
        wait_until(removed, timeout=180)
        # Deregistration releases the name as well as snapshot ownership.
        replacement = api.create_image(InstanceId=iid, Name='recoverable-capture', NoReboot=True)['ImageId']
        image_ready(api, replacement); api.deregister_image(ImageId=replacement)
    assert json.loads(wait_application(address, api, iid))['root_identity'] == identity
    api.terminate_instances(InstanceIds=[iid], Force=True)
    if stage != 'restart': api.deregister_image(ImageId=ami)
    for snap in api.describe_snapshots()['Snapshots']: api.delete_snapshot(SnapshotId=snap['SnapshotId'])
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)
    assert not list(database.with_suffix('.ec2').iterdir())


@pytest.mark.parametrize('failure', ['shutdown', 'copy', 'restart'])
def test_capture_reports_native_failures_without_publishing_a_usable_image(emulator, vm_tools, tmp_path, failure):
    import sys
    from test_ebs_attachments import qmp
    qemu, qemu_img, image = vm_tools
    gate = tmp_path / 'fail-native'
    wrapper = tmp_path / 'native-wrapper'
    native = qemu_img if failure == 'copy' else qemu
    wrapper.write_text(f'#!{sys.executable}\nimport os,sys\nfrom pathlib import Path\nif Path({str(gate)!r}).exists(): raise SystemExit(23)\nos.execv({native!r},[{native!r},*sys.argv[1:]])\n')
    wrapper.chmod(0o755)
    _, endpoint, database = emulator('--qemu', str(wrapper) if failure == 'restart' else qemu, '--qemu-img', str(wrapper) if failure == 'copy' else qemu_img, '--ec2-image', f'{AMI}={image}', executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    guest = launch(api, subnet, group)
    iid, address = guest['InstanceId'], guest['PublicIpAddress']
    identity = json.loads(wait_application(address, api, iid))['root_identity']
    gate.touch()
    if failure == 'shutdown': qmp(database, iid, {'execute': 'stop'})
    ami = api.create_image(InstanceId=iid, Name='failed-native-capture')['ImageId']
    if failure == 'shutdown':
        def stopping():
            with sqlite3.connect(database) as db:
                return json.loads(db.execute("SELECT attributes FROM ec2_resources WHERE id=?", (ami,)).fetchone()[0]).get('stage') == 'stopping'
        wait_until(stopping)
        with sqlite3.connect(database) as db:
            db.execute("UPDATE ec2_resources SET attributes=json_set(attributes,'$.shutdownAt',?) WHERE id=?", (int(time.time())-121, ami))
    wait_until(lambda: api.describe_images(ImageIds=[ami])['Images'][0]['State'] == 'failed', timeout=180)
    row = api.describe_images(ImageIds=[ami])['Images'][0]
    reason = {'shutdown': 'did not shut down cleanly', 'copy': '23', 'restart': 'Could not restart source'}[failure]
    assert reason in row['StateReason']['Message']
    assert state(api, iid) == ('stopped' if failure == 'restart' else 'running')
    snaps = api.describe_snapshots()['Snapshots']
    assert snaps and all(s['State'] == ('completed' if failure == 'restart' else 'error') for s in snaps)
    rejected('InvalidAMIID.Unavailable', api.run_instances, ImageId=ami, MinCount=1, MaxCount=1, SubnetId=subnet)
    gate.unlink()
    if failure == 'restart': api.start_instances(InstanceIds=[iid])
    if failure != 'shutdown': assert json.loads(wait_application(address, api, iid))['root_identity'] == identity
    api.terminate_instances(InstanceIds=[iid], Force=True)
    api.deregister_image(ImageId=ami)
    for snap in snaps: api.delete_snapshot(SnapshotId=snap['SnapshotId'])
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)
    assert not list(database.with_suffix('.ec2').iterdir())


def test_live_capture_can_finish_after_source_process_exits(emulator, vm_tools):
    from test_ebs_attachments import qmp
    qemu, qemu_img, image = vm_tools
    _, endpoint, database = emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    iid = launch(api, subnet, group)['InstanceId']
    captured = api.create_image(InstanceId=iid, Name='source-exits', NoReboot=True)['ImageId']
    try: qmp(database, iid, {'execute': 'quit'})
    except (ConnectionResetError, json.JSONDecodeError): pass  # QEMU may close before replying.
    wait_until(lambda: state(api, iid) == 'stopped')
    row = image_ready(api, captured)
    assert state(api, iid) == 'stopped'
    api.deregister_image(ImageId=captured)
    for mapping in row['BlockDeviceMappings']: api.delete_snapshot(SnapshotId=mapping['Ebs']['SnapshotId'])
    api.terminate_instances(InstanceIds=[iid], Force=True)
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)
    assert not list(database.with_suffix('.ec2').iterdir())
