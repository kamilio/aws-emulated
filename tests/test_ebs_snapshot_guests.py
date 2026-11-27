from test_ebs_snapshots import snapshot, completed, wait_until, stopped
import base64
import json
import os
import sqlite3
from pathlib import Path

import pytest
import requests
from botocore.exceptions import ClientError
from test_instances import AMI, ec2_client, vm_tools, wait_application
from test_ebs_attachments import network, launch, qmp, guest_disks, guest_request
from test_ebs_volumes import image_info, disk_io


@pytest.mark.parametrize('template', [False, True], ids=['direct', 'template'])
def test_live_root_and_data_snapshots_boot_independent_guests(emulator, vm_tools, template):
    qemu_bin, qemu_img, image = vm_tools
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    process, endpoint, database = emulator('--qemu', qemu_bin, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', executable=binary)
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    original = launch(api, subnet, group, BlockDeviceMappings=[{'DeviceName': '/dev/sdf', 'Ebs': {'VolumeSize': 1}}])
    iid, address = original['InstanceId'], original['PublicIpAddress']
    original_mapping = {m['DeviceName']: m['Ebs']['VolumeId'] for m in original['BlockDeviceMappings']}
    session = requests.Session(); session.trust_env = False
    identity = json.loads(wait_application(address, api, iid))['root_identity']
    data = original_mapping['/dev/sdf']
    guest_disks(session, address, {data: 1024**3})
    guest_request(session, address, data, 'format')
    guest_request(session, address, data, 'mount')
    guest_request(session, address, data, 'write', value='before snapshot')
    snapshots = {}
    for device, volume in original_mapping.items():
        sid = api.create_snapshot(VolumeId=volume)['SnapshotId']
        api.get_waiter('snapshot_completed').wait(SnapshotIds=[sid], WaiterConfig={'Delay': 1, 'MaxAttempts': 180})
        snapshots[device] = sid
    assert api.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['State']['Name'] == 'running'
    assert not qmp(database, iid, {'execute': 'query-jobs'})
    assert not any(n['node-name'] in snapshots.values() for n in qmp(database, iid, {'execute': 'query-named-block-nodes'}))
    for sid in snapshots.values():
        assert 'backing-filename' not in image_info(qemu_img, database.with_suffix('.ec2') / sid / 'snapshot.qcow2')
    guest_request(session, address, data, 'write', value='after snapshot')
    guest_request(session, address, data, 'unmount')
    api.terminate_instances(InstanceIds=[iid])
    mappings = [{'DeviceName': device, 'Ebs': {'SnapshotId': sid}} for device, sid in snapshots.items()]
    tid = None
    if template:
        config = {'ImageId': AMI, 'InstanceType': 't3.micro', 'UserData': base64.b64encode(Path('tests/terraform/ebs-attachment/user-data.sh').read_bytes()).decode(), 'NetworkInterfaces': [{'DeviceIndex': 0, 'SubnetId': subnet, 'Groups': [group], 'AssociatePublicIpAddress': True}], 'BlockDeviceMappings': mappings}
        tid = api.create_launch_template(LaunchTemplateName='snapshot-template', LaunchTemplateData=config)['LaunchTemplate']['LaunchTemplateId']
        guest = api.run_instances(MinCount=1, MaxCount=1, LaunchTemplate={'LaunchTemplateId': tid})['Instances'][0]
    else:
        guest = launch(api, subnet, group, BlockDeviceMappings=mappings)
    assert guest['State']['Name'] == 'pending'
    api.get_waiter('instance_running').wait(InstanceIds=[guest['InstanceId']], WaiterConfig={'Delay': 1, 'MaxAttempts': 180})
    restored = {m['DeviceName']: m['Ebs']['VolumeId'] for m in guest['BlockDeviceMappings']}
    iid, address = guest['InstanceId'], guest['PublicIpAddress']
    assert json.loads(wait_application(address, api, iid))['root_identity'] == identity
    guest_disks(session, address, {restored['/dev/sdf']: 1024**3})
    guest_request(session, address, restored['/dev/sdf'], 'mount')
    assert guest_request(session, address, restored['/dev/sdf'], 'read')['value'] == 'before snapshot'
    guest_request(session, address, restored['/dev/sdf'], 'unmount')
    for volume in api.describe_volumes()['Volumes']:
        assert volume['SnapshotId'] == snapshots[next(d for d, v in restored.items() if v == volume['VolumeId'])]
    for sid in snapshots.values(): api.delete_snapshot(SnapshotId=sid)
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert json.loads(wait_application(address, api, iid))['root_identity'] == identity
    guest_request(session, address, restored['/dev/sdf'], 'mount')
    assert guest_request(session, address, restored['/dev/sdf'], 'read')['value'] == 'before snapshot'
    guest_request(session, address, restored['/dev/sdf'], 'unmount')
    api.terminate_instances(InstanceIds=[iid])
    if tid: api.delete_launch_template(LaunchTemplateId=tid)
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)
    assert not list(database.with_suffix('.ec2').iterdir())


def test_pending_live_snapshot_protects_instance_and_recovers_after_crash(emulator, vm_tools):
    qemu_bin, qemu_img, image = vm_tools
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    process, endpoint, database = emulator('--qemu', qemu_bin, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', executable=binary)
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    guest = launch(api, subnet, group)
    iid, address = guest['InstanceId'], guest['PublicIpAddress']
    identity = json.loads(wait_application(address, api, iid))['root_identity']
    volume = guest['BlockDeviceMappings'][0]['Ebs']['VolumeId']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_snapshot_checkpoint BEFORE UPDATE OF attributes ON ec2_resources WHEN NEW.kind='snapshot' AND json_extract(OLD.attributes,'$.operation')='create' AND json_extract(NEW.attributes,'$.operation') IS NULL BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    try:
        api.create_snapshot(VolumeId=volume)
    except ClientError:
        pass
    sid = api.describe_snapshots()['Snapshots'][0]['SnapshotId']
    for action in [api.stop_instances, api.terminate_instances, api.reboot_instances]:
        with pytest.raises(ClientError) as error: action(InstanceIds=[iid])
        assert error.value.response['Error']['Code'] == 'DependencyViolation'
    assert json.loads(wait_application(address, api, iid))['root_identity'] == identity
    wait_until((database.with_suffix('.ec2') / sid / 'snapshot.qcow2').exists, timeout=180)
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_snapshot_checkpoint')
    emulator(executable=binary)
    assert completed(api, sid)['State'] == 'completed'
    assert json.loads(wait_application(address, api, iid))['root_identity'] == identity
    api.terminate_instances(InstanceIds=[iid]); api.delete_snapshot(SnapshotId=sid)
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)
    assert not list(database.with_suffix('.ec2').iterdir())


def test_pending_snapshot_deletion_cancels_live_job_before_releasing_source(emulator, vm_tools):
    import subprocess
    import time
    qemu_bin, qemu_img, image = vm_tools
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    _, endpoint, database = emulator('--qemu', qemu_bin, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', executable=binary)
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    guest = launch(api, subnet, group)
    iid = guest['InstanceId']
    volume = guest['BlockDeviceMappings'][0]['Ebs']['VolumeId']
    sid = 'snap-00000000000000001'
    directory = database.with_suffix('.ec2') / sid
    directory.mkdir()
    staged = directory / 'creating.qcow2'
    subprocess.run([qemu_img, 'create', '-f', 'qcow2', str(staged), '8G'], check=True, capture_output=True)
    qmp(database, iid, {'execute': 'blockdev-add', 'arguments': {'driver': 'qcow2', 'node-name': sid, 'file': {'driver': 'file', 'filename': str(staged)}}})
    qmp(database, iid, {'execute': 'blockdev-backup', 'arguments': {'job-id': sid, 'device': 'root', 'target': sid, 'sync': 'full', 'speed': 1, 'auto-dismiss': False}})
    assert any(job['id'] == sid and job['status'] != 'concluded' for job in qmp(database, iid, {'execute': 'query-jobs'}))
    # Resume the durable delete intent while the real QEMU job is still running.
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_delete BEFORE DELETE ON ec2_resources WHEN OLD.kind='snapshot' BEGIN SELECT RAISE(ABORT,'injected delete checkpoint failure'); END")
        db.execute("INSERT INTO ec2_resources(account,region,kind,id,document,attributes) VALUES('000000000000','us-east-1','snapshot',?,?,?)", (sid, json.dumps({'snapshotId': sid, 'volumeId': volume, 'volumeSize': 8, 'status': 'pending'}), json.dumps({'sourceVolume': volume, 'operation': 'delete'})))
    deadline = time.monotonic() + 10
    while directory.exists():
        assert time.monotonic() < deadline
        time.sleep(.1)
    assert not qmp(database, iid, {'execute': 'query-jobs'})
    assert not any(n['node-name'] == sid for n in qmp(database, iid, {'execute': 'query-named-block-nodes'}))
    with pytest.raises(ClientError) as error: api.terminate_instances(InstanceIds=[iid], Force=True)
    assert error.value.response['Error']['Code'] == 'DependencyViolation'
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_delete')
    deadline = time.monotonic() + 5
    while api.describe_snapshots()['Snapshots']:
        assert time.monotonic() < deadline
        time.sleep(.1)
    api.terminate_instances(InstanceIds=[iid], Force=True)
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)
    assert not list(database.with_suffix('.ec2').iterdir())


@pytest.mark.parametrize('failure', [False, True], ids=['crash-recovery', 'copy-failure'])
def test_pending_snapshot_launch_recovery_and_failure_cleanup(emulator, vm_tools, tmp_path, failure):
    import sys
    import time
    qemu_bin, qemu_img, image = vm_tools
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    wrapper, gate, started = [tmp_path / name for name in ['copy-wrapper', 'gate', 'started']]
    wrapper.write_text(f'#!{sys.executable}\nimport os,sys,time\nfrom pathlib import Path\nif "convert" in sys.argv and Path({str(gate)!r}).exists():\n Path({str(started)!r}).write_text(str(os.getpid()))\n if {failure!r}: raise SystemExit(23)\n while Path({str(gate)!r}).exists(): time.sleep(.1)\nos.execv({qemu_img!r}, [{qemu_img!r}, *sys.argv[1:]])\n')
    wrapper.chmod(0o755)
    process, endpoint, database = emulator('--qemu', qemu_bin, '--qemu-img', str(wrapper), '--ec2-image', f'{AMI}={image}', executable=binary)
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    volume = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    sid = snapshot(api, VolumeId=volume)['SnapshotId']
    eni = api.create_network_interface(SubnetId=subnet, Groups=[group])['NetworkInterface']['NetworkInterfaceId']
    gate.touch()
    arguments = dict(ImageId=AMI, InstanceType='t3.micro', MinCount=1, MaxCount=1, ClientToken='snapshot-launch', NetworkInterfaces=[{'DeviceIndex': 0, 'NetworkInterfaceId': eni, 'DeleteOnTermination': True}], BlockDeviceMappings=[{'DeviceName': '/dev/sdf', 'Ebs': {'SnapshotId': sid, 'DeleteOnTermination': False}}])
    before = time.monotonic()
    guest = api.run_instances(**arguments)['Instances'][0]
    assert guest['State']['Name'] == 'pending' and time.monotonic() - before < 10
    iid = guest['InstanceId']
    deadline = time.monotonic() + 10
    while not started.exists():
        assert time.monotonic() < deadline
        time.sleep(.05)
    if failure:
        # The SDK termination waiter rejects pending launches instead of waiting.
        wait_until(lambda: api.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['State']['Name'] == 'terminated')
        read = api.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
        assert read['StateReason']['Code'] == 'Server.InternalError'
        assert not read.get('BlockDeviceMappings')
        assert api.describe_network_interfaces(NetworkInterfaceIds=[eni])['NetworkInterfaces'][0]['Status'] == 'available'
        api.delete_network_interface(NetworkInterfaceId=eni)
        assert [v['VolumeId'] for v in api.describe_volumes()['Volumes']] == [volume]
    else:
        # The blocked copy must not hold up RunInstances or its read-only waiter.
        assert api.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['State']['Name'] == 'pending'
        process.kill(); process.wait(timeout=10)
        wait_until(lambda: stopped(int(started.read_text())))
        emulator(executable=binary)
        assert api.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['State']['Name'] == 'pending'
        gate.unlink()
        api.get_waiter('instance_running').wait(InstanceIds=[iid], WaiterConfig={'Delay': 1, 'MaxAttempts': 30})
        replay = api.run_instances(**arguments)['Instances'][0]
        assert replay['InstanceId'] == iid and replay['BlockDeviceMappings'] == guest['BlockDeviceMappings']
        api.terminate_instances(InstanceIds=[iid], Force=True)
        retained = [v['VolumeId'] for v in api.describe_volumes()['Volumes'] if v['VolumeId'] != volume]
        assert len(retained) == 1
        api.delete_volume(VolumeId=retained[0])
    api.delete_snapshot(SnapshotId=sid); api.delete_volume(VolumeId=volume)
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)
    assert not list(database.with_suffix('.ec2').iterdir())


def test_pending_launch_reuses_live_qemu_after_failed_running_checkpoint(emulator, vm_tools):
    import time
    qemu_bin, qemu_img, image = vm_tools
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    _, endpoint, database = emulator('--qemu', qemu_bin, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', executable=binary)
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    volume = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    sid = snapshot(api, VolumeId=volume)['SnapshotId']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_running BEFORE UPDATE OF document ON ec2_resources WHEN NEW.kind='instance' AND json_extract(NEW.document,'$.instanceState.name')='running' BEGIN SELECT RAISE(ABORT,'injected running checkpoint failure'); END")
    guest = launch(api, subnet, group, BlockDeviceMappings=[{'DeviceName': '/dev/sdf', 'Ebs': {'SnapshotId': sid}}])
    iid = guest['InstanceId']
    assert guest['State']['Name'] == 'pending'
    deadline = time.monotonic() + 30
    while True:
        try:
            cpus = qmp(database, iid, {'execute': 'query-cpus-fast'})
            break
        except OSError:
            assert time.monotonic() < deadline
            time.sleep(.1)
    # Allow another monitor iteration while the durable transition still fails.
    time.sleep(2)
    assert api.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['State']['Name'] == 'pending'
    assert qmp(database, iid, {'execute': 'query-cpus-fast'}) == cpus
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_running')
    api.get_waiter('instance_running').wait(InstanceIds=[iid], WaiterConfig={'Delay': 1, 'MaxAttempts': 10})
    assert qmp(database, iid, {'execute': 'query-cpus-fast'}) == cpus
    api.terminate_instances(InstanceIds=[iid], Force=True)
    api.delete_snapshot(SnapshotId=sid); api.delete_volume(VolumeId=volume)
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)


def test_failed_launch_cleanup_checkpoint_resumes_termination(emulator, vm_tools, tmp_path):
    import time
    _, qemu_img, image = vm_tools
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    process, endpoint, database = emulator('--qemu', str(tmp_path / 'missing-qemu'), '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', executable=binary)
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    volume = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    sid = snapshot(api, VolumeId=volume)['SnapshotId']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_cleanup BEFORE DELETE ON ec2_resources WHEN OLD.kind='volume' BEGIN SELECT RAISE(ABORT,'injected cleanup failure'); END")
    guest = launch(api, subnet, group, DisableApiTermination=True, BlockDeviceMappings=[{'DeviceName': '/dev/sdf', 'Ebs': {'SnapshotId': sid, 'DeleteOnTermination': False}}])
    iid = guest['InstanceId']
    deadline = time.monotonic() + 15
    while True:
        read = api.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
        if read['State']['Name'] == 'shutting-down': break
        assert time.monotonic() < deadline, read
        time.sleep(.1)
    assert read['StateReason']['Code'] == 'Server.InternalError'
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_cleanup')
    emulator(executable=binary)
    assert api.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['State']['Name'] == 'terminated'
    assert [v['VolumeId'] for v in api.describe_volumes()['Volumes']] == [volume]
    api.delete_snapshot(SnapshotId=sid); api.delete_volume(VolumeId=volume)
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)
    assert not list(database.with_suffix('.ec2').iterdir())


@pytest.mark.parametrize('device', ['/dev/vda', '/dev/sdf'], ids=['root', 'data'])
def test_interrupted_live_snapshot_restarts_guest_before_retrying_backup(emulator, vm_tools, tmp_path, device):
    import subprocess
    import sys
    qemu_bin, qemu_img, image = vm_tools
    wrapper, offline = tmp_path / 'copy-wrapper', tmp_path / 'offline-copy'
    # A running source must use QMP after restart, even if offline conversion is unavailable.
    wrapper.write_text(f'#!{sys.executable}\nimport os,sys\nfrom pathlib import Path\nif "convert" in sys.argv:\n Path({str(offline)!r}).touch()\n raise SystemExit(35)\nos.execv({qemu_img!r}, [{qemu_img!r}, *sys.argv[1:]])\n')
    wrapper.chmod(0o755)
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    process, endpoint, database = emulator('--qemu', qemu_bin, '--qemu-img', str(wrapper), '--ec2-image', f'{AMI}={image}', executable=binary)
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    guest = launch(api, subnet, group)
    iid = guest['InstanceId']
    volume = guest['BlockDeviceMappings'][0]['Ebs']['VolumeId']
    if device == '/dev/sdf':
        volume = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
        disk_io(qemu_img, database.with_suffix('.ec2') / volume / 'volume.qcow2', 'write -P 0x67 4096 4096')
        api.attach_volume(VolumeId=volume, InstanceId=iid, Device=device)
    size = 8 if device == '/dev/vda' else 1
    sid = 'snap-00000000000000001'
    directory = database.with_suffix('.ec2') / sid
    directory.mkdir()
    staged = directory / 'creating.qcow2'
    subprocess.run([qemu_img, 'create', '-f', 'qcow2', str(staged), f'{size}G'], check=True, capture_output=True)
    qmp(database, iid, {'execute': 'blockdev-add', 'arguments': {'driver': 'qcow2', 'node-name': sid, 'file': {'driver': 'file', 'filename': str(staged)}}})
    qmp(database, iid, {'execute': 'blockdev-backup', 'arguments': {'job-id': sid, 'device': 'root' if device == '/dev/vda' else volume, 'target': sid, 'sync': 'full', 'speed': 1, 'auto-dismiss': False}})
    with sqlite3.connect(database) as db:
        db.execute("INSERT INTO ec2_resources(account,region,kind,id,document,attributes) VALUES('000000000000','us-east-1','snapshot',?,?,?)", (sid, json.dumps({'snapshotId': sid, 'volumeId': volume, 'volumeSize': size, 'status': 'pending'}), json.dumps({'sourceVolume': volume, 'operation': 'create'})))
    assert any(job['id'] == sid and job['status'] != 'concluded' for job in qmp(database, iid, {'execute': 'query-jobs'}))
    assert not (directory / 'snapshot.qcow2').exists()
    process.kill(); process.wait(timeout=10)
    emulator(executable=binary)
    assert api.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['State']['Name'] == 'running'
    assert completed(api, sid)['State'] == 'completed'
    assert not offline.exists()
    assert 'backing-filename' not in image_info(qemu_img, directory / 'snapshot.qcow2')
    if device == '/dev/sdf':
        disk_io(qemu_img, directory / 'snapshot.qcow2', 'read -P 0x67 4096 4096')
    assert not qmp(database, iid, {'execute': 'query-jobs'})
    api.terminate_instances(InstanceIds=[iid], Force=True)
    if device == '/dev/sdf': api.delete_volume(VolumeId=volume)
    api.delete_snapshot(SnapshotId=sid)
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)
    assert not list(database.with_suffix('.ec2').iterdir())
