import os
import sys
import time

import pytest
from botocore.exceptions import ClientError
from test_instances import AMI, ec2_client, vm_tools
from test_ebs_snapshots import start, snapshot, available, wait_until, stopped
from test_ebs_volumes import disk_io
from test_ebs_attachments import network, launch


@pytest.mark.parametrize('operation', ['snapshot', 'copy', 'restore'])
def test_copy_admission_other_mutations_and_cancellation_do_not_wait_for_copy(emulator, vm_tools, tmp_path, operation):
    _, qemu_img, _ = vm_tools
    wrapper, gate, started = [tmp_path / name for name in ['copy-wrapper', 'gate', 'started']]
    wrapper.write_text(f'#!{sys.executable}\nimport os,sys,time\nfrom pathlib import Path\nif "convert" in sys.argv and Path({str(gate)!r}).exists():\n Path({str(started)!r}).write_text(str(os.getpid()))\n while True: time.sleep(.1)\nos.execv({qemu_img!r}, [{qemu_img!r}, *sys.argv[1:]])\n')
    wrapper.chmod(0o755)
    _, endpoint, database = start(emulator, str(wrapper))
    api = ec2_client(endpoint)
    volume = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    root = database.with_suffix('.ec2')
    disk_io(qemu_img, root / volume / 'volume.qcow2', 'write -P 0x51 4096 4096')
    sid = snapshot(api, VolumeId=volume)['SnapshotId'] if operation != 'snapshot' else None
    gate.touch()
    before = time.monotonic()
    if operation == 'snapshot': target = api.create_snapshot(VolumeId=volume)['SnapshotId']
    elif operation == 'copy': target = api.copy_snapshot(SourceSnapshotId=sid, SourceRegion='us-east-1')['SnapshotId']
    else: target = api.create_volume(AvailabilityZone='us-east-1a', SnapshotId=sid, ClientToken='copy-job')['VolumeId']
    assert time.monotonic() - before < 5
    wait_until(started.exists)
    pid = int(started.read_text())
    before = time.monotonic()
    # An unrelated write and an idempotent retry must not wait on the native process.
    extra = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    api.delete_volume(VolumeId=extra)
    if operation == 'restore':
        replay = api.create_volume(AvailabilityZone='us-east-1a', SnapshotId=sid, ClientToken='copy-job')
        assert replay['VolumeId'] == target and replay['State'] == 'creating'
    with pytest.raises(ClientError) as error:
        if operation == 'snapshot': api.delete_volume(VolumeId=volume)
        else: api.delete_snapshot(SnapshotId=sid)
    assert error.value.response['Error']['Code'] == ('DependencyViolation' if operation == 'snapshot' else 'InvalidSnapshot.InUse')
    assert time.monotonic() - before < 5
    before = time.monotonic()
    if operation == 'restore': api.delete_volume(VolumeId=target)
    else: api.delete_snapshot(SnapshotId=target)
    assert time.monotonic() - before < 5
    wait_until(lambda: stopped(pid))
    assert not (root / target).exists()
    disk_io(qemu_img, root / volume / 'volume.qcow2', 'read -P 0x51 4096 4096')
    api.delete_volume(VolumeId=volume)
    if sid: api.delete_snapshot(SnapshotId=sid)
    assert not list(root.iterdir())


def test_failed_restore_is_terminal_and_can_be_deleted(emulator, vm_tools, tmp_path):
    _, qemu_img, _ = vm_tools
    wrapper, fail = tmp_path / 'copy-wrapper', tmp_path / 'fail'
    wrapper.write_text(f'#!{sys.executable}\nimport os,sys\nfrom pathlib import Path\nif "convert" in sys.argv and Path({str(fail)!r}).exists(): raise SystemExit(29)\nos.execv({qemu_img!r}, [{qemu_img!r}, *sys.argv[1:]])\n')
    wrapper.chmod(0o755)
    process, endpoint, database = start(emulator, str(wrapper))
    api = ec2_client(endpoint)
    source = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    sid = snapshot(api, VolumeId=source)['SnapshotId']
    fail.touch()
    volume = api.create_volume(AvailabilityZone='us-east-1a', SnapshotId=sid)['VolumeId']
    wait_until(lambda: api.describe_volumes(VolumeIds=[volume])['Volumes'][0]['State'] == 'error')
    assert api.describe_volumes(VolumeIds=[volume])['Volumes'][0]['State'] == 'error'
    api.delete_snapshot(SnapshotId=sid)
    process.kill(); process.wait(timeout=10); start(emulator, str(wrapper))
    assert api.describe_volumes(VolumeIds=[volume])['Volumes'][0]['State'] == 'error'
    api.delete_volume(VolumeId=volume); api.delete_volume(VolumeId=source)
    assert not list(database.with_suffix('.ec2').iterdir())


@pytest.mark.parametrize('retain', [False, True], ids=['discard', 'retain'])
def test_terminating_pending_instance_cancels_or_preserves_requested_disks(emulator, vm_tools, tmp_path, retain):
    qemu_bin, qemu_img, image = vm_tools
    wrapper, gate, started = [tmp_path / name for name in ['copy-wrapper', 'gate', 'started']]
    wrapper.write_text(f'#!{sys.executable}\nimport os,sys,time\nfrom pathlib import Path\nif "convert" in sys.argv and Path({str(gate)!r}).exists():\n Path({str(started)!r}).write_text(str(os.getpid()))\n while Path({str(gate)!r}).exists(): time.sleep(.1)\nos.execv({qemu_img!r}, [{qemu_img!r}, *sys.argv[1:]])\n')
    wrapper.chmod(0o755)
    _, endpoint, database = emulator('--qemu', qemu_bin, '--qemu-img', str(wrapper), '--ec2-image', f'{AMI}={image}', executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    volume = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    root = database.with_suffix('.ec2')
    disk_io(qemu_img, root / volume / 'volume.qcow2', 'write -P 0x19 4096 4096')
    sid = snapshot(api, VolumeId=volume)['SnapshotId']
    gate.touch()
    guest = launch(api, subnet, group, BlockDeviceMappings=[{'DeviceName': '/dev/vda', 'Ebs': {'DeleteOnTermination': not retain}}, {'DeviceName': '/dev/sdf', 'Ebs': {'SnapshotId': sid, 'DeleteOnTermination': not retain}}])
    iid = guest['InstanceId']
    wait_until(started.exists)
    pid = int(started.read_text())
    before = time.monotonic()
    api.terminate_instances(InstanceIds=[iid], Force=True)
    assert time.monotonic() - before < 5
    wait_until(lambda: stopped(pid))
    remaining = [v for v in api.describe_volumes()['Volumes'] if v['VolumeId'] != volume]
    if retain:
        assert len(remaining) == 2
        data = next(v for v in remaining if v['SnapshotId'] == sid)
        assert data['State'] == 'creating'
        gate.unlink()
        available(api, data['VolumeId'])
        disk_io(qemu_img, root / data['VolumeId'] / 'volume.qcow2', 'read -P 0x19 4096 4096')
        for item in remaining: api.delete_volume(VolumeId=item['VolumeId'])
    else:
        assert not remaining
    api.delete_snapshot(SnapshotId=sid); api.delete_volume(VolumeId=volume)
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)
    assert not list(root.iterdir())


def test_live_snapshot_target_creation_failure_is_reported_and_releases_source(emulator, vm_tools, tmp_path):
    from test_ebs_attachments import qmp
    qemu_bin, qemu_img, image = vm_tools
    wrapper = tmp_path / 'snapshot-target-failure'
    wrapper.write_text(f'#!{sys.executable}\nimport os,sys\nfrom pathlib import Path\nif "create" in sys.argv and any(Path(v).parent.name.startswith("snap-") and v.endswith("creating.qcow2") for v in sys.argv):\n print("snapshot target failed", file=sys.stderr)\n raise SystemExit(31)\nos.execv({qemu_img!r}, [{qemu_img!r}, *sys.argv[1:]])\n')
    wrapper.chmod(0o755)
    _, endpoint, database = emulator('--qemu', qemu_bin, '--qemu-img', str(wrapper), '--ec2-image', f'{AMI}={image}', executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    guest = launch(api, subnet, group)
    iid = guest['InstanceId']
    volume = guest['BlockDeviceMappings'][0]['Ebs']['VolumeId']
    failed = api.create_snapshot(VolumeId=volume)
    assert failed['State'] == 'error' and '31' in failed['StateMessage'] and 'snapshot target failed' in failed['StateMessage']
    assert not qmp(database, iid, {'execute': 'query-jobs'})
    api.terminate_instances(InstanceIds=[iid], Force=True)
    api.delete_snapshot(SnapshotId=failed['SnapshotId'])
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)
    assert not list(database.with_suffix('.ec2').iterdir())
