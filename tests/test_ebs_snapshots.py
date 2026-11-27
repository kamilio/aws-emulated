import os
import sqlite3
import sys
import time
from pathlib import Path
import pytest
from botocore.exceptions import ClientError
from test_instances import ec2_client, vm_tools
from test_ebs_volumes import disk_io, image_info
from test_sns import client


def start(emulator, qemu_img):
    return emulator('--qemu-img', qemu_img, executable=os.environ.get('AWS_MOCK_EC2_BINARY'))


def wait_until(check, timeout=15):
    deadline = time.monotonic() + timeout
    while not check():
        assert time.monotonic() < deadline, 'Operation did not finish'
        time.sleep(.05)


def stopped(pid):
    path = Path(f'/proc/{pid}/stat')
    try:
        return path.read_text().split(') ', 1)[1][0] in 'ZX'
    except FileNotFoundError:
        return True


def completed(api, sid):
    api.get_waiter('snapshot_completed').wait(SnapshotIds=[sid], WaiterConfig={'Delay': 1, 'MaxAttempts': 180})
    return api.describe_snapshots(SnapshotIds=[sid])['Snapshots'][0]


def snapshot(api, **options):
    return completed(api, api.create_snapshot(**options)['SnapshotId'])


def available(api, vid):
    api.get_waiter('volume_available').wait(VolumeIds=[vid], WaiterConfig={'Delay': 1, 'MaxAttempts': 180})


def test_snapshots_preserve_bytes_across_mutation_copy_restore_and_restart(emulator, vm_tools):
    _, qemu_img, _ = vm_tools
    process, endpoint, database = start(emulator, qemu_img)
    api = ec2_client(endpoint)
    west = client(endpoint, 'ec2', region='us-west-2')
    root = database.with_suffix('.ec2')
    volume = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    source = root / volume / 'volume.qcow2'
    disk_io(qemu_img, source, 'write -P 0x5a 4096 4096')
    snapshot = api.create_snapshot(VolumeId=volume, Description='checkpoint', TagSpecifications=[{'ResourceType': 'snapshot', 'Tags': [{'Key': 'Name', 'Value': 'original'}]}])
    sid = snapshot['SnapshotId']
    assert snapshot['State'] == 'pending'
    snapshot = completed(api, sid)
    assert snapshot['State'] == 'completed' and snapshot['Progress'] == '100%'
    assert snapshot['VolumeId'] == volume and snapshot['VolumeSize'] == 1 and not snapshot['Encrypted']
    assert 'backing-filename' not in image_info(qemu_img, root / sid / 'snapshot.qcow2')
    disk_io(qemu_img, source, 'write -P 0x33 4096 4096')
    api.delete_volume(VolumeId=volume)
    copied = west.copy_snapshot(SourceSnapshotId=sid, SourceRegion='us-east-1', Description='regional copy')['SnapshotId']
    completed(west, copied)
    assert west.describe_snapshots(SnapshotIds=[copied])['Snapshots'][0]['VolumeId'] == 'vol-ffffffff'
    restored = api.create_volume(AvailabilityZone='us-east-1a', SnapshotId=sid, Size=2)['VolumeId']
    other = west.create_volume(AvailabilityZone='us-west-2a', SnapshotId=copied)['VolumeId']
    assert west.describe_volumes(VolumeIds=[other])['Volumes'][0]['Size'] == 1
    available(api, restored); available(west, other)
    api.delete_snapshot(SnapshotId=sid)
    west.delete_snapshot(SnapshotId=copied)
    for vid, size in [(restored, 2), (other, 1)]:
        path = root / vid / 'volume.qcow2'
        assert image_info(qemu_img, path)['virtual-size'] == size * 1024**3
        assert 'backing-filename' not in image_info(qemu_img, path)
        disk_io(qemu_img, path, 'read -P 0x5a 4096 4096')
    process.kill(); process.wait(timeout=10); start(emulator, qemu_img)
    assert not api.describe_snapshots()['Snapshots']
    assert not west.describe_snapshots()['Snapshots']
    disk_io(qemu_img, root / restored / 'volume.qcow2', 'read -P 0x5a 4096 4096')
    api.delete_volume(VolumeId=restored); west.delete_volume(VolumeId=other)
    assert not list(root.iterdir())


def test_snapshot_selection_tags_pagination_validation_and_scope(emulator, vm_tools):
    _, qemu_img, _ = vm_tools
    _, endpoint, database = start(emulator, qemu_img)
    api = ec2_client(endpoint)
    volume = api.create_volume(AvailabilityZone='us-east-1a', Size=2)['VolumeId']
    ids = [api.create_snapshot(VolumeId=volume, Description=f'backup-{i}')['SnapshotId'] for i in range(7)]
    for sid in ids: completed(api, sid)
    api.create_tags(Resources=ids, Tags=[{'Key': 'Purpose', 'Value': 'local'}])
    filters = [{'Name': 'volume-id', 'Values': [volume]}, {'Name': 'volume-size', 'Values': ['2']}, {'Name': 'tag:Purpose', 'Values': ['loc*']}, {'Name': 'status', 'Values': ['completed']}, {'Name': 'encrypted', 'Values': ['false']}, {'Name': 'description', 'Values': ['backup-*']}]
    page = api.describe_snapshots(OwnerIds=['self'], Filters=filters, MaxResults=5)
    assert len(page['Snapshots']) == 5
    page2 = api.describe_snapshots(OwnerIds=['self'], Filters=filters, MaxResults=5, NextToken=page['NextToken'])
    assert len(page2['Snapshots']) == 2 and 'NextToken' not in page2
    assert {v['SnapshotId'] for v in page['Snapshots'] + page2['Snapshots']} == set(ids)
    with pytest.raises(ClientError): api.describe_snapshots(NextToken=page['NextToken'])
    with pytest.raises(ClientError): api.describe_snapshots(MaxResults=4)
    assert not api.describe_snapshots(OwnerIds=['amazon'])['Snapshots']
    assert not api.describe_snapshots(RestorableByUserIds=['all'])['Snapshots']
    assert len(api.describe_snapshots(RestorableByUserIds=['self'])['Snapshots']) == 7
    assert api.describe_snapshot_attribute(SnapshotId=ids[0], Attribute='createVolumePermission')['CreateVolumePermissions'] == []
    assert api.describe_snapshot_attribute(SnapshotId=ids[0], Attribute='productCodes')['ProductCodes'] == []
    for other in [client(endpoint, 'ec2', region='us-west-2'), client(endpoint, 'ec2', account='111111111111')]:
        assert not other.describe_snapshots()['Snapshots']
        with pytest.raises(ClientError) as error: other.describe_snapshots(SnapshotIds=[ids[0]])
        assert error.value.response['Error']['Code'] == 'InvalidSnapshot.NotFound'
        with pytest.raises(ClientError): other.delete_snapshot(SnapshotId=ids[0])
    with pytest.raises(ClientError): client(endpoint, 'ec2', account='111111111111').copy_snapshot(SourceSnapshotId=ids[0], SourceRegion='us-east-1')
    with pytest.raises(ClientError): api.create_volume(AvailabilityZone='us-east-1a', SnapshotId=ids[0], Size=1)
    with pytest.raises(ClientError): api.copy_snapshot(SourceSnapshotId=ids[0], SourceRegion='us-east-1', Encrypted=True)
    assert len(api.describe_volumes()['Volumes']) == 1
    api.delete_tags(Resources=[ids[0]], Tags=[{'Key': 'Purpose'}])
    assert not api.describe_snapshots(SnapshotIds=[ids[0]])['Snapshots'][0].get('Tags')
    for sid in ids: api.delete_snapshot(SnapshotId=sid)
    api.delete_volume(VolumeId=volume)
    assert not list(database.with_suffix('.ec2').iterdir())


@pytest.mark.parametrize('operation', ['create', 'copy', 'restore', 'delete'])
def test_snapshot_filesystem_completion_survives_failed_checkpoint(emulator, vm_tools, operation):
    _, qemu_img, _ = vm_tools
    process, endpoint, database = start(emulator, qemu_img)
    api = ec2_client(endpoint)
    root = database.with_suffix('.ec2')
    volume = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    source = root / volume / 'volume.qcow2'
    disk_io(qemu_img, source, 'write -P 0x77 4096 4096')
    sid = None if operation == 'create' else snapshot(api, VolumeId=volume)['SnapshotId']
    kind = 'volume' if operation == 'restore' else 'snapshot'
    with sqlite3.connect(database) as db:
        clause = "BEFORE DELETE ON ec2_resources WHEN OLD.kind='snapshot'" if operation == 'delete' else f"BEFORE UPDATE OF attributes ON ec2_resources WHEN NEW.kind='{kind}' AND json_extract(OLD.attributes,'$.operation') IS NOT NULL AND json_extract(NEW.attributes,'$.operation') IS NULL"
        db.execute(f"CREATE TRIGGER fail_checkpoint {clause} BEGIN SELECT RAISE(ABORT,'injected checkpoint failure'); END")
    if operation == 'create': target = api.create_snapshot(VolumeId=volume)['SnapshotId']
    elif operation == 'copy': target = api.copy_snapshot(SourceSnapshotId=sid, SourceRegion='us-east-1')['SnapshotId']
    elif operation == 'restore': target = api.create_volume(AvailabilityZone='us-east-1a', SnapshotId=sid)['VolumeId']
    else:
        target = sid
        with pytest.raises(ClientError): api.delete_snapshot(SnapshotId=sid)
    path = root / target / ('volume.qcow2' if operation == 'restore' else 'snapshot.qcow2')
    if operation != 'delete': wait_until(path.exists)
    if operation == 'create':
        with pytest.raises(ClientError): api.delete_volume(VolumeId=volume)
        with pytest.raises(ClientError): api.modify_volume(VolumeId=volume, Size=2)
    if operation in ['copy', 'restore']:
        with pytest.raises(ClientError) as error: api.delete_snapshot(SnapshotId=sid)
        assert error.value.response['Error']['Code'] == 'InvalidSnapshot.InUse'
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        target = db.execute("SELECT id FROM ec2_resources WHERE kind=? AND json_extract(attributes,'$.operation') IS NOT NULL", (kind,)).fetchone()[0]
        db.execute('DROP TRIGGER fail_checkpoint')
    path = root / target / ('volume.qcow2' if operation == 'restore' else 'snapshot.qcow2')
    if operation == 'delete': assert not path.exists()
    else:
        disk_io(qemu_img, path, 'read -P 0x77 4096 4096')
        # The final file is authoritative even if the source changes before recovery.
        disk_io(qemu_img, source, 'write -P 0x22 4096 4096')
        if operation in ['copy', 'restore']: disk_io(qemu_img, root / sid / 'snapshot.qcow2', 'write -P 0x22 4096 4096')
    start(emulator, qemu_img)
    if operation == 'delete':
        assert not api.describe_snapshots()['Snapshots']
    else:
        disk_io(qemu_img, path, 'read -P 0x77 4096 4096')
        if operation == 'restore': assert api.describe_volumes(VolumeIds=[target])['Volumes'][0]['State'] == 'available'
        else: assert api.describe_snapshots(SnapshotIds=[target])['Snapshots'][0]['State'] == 'completed'
    for row in api.describe_volumes()['Volumes']: api.delete_volume(VolumeId=row['VolumeId'])
    for row in api.describe_snapshots()['Snapshots']: api.delete_snapshot(SnapshotId=row['SnapshotId'])
    assert not list(root.iterdir())


def test_failed_copy_reports_error_and_releases_source(emulator, vm_tools, tmp_path):
    from botocore.exceptions import WaiterError
    _, qemu_img, _ = vm_tools
    wrapper = tmp_path / 'fail-convert'
    wrapper.write_text(f'#!{sys.executable}\nimport os,sys\nif "convert" in sys.argv: raise SystemExit(23)\nos.execv({qemu_img!r}, [{qemu_img!r}, *sys.argv[1:]])\n')
    wrapper.chmod(0o755)
    _, endpoint, database = start(emulator, str(wrapper))
    api = ec2_client(endpoint)
    volume = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    sid = api.create_snapshot(VolumeId=volume)['SnapshotId']
    with pytest.raises(WaiterError): completed(api, sid)
    failed = api.describe_snapshots(SnapshotIds=[sid])['Snapshots'][0]
    assert failed['State'] == 'error' and '23' in failed['StateMessage']
    with pytest.raises(ClientError): api.create_volume(AvailabilityZone='us-east-1a', SnapshotId=sid)
    api.delete_volume(VolumeId=volume)
    api.delete_snapshot(SnapshotId=sid)
    assert not list(database.with_suffix('.ec2').iterdir())


def test_snapshot_failed_intents_leave_source_and_snapshot_untouched(emulator, vm_tools):
    _, qemu_img, _ = vm_tools
    _, endpoint, database = start(emulator, qemu_img)
    api = ec2_client(endpoint)
    volume = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    root = database.with_suffix('.ec2')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_intent BEFORE INSERT ON ec2_resources WHEN NEW.kind='snapshot' BEGIN SELECT RAISE(ABORT,'injected intent failure'); END")
    with pytest.raises(ClientError): api.create_snapshot(VolumeId=volume)
    assert not api.describe_snapshots()['Snapshots']
    assert [p.name for p in root.iterdir()] == [volume]
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_intent')
    sid = snapshot(api, VolumeId=volume)['SnapshotId']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_intent BEFORE UPDATE OF attributes ON ec2_resources WHEN NEW.kind='snapshot' BEGIN SELECT RAISE(ABORT,'injected intent failure'); END")
    with pytest.raises(ClientError): api.delete_snapshot(SnapshotId=sid)
    assert (root / sid / 'snapshot.qcow2').is_file()
    assert api.describe_snapshots(SnapshotIds=[sid])['Snapshots'][0]['State'] == 'completed'
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_intent')
    api.delete_snapshot(SnapshotId=sid); api.delete_volume(VolumeId=volume)


@pytest.mark.parametrize('operation', ['snapshot', 'restore'])
@pytest.mark.parametrize('graceful', [False, True], ids=['crash', 'shutdown'])
def test_interrupted_disk_copy_retries_partial_file_after_restart(emulator, vm_tools, tmp_path, operation, graceful):
    _, qemu_img, _ = vm_tools
    wrapper, gate, started = [tmp_path / name for name in ['copy-wrapper', 'gate', 'started']]
    wrapper.write_text(f'#!{sys.executable}\nimport os,sys,time\nfrom pathlib import Path\nif "convert" in sys.argv and Path({str(gate)!r}).exists():\n Path(sys.argv[-1]).write_bytes(b"partial image")\n Path({str(started)!r}).write_text(str(os.getpid()))\n while Path({str(gate)!r}).exists(): time.sleep(.1)\nos.execv({qemu_img!r}, [{qemu_img!r}, *sys.argv[1:]])\n')
    wrapper.chmod(0o755)
    process, endpoint, database = start(emulator, str(wrapper))
    api = ec2_client(endpoint)
    volume = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    root = database.with_suffix('.ec2')
    disk_io(qemu_img, root / volume / 'volume.qcow2', 'write -P 0x47 4096 4096')
    sid = snapshot(api, VolumeId=volume)['SnapshotId'] if operation == 'restore' else None
    gate.touch()
    before = time.monotonic()
    response = api.create_snapshot(VolumeId=volume) if operation == 'snapshot' else api.create_volume(AvailabilityZone='us-east-1a', SnapshotId=sid)
    assert response['State'] == ('pending' if operation == 'snapshot' else 'creating')
    assert time.monotonic() - before < 5
    target = response['SnapshotId'] if operation == 'snapshot' else response['VolumeId']
    wait_until(started.exists)
    pid = int(started.read_text())
    if graceful: process.terminate()
    else: process.kill()
    process.wait(timeout=10)
    if graceful: assert process.returncode == 0
    wait_until(lambda: stopped(pid))
    start(emulator, str(wrapper))
    if operation == 'snapshot':
        assert api.describe_snapshots(SnapshotIds=[target])['Snapshots'][0]['State'] == 'pending'
    else:
        assert api.describe_volumes(VolumeIds=[target])['Volumes'][0]['State'] == 'creating'
    gate.unlink()
    if operation == 'snapshot':
        sid = target
        completed(api, sid)
        path = root / sid / 'snapshot.qcow2'
    else:
        available(api, target)
        path = root / target / 'volume.qcow2'
    disk_io(qemu_img, path, 'read -P 0x47 4096 4096')
    for row in api.describe_volumes()['Volumes']: api.delete_volume(VolumeId=row['VolumeId'])
    api.delete_snapshot(SnapshotId=sid)
