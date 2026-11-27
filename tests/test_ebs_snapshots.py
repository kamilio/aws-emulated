import os
import sqlite3
import sys
import pytest
from botocore.exceptions import ClientError
from test_instances import ec2_client, vm_tools
from test_ebs_volumes import disk_io, image_info
from test_sns import client


def start(emulator, qemu_img):
    return emulator('--qemu-img', qemu_img, executable=os.environ.get('AWS_MOCK_EC2_BINARY'))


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
    assert snapshot['State'] == 'completed' and snapshot['Progress'] == '100%'
    assert snapshot['VolumeId'] == volume and snapshot['VolumeSize'] == 1 and not snapshot['Encrypted']
    assert 'backing-filename' not in image_info(qemu_img, root / sid / 'snapshot.qcow2')
    disk_io(qemu_img, source, 'write -P 0x33 4096 4096')
    api.delete_volume(VolumeId=volume)
    copied = west.copy_snapshot(SourceSnapshotId=sid, SourceRegion='us-east-1', Description='regional copy')['SnapshotId']
    assert west.describe_snapshots(SnapshotIds=[copied])['Snapshots'][0]['VolumeId'] == 'vol-ffffffff'
    restored = api.create_volume(AvailabilityZone='us-east-1a', SnapshotId=sid, Size=2)['VolumeId']
    other = west.create_volume(AvailabilityZone='us-west-2a', SnapshotId=copied)['VolumeId']
    assert west.describe_volumes(VolumeIds=[other])['Volumes'][0]['Size'] == 1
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
    sid = None if operation == 'create' else api.create_snapshot(VolumeId=volume)['SnapshotId']
    kind = 'volume' if operation == 'restore' else 'snapshot'
    with sqlite3.connect(database) as db:
        clause = "BEFORE DELETE ON ec2_resources WHEN OLD.kind='snapshot'" if operation == 'delete' else f"BEFORE UPDATE OF attributes ON ec2_resources WHEN NEW.kind='{kind}' AND json_extract(OLD.attributes,'$.operation') IS NOT NULL AND json_extract(NEW.attributes,'$.operation') IS NULL"
        db.execute(f"CREATE TRIGGER fail_checkpoint {clause} BEGIN SELECT RAISE(ABORT,'injected checkpoint failure'); END")
    with pytest.raises(ClientError):
        if operation == 'create': api.create_snapshot(VolumeId=volume)
        elif operation == 'copy': api.copy_snapshot(SourceSnapshotId=sid, SourceRegion='us-east-1')
        elif operation == 'restore': api.create_volume(AvailabilityZone='us-east-1a', SnapshotId=sid)
        else: api.delete_snapshot(SnapshotId=sid)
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


def test_failed_copy_can_be_cancelled_without_losing_source(emulator, vm_tools, tmp_path):
    _, qemu_img, _ = vm_tools
    wrapper = tmp_path / 'fail-convert'
    wrapper.write_text(f'#!{sys.executable}\nimport os,sys\nif "convert" in sys.argv: raise SystemExit(23)\nos.execv({qemu_img!r}, [{qemu_img!r}, *sys.argv[1:]])\n')
    wrapper.chmod(0o755)
    _, endpoint, database = start(emulator, str(wrapper))
    api = ec2_client(endpoint)
    volume = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    with pytest.raises(ClientError): api.create_snapshot(VolumeId=volume)
    snapshot = api.describe_snapshots()['Snapshots'][0]
    assert snapshot['State'] == 'pending'
    with pytest.raises(ClientError): api.delete_volume(VolumeId=volume)
    with pytest.raises(ClientError): api.create_volume(AvailabilityZone='us-east-1a', SnapshotId=snapshot['SnapshotId'])
    api.delete_snapshot(SnapshotId=snapshot['SnapshotId'])
    api.delete_volume(VolumeId=volume)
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
    sid = api.create_snapshot(VolumeId=volume)['SnapshotId']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_intent BEFORE UPDATE OF attributes ON ec2_resources WHEN NEW.kind='snapshot' BEGIN SELECT RAISE(ABORT,'injected intent failure'); END")
    with pytest.raises(ClientError): api.delete_snapshot(SnapshotId=sid)
    assert (root / sid / 'snapshot.qcow2').is_file()
    assert api.describe_snapshots(SnapshotIds=[sid])['Snapshots'][0]['State'] == 'completed'
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_intent')
    api.delete_snapshot(SnapshotId=sid); api.delete_volume(VolumeId=volume)


@pytest.mark.parametrize('operation', ['snapshot', 'restore'])
def test_interrupted_disk_copy_retries_partial_file_after_process_crash(emulator, vm_tools, tmp_path, operation):
    import time
    from concurrent.futures import ThreadPoolExecutor
    from botocore.exceptions import BotoCoreError
    _, qemu_img, _ = vm_tools
    wrapper, gate, started = [tmp_path / name for name in ['copy-wrapper', 'gate', 'started']]
    wrapper.write_text(f'#!{sys.executable}\nimport os,sys,time\nfrom pathlib import Path\nif "convert" in sys.argv and Path({str(gate)!r}).exists():\n Path(sys.argv[-1]).write_bytes(b"partial image")\n Path({str(started)!r}).touch()\n while True: time.sleep(.1)\nos.execv({qemu_img!r}, [{qemu_img!r}, *sys.argv[1:]])\n')
    wrapper.chmod(0o755)
    process, endpoint, database = start(emulator, str(wrapper))
    api = ec2_client(endpoint)
    volume = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    root = database.with_suffix('.ec2')
    disk_io(qemu_img, root / volume / 'volume.qcow2', 'write -P 0x47 4096 4096')
    sid = api.create_snapshot(VolumeId=volume)['SnapshotId'] if operation == 'restore' else None
    gate.touch()
    with ThreadPoolExecutor(max_workers=1) as pool:
        request = pool.submit(api.create_snapshot, VolumeId=volume) if operation == 'snapshot' else pool.submit(api.create_volume, AvailabilityZone='us-east-1a', SnapshotId=sid)
        deadline = time.monotonic() + 10
        while not started.exists():
            assert time.monotonic() < deadline
            time.sleep(.05)
        process.kill(); process.wait(timeout=10)
        # A killed parent cannot run kill_on_drop; terminate this deliberately stalled helper.
        import subprocess
        result = subprocess.run(['pgrep', '-f', str(wrapper)], capture_output=True, text=True)
        for pid in result.stdout.split(): os.kill(int(pid), 9)
        with pytest.raises((BotoCoreError, ClientError)): request.result(timeout=10)
    gate.unlink()
    start(emulator, str(wrapper))
    if operation == 'snapshot':
        sid = api.describe_snapshots()['Snapshots'][0]['SnapshotId']
        assert api.describe_snapshots(SnapshotIds=[sid])['Snapshots'][0]['State'] == 'completed'
        path = root / sid / 'snapshot.qcow2'
    else:
        rows = [v for v in api.describe_volumes()['Volumes'] if v['VolumeId'] != volume]
        assert len(rows) == 1 and rows[0]['State'] == 'available'
        path = root / rows[0]['VolumeId'] / 'volume.qcow2'
    disk_io(qemu_img, path, 'read -P 0x47 4096 4096')
    for row in api.describe_volumes()['Volumes']: api.delete_volume(VolumeId=row['VolumeId'])
    api.delete_snapshot(SnapshotId=sid)
