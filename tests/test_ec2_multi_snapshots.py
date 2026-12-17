import json
import os
import shutil
import sqlite3
from pathlib import Path

import pytest
from botocore.exceptions import ClientError
from test_instances import ec2_client
from test_ebs_snapshots import start, completed, wait_until
from test_sns import client


@pytest.fixture
def disks(emulator):
    qemu_img = os.environ.get('AWS_MOCK_QEMU_IMG', str(Path('.tools/qemu/img').resolve()) if Path('.tools/qemu/img').exists() else 'qemu-img')
    if not shutil.which(qemu_img):
        pytest.skip('Native EBS tests require qemu-img')
    process, endpoint, database = start(emulator, qemu_img)
    api = ec2_client(endpoint)
    volumes = [api.create_volume(AvailabilityZone='us-east-1a', Size=1,
        TagSpecifications=[{'ResourceType': 'volume', 'Tags': [{'Key': 'Name', 'Value': str(n)}, {'Key': 'source', 'Value': str(n)}]}])['VolumeId'] for n in range(3)]
    iid = 'i-0123456789abcdef0'
    # Seed only attachment metadata: this test never launches a guest.
    mappings = [{'deviceName': device, 'ebs': {'volumeId': vid, 'status': 'attached'}}
                for device, vid in zip(['/dev/sda1', '/dev/sdf', '/dev/sdg'], volumes)]
    instance = {'instanceId': iid, 'instanceState': {'name': 'stopped', 'code': 80},
                'rootDeviceName': '/dev/sda1', 'blockDeviceMapping': mappings}
    with sqlite3.connect(database) as db:
        account = db.execute("SELECT account FROM ec2_resources WHERE kind='volume'").fetchone()[0]
        db.execute("INSERT INTO ec2_resources(account,region,kind,id,document) VALUES (?, 'us-east-1', 'instance', ?, ?)", (account, iid, json.dumps(instance)))
        for vid in volumes:
            document = json.loads(db.execute('SELECT document FROM ec2_resources WHERE id=?', (vid,)).fetchone()[0])
            document.update(status='in-use', attachmentSet=[{'instanceId': iid, 'volumeId': vid, 'status': 'attached'}])
            db.execute('UPDATE ec2_resources SET document=? WHERE id=?', (json.dumps(document), vid))
    return api, iid, volumes, database, process, endpoint, qemu_img


def reject(code, call, **kwargs):
    with pytest.raises(ClientError) as error:
        call(**kwargs)
    assert error.value.response['Error']['Code'] == code


def test_selection_tags_and_restart(disks, emulator):
    api, iid, volumes, database, process, endpoint, qemu_img = disks
    result = api.create_snapshots(InstanceSpecification={'InstanceId': iid, 'ExcludeBootVolume': True,
        'ExcludeDataVolumeIds': [volumes[2]]}, CopyTagsFromSource='volume', Description='set',
        TagSpecifications=[{'ResourceType': 'snapshot', 'Tags': [{'Key': 'Name', 'Value': 'override'}]}])['Snapshots']
    assert len(result) == 1 and result[0]['VolumeId'] == volumes[1]
    sid = result[0]['SnapshotId']
    snap = completed(api, sid)
    assert snap['Description'] == 'set'
    assert {t['Key']: t['Value'] for t in snap['Tags']} == {'Name': 'override', 'source': '1'}
    process.kill(); process.wait(timeout=10)
    start(emulator, qemu_img)
    assert api.describe_snapshots(SnapshotIds=[sid])['Snapshots'][0]['State'] == 'completed'
    api.delete_snapshot(SnapshotId=sid)
    rows = api.create_snapshots(InstanceSpecification={'InstanceId': iid})['Snapshots']
    assert {row['VolumeId'] for row in rows} == set(volumes)
    for row in rows:
        assert completed(api, row['SnapshotId'])['Tags'] == []
        api.delete_snapshot(SnapshotId=row['SnapshotId'])


def test_validation_and_database_atomicity(disks):
    api, iid, volumes, database, _, endpoint, _ = disks
    for exclusions in [[volumes[0]], ['vol-00000000000000000']]:
        reject('InvalidParameterValue', api.create_snapshots, InstanceSpecification={'InstanceId': iid, 'ExcludeDataVolumeIds': exclusions})
    reject('InvalidParameterValue', api.create_snapshots, InstanceSpecification={'InstanceId': iid, 'ExcludeBootVolume': True, 'ExcludeDataVolumeIds': volumes[1:]})
    reject('InvalidInstanceID.NotFound', client(endpoint, 'ec2', region='us-west-2').create_snapshots, InstanceSpecification={'InstanceId': iid})
    reject('InvalidInstanceID.NotFound', client(endpoint, 'ec2', account='111111111111').create_snapshots, InstanceSpecification={'InstanceId': iid})
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_second_snapshot BEFORE INSERT ON ec2_resources WHEN NEW.kind='snapshot' AND EXISTS(SELECT 1 FROM ec2_resources WHERE kind='snapshot') BEGIN SELECT RAISE(ABORT,'injected'); END")
    reject('InternalError', api.create_snapshots, InstanceSpecification={'InstanceId': iid})
    assert api.describe_snapshots()['Snapshots'] == []
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER fail_second_snapshot')
        db.execute("UPDATE ec2_resources SET document=json_set(document,'$.status','creating') WHERE id=?", (volumes[-1],))
    reject('IncorrectState', api.create_snapshots, InstanceSpecification={'InstanceId': iid})
    assert api.describe_snapshots()['Snapshots'] == []


def test_failed_copy_marks_entire_set_error(disks):
    api, iid, volumes, database, _, _, _ = disks
    (database.with_suffix('.ec2') / volumes[-1] / 'volume.qcow2').write_bytes(b'not qcow2')
    rows = api.create_snapshots(InstanceSpecification={'InstanceId': iid})['Snapshots']
    ids = [r['SnapshotId'] for r in rows]
    wait_until(lambda: all(r['State'] == 'error' for r in api.describe_snapshots(SnapshotIds=ids)['Snapshots']))
    for sid in ids:
        api.delete_snapshot(SnapshotId=sid)
    assert api.describe_snapshots()['Snapshots'] == []
