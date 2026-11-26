import json
import sqlite3
import socket
import time
from pathlib import Path

import pytest
import requests
from botocore.exceptions import ClientError
from test_instances import AMI, ec2_client, vm_tools, wait_application
from test_sns import client


def guest_request(session, address, volume, op, **extra):
    response = session.post(f'http://{address}:8080', json={'volume': volume, 'op': op, **extra}, timeout=90)
    assert response.status_code == 200, response.text
    return response.json()


def guest_disks(session, address, expected):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        response = session.get(f'http://{address}:8080', timeout=5)
        assert response.status_code == 200, response.text
        disks = {d['serial']: d['size'] for d in response.json()['devices'] if d['serial']}
        if disks == expected:
            return disks
        time.sleep(.2)
    raise AssertionError(disks)


def network(api):
    vpc = api.create_vpc(CidrBlock='10.99.0.0/16')['Vpc']['VpcId']
    subnet = api.create_subnet(VpcId=vpc, CidrBlock='10.99.0.0/24', AvailabilityZone='us-east-1a')['Subnet']['SubnetId']
    api.modify_subnet_attribute(SubnetId=subnet, MapPublicIpOnLaunch={'Value': True})
    group = api.create_security_group(GroupName='volume-guest', Description='Volume application', VpcId=vpc)['GroupId']
    api.authorize_security_group_ingress(GroupId=group, IpPermissions=[{'IpProtocol': 'tcp', 'FromPort': 8080, 'ToPort': 8080, 'IpRanges': [{'CidrIp': '127.0.0.0/8'}]}])
    return vpc, subnet, group


def launch(api, subnet, group, **extra):
    return api.run_instances(ImageId=AMI, InstanceType='t3.micro', MinCount=1, MaxCount=1, SubnetId=subnet, SecurityGroupIds=[group], UserData=Path('tests/terraform/ebs-attachment/user-data.sh').read_text(), **extra)['Instances'][0]


def test_real_volume_hotplug_growth_stop_start_restart_and_retention(emulator, vm_tools):
    qemu, qemu_img, image = vm_tools
    process, endpoint, database = emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    guest = launch(api, subnet, group)
    iid, address = guest['InstanceId'], guest['PublicIpAddress']
    volumes = [api.create_volume(AvailabilityZone='us-east-1a', Size=1, VolumeType='gp3')['VolumeId'] for _ in range(2)]
    session = requests.Session(); session.trust_env = False
    wait_application(address, api, iid)
    guest_disks(session, address, {})
    for volume, device in zip(volumes, ['/dev/sdf', '/dev/sdg']):
        result = api.attach_volume(VolumeId=volume, InstanceId=iid, Device=device)
        assert result['State'] == 'attached' and result['VolumeId'] == volume
        assert api.attach_volume(VolumeId=volume, InstanceId=iid, Device=device)['State'] == 'attached'
    guest_disks(session, address, {v: 1024**3 for v in volumes})
    for volume in volumes:
        guest_request(session, address, volume, 'format')
        guest_request(session, address, volume, 'mount')
        guest_request(session, address, volume, 'write', value='disk contents ' + volume)
    with pytest.raises(ClientError): api.delete_volume(VolumeId=volumes[0])
    with pytest.raises(ClientError): client(endpoint, 'ec2', account='111111111111').detach_volume(VolumeId=volumes[0])
    wrong = api.create_volume(AvailabilityZone='us-east-1b', Size=1)['VolumeId']
    with pytest.raises(ClientError): api.attach_volume(VolumeId=wrong, InstanceId=iid, Device='/dev/sdh')
    api.delete_volume(VolumeId=wrong)
    extra = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    for device in ['/dev/vda', '/dev/xvdf', '../sdi']:
        with pytest.raises(ClientError): api.attach_volume(VolumeId=extra, InstanceId=iid, Device=device)
    api.delete_volume(VolumeId=extra)
    assert len(api.describe_volumes(Filters=[{'Name': 'attachment.instance-id', 'Values': [iid]}, {'Name': 'attachment.status', 'Values': ['attached']}])['Volumes']) == 3
    api.modify_volume(VolumeId=volumes[0], Size=2)
    guest_disks(session, address, {volumes[0]: 2*1024**3, volumes[1]: 1024**3})
    assert guest_request(session, address, volumes[0], 'read')['value'] == 'disk contents ' + volumes[0]
    for volume in volumes: guest_request(session, address, volume, 'unmount')
    api.stop_instances(InstanceIds=[iid])
    api.start_instances(InstanceIds=[iid])
    wait_application(address, api, iid)
    guest_disks(session, address, {volumes[0]: 2*1024**3, volumes[1]: 1024**3})
    for volume in volumes:
        guest_request(session, address, volume, 'mount')
        assert guest_request(session, address, volume, 'read')['value'] == 'disk contents ' + volume
        guest_request(session, address, volume, 'unmount')
    process.kill(); process.wait(timeout=10); emulator()
    wait_application(address, api, iid)
    guest_disks(session, address, {volumes[0]: 2*1024**3, volumes[1]: 1024**3})
    for volume in volumes:
        guest_request(session, address, volume, 'mount')
        assert guest_request(session, address, volume, 'read')['value'] == 'disk contents ' + volume
        guest_request(session, address, volume, 'unmount')
    with pytest.raises(ClientError): api.detach_volume(VolumeId=volumes[0], Device='/dev/sdi')
    detached = api.detach_volume(VolumeId=volumes[0], InstanceId=iid, Device='/dev/sdf')
    assert detached['State'] == 'detached'
    guest_disks(session, address, {volumes[1]: 1024**3})
    api.attach_volume(VolumeId=volumes[0], InstanceId=iid, Device='/dev/sdh')
    guest_disks(session, address, {volumes[0]: 2*1024**3, volumes[1]: 1024**3})
    guest_request(session, address, volumes[0], 'mount')
    assert guest_request(session, address, volumes[0], 'read')['value'] == 'disk contents ' + volumes[0]
    guest_request(session, address, volumes[0], 'unmount')
    api.terminate_instances(InstanceIds=[iid])
    assert not (database.with_suffix('.ec2') / iid).exists()
    assert all(v['State'] == 'available' for v in api.describe_volumes()['Volumes'])
    for volume in volumes: api.delete_volume(VolumeId=volume)
    assert not list(database.with_suffix('.ec2').iterdir())
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)


def qmp(database, instance, command):
    with sqlite3.connect(database) as db:
        attrs = json.loads(db.execute("SELECT attributes FROM ec2_resources WHERE kind='instance' AND id=?", (instance,)).fetchone()[0])
    with socket.create_connection(('127.0.0.1', attrs['qmpPort']), timeout=5) as stream:
        io = stream.makefile('rwb')
        assert 'QMP' in json.loads(io.readline())
        for request in [{'execute': 'qmp_capabilities'}, command]:
            io.write(json.dumps(request).encode() + b'\n'); io.flush()
            while True:
                response = json.loads(io.readline())
                assert 'error' not in response, response
                if 'return' in response: break
        return response['return']


def qmp_disks(database, instance):
    return {v['name'] for v in qmp(database, instance, {'execute': 'qom-list', 'arguments': {'path': '/machine/peripheral'}}) if v['name'].startswith('vol-')}


@pytest.mark.parametrize('operation', ['attach', 'detach'])
def test_attachment_checkpoint_failure_recovers_real_qemu_device(emulator, vm_tools, operation):
    qemu_bin, qemu_img, image = vm_tools
    process, endpoint, database = emulator('--qemu', qemu_bin, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    guest = launch(api, subnet, group)
    iid = guest['InstanceId']
    volume = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    if operation == 'detach': api.attach_volume(VolumeId=volume, InstanceId=iid, Device='/dev/sdf')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_attachment_checkpoint BEFORE UPDATE OF attributes ON ec2_resources WHEN NEW.kind='volume' AND json_extract(OLD.attributes,'$.operation') IN ('attach','detach') AND json_extract(NEW.attributes,'$.operation') IS NULL BEGIN SELECT RAISE(ABORT,'injected attachment checkpoint failure'); END")
    with pytest.raises(ClientError):
        if operation == 'attach': api.attach_volume(VolumeId=volume, InstanceId=iid, Device='/dev/sdf')
        else: api.detach_volume(VolumeId=volume)
    assert (volume in qmp_disks(database, iid)) == (operation == 'attach')
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_attachment_checkpoint')
    emulator()
    state = api.describe_volumes(VolumeIds=[volume])['Volumes'][0]
    assert state['State'] == ('in-use' if operation == 'attach' else 'available')
    assert (volume in qmp_disks(database, iid)) == (operation == 'attach')
    mappings = api.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['BlockDeviceMappings']
    assert any(v['Ebs']['VolumeId'] == volume for v in mappings) == (operation == 'attach')
    api.terminate_instances(InstanceIds=[iid], Force=True)
    api.delete_volume(VolumeId=volume)
    assert not list(database.with_suffix('.ec2').iterdir())
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)


def test_stopped_attachment_and_retained_root_can_move_to_another_guest(emulator, vm_tools):
    qemu_bin, qemu_img, image = vm_tools
    _, endpoint, database = emulator('--qemu', qemu_bin, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    first = launch(api, subnet, group, BlockDeviceMappings=[{'DeviceName': '/dev/vda', 'Ebs': {'VolumeSize': 8, 'DeleteOnTermination': False}}])
    volume = first['BlockDeviceMappings'][0]['Ebs']['VolumeId']
    api.terminate_instances(InstanceIds=[first['InstanceId']], Force=True)
    second = launch(api, subnet, group)
    iid = second['InstanceId']
    api.stop_instances(InstanceIds=[iid], Force=True)
    api.attach_volume(VolumeId=volume, InstanceId=iid, Device='/dev/sdf')
    api.start_instances(InstanceIds=[iid])
    assert volume in qmp_disks(database, iid)
    api.modify_volume(VolumeId=volume, Size=9)
    blocks = qmp(database, iid, {'execute': 'query-named-block-nodes'})
    assert next(v for v in blocks if v['node-name'] == volume)['image']['virtual-size'] == 9 * 1024**3
    assert next(v for v in blocks if v['node-name'] == 'root')['image']['virtual-size'] == 8 * 1024**3
    api.stop_instances(InstanceIds=[iid], Force=True)
    api.detach_volume(VolumeId=volume)
    api.start_instances(InstanceIds=[iid])
    assert volume not in qmp_disks(database, iid)
    api.attach_volume(VolumeId=volume, InstanceId=iid, Device='/dev/sdg')
    api.terminate_instances(InstanceIds=[iid], Force=True)
    assert (database.with_suffix('.ec2') / first['InstanceId'] / 'root.qcow2').exists()
    assert not (database.with_suffix('.ec2') / iid).exists()
    api.delete_volume(VolumeId=volume)
    assert not list(database.with_suffix('.ec2').iterdir())
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)


def test_delete_on_termination_updates_are_atomic_and_remove_only_selected_disks(emulator, vm_tools):
    qemu_bin, qemu_img, image = vm_tools
    _, endpoint, database = emulator('--qemu', qemu_bin, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    guest = launch(api, subnet, group)
    iid = guest['InstanceId']
    root = guest['BlockDeviceMappings'][0]['Ebs']['VolumeId']
    keep, delete = [api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId'] for _ in range(2)]
    api.attach_volume(VolumeId=keep, InstanceId=iid, Device='/dev/sdf')
    api.attach_volume(VolumeId=delete, InstanceId=iid, Device='/dev/sdg')
    with pytest.raises(ClientError):
        api.modify_instance_attribute(InstanceId=iid, BlockDeviceMappings=[{'DeviceName': '/dev/sdf', 'Ebs': {'DeleteOnTermination': True}}, {'DeviceName': '/dev/sdz', 'Ebs': {'DeleteOnTermination': True}}])
    assert not api.describe_volumes(VolumeIds=[keep])['Volumes'][0]['Attachments'][0]['DeleteOnTermination']
    api.modify_instance_attribute(InstanceId=iid, BlockDeviceMappings=[{'DeviceName': '/dev/sdg', 'Ebs': {'DeleteOnTermination': True}}, {'DeviceName': '/dev/vda', 'Ebs': {'VolumeId': root, 'DeleteOnTermination': False}}])
    assert api.describe_volumes(VolumeIds=[delete])['Volumes'][0]['Attachments'][0]['DeleteOnTermination']
    assert not api.describe_instance_attribute(InstanceId=iid, Attribute='blockDeviceMapping')['BlockDeviceMappings'][0]['Ebs']['DeleteOnTermination']
    api.terminate_instances(InstanceIds=[iid], Force=True)
    assert {v['VolumeId'] for v in api.describe_volumes()['Volumes']} == {root, keep}
    assert not (database.with_suffix('.ec2') / delete).exists()
    assert (database.with_suffix('.ec2') / iid / 'root.qcow2').exists()
    for volume in [root, keep]: api.delete_volume(VolumeId=volume)
    assert not list(database.with_suffix('.ec2').iterdir())
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)


@pytest.mark.parametrize('operation', ['attach', 'detach'])
def test_attachment_intent_failure_leaves_qemu_and_database_unchanged(emulator, vm_tools, operation):
    qemu_bin, qemu_img, image = vm_tools
    _, endpoint, database = emulator('--qemu', qemu_bin, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    iid = launch(api, subnet, group)['InstanceId']
    volume = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    if operation == 'detach': api.attach_volume(VolumeId=volume, InstanceId=iid, Device='/dev/sdf')
    before = api.describe_volumes(VolumeIds=[volume])['Volumes'][0]
    mappings = api.describe_instance_attribute(InstanceId=iid, Attribute='blockDeviceMapping')['BlockDeviceMappings']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_attachment_intent BEFORE UPDATE OF attributes ON ec2_resources WHEN NEW.kind='volume' BEGIN SELECT RAISE(ABORT,'injected attachment intent failure'); END")
    with pytest.raises(ClientError):
        if operation == 'attach': api.attach_volume(VolumeId=volume, InstanceId=iid, Device='/dev/sdf')
        else: api.detach_volume(VolumeId=volume)
    assert (volume in qmp_disks(database, iid)) == (operation == 'detach')
    assert api.describe_volumes(VolumeIds=[volume])['Volumes'][0] == before
    assert api.describe_instance_attribute(InstanceId=iid, Attribute='blockDeviceMapping')['BlockDeviceMappings'] == mappings
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_attachment_intent')
    api.terminate_instances(InstanceIds=[iid], Force=True)
    api.delete_volume(VolumeId=volume)
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)


def test_concurrent_attachment_cannot_share_a_disk_between_guests(emulator, vm_tools):
    from concurrent.futures import ThreadPoolExecutor
    qemu_bin, qemu_img, image = vm_tools
    _, endpoint, database = emulator('--qemu', qemu_bin, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    guests = [launch(api, subnet, group)['InstanceId'] for _ in range(2)]
    volume = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    def attach(iid):
        try:
            api.attach_volume(VolumeId=volume, InstanceId=iid, Device='/dev/sdf')
            return iid
        except ClientError as error:
            assert error.response['Error']['Code'] == 'VolumeInUse'
            return None
    with ThreadPoolExecutor(max_workers=2) as pool: results = list(pool.map(attach, guests))
    winner = next(result for result in results if result)
    assert results.count(None) == 1
    assert sum(volume in qmp_disks(database, iid) for iid in guests) == 1
    with ThreadPoolExecutor(max_workers=6) as pool: assert list(pool.map(attach, [winner]*6)) == [winner]*6
    assert len(api.describe_volumes(VolumeIds=[volume])['Volumes'][0]['Attachments']) == 1
    api.terminate_instances(InstanceIds=guests, Force=True)
    api.delete_volume(VolumeId=volume)
    assert not list(database.with_suffix('.ec2').iterdir())
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)


def test_interrupted_instance_termination_preserves_retained_data_disks(emulator, vm_tools):
    from test_ebs_volumes import disk_io
    qemu_bin, qemu_img, image = vm_tools
    process, endpoint, database = emulator('--qemu', qemu_bin, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    iid = launch(api, subnet, group)['InstanceId']
    keep, delete = [api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId'] for _ in range(2)]
    path = database.with_suffix('.ec2') / keep / 'volume.qcow2'
    disk_io(qemu_img, path, 'write -P 0x73 4096 4096')
    api.attach_volume(VolumeId=keep, InstanceId=iid, Device='/dev/sdf')
    api.attach_volume(VolumeId=delete, InstanceId=iid, Device='/dev/sdg')
    api.modify_instance_attribute(InstanceId=iid, BlockDeviceMappings=[{'DeviceName': '/dev/sdg', 'Ebs': {'DeleteOnTermination': True}}])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_termination_checkpoint BEFORE UPDATE OF document ON ec2_resources WHEN NEW.kind='instance' AND json_extract(NEW.document,'$.instanceState.name')='terminated' BEGIN SELECT RAISE(ABORT,'injected termination checkpoint failure'); END")
    with pytest.raises(ClientError): api.terminate_instances(InstanceIds=[iid], Force=True)
    disk_io(qemu_img, path, 'read -P 0x73 4096 4096')
    assert not (database.with_suffix('.ec2') / iid).exists()
    assert not (database.with_suffix('.ec2') / delete).exists()
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_termination_checkpoint')
    emulator()
    assert api.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['State']['Name'] == 'terminated'
    assert [v['VolumeId'] for v in api.describe_volumes()['Volumes']] == [keep]
    disk_io(qemu_img, path, 'read -P 0x73 4096 4096')
    api.delete_volume(VolumeId=keep)
    assert not list(database.with_suffix('.ec2').iterdir())
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)


def test_retention_update_waits_for_concurrent_instance_start(emulator, vm_tools, tmp_path):
    import sys
    from concurrent.futures import ThreadPoolExecutor, TimeoutError
    qemu_bin, qemu_img, image = vm_tools
    delay, ready, release = [tmp_path / name for name in ['delay', 'ready', 'release']]
    wrapper = tmp_path / 'qemu-delayed'
    wrapper.write_text(f"#!{sys.executable}\nimport os,sys,time\nfrom pathlib import Path\nif Path({str(delay)!r}).exists():\n Path({str(ready)!r}).write_text('ready')\n deadline=time.monotonic()+10\n while not Path({str(release)!r}).exists():\n  if time.monotonic()>deadline:raise RuntimeError('Test did not release QEMU')\n  time.sleep(.01)\nos.execv({qemu_bin!r},[{qemu_bin!r},*sys.argv[1:]])\n")
    wrapper.chmod(0o755)
    _, endpoint, database = emulator('--qemu', str(wrapper), '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    iid = launch(api, subnet, group)['InstanceId']
    volume = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    api.attach_volume(VolumeId=volume, InstanceId=iid, Device='/dev/sdf')
    api.stop_instances(InstanceIds=[iid], Force=True)
    delay.touch()
    with ThreadPoolExecutor(max_workers=2) as pool:
        starting = pool.submit(api.start_instances, InstanceIds=[iid])
        deadline = time.monotonic() + 10
        while not ready.exists():
            assert time.monotonic() < deadline
            time.sleep(.01)
        changing = pool.submit(api.modify_instance_attribute, InstanceId=iid, BlockDeviceMappings=[{'DeviceName': '/dev/sdf', 'Ebs': {'DeleteOnTermination': True}}])
        try:
            with pytest.raises(TimeoutError): changing.result(timeout=.3)
        finally:
            release.touch()
        starting.result(timeout=20); changing.result(timeout=20)
    mappings = api.describe_instance_attribute(InstanceId=iid, Attribute='blockDeviceMapping')['BlockDeviceMappings']
    assert next(v for v in mappings if v['Ebs']['VolumeId'] == volume)['Ebs']['DeleteOnTermination']
    assert api.describe_volumes(VolumeIds=[volume])['Volumes'][0]['Attachments'][0]['DeleteOnTermination']
    api.terminate_instances(InstanceIds=[iid], Force=True)
    assert not api.describe_volumes()['Volumes']
    assert not list(database.with_suffix('.ec2').iterdir())
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)


def test_volume_present_at_boot_can_detach_while_running(emulator, vm_tools):
    qemu_bin, qemu_img, image = vm_tools
    _, endpoint, database = emulator('--qemu', qemu_bin, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    iid = launch(api, subnet, group)['InstanceId']
    volume = api.create_volume(AvailabilityZone='us-east-1a', Size=1)['VolumeId']
    api.stop_instances(InstanceIds=[iid], Force=True)
    api.attach_volume(VolumeId=volume, InstanceId=iid, Device='/dev/sdf')
    api.start_instances(InstanceIds=[iid])
    api.detach_volume(VolumeId=volume)
    assert volume not in qmp_disks(database, iid)
    api.delete_volume(VolumeId=volume)
    api.terminate_instances(InstanceIds=[iid], Force=True)
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)


def test_retained_root_as_data_does_not_replace_new_guests_boot_disk(emulator, vm_tools):
    qemu_bin, qemu_img, image = vm_tools
    _, endpoint, _ = emulator('--qemu', qemu_bin, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}')
    api = ec2_client(endpoint)
    vpc, subnet, group = network(api)
    session = requests.Session(); session.trust_env = False
    first = launch(api, subnet, group, BlockDeviceMappings=[{'DeviceName': '/dev/vda', 'Ebs': {'VolumeSize': 8, 'DeleteOnTermination': False}}])
    original = json.loads(wait_application(first['PublicIpAddress'], api, first['InstanceId']))['root_identity']
    volume = first['BlockDeviceMappings'][0]['Ebs']['VolumeId']
    api.terminate_instances(InstanceIds=[first['InstanceId']])
    second = launch(api, subnet, group)
    iid, address = second['InstanceId'], second['PublicIpAddress']
    identity = json.loads(wait_application(address, api, iid))['root_identity']
    assert identity != original
    api.attach_volume(VolumeId=volume, InstanceId=iid, Device='/dev/sdf')
    guest_disks(session, address, {volume: 8*1024**3})
    api.stop_instances(InstanceIds=[iid])
    api.start_instances(InstanceIds=[iid])
    assert json.loads(wait_application(address, api, iid))['root_identity'] == identity
    guest_disks(session, address, {volume: 8*1024**3})
    api.terminate_instances(InstanceIds=[iid])
    api.delete_volume(VolumeId=volume)
    api.delete_security_group(GroupId=group); api.delete_subnet(SubnetId=subnet); api.delete_vpc(VpcId=vpc)
