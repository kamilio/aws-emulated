import json
import os
import shutil
import sqlite3
import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from botocore.exceptions import ClientError
from test_instances import AMI, ec2_client, vm_tools
from test_sns import client


def image_info(qemu_img,path):
    return json.loads(subprocess.check_output([qemu_img,'info','--output=json',str(path)]))


def disk_io(qemu_img,path,command):
    runtime=Path(qemu_img).resolve().parent
    io=runtime/'usr/bin/qemu-io'
    env=os.environ.copy()
    if io.is_file():env['LD_LIBRARY_PATH']=str(runtime/'usr/lib/x86_64-linux-gnu')+':'+env.get('LD_LIBRARY_PATH','')
    else:
        io=shutil.which('qemu-io')
        if not io:pytest.skip('qemu-io is required to verify disk contents')
    result=subprocess.run([str(io),'-f','qcow2','-c',command,str(path)],env=env,text=True,capture_output=True,timeout=15)
    assert result.returncode==0,result.stdout+result.stderr


@pytest.mark.parametrize('kind',['gp2','gp3'])
def test_ebs_real_storage_growth_configuration_and_restart(emulator,vm_tools,kind):
    _,qemu_img,_=vm_tools
    process,endpoint,database=emulator('--qemu-img',qemu_img);api=ec2_client(endpoint)
    options={'Iops':3000,'Throughput':250} if kind=='gp3' else {}
    volume=api.create_volume(AvailabilityZone='us-east-1a',Size=1,VolumeType=kind,ClientToken='persistent-disk',TagSpecifications=[{'ResourceType':'volume','Tags':[{'Key':'Name','Value':'development-data'}]}],**options)
    id=volume['VolumeId'];path=database.with_suffix('.ec2')/id/'volume.qcow2'
    assert volume['State']=='available' and volume['Size']==1 and not volume['Encrypted']
    assert image_info(qemu_img,path)['virtual-size']==1024**3
    disk_io(qemu_img,path,'write -P 0x5a 4096 4096')
    changed=api.modify_volume(VolumeId=id,Size=10,VolumeType='gp3',Iops=5000,Throughput=300)['VolumeModification']
    assert changed['ModificationState']=='completed' and changed['TargetSize']==10 and changed['OriginalSize']==1 and changed['Progress']==100
    assert image_info(qemu_img,path)['virtual-size']==10*1024**3
    disk_io(qemu_img,path,'read -P 0x5a 4096 4096')
    process.kill();process.wait(timeout=10);emulator()
    read=api.describe_volumes(VolumeIds=[id])['Volumes'][0]
    assert read['Size']==10 and read['Iops']==5000 and read['Throughput']==300 and read['VolumeType']=='gp3'
    assert api.describe_volumes_modifications(VolumeIds=[id])['VolumesModifications'][0]['ModificationState']=='completed'
    assert api.describe_volumes(Filters=[{'Name':'tag:Name','Values':['development-*']}])['Volumes'][0]['VolumeId']==id
    assert api.describe_volumes(Filters=[{'Name':'volume-type','Values':['gp3']},{'Name':'size','Values':['10']},{'Name':'encrypted','Values':['false']}])['Volumes'][0]['VolumeId']==id
    disk_io(qemu_img,path,'read -P 0x5a 4096 4096')
    with pytest.raises(ClientError):api.modify_volume(VolumeId=id,Size=1)
    api.modify_volume(VolumeId=id,VolumeType='gp2')
    assert api.describe_volumes(VolumeIds=[id])['Volumes'][0]['VolumeType']=='gp2'
    api.delete_volume(VolumeId=id)
    assert not path.parent.exists() and not api.describe_volumes()['Volumes']


def test_ebs_client_token_is_atomic_and_scoped(emulator,vm_tools):
    _,qemu_img,_=vm_tools
    _,endpoint,_=emulator('--qemu-img',qemu_img);api=ec2_client(endpoint)
    arguments={'AvailabilityZone':'us-east-1a','Size':1,'ClientToken':'concurrent'}
    with ThreadPoolExecutor(max_workers=6) as pool:ids=list(pool.map(lambda _:api.create_volume(**arguments)['VolumeId'],range(6)))
    assert len(set(ids))==1 and len(api.describe_volumes()['Volumes'])==1
    with pytest.raises(ClientError) as error:api.create_volume(**{**arguments,'Size':2})
    assert error.value.response['Error']['Code']=='IdempotentParameterMismatch'
    other=client(endpoint,'ec2',account='111111111111')
    assert other.create_volume(**arguments)['VolumeId']!=ids[0]
    with pytest.raises(ClientError):other.describe_volumes(VolumeIds=[ids[0]])
    west=client(endpoint,'ec2',region='us-west-2')
    assert west.create_volume(**{**arguments,'AvailabilityZone':'us-west-2a'})['VolumeId']!=ids[0]
    with pytest.raises(ClientError):west.delete_volume(VolumeId=ids[0])


def test_ebs_zone_ids_validation_and_no_side_effects(emulator,vm_tools):
    _,qemu_img,_=vm_tools
    _,endpoint,database=emulator('--qemu-img',qemu_img);api=ec2_client(endpoint)
    zone=api.describe_availability_zones()['AvailabilityZones'][0]
    volume=api.create_volume(AvailabilityZoneId=zone['ZoneId'],Size=1)
    assert volume['AvailabilityZone']==zone['ZoneName']
    bad=[{'Size':0},{'VolumeType':'io2'},{'Encrypted':True},{'KmsKeyId':'key'},{'SnapshotId':'snap-00000000000000001'},{'MultiAttachEnabled':True},{'VolumeType':'gp3','Iops':2999},{'VolumeType':'gp3','Throughput':2001},{'VolumeType':'gp3','Iops':3001},{'VolumeType':'gp3','Throughput':751},{'AvailabilityZone':'us-west-2a'},{'AvailabilityZoneId':zone['ZoneId'],'AvailabilityZone':'us-east-1b'}]
    for options in bad:
        with pytest.raises(ClientError):api.create_volume(**{'AvailabilityZone':'us-east-1a','Size':1,**options})
    assert len(api.describe_volumes()['Volumes'])==1
    assert len(list(database.with_suffix('.ec2').iterdir()))==1


@pytest.mark.parametrize('operation',['create','modify','delete'])
def test_ebs_filesystem_completion_survives_failed_database_checkpoint(emulator,vm_tools,operation):
    _,qemu_img,_=vm_tools
    process,endpoint,database=emulator('--qemu-img',qemu_img);api=ec2_client(endpoint)
    volume=None
    if operation!='create':volume=api.create_volume(AvailabilityZone='us-east-1a',Size=1)['VolumeId']
    with sqlite3.connect(database) as db:
        if operation=='delete':sql="BEFORE DELETE ON ec2_resources WHEN OLD.kind='volume'"
        else:sql="BEFORE UPDATE OF attributes ON ec2_resources WHEN NEW.kind='volume' AND json_extract(OLD.attributes,'$.operation') IS NOT NULL AND json_extract(NEW.attributes,'$.operation') IS NULL"
        db.execute(f"CREATE TRIGGER fail_volume_checkpoint {sql} BEGIN SELECT RAISE(ABORT,'injected volume checkpoint failure'); END")
    with pytest.raises(ClientError):
        if operation=='create':api.create_volume(AvailabilityZone='us-east-1a',Size=1,ClientToken='recover-create')
        elif operation=='modify':api.modify_volume(VolumeId=volume,Size=2)
        else:api.delete_volume(VolumeId=volume)
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        row=db.execute("SELECT id,document,attributes FROM ec2_resources WHERE kind='volume'").fetchone()
        volume=row[0];document=json.loads(row[1]);attrs=json.loads(row[2]);assert attrs['operation']==operation
        db.execute('DROP TRIGGER fail_volume_checkpoint')
    path=database.with_suffix('.ec2')/volume/'volume.qcow2'
    if operation=='delete':assert not path.exists()
    else:
        assert image_info(qemu_img,path)['virtual-size']==(2 if operation=='modify' else 1)*1024**3
        disk_io(qemu_img,path,'write -P 0x3c 8192 4096')
    emulator()
    if operation=='delete':assert not api.describe_volumes()['Volumes']
    else:
        read=api.describe_volumes(VolumeIds=[volume])['Volumes'][0]
        assert read['State']=='available' and read['Size']==(2 if operation=='modify' else 1)
        disk_io(qemu_img,path,'read -P 0x3c 8192 4096')
        if operation=='create':assert api.create_volume(AvailabilityZone='us-east-1a',Size=1,ClientToken='recover-create')['VolumeId']==volume


def test_ebs_delete_failed_intent_does_not_remove_disk(emulator,vm_tools):
    _,qemu_img,_=vm_tools
    _,endpoint,database=emulator('--qemu-img',qemu_img);api=ec2_client(endpoint)
    volume=api.create_volume(AvailabilityZone='us-east-1a',Size=1)['VolumeId']
    path=database.with_suffix('.ec2')/volume/'volume.qcow2'
    disk_io(qemu_img,path,'write -P 0x77 4096 4096')
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER fail_volume_intent BEFORE UPDATE ON ec2_resources WHEN NEW.kind='volume' BEGIN SELECT RAISE(ABORT,'injected intent failure'); END")
    with pytest.raises(ClientError):api.delete_volume(VolumeId=volume)
    disk_io(qemu_img,path,'read -P 0x77 4096 4096')
    assert api.describe_volumes(VolumeIds=[volume])['Volumes'][0]['State']=='available'
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_volume_intent')
    api.delete_volume(VolumeId=volume);assert not path.exists()


def test_gp3_performance_limits_reject_changes_before_touching_disk(emulator, vm_tools):
    _, qemu_img, _ = vm_tools
    _, endpoint, database = emulator("--qemu-img", qemu_img)
    api = ec2_client(endpoint)
    volume = api.create_volume(AvailabilityZone="us-east-1a", Size=1, VolumeType="gp3")["VolumeId"]
    disk = database.with_suffix(".ec2") / volume / "volume.qcow2"
    for options in [{"Iops": 3001}, {"Throughput": 751}, {"Size": 10, "Iops": 5001}, {"Size": 10, "Iops": 5000, "Throughput": 1251}]:
        with pytest.raises(ClientError):
            api.modify_volume(VolumeId=volume, **options)
        assert api.describe_volumes(VolumeIds=[volume])["Volumes"][0]["Size"] == 1
        assert image_info(qemu_img, disk)["virtual-size"] == 1024**3
        assert not api.describe_volumes_modifications(VolumeIds=[volume])["VolumesModifications"]
    api.modify_volume(VolumeId=volume, Size=16, Iops=8000, Throughput=2000)
    api.modify_volume(VolumeId=volume, Size=65536, Iops=80000, Throughput=2000)
    assert image_info(qemu_img, disk)["virtual-size"] == 65536 * 1024**3
    with pytest.raises(ClientError):
        api.modify_volume(VolumeId=volume, VolumeType="gp2")
    api.delete_volume(VolumeId=volume)


def test_root_gp3_performance_limits_do_not_allocate_resources(emulator, vm_tools):
    qemu, qemu_img, image = vm_tools
    _, endpoint, database = emulator("--qemu", qemu, "--qemu-img", qemu_img, "--ec2-image", f"{AMI}={image}")
    api = ec2_client(endpoint)
    vpc = api.create_vpc(CidrBlock="10.99.0.0/16")["Vpc"]["VpcId"]
    subnet = api.create_subnet(VpcId=vpc, CidrBlock="10.99.0.0/24")["Subnet"]["SubnetId"]
    for options in [{"Iops": 4001}, {"Iops": 4000, "Throughput": 1001}]:
        with pytest.raises(ClientError):
            api.run_instances(ImageId=AMI, InstanceType="t3.micro", MinCount=1, MaxCount=1, SubnetId=subnet, BlockDeviceMappings=[{"DeviceName": "/dev/vda", "Ebs": {"VolumeSize": 8, "VolumeType": "gp3", **options}}])
        assert not api.describe_volumes()["Volumes"]
        assert not api.describe_instances()["Reservations"]
        assert not api.describe_network_interfaces()["NetworkInterfaces"]
        assert not list(database.with_suffix(".ec2").iterdir())
    api.delete_subnet(SubnetId=subnet)
    api.delete_vpc(VpcId=vpc)


def test_volume_modification_filters_use_original_and_target_values(emulator, vm_tools):
    _, qemu_img, _ = vm_tools
    _, endpoint, _ = emulator("--qemu-img", qemu_img)
    api = ec2_client(endpoint)
    first = api.create_volume(AvailabilityZone="us-east-1a", Size=1)["VolumeId"]
    second = api.create_volume(AvailabilityZone="us-east-1a", Size=2, VolumeType="gp3")["VolumeId"]
    api.modify_volume(VolumeId=first, Size=10, VolumeType="gp3", Iops=5000, Throughput=1000)
    api.modify_volume(VolumeId=second, Size=3)
    filters = [
        {"Name": "modification-state", "Values": ["completed"]},
        {"Name": "original-size", "Values": ["1"]},
        {"Name": "original-volume-type", "Values": ["gp2"]},
        {"Name": "original-iops", "Values": ["100"]},
        {"Name": "target-size", "Values": ["10"]},
        {"Name": "target-volume-type", "Values": ["gp3"]},
        {"Name": "target-iops", "Values": ["5000"]},
        {"Name": "originalMultiAttachEnabled", "Values": ["false"]},
        {"Name": "targetMultiAttachEnabled", "Values": ["false"]},
    ]
    rows = api.describe_volumes_modifications(Filters=filters)["VolumesModifications"]
    assert [row["VolumeId"] for row in rows] == [first]
    assert not api.describe_volumes_modifications(VolumeIds=[second], Filters=filters)["VolumesModifications"]
    assert not api.describe_volumes_modifications(Filters=[{"Name": "modification-state", "Values": ["failed"]}])["VolumesModifications"]
    assert len(api.describe_volumes_modifications(Filters=[{"Name": "original-size", "Values": ["1", "2"]}])["VolumesModifications"]) == 2
    assert len(api.describe_volumes_modifications(Filters=[{"Name": "start-time", "Values": [rows[0]["StartTime"].strftime("%Y-%m-%d") + "*"]}])["VolumesModifications"]) == 2
    with pytest.raises(ClientError):
        api.describe_volumes_modifications(Filters=[{"Name": "unsupported", "Values": ["*"]}])
