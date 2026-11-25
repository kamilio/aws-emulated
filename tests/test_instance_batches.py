import concurrent.futures
import json
import socket
import sqlite3
import time

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from test_instances import AMI, ec2_client, vm_tools


def pause_guest(port):
    # A paused CPU cannot respond to ACPI shutdown, regardless of cloud-init timing.
    with socket.create_connection(('127.0.0.1', port), timeout=5) as connection:
        stream = connection.makefile('rwb')
        assert 'QMP' in json.loads(stream.readline())
        for command in ['qmp_capabilities', 'stop']:
            stream.write(json.dumps({'execute':command}).encode()+b'\n');stream.flush()
            while True:
                response=json.loads(stream.readline())
                if 'return' in response:break
                assert 'error' not in response,response


@pytest.mark.parametrize('terminate', [False, True], ids=['stop','terminate'])
@pytest.mark.parametrize('crash', [False, True], ids=['complete','crash'])
def test_batch_shutdown_deadline_updates_protection_and_recovery(emulator, vm_tools, terminate, crash):
    qemu, qemu_img, image = vm_tools
    process, endpoint, database = emulator('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}')
    ec2 = ec2_client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.92.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc,CidrBlock='10.92.0.0/24')['Subnet']['SubnetId']
    instances=[]
    def states():
        return {i['InstanceId']:i for r in ec2.describe_instances(InstanceIds=instances)['Reservations'] for i in r['Instances']}
    try:
        for _ in range(2):
            instances.append(ec2.run_instances(ImageId=AMI,MinCount=1,MaxCount=1,InstanceType='t3.micro',SubnetId=subnet)['Instances'][0]['InstanceId'])
        with sqlite3.connect(database) as db:
            for iid in instances:
                attrs=json.loads(db.execute("SELECT attributes FROM ec2_resources WHERE kind='instance' AND id=?",(iid,)).fetchone()[0])
                pause_guest(attrs['qmpPort'])
        bounded=boto3.client('ec2',endpoint_url=endpoint,region_name='us-east-1',aws_access_key_id='test',aws_secret_access_key='test',config=Config(retries={'max_attempts':0},read_timeout=50))
        method=bounded.terminate_instances if terminate else bounded.stop_instances
        protection='DisableApiTermination' if terminate else 'DisableApiStop'
        ec2.modify_instance_attribute(InstanceId=instances[1],**{protection:{'Value':True}})
        with pytest.raises(ClientError) as caught:method(InstanceIds=instances)
        assert caught.value.response['Error']['Code']=='OperationNotPermitted'
        assert all(i['State']['Name']=='running' for i in states().values())
        ec2.modify_instance_attribute(InstanceId=instances[1],**{protection:{'Value':False}})
        started=time.monotonic()
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            pending=pool.submit(method,InstanceIds=[*instances,instances[0]])
            desired='shutting-down' if terminate else 'stopping'
            deadline=time.monotonic()+5
            while not all(i['State']['Name']==desired for i in states().values()):
                assert time.monotonic()<deadline,'The whole batch must enter its transition promptly'
                time.sleep(0.05)
            ec2.create_tags(Resources=instances,Tags=[{'Key':'changed-during-shutdown','Value':'preserved'}])
            if crash:
                process.kill();process.wait(timeout=10)
                with pytest.raises(BotoCoreError):pending.result(timeout=10)
                emulator()
            else:
                result=pending.result(timeout=45)
                assert time.monotonic()-started<45
                changed=result['TerminatingInstances' if terminate else 'StoppingInstances']
                assert [i['InstanceId'] for i in changed]==instances
        desired='terminated' if terminate else 'stopped'
        current=states()
        assert all(i['State']['Name']==desired for i in current.values())
        assert all({'Key':'changed-during-shutdown','Value':'preserved'} in i['Tags'] for i in current.values())
        if terminate:
            assert ec2.describe_network_interfaces()['NetworkInterfaces']==[]
            assert ec2.describe_volumes()['Volumes']==[]
        else:
            assert len(ec2.describe_network_interfaces()['NetworkInterfaces'])==2
            assert len(ec2.describe_volumes()['Volumes'])==2
    finally:
        if instances:ec2.terminate_instances(InstanceIds=instances,Force=True)
        ec2.delete_subnet(SubnetId=subnet);ec2.delete_vpc(VpcId=vpc)
