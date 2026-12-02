"""Accepted native launches recover without restarting EC2 or replacing the guest."""
import json
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError, ReadTimeoutError

from test_autoscaling import wait_for
from test_instances import AMI, ec2_client, vm_tools, wait_application


@pytest.mark.parametrize('failure', ['disconnected', 'checkpoint'])
def test_accepted_launch_recovers_without_restart(emulator, vm_tools, tmp_path, failure):
    qemu, qemu_img, image = vm_tools
    gate, release, wrapper = (tmp_path / name for name in ['starting', 'release', 'qemu-gate'])
    wrapper.write_text(
        '#!/usr/bin/env python3\nimport os,sys,time\nfrom pathlib import Path\n'
        f'with Path({str(gate)!r}).open("a") as log:log.write(str(os.getpid())+"\\n")\n'
        f'while not Path({str(release)!r}).exists():time.sleep(.05)\n'
        f'os.execv({qemu!r},[{qemu!r},*sys.argv[1:]])\n'
    )
    wrapper.chmod(0o755)
    process, endpoint, database = emulator(
        '--qemu', str(wrapper), '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}',
        executable=os.environ.get('AWS_MOCK_EC2_BINARY'),
    )
    ec2 = ec2_client(endpoint)
    caller = boto3.client(
        'ec2', endpoint_url=endpoint, region_name='us-east-1',
        aws_access_key_id='test', aws_secret_access_key='test',
        config=Config(retries={'max_attempts': 0}, read_timeout=3 if failure == 'disconnected' else 30),
    )
    vpc = ec2.create_vpc(CidrBlock='10.96.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.96.0.0/24')['Subnet']['SubnetId']
    ec2.modify_subnet_attribute(SubnetId=subnet, MapPublicIpOnLaunch={'Value': True})
    group = ec2.create_security_group(GroupName='recovery', Description='HTTP guest', VpcId=vpc)['GroupId']
    ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[
        {'IpProtocol': 'tcp', 'FromPort': 8080, 'ToPort': 8080, 'IpRanges': [{'CidrIp': '127.0.0.0/8'}]},
    ])
    args = dict(ImageId=AMI, MinCount=1, MaxCount=1, InstanceType='t3.micro', SubnetId=subnet,
                SecurityGroupIds=[group], UserData=Path('tests/terraform/instance/user-data.sh').read_text(),
                ClientToken='accepted-launch')
    if failure == 'checkpoint':
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER reject_running BEFORE UPDATE ON ec2_resources WHEN NEW.kind='instance' AND json_extract(NEW.document,'$.instanceState.name')='running' BEGIN SELECT RAISE(ABORT,'failed running checkpoint'); END")
    original = None
    try:
        with ThreadPoolExecutor() as pool:
            pending = pool.submit(caller.run_instances, **args)
            wait_for(gate.exists, bool, timeout=10)
            with sqlite3.connect(database) as db:
                document, attrs = map(json.loads, db.execute("SELECT document,attributes FROM ec2_resources WHERE kind='instance'").fetchone())
            original = document['instanceId']
            assert document['instanceState']['name'] == 'pending'
            assert not attrs.get('asyncLaunch')
            if failure == 'disconnected':
                with pytest.raises(ReadTimeoutError):
                    pending.result(timeout=10)
            else:
                release.touch()
                with pytest.raises(ClientError, match='InternalError'):
                    pending.result(timeout=20)
                with sqlite3.connect(database) as db:
                    db.execute('DROP TRIGGER reject_running')
            release.touch()
        instance = wait_for(
            lambda: ec2.describe_instances(InstanceIds=[original])['Reservations'][0]['Instances'][0],
            lambda value: value['State']['Name'] == 'running', timeout=20,
        )
        assert process.poll() is None
        assert ec2.run_instances(**args)['Instances'][0]['InstanceId'] == original
        assert [i['InstanceId'] for r in ec2.describe_instances()['Reservations'] for i in r['Instances']] == [original]
        assert wait_application(instance['PublicIpAddress'], ec2, original).startswith('Terraform launched a real Linux application\n')
        if failure == 'checkpoint':
            assert len(gate.read_text().splitlines()) == 1, 'A failed state checkpoint must reuse the live guest'
    finally:
        release.touch()
        with sqlite3.connect(database) as db:
            db.execute('DROP TRIGGER IF EXISTS reject_running')
        if original:
            ec2.terminate_instances(InstanceIds=[original], Force=True)
        ec2.delete_security_group(GroupId=group)
        ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
    assert ec2.describe_volumes()['Volumes'] == []
    assert ec2.describe_network_interfaces()['NetworkInterfaces'] == []
    assert not list(database.with_suffix('.ec2').iterdir())
