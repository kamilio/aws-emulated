import json
import socket
import sqlite3
from pathlib import Path

import pytest
import requests

from test_autoscaling import wait_for
from test_elbv2 import client,free_port,network
from test_instances import AMI,ec2_client,vm_tools


@pytest.mark.parametrize('elastic', [False, True], ids=['private', 'elastic-ip'])
def test_private_guest_forwarding_rollback_and_restart(emulator,vm_tools,elastic):
    qemu,qemu_img,image=vm_tools
    process,endpoint,database=emulator('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}')
    ec2=ec2_client(endpoint);api=client(endpoint);vpc,subnets=network(ec2)
    script=Path('tests/terraform/instance/user-data.sh').read_text().replace('systemctl enable --now local-app.service','cat /proc/sys/kernel/random/uuid > /srv/app/boot-id\nsync\nsystemctl enable --now local-app.service')
    instance=ec2.run_instances(ImageId=AMI,InstanceType='t3.micro',MinCount=1,MaxCount=1,SubnetId=subnets[0],UserData=script)['Instances'][0]
    iid=instance['InstanceId'];assert 'PublicIpAddress' not in instance
    with sqlite3.connect(database) as db:
        attrs=json.loads(db.execute("SELECT attributes FROM ec2_resources WHERE id=?",(iid,)).fetchone()[0]);local=attrs['localAddress'];assert attrs['ports']==[]
        db.execute("CREATE TRIGGER reject_target_forward BEFORE UPDATE OF attributes ON ec2_resources WHEN NEW.kind='instance' BEGIN SELECT RAISE(ABORT,'target forwarding fault'); END")
    lb=api.create_load_balancer(Name='private-guest',Subnets=subnets,Scheme='internal')['LoadBalancers'][0]
    tg=api.create_target_group(Name='private-guest',Protocol='HTTP',Port=8080,VpcId=vpc,HealthCheckPath='/',HealthCheckIntervalSeconds=5,HealthCheckTimeoutSeconds=2,HealthyThresholdCount=2,UnhealthyThresholdCount=2)['TargetGroups'][0]['TargetGroupArn']
    port=free_port();api.create_listener(LoadBalancerArn=lb['LoadBalancerArn'],Protocol='HTTP',Port=port,DefaultActions=[{'Type':'forward','TargetGroupArn':tg}])
    api.register_targets(TargetGroupArn=tg,Targets=[{'Id':iid}])
    session=requests.Session();session.trust_env=False;url=f'http://{lb["DNSName"]}:{port}'
    allocation=None;igw=None
    try:
        def health():return api.describe_target_health(TargetGroupArn=tg)['TargetHealthDescriptions'][0]['TargetHealth']
        wait_for(health,lambda h:h['State']=='unhealthy',timeout=20)
        # A failed durable write must release the QEMU forwarding socket.
        with socket.socket() as sock:sock.bind((local,8080))
        with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_target_forward')
        wait_for(health,lambda h:h['State']=='healthy',timeout=120)
        first=session.get(url,timeout=5);assert first.status_code==200 and 'Terraform launched a real Linux application' in first.text
        boot=session.get(url+'/boot-id',timeout=5);token=boot.text
        assert boot.status_code==200 and len(token.strip())==36
        assert 'PublicIpAddress' not in ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
        if elastic:
            igw=ec2.create_internet_gateway()['InternetGateway']['InternetGatewayId']
            ec2.attach_internet_gateway(InternetGatewayId=igw,VpcId=vpc)
            allocation=ec2.allocate_address()
            ec2.associate_address(AllocationId=allocation['AllocationId'],InstanceId=iid)
            assert session.get(url+'/boot-id',timeout=5).text==token
            assert ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['PublicIpAddress']==allocation['PublicIp']
        process.kill();process.wait(timeout=10);emulator()
        def application():
            try:
                response=session.get(url,timeout=3);return response.status_code,response.text
            except requests.RequestException:return 0,''
        wait_for(application,lambda result:result[0]==200 and 'Terraform launched a real Linux application' in result[1],timeout=120)
        assert session.get(url+'/boot-id',timeout=5).text==token
        if elastic:
            address=ec2.describe_addresses(AllocationIds=[allocation['AllocationId']])['Addresses'][0]
            assert address['InstanceId']==iid
            ec2.disassociate_address(AssociationId=address['AssociationId'])
            assert session.get(url+'/boot-id',timeout=5).text==token
            with socket.socket() as sock:
                sock.settimeout(1)
                assert sock.connect_ex((allocation['PublicIp'],8080))!=0
        assert 'PublicIpAddress' not in ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]
    finally:
        with sqlite3.connect(database) as db:db.execute('DROP TRIGGER IF EXISTS reject_target_forward')
        api.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn']);api.delete_target_group(TargetGroupArn=tg)
        ec2.terminate_instances(InstanceIds=[iid])
        if allocation:ec2.release_address(AllocationId=allocation['AllocationId'])
        if igw:
            ec2.detach_internet_gateway(InternetGatewayId=igw,VpcId=vpc)
            ec2.delete_internet_gateway(InternetGatewayId=igw)
        for subnet in subnets:ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
    assert ec2.describe_network_interfaces()['NetworkInterfaces']==[] and ec2.describe_volumes()['Volumes']==[]
