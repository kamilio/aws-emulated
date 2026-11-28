import json
import os
from pathlib import Path

import pytest
import requests
from test_instances import AMI,ec2_client,vm_tools,wait_application


def start(emulator,vm_tools):
    qemu,qemu_img,image=vm_tools
    return emulator('--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}',executable=os.environ.get('AWS_MOCK_EC2_BINARY'))


def request(session,guest,path):
    response=session.get('http://'+guest['PublicIpAddress']+':8080'+path,timeout=15)
    response.raise_for_status()
    return response.json()


def check_pair(ec2,guests):
    with requests.Session() as session:
        session.trust_env=False
        for source,target in [guests,guests[::-1]]:
            for protocol in ['tcp','udp','icmp']:
                reply=request(session,source,'/probe?ip='+target['PrivateIpAddress']+'&transport='+protocol)
                assert 'error' not in reply and reply['correct'],reply
                if protocol!='icmp':
                    assert reply['remote']==target['identity'] and reply['source']==source['PrivateIpAddress'],reply
                    assert reply['received']==(1048576 if protocol=='tcp' else 59904),reply
            assert request(session,source,'/metadata')['instance_id']==source['InstanceId']
            assert request(session,source,'/external')['addresses']


@pytest.mark.parametrize('separate_subnets',[True,False],ids=['across-subnets','same-subnet'])
def test_private_guest_tcp_udp_icmp_and_recovery(emulator,vm_tools,separate_subnets):
    process,endpoint,database=start(emulator,vm_tools);ec2=ec2_client(endpoint)
    vpc=ec2.create_vpc(CidrBlock='10.96.0.0/16')['Vpc']['VpcId'];subnets=[];guests=[]
    group=ec2.create_security_group(VpcId=vpc,GroupName='private-network',Description='Guest traffic')['GroupId']
    ec2.authorize_security_group_ingress(GroupId=group,IpPermissions=[
        {'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'127.0.0.0/8'},{'CidrIp':'10.96.0.0/16'}]},
        {'IpProtocol':'udp','FromPort':8081,'ToPort':8081,'IpRanges':[{'CidrIp':'10.96.0.0/16'}]},
        {'IpProtocol':'icmp','FromPort':-1,'ToPort':-1,'IpRanges':[{'CidrIp':'10.96.0.0/16'}]},
    ])
    try:
        for n in range(2 if separate_subnets else 1):
            subnet=ec2.create_subnet(VpcId=vpc,CidrBlock=f'10.96.{n}.0/24')['Subnet']['SubnetId'];subnets.append(subnet)
            ec2.modify_subnet_attribute(SubnetId=subnet,MapPublicIpOnLaunch={'Value':True})
        for n in range(2):
            guest=ec2.run_instances(ImageId=AMI,InstanceType='t3.micro',MinCount=1,MaxCount=1,SubnetId=subnets[n if separate_subnets else 0],SecurityGroupIds=[group],UserData=Path('tests/terraform/ec2-network/user-data.sh').read_text())['Instances'][0]
            guests.append(guest)
        for guest in guests:guest['identity']=json.loads(wait_application(guest['PublicIpAddress'],ec2,guest['InstanceId']))['identity']
        check_pair(ec2,guests)
        target=guests[1];ec2.stop_instances(InstanceIds=[target['InstanceId']],Force=True)
        with requests.Session() as session:
            session.trust_env=False
            assert 'error' in request(session,guests[0],'/probe?ip='+target['PrivateIpAddress'])
        ec2.start_instances(InstanceIds=[target['InstanceId']])
        assert json.loads(wait_application(target['PublicIpAddress'],ec2,target['InstanceId']))['identity']==target['identity']
        check_pair(ec2,guests)
        process.kill();process.wait(timeout=15);start(emulator,vm_tools)
        for guest in guests:assert json.loads(wait_application(guest['PublicIpAddress'],ec2,guest['InstanceId']))['identity']==guest['identity']
        check_pair(ec2,guests)
    finally:
        for guest in guests:ec2.terminate_instances(InstanceIds=[guest['InstanceId']],Force=True)
        ec2.delete_security_group(GroupId=group)
        for subnet in subnets:ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
    assert not list(database.with_suffix('.ec2').iterdir())
