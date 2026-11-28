import json
from pathlib import Path

import pytest
import requests
from test_ec2_acls import client
from test_ec2_peering import create
from test_ec2_network import request, start
from test_instances import AMI, vm_tools, wait_application


@pytest.mark.parametrize('account,region,secondary',[('123456789012','us-east-1',False),('234567890123','us-west-2',False),('234567890123','us-west-2',True)],ids=['same-scope','cross-scope','secondary-cross-scope'])
def test_real_peered_guests_routes_groups_acls_deletion_and_recovery(emulator,vm_tools,account,region,secondary):
    process,endpoint,_=start(emulator,vm_tools)
    clients=[client(endpoint),client(endpoint,account=account,region=region)]
    vpcs=[];subnets=[];groups=[];guests=[];tables=[];identifier=None
    try:
        for i,ec2 in enumerate(clients):
            vpc=ec2.create_vpc(CidrBlock=f'10.{61+i}.0.0/16')['Vpc']['VpcId'];vpcs.append(vpc)
            subnet=ec2.create_subnet(VpcId=vpc,CidrBlock=f'10.{61+i}.0.0/24')['Subnet']['SubnetId'];subnets.append(subnet)
            ec2.modify_subnet_attribute(SubnetId=subnet,MapPublicIpOnLaunch={'Value':True})
            group=ec2.create_security_group(VpcId=vpc,GroupName='peered',Description='Peered guest traffic')['GroupId'];groups.append(group)
            ec2.authorize_security_group_ingress(GroupId=group,IpPermissions=[{'IpProtocol':'tcp','FromPort':8080,'ToPort':8080,'IpRanges':[{'CidrIp':'127.0.0.0/8'}]}])
            ec2.authorize_security_group_ingress(GroupId=group,IpPermissions=[{'IpProtocol':'-1','IpRanges':[{'CidrIp':f'10.{62-i}.0.0/16'}]}])
            tables.append(ec2.describe_route_tables(Filters=[{'Name':'vpc-id','Values':[vpc]}])['RouteTables'][0]['RouteTableId'])
            guests.append(ec2.run_instances(ImageId=AMI,InstanceType='t3.micro',MinCount=1,MaxCount=1,SubnetId=subnet,SecurityGroupIds=[group],BlockDeviceMappings=[{'DeviceName':'/dev/sda1','Ebs':{'VolumeSize':25}}],UserData=Path('tests/terraform/ec2-network/user-data.sh').read_text())['Instances'][0])
        for ec2,guest in zip(clients,guests):guest['identity']=json.loads(wait_application(guest['PublicIpAddress'],ec2,guest['InstanceId']))['identity']
        identifier=create(clients[0],vpcs[0],vpcs[1],PeerOwnerId=account,PeerRegion=region)['VpcPeeringConnectionId']
        routes=[dict(RouteTableId=table,DestinationCidrBlock=f'10.{62-i}.0.0/16') for i,table in enumerate(tables)]
        for ec2,args in zip(clients,routes):ec2.create_route(**args,VpcPeeringConnectionId=identifier)
        with requests.Session() as session:
            session.trust_env=False
            def address(guest):return guest.get('secondary',guest['PrivateIpAddress'])
            if secondary:
                for i,(ec2,guest) in enumerate(zip(clients,guests)):
                    guest['secondary']=f'10.{61+i}.0.99'
                    eni=guest['NetworkInterfaces'][0]['NetworkInterfaceId']
                    ec2.assign_private_ip_addresses(NetworkInterfaceId=eni,PrivateIpAddresses=[guest['secondary']])
                    request(session,guest,'/addresses?sync=1')
            def probe(allowed,protocol='tcp',source=0):
                a,b=guests[source],guests[1-source]
                reply=request(session,a,'/probe?ip='+address(b)+'&transport='+protocol+'&source='+address(a))
                assert ('error' not in reply)==allowed,reply
                if allowed:
                    assert reply['correct'],reply
                    if protocol!='icmp':
                        assert reply['remote']==b['identity'] and reply['source']==address(a),reply
                        assert reply['received']==(1048576 if protocol=='tcp' else 59904),reply
            def stream():return request(session,guests[0],'/stream?ip='+address(guests[1])+'&source='+address(guests[0]))
            probe(False)
            clients[1].accept_vpc_peering_connection(VpcPeeringConnectionId=identifier)
            for side in range(2):
                for protocol in ['tcp','udp','icmp']:probe(True,protocol,side)
            first=stream();assert first['remote']==guests[1]['identity'],first
            # Existing flows still need a live route in each packet's direction.
            for ec2,args in zip(clients,routes):
                ec2.delete_route(**args);probe(False);assert 'error' in stream()
                ec2.create_route(**args,VpcPeeringConnectionId=identifier);probe(True)
            rule={'IpProtocol':'-1','IpRanges':[{'CidrIp':'10.61.0.0/16'}]}
            first=stream();clients[1].revoke_security_group_ingress(GroupId=groups[1],IpPermissions=[rule])
            assert stream()==first
            probe(False);clients[1].authorize_security_group_ingress(GroupId=groups[1],IpPermissions=[rule]);probe(True)
            # Both owners' ACLs apply, including return traffic to ephemeral ports.
            for i,ec2 in enumerate(clients):
                acl=ec2.describe_network_acls(Filters=[{'Name':'vpc-id','Values':[vpcs[i]]}])['NetworkAcls'][0]['NetworkAclId']
                for egress in [False,True]:
                    ec2.create_network_acl_entry(NetworkAclId=acl,RuleNumber=50,Protocol='6',RuleAction='deny',Egress=egress,CidrBlock=f'10.{62-i}.0.0/16',PortRange={'From':0,'To':65535})
                    probe(False);ec2.delete_network_acl_entry(NetworkAclId=acl,RuleNumber=50,Egress=egress);probe(True)
            clients[1].delete_vpc_peering_connection(VpcPeeringConnectionId=identifier)
            probe(False);assert 'error' in stream()
            identifier=create(clients[0],vpcs[0],vpcs[1],PeerOwnerId=account,PeerRegion=region)['VpcPeeringConnectionId']
            clients[1].accept_vpc_peering_connection(VpcPeeringConnectionId=identifier)
            for ec2,args in zip(clients,routes):ec2.replace_route(**args,VpcPeeringConnectionId=identifier)
            probe(True)
            process.kill();process.wait(timeout=15);start(emulator,vm_tools)
            for ec2,guest in zip(clients,guests):assert json.loads(wait_application(guest['PublicIpAddress'],ec2,guest['InstanceId']))['identity']==guest['identity']
            if secondary:
                for guest in guests:request(session,guest,'/addresses?sync=1')
            for side in range(2):
                for protocol in ['tcp','udp','icmp']:probe(True,protocol,side)
    finally:
        for ec2,guest in zip(clients,guests):ec2.terminate_instances(InstanceIds=[guest['InstanceId']],Force=True)
        if identifier:clients[0].delete_vpc_peering_connection(VpcPeeringConnectionId=identifier)
        for ec2,group in zip(clients,groups):ec2.delete_security_group(GroupId=group)
        for ec2,subnet in zip(clients,subnets):ec2.delete_subnet(SubnetId=subnet)
        for ec2,vpc in zip(clients,vpcs):ec2.delete_vpc(VpcId=vpc)
