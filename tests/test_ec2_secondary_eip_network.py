import json
import socket
from pathlib import Path

import pytest
import requests
from botocore.exceptions import ClientError
from test_ec2_address_associations import intercept_forwarding
from test_ec2_egress import external_servers
from test_ec2_network import start, request
from test_ec2_secondary_network import addresses
from test_instances import AMI, ec2_client, vm_tools, wait_application


def test_secondary_eip_guest_traffic_atomic_moves_egress_restart_and_termination(emulator, vm_tools, external_servers):
    host, server, udp_port = external_servers
    process, endpoint, database = start(emulator, vm_tools)
    ec2 = ec2_client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.96.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.96.0.0/24')['Subnet']['SubnetId']
    ec2.modify_subnet_attribute(SubnetId=subnet, MapPublicIpOnLaunch={'Value':True})
    gateway = ec2.create_internet_gateway()['InternetGateway']['InternetGatewayId']
    ec2.attach_internet_gateway(InternetGatewayId=gateway, VpcId=vpc)
    table = ec2.describe_route_tables(Filters=[{'Name':'vpc-id', 'Values':[vpc]}])['RouteTables'][0]['RouteTableId']
    ec2.create_route(RouteTableId=table, DestinationCidrBlock='0.0.0.0/0', GatewayId=gateway)
    group = ec2.create_security_group(VpcId=vpc, GroupName='secondary-eip', Description='Secondary public listeners')['GroupId']
    ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[{'IpProtocol':'tcp', 'FromPort':8080, 'ToPort':8080, 'IpRanges':[{'CidrIp':'127.0.0.0/8'}]}])
    allocations = [ec2.allocate_address() for _ in range(3)]
    retained = ec2.create_network_interface(SubnetId=subnet, Groups=[group], SecondaryPrivateIpAddressCount=0)['NetworkInterface']['NetworkInterfaceId']
    ec2.assign_private_ip_addresses(NetworkInterfaceId=retained, PrivateIpAddresses=['10.96.0.100'])
    ec2.associate_address(AllocationId=allocations[2]['AllocationId'], NetworkInterfaceId=retained)
    ec2.associate_address(AllocationId=allocations[1]['AllocationId'], NetworkInterfaceId=retained, PrivateIpAddress='10.96.0.100')
    guests = []
    dormant = requests.Session()
    dormant.trust_env = False
    extra = None
    floating = '10.96.0.99'
    try:
        for network in [dict(NetworkInterfaces=[{'NetworkInterfaceId':retained, 'DeviceIndex':0, 'DeleteOnTermination':False}]), dict(SubnetId=subnet, SecurityGroupIds=[group])]:
            guests.append(ec2.run_instances(ImageId=AMI, InstanceType='t3.micro', MinCount=1, MaxCount=1, **network, UserData=Path('tests/terraform/ec2-network/user-data.sh').read_text())['Instances'][0])
        with requests.Session() as session:
            session.trust_env = False
            for guest in guests:
                guest['identity'] = json.loads(wait_application(guest['PublicIpAddress'], ec2, guest['InstanceId']))['identity']
                guest['eni'] = addresses(session, guest)['interface']
            old, new = guests
            ec2.assign_private_ip_addresses(NetworkInterfaceId=old['eni'], PrivateIpAddresses=[floating, '10.96.0.100'])
            addresses(session, old, sync=True)

            def public(index, owner, private):
                reply = session.get('http://'+allocations[index]['PublicIp']+':8080/', timeout=5).json()
                assert reply['identity'] == owner['identity'] and reply['local'] == private, reply

            def egress(guest, allowed):
                for path in [f'/stream?name=external&ip={host}&port={server.server_port}', f'/datagram?name=external&ip={host}&port={udp_port}']:
                    reply = request(session, guest, path+'&source='+floating)
                    assert ('error' not in reply) == allowed, reply
                    if allowed:
                        assert reply['remote'] == 'external-host' and reply['source'] == host, reply

            egress(old, False)  # Its primary public address cannot authorize this IP.
            association = ec2.associate_address(AllocationId=allocations[0]['AllocationId'], NetworkInterfaceId=old['eni'], PrivateIpAddress=floating)['AssociationId']
            ec2.associate_address(AllocationId=allocations[1]['AllocationId'], NetworkInterfaceId=old['eni'], PrivateIpAddress='10.96.0.100')
            public(0, old, floating); public(1, old, '10.96.0.100')
            egress(old, True)
            info = addresses(session, old)
            assert info['public'] == {old['PublicIpAddress']:old['PrivateIpAddress'], allocations[0]['PublicIp']:floating, allocations[1]['PublicIp']:'10.96.0.100'}
            # Replacing an EIP association also invalidates an established host
            # connection when the private address itself remains assigned.
            ec2.disassociate_address(AssociationId=association)
            association = ec2.associate_address(AllocationId=allocations[0]['AllocationId'], NetworkInterfaceId=old['eni'], PrivateIpAddress=floating)['AssociationId']
            with pytest.raises(requests.RequestException):
                session.get('http://'+allocations[0]['PublicIp']+':8080/', timeout=3)
            session.close()
            public(0, old, floating)
            move = dict(NetworkInterfaceId=new['eni'], PrivateIpAddresses=[floating], AllowReassignment=True)
            # Configure Linux before the move; EC2 ownership still gates routing.
            request(session, new, '/addresses?add='+floating)
            for fault in ['checkpoint', 'add-response', 'remove-response']:
                intercepted = old if fault == 'remove-response' else new
                with intercept_forwarding(database, intercepted['InstanceId'], fault, endpoint) as (injected, _):
                    with pytest.raises(ClientError):
                        ec2.assign_private_ip_addresses(**move)
                    assert injected.is_set()
                public(0, old, floating); public(1, old, '10.96.0.100')
                assert floating in addresses(session, old)['assigned'] and floating not in addresses(session, new)['assigned']
                assert ec2.describe_addresses(AllocationIds=[allocations[0]['AllocationId']])['Addresses'][0]['InstanceId'] == old['InstanceId']
            assert dormant.get('http://'+allocations[0]['PublicIp']+':8080/', timeout=5).json()['identity'] == old['identity']
            ec2.assign_private_ip_addresses(**move)
            # The session still holds a TCP connection to the former owner.
            with pytest.raises(requests.RequestException):
                session.get('http://'+allocations[0]['PublicIp']+':8080/', timeout=3)
            session.close()  # Open a fresh connection to the new listener.
            public(0, new, floating); public(1, old, '10.96.0.100')
            assert ec2.describe_addresses(AllocationIds=[allocations[0]['AllocationId']])['Addresses'][0]['AssociationId'] == association
            assert floating not in addresses(session, old)['assigned']
            assert allocations[0]['PublicIp'] not in addresses(session, old)['public']
            assert addresses(session, new)['public'][allocations[0]['PublicIp']] == floating
            egress(old, False); egress(new, True)
            # No packets use this old connection while ownership is elsewhere.
            # Moving back must not revive it even though the EIP association ID
            # and the Linux socket at the original guest have both survived.
            ec2.assign_private_ip_addresses(NetworkInterfaceId=old['eni'], PrivateIpAddresses=[floating], AllowReassignment=True)
            with pytest.raises(requests.RequestException):
                dormant.get('http://'+allocations[0]['PublicIp']+':8080/', timeout=3)
            session.close()
            public(0, old, floating)
            ec2.assign_private_ip_addresses(**move)
            session.close()
            public(0, new, floating)
            ec2.disassociate_address(AssociationId=association)
            with socket.socket() as sock:
                sock.settimeout(1)
                assert sock.connect_ex((allocations[0]['PublicIp'], 8080)) != 0
            egress(new, False)
            ec2.associate_address(AllocationId=allocations[0]['AllocationId'], NetworkInterfaceId=new['eni'], PrivateIpAddress=floating)
            process.kill(); process.wait(timeout=15); start(emulator, vm_tools)
            for guest in guests:
                assert json.loads(wait_application(guest['PublicIpAddress'], ec2, guest['InstanceId']))['identity'] == guest['identity']
                addresses(session, guest, sync=True)
            public(0, new, floating); public(1, old, '10.96.0.100')
            egress(new, True)
            ec2.stop_instances(InstanceIds=[new['InstanceId']])
            ec2.start_instances(InstanceIds=[new['InstanceId']])
            assert json.loads(wait_application(new['PublicIpAddress'], ec2, new['InstanceId']))['identity'] == new['identity']
            addresses(session, new, sync=True)
            public(0, new, floating)
            extra = ec2.allocate_address()['AllocationId']
            primary = ec2.associate_address(AllocationId=extra, InstanceId=new['InstanceId'])['AssociationId']
            ec2.disassociate_address(AssociationId=primary)
            current = ec2.describe_instances(InstanceIds=[new['InstanceId']])['Reservations'][0]['Instances'][0]
            assert 'PublicIpAddress' not in current  # A remaining secondary EIP suppresses auto assignment.
            public(0, new, floating)
            secondary = ec2.describe_addresses(AllocationIds=[allocations[0]['AllocationId']])['Addresses'][0]['AssociationId']
            ec2.disassociate_address(AssociationId=secondary)
            new['PublicIpAddress'] = ec2.describe_instances(InstanceIds=[new['InstanceId']])['Reservations'][0]['Instances'][0]['PublicIpAddress']
            assert json.loads(wait_application(new['PublicIpAddress'], ec2, new['InstanceId']))['identity'] == new['identity']
            ec2.release_address(AllocationId=extra)
            extra = None
        ec2.terminate_instances(InstanceIds=[g['InstanceId'] for g in guests], Force=True)
        for allocation in allocations[1:]:
            address = ec2.describe_addresses(AllocationIds=[allocation['AllocationId']])['Addresses'][0]
            assert address['NetworkInterfaceId'] == retained and 'InstanceId' not in address
        assert 'AssociationId' not in ec2.describe_addresses(AllocationIds=[allocations[0]['AllocationId']])['Addresses'][0]
        ec2.delete_network_interface(NetworkInterfaceId=retained)
        retained = None
        assert all('AssociationId' not in a for a in ec2.describe_addresses()['Addresses'])
        assert not list(database.with_suffix('.ec2').iterdir())
    finally:
        dormant.close()
        if guests:
            ec2.terminate_instances(InstanceIds=[g['InstanceId'] for g in guests], Force=True)
        if extra:
            ec2.release_address(AllocationId=extra)
        if retained:
            ec2.delete_network_interface(NetworkInterfaceId=retained)
        for allocation in allocations:
            ec2.release_address(AllocationId=allocation['AllocationId'])
        ec2.delete_security_group(GroupId=group)
        ec2.delete_subnet(SubnetId=subnet)
        ec2.detach_internet_gateway(InternetGatewayId=gateway, VpcId=vpc)
        ec2.delete_internet_gateway(InternetGatewayId=gateway)
        ec2.delete_vpc(VpcId=vpc)
