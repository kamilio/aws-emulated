import json
from pathlib import Path

import pytest
import requests
from test_instances import AMI, ec2_client, vm_tools, wait_application
from test_ec2_network import start, request
from test_ec2_secondary_network import addresses, probe


@pytest.mark.parametrize('same_subnet', [True, False], ids=['same-subnet', 'cross-subnet'])
def test_live_secondary_reassignment_changes_owner_and_permissions(emulator, vm_tools, same_subnet):
    process, endpoint, database = start(emulator, vm_tools)
    ec2 = ec2_client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.96.0.0/16')['Vpc']['VpcId']
    groups, subnets, guests = [], [], []
    floating = '10.96.0.99'
    try:
        for n in range(1 if same_subnet else 2):
            subnet = ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.96.{n}.0/24')['Subnet']['SubnetId']
            subnets.append(subnet)
            ec2.modify_subnet_attribute(SubnetId=subnet, MapPublicIpOnLaunch={'Value':True})
        for n in range(3):
            group = ec2.create_security_group(VpcId=vpc, GroupName=f'move-{n}', Description='Address move policy')['GroupId']
            groups.append(group)
            ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[{'IpProtocol':'tcp', 'FromPort':8080, 'ToPort':8080, 'IpRanges':[{'CidrIp':'127.0.0.0/8'}]}])
            guests.append(ec2.run_instances(ImageId=AMI, InstanceType='t3.micro', MinCount=1, MaxCount=1,
                SubnetId=subnets[-1] if n == 2 else subnets[0], SecurityGroupIds=[group],
                UserData=Path('tests/terraform/ec2-network/user-data.sh').read_text())['Instances'][0])
        old, new, observer = guests
        private = {'IpProtocol':'-1', 'UserIdGroupPairs':[{'GroupId':groups[2]}]}
        ec2.authorize_security_group_ingress(GroupId=groups[0], IpPermissions=[private])
        ec2.authorize_security_group_ingress(GroupId=groups[2], IpPermissions=[{'IpProtocol':'-1', 'UserIdGroupPairs':[{'GroupId':groups[0]}]}])
        with requests.Session() as session:
            session.trust_env = False
            for guest in guests:
                guest['identity'] = json.loads(wait_application(guest['PublicIpAddress'], ec2, guest['InstanceId']))['identity']
                guest['eni'] = addresses(session, guest)['interface']
            ec2.assign_private_ip_addresses(NetworkInterfaceId=old['eni'], PrivateIpAddresses=[floating])
            addresses(session, old, sync=True)
            for protocol in ['tcp', 'udp', 'icmp']:
                reply = probe(session, observer, floating, protocol)
                if protocol != 'icmp':
                    assert reply['remote'] == old['identity']
                probe(session, old, observer['PrivateIpAddress'], protocol, source_ip=floating)
            datagram = '/datagram?name=move&ip=' + floating
            stream = '/stream?name=move&ip=' + floating
            first_udp = request(session, observer, datagram)
            assert first_udp['remote'] == old['identity']
            assert request(session, observer, stream)['remote'] == old['identity']
            ec2.revoke_security_group_ingress(GroupId=groups[0], IpPermissions=[private])
            # These exact sockets retain permission before the address moves.
            assert request(session, observer, datagram)['remote'] == old['identity']
            assert request(session, observer, stream)['remote'] == old['identity']
            probe(session, observer, floating, allowed=False)
            ec2.assign_private_ip_addresses(NetworkInterfaceId=new['eni'], PrivateIpAddresses=[floating], AllowReassignment=True)
            assert addresses(session, old)['assigned'] == [old['PrivateIpAddress']]
            assert addresses(session, new, sync=True)['assigned'] == [new['PrivateIpAddress'], floating]
            # The old guest deliberately retains its Linux address. It cannot spoof
            # the new owner, and its tracked permissions do not follow the address.
            probe(session, old, observer['PrivateIpAddress'], source_ip=floating, allowed=False)
            assert 'error' in request(session, observer, datagram)
            assert 'error' in request(session, observer, stream)
            probe(session, observer, floating, allowed=False)
            probe(session, new, observer['PrivateIpAddress'], source_ip=floating, allowed=False)
            ec2.authorize_security_group_ingress(GroupId=groups[1], IpPermissions=[private])
            ec2.authorize_security_group_ingress(GroupId=groups[2], IpPermissions=[{'IpProtocol':'-1', 'UserIdGroupPairs':[{'GroupId':groups[1]}]}])
            moved_udp = request(session, observer, datagram)
            assert moved_udp['remote'] == new['identity'] and moved_udp['port'] == first_udp['port']
            for protocol in ['tcp', 'udp', 'icmp']:
                reply = probe(session, observer, floating, protocol)
                if protocol != 'icmp':
                    assert reply['remote'] == new['identity']
                probe(session, new, observer['PrivateIpAddress'], protocol, source_ip=floating)
            # Returning the address to the original owner must not resurrect
            # the UDP permission retained before that owner's rule was revoked.
            ec2.assign_private_ip_addresses(NetworkInterfaceId=old['eni'], PrivateIpAddresses=[floating], AllowReassignment=True)
            assert 'error' in request(session, observer, datagram)
            probe(session, new, observer['PrivateIpAddress'], source_ip=floating, allowed=False)
            ec2.assign_private_ip_addresses(NetworkInterfaceId=new['eni'], PrivateIpAddresses=[floating], AllowReassignment=True)
            assert request(session, observer, datagram)['remote'] == new['identity']
            process.kill(); process.wait(timeout=15); start(emulator, vm_tools)
            for guest in guests:
                assert json.loads(wait_application(guest['PublicIpAddress'], ec2, guest['InstanceId']))['identity'] == guest['identity']
            assert addresses(session, old)['assigned'] == [old['PrivateIpAddress']]
            assert addresses(session, new, sync=True)['assigned'] == [new['PrivateIpAddress'], floating]
            assert probe(session, observer, floating)['remote'] == new['identity']
            probe(session, new, observer['PrivateIpAddress'], source_ip=floating)
    finally:
        if guests:
            ec2.terminate_instances(InstanceIds=[g['InstanceId'] for g in guests], Force=True)
        # Remove group references before deleting the groups.
        for group in groups:
            permissions = ec2.describe_security_groups(GroupIds=[group])['SecurityGroups'][0]['IpPermissions']
            if permissions:
                ec2.revoke_security_group_ingress(GroupId=group, IpPermissions=permissions)
        for group in groups:
            ec2.delete_security_group(GroupId=group)
        for subnet in subnets:
            ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
    assert not list(database.with_suffix('.ec2').iterdir())
