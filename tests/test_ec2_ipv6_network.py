import ipaddress
import json
import time
from pathlib import Path

import pytest
import requests

from test_instances import AMI, ec2_client, vm_tools, wait_application
from test_ec2_network import start, request, check_pair
from test_ec2_ipv6 import failure


def wait_ipv6(session, guest, expected):
    deadline = time.monotonic() + 65
    while True:
        addresses = request(session, guest, '/addresses')
        configured = {a['local'] for a in addresses['configured'] if a['family'] == 'inet6' and a['scope'] == 'global'}
        if configured == set(expected) and not any(a.get('tentative') or a.get('dadfailed') for a in addresses['configured']):
            assert set(addresses['ipv6']) == set(expected)
            return
        assert time.monotonic() < deadline, addresses
        time.sleep(1)


def check_ipv6(session, guests):
    for source, target in [guests, guests[::-1]]:
        for protocol in ['tcp', 'udp', 'icmp']:
            reply = request(session, source, '/probe?ip=' + target['ipv6'] + '&transport=' + protocol)
            assert 'error' not in reply and reply['correct'], reply
            if protocol != 'icmp':
                assert reply['remote'] == target['identity'] and reply['source'] == source['ipv6'], reply
                assert reply['received'] == (1048576 if protocol == 'tcp' else 59904), reply


@pytest.mark.parametrize('separate_subnets', [True, False], ids=['across-subnets', 'same-subnet'])
def test_ipv6_guest_traffic_policy_address_changes_and_recovery(emulator, vm_tools, separate_subnets):
    process, endpoint, database = start(emulator, vm_tools)
    ec2 = ec2_client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.96.0.0/16', AmazonProvidedIpv6CidrBlock=True)['Vpc']
    cidr = vpc['Ipv6CidrBlockAssociationSet'][0]['Ipv6CidrBlock']
    networks = list(ipaddress.ip_network(cidr).subnets(new_prefix=64))
    group = ec2.create_security_group(VpcId=vpc['VpcId'], GroupName='dual-stack', Description='IPv6 guest traffic')['GroupId']
    ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[
        {'IpProtocol':'-1', 'IpRanges':[{'CidrIp':'10.96.0.0/16'}]},
        {'IpProtocol':'tcp', 'FromPort':8080, 'ToPort':8080, 'IpRanges':[{'CidrIp':'127.0.0.0/8'}]},
    ])
    permissions = [
        {'IpProtocol':protocol, 'FromPort':port, 'ToPort':port, 'Ipv6Ranges':[{'CidrIpv6':cidr}]}
        for protocol, port in [('tcp',8080), ('udp',8081), ('icmpv6',-1)]
    ]
    ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=permissions)
    guests, subnets = [], []
    try:
        for index in range(2 if separate_subnets else 1):
            subnet = ec2.create_subnet(VpcId=vpc['VpcId'], CidrBlock=f'10.96.{index}.0/24', Ipv6CidrBlock=str(networks[index]))['Subnet']['SubnetId']
            subnets.append(subnet)
            ec2.modify_subnet_attribute(SubnetId=subnet, MapPublicIpOnLaunch={'Value':True})
        failure('Ipv6AddressLimitExceeded', ec2.run_instances, ImageId=AMI, InstanceType='t3.micro', MinCount=1, MaxCount=1,
                SubnetId=subnets[0], SecurityGroupIds=[group], Ipv6AddressCount=3)
        assert ec2.describe_network_interfaces(Filters=[{'Name':'vpc-id','Values':[vpc['VpcId']]}])['NetworkInterfaces'] == []
        for index in range(2):
            guest = ec2.run_instances(ImageId=AMI, InstanceType='t3.micro', MinCount=1, MaxCount=1,
                SubnetId=subnets[index if separate_subnets else 0], SecurityGroupIds=[group],
                **({'Ipv6AddressCount':1} if index == 0 else {'Ipv6Addresses':[{'Ipv6Address':str(networks[index if separate_subnets else 0].network_address + 10)}]}),
                BlockDeviceMappings=[{'DeviceName':'/dev/sda1','Ebs':{'VolumeSize':25}}],
                UserData=Path('tests/terraform/ec2-network/user-data.sh').read_text())['Instances'][0]
            guests.append(guest)
            guest['ipv6'] = guest['NetworkInterfaces'][0]['Ipv6Addresses'][0]['Ipv6Address']
        for guest in guests:
            guest['identity'] = json.loads(wait_application(guest['PublicIpAddress'], ec2, guest['InstanceId']))['identity']
        with requests.Session() as session:
            session.trust_env = False
            for guest in guests: wait_ipv6(session, guest, [guest['ipv6']])
            check_ipv6(session, guests)
            check_pair(guests)
            table = ec2.describe_route_tables(Filters=[{'Name':'vpc-id','Values':[vpc['VpcId']]},{'Name':'association.main','Values':['true']}])['RouteTables'][0]['RouteTableId']
            unused = ec2.create_network_interface(SubnetId=subnets[0])['NetworkInterface']['NetworkInterfaceId']
            try:
                ec2.replace_route(RouteTableId=table, DestinationIpv6CidrBlock=cidr, NetworkInterfaceId=unused)
                if separate_subnets:
                    assert 'error' in request(session, guests[0], '/probe?ip=' + guests[1]['ipv6'])
                else:
                    check_ipv6(session, guests)
                ec2.replace_route(RouteTableId=table, DestinationIpv6CidrBlock=cidr, LocalTarget=True)
                if separate_subnets:
                    destination = str(networks[1])
                    prefix = ec2.create_managed_prefix_list(PrefixListName='ipv6-traffic', AddressFamily='IPv6', MaxEntries=2, Entries=[{'Cidr':destination}])['PrefixList']['PrefixListId']
                    ec2.create_route(RouteTableId=table, DestinationPrefixListId=prefix, NetworkInterfaceId=unused)
                    assert 'error' in request(session, guests[0], '/probe?ip=' + guests[1]['ipv6'])
                    ec2.create_route(RouteTableId=table, DestinationIpv6CidrBlock=destination, NetworkInterfaceId=guests[1]['NetworkInterfaces'][0]['NetworkInterfaceId'])
                    check_ipv6(session, guests)
                    ec2.delete_route(RouteTableId=table, DestinationIpv6CidrBlock=destination)
                    assert 'error' in request(session, guests[0], '/probe?ip=' + guests[1]['ipv6'])
                    ec2.modify_managed_prefix_list(PrefixListId=prefix, CurrentVersion=1, RemoveEntries=[{'Cidr':destination}], AddEntries=[{'Cidr':'2001:db8:ffff::/48'}])
                    check_ipv6(session, guests)
                    ec2.delete_route(RouteTableId=table, DestinationPrefixListId=prefix)
                    ec2.delete_managed_prefix_list(PrefixListId=prefix)
            finally:
                ec2.replace_route(RouteTableId=table, DestinationIpv6CidrBlock=cidr, LocalTarget=True)
                ec2.delete_network_interface(NetworkInterfaceId=unused)
            check_ipv6(session, guests)
            # New connections obey live IPv6 permissions; IPv4 permissions cannot admit them.
            ec2.revoke_security_group_ingress(GroupId=group, IpPermissions=permissions)
            reply = request(session, guests[0], '/probe?ip=' + guests[1]['ipv6'])
            assert 'error' in reply, reply
            ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=permissions)
            check_ipv6(session, guests)
            if separate_subnets:
                acl = ec2.describe_network_acls(Filters=[{'Name':'vpc-id','Values':[vpc['VpcId']]}])['NetworkAcls'][0]['NetworkAclId']
                ec2.create_network_acl_entry(NetworkAclId=acl, RuleNumber=90, Protocol='-1', RuleAction='deny', Egress=False, Ipv6CidrBlock=cidr)
                assert 'error' in request(session, guests[0], '/probe?ip=' + guests[1]['ipv6'])
                ec2.delete_network_acl_entry(NetworkAclId=acl, RuleNumber=90, Egress=False)
                check_ipv6(session, guests)
            target = guests[1]
            interface = target['NetworkInterfaces'][0]['NetworkInterfaceId']
            old = target['ipv6']
            extra = ec2.assign_ipv6_addresses(NetworkInterfaceId=interface, Ipv6AddressCount=1)['AssignedIpv6Addresses'][0]
            failure('Ipv6AddressLimitExceeded', ec2.assign_ipv6_addresses, NetworkInterfaceId=interface, Ipv6AddressCount=1)
            wait_ipv6(session, target, [old, extra])
            reply = request(session, guests[0], '/probe?ip=' + extra)
            assert reply.get('correct'), (reply, request(session, target, '/addresses'))
            ec2.unassign_ipv6_addresses(NetworkInterfaceId=interface, Ipv6Addresses=[old])
            assert 'error' in request(session, guests[0], '/probe?ip=' + old)
            wait_ipv6(session, target, [extra])
            target['ipv6'] = extra
            check_ipv6(session, guests)
            ec2.stop_instances(InstanceIds=[target['InstanceId']], Force=True)
            assert 'error' in request(session, guests[0], '/probe?ip=' + extra)
            ec2.start_instances(InstanceIds=[target['InstanceId']])
            assert json.loads(wait_application(target['PublicIpAddress'], ec2, target['InstanceId']))['identity'] == target['identity']
            wait_ipv6(session, target, [target['ipv6']])
            check_ipv6(session, guests)
            process.kill(); process.wait(timeout=15); start(emulator, vm_tools)
            for guest in guests:
                assert json.loads(wait_application(guest['PublicIpAddress'], ec2, guest['InstanceId']))['identity'] == guest['identity']
                wait_ipv6(session, guest, [guest['ipv6']])
            check_ipv6(session, guests)
            check_pair(guests)
    finally:
        for guest in guests: ec2.terminate_instances(InstanceIds=[guest['InstanceId']], Force=True)
        ec2.delete_security_group(GroupId=group)
        for subnet in subnets: ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc['VpcId'])
    assert not list(database.with_suffix('.ec2').iterdir())
