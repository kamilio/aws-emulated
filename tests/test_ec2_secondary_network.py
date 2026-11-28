import json
import os

from botocore.exceptions import ClientError
from pathlib import Path

import pytest
import requests
from test_instances import AMI, ec2_client, vm_tools, wait_application
from test_ec2_network import start, request


def addresses(session, guest, sync=False):
    return request(session, guest, '/addresses' + ('?sync=1' if sync else ''))


def probe(session, source, destination, protocol='tcp', allowed=True, source_ip=None):
    path = '/probe?ip=' + destination + '&transport=' + protocol
    if source_ip:
        path += '&source=' + source_ip
    reply = request(session, source, path)
    assert ('error' not in reply) == allowed, reply
    if allowed:
        assert reply['correct'], reply
        if protocol != 'icmp':
            assert reply['source'] == (source_ip or source['PrivateIpAddress']), reply
        if protocol == 'tcp':
            assert reply['destination'] == destination, reply
    return reply


@pytest.mark.parametrize('same_subnet', [False, True], ids=['across-subnets', 'same-subnet'])
def test_secondary_addresses_route_live_enforce_policy_and_survive_restart(emulator, vm_tools, same_subnet):
    process, endpoint, database = start(emulator, vm_tools)
    ec2 = ec2_client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.96.0.0/16')['Vpc']['VpcId']
    group = ec2.create_security_group(VpcId=vpc, GroupName='secondary', Description='Secondary private traffic')['GroupId']
    permission = {'IpProtocol':'-1', 'UserIdGroupPairs':[{'GroupId':group}]}
    ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[permission, {'IpProtocol':'tcp', 'FromPort':8080, 'ToPort':8080, 'IpRanges':[{'CidrIp':'127.0.0.0/8'}]}])
    subnets, guests = [], []
    try:
        for n in range(1 if same_subnet else 2):
            subnet = ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.96.{n}.0/24')['Subnet']['SubnetId']
            subnets.append(subnet)
            ec2.modify_subnet_attribute(SubnetId=subnet, MapPublicIpOnLaunch={'Value':True})
        for n in range(2):
            guest = ec2.run_instances(ImageId=AMI, InstanceType='t3.micro', MinCount=1, MaxCount=1,
                SubnetId=subnets[0 if same_subnet else n], SecurityGroupIds=[group],
                UserData=Path('tests/terraform/ec2-network/user-data.sh').read_text())['Instances'][0]
            guest['secondary'] = f'10.96.{0 if same_subnet else n}.{99+n}'
            guests.append(guest)
        with requests.Session() as session:
            session.trust_env = False
            for guest in guests:
                guest['identity'] = json.loads(wait_application(guest['PublicIpAddress'], ec2, guest['InstanceId']))['identity']
                info = addresses(session, guest)
                assert info['assigned'] == [guest['PrivateIpAddress']]
                assert info['primary'] == guest['PrivateIpAddress']
                guest['eni'] = info['interface']
                # Configuring an address inside Linux alone must not authorize it.
                request(session, guest, '/addresses?add=' + guest['secondary'])
            source, target = guests
            probe(session, source, target['PrivateIpAddress'], source_ip=source['secondary'], allowed=False)
            probe(session, source, target['secondary'], allowed=False)
            for guest in guests:
                ec2.assign_private_ip_addresses(NetworkInterfaceId=guest['eni'], PrivateIpAddresses=[guest['secondary']])
                assert addresses(session, guest)['assigned'] == [guest['PrivateIpAddress'], guest['secondary']]
            for source, target in [guests, guests[::-1]]:
                for protocol in ['tcp', 'udp', 'icmp']:
                    probe(session, source, target['secondary'], protocol, source_ip=source['secondary'])
                probe(session, source, target['secondary'])
            source, target = guests
            ec2.unassign_private_ip_addresses(NetworkInterfaceId=source['eni'], PrivateIpAddresses=[source['secondary']])
            assert addresses(session, source)['assigned'] == [source['PrivateIpAddress']]
            probe(session, source, target['secondary'], source_ip=source['secondary'], allowed=False)
            probe(session, target, source['secondary'], allowed=False)
            ec2.assign_private_ip_addresses(NetworkInterfaceId=source['eni'], PrivateIpAddresses=[source['secondary']])
            probe(session, source, target['secondary'], source_ip=source['secondary'])
            ec2.revoke_security_group_ingress(GroupId=group, IpPermissions=[permission])
            probe(session, source, target['secondary'], source_ip=source['secondary'], allowed=False)
            ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[permission])
            if not same_subnet:
                acl = ec2.describe_network_acls(Filters=[{'Name':'association.subnet-id', 'Values':[target['SubnetId']]}])['NetworkAcls'][0]['NetworkAclId']
                ec2.create_network_acl_entry(NetworkAclId=acl, RuleNumber=5, Protocol='-1', RuleAction='deny', Egress=False, CidrBlock=source['secondary']+'/32')
                probe(session, source, target['secondary'], source_ip=source['secondary'], allowed=False)
                probe(session, source, target['secondary'])
                ec2.delete_network_acl_entry(NetworkAclId=acl, RuleNumber=5, Egress=False)
            process.kill(); process.wait(timeout=15); start(emulator, vm_tools)
            for guest in guests:
                assert json.loads(wait_application(guest['PublicIpAddress'], ec2, guest['InstanceId']))['identity'] == guest['identity']
                assert addresses(session, guest, sync=True)['assigned'] == [guest['PrivateIpAddress'], guest['secondary']]
            for source, target in [guests, guests[::-1]]:
                probe(session, source, target['secondary'], source_ip=source['secondary'])
    finally:
        for guest in guests:
            ec2.terminate_instances(InstanceIds=[guest['InstanceId']], Force=True)
        ec2.delete_security_group(GroupId=group)
        for subnet in subnets:
            ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
    assert not list(database.with_suffix('.ec2').iterdir())


@pytest.mark.parametrize('kind', ['separate-primary', 'automatic-primary', 'primary-in-list', 'count'])
def test_primary_and_secondary_interface_specifications(emulator, kind):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    ec2 = ec2_client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.96.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.96.0.0/24')['Subnet']['SubnetId']
    secondary = {'PrivateIpAddress':'10.96.0.99', 'Primary':False}
    options = {
        'separate-primary': {'PrivateIpAddress':'10.96.0.10', 'PrivateIpAddresses':[secondary]},
        'automatic-primary': {'PrivateIpAddresses':[secondary]},
        'primary-in-list': {'PrivateIpAddresses':[secondary, {'PrivateIpAddress':'10.96.0.10', 'Primary':True}]},
        'count': {'PrivateIpAddress':'10.96.0.10', 'SecondaryPrivateIpAddressCount':1},
    }[kind]
    interface = ec2.create_network_interface(SubnetId=subnet, **options)['NetworkInterface']
    addresses = interface['PrivateIpAddresses']
    assert len(addresses) == 2 and addresses[0]['Primary'] and not addresses[1]['Primary']
    assert interface['PrivateIpAddress'] == addresses[0]['PrivateIpAddress']
    if kind != 'automatic-primary':
        assert interface['PrivateIpAddress'] == '10.96.0.10'
    if kind != 'count':
        assert addresses[1]['PrivateIpAddress'] == '10.96.0.99'
    available = ec2.describe_subnets(SubnetIds=[subnet])['Subnets'][0]['AvailableIpAddressCount']
    for invalid in [
        {'PrivateIpAddress':'10.96.0.20', 'PrivateIpAddresses':[{'PrivateIpAddress':'10.96.0.21', 'Primary':True}]},
        {'PrivateIpAddress':'10.96.0.20', 'PrivateIpAddresses':[{'PrivateIpAddress':'10.96.0.20', 'Primary':False}]},
        {'PrivateIpAddresses':[{'PrivateIpAddress':'10.96.0.21', 'Primary':False}], 'SecondaryPrivateIpAddressCount':1},
    ]:
        with pytest.raises(ClientError):
            ec2.create_network_interface(SubnetId=subnet, **invalid)
    assert len(ec2.describe_network_interfaces()['NetworkInterfaces']) == 1
    assert ec2.describe_subnets(SubnetIds=[subnet])['Subnets'][0]['AvailableIpAddressCount'] == available
    ec2.delete_network_interface(NetworkInterfaceId=interface['NetworkInterfaceId'])
    ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=vpc)
