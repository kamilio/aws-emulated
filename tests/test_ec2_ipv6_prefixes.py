from concurrent.futures import ThreadPoolExecutor
import ipaddress
import json
import sqlite3

import pytest

from test_ec2_acls import client, failure
from test_ec2_ipv6 import ranges, start, subnet_range, vpc
from test_ec2_launch_data import stopped


@pytest.fixture
def prefix_network(emulator):
    process, endpoint, database = start(emulator)
    api = client(endpoint)
    network = vpc(api)
    cidr = subnet_range(network)
    subnet = api.create_subnet(VpcId=network['VpcId'], CidrBlock='10.94.1.0/24',
                               Ipv6CidrBlock=str(cidr))['Subnet']
    return process, api, database, subnet, cidr


def test_ipv6_prefix_create_assign_unassign_and_restart(emulator, prefix_network):
    process, api, _, subnet, cidr = prefix_network
    explicit = ipaddress.IPv6Network((int(cidr.network_address) + (9 << 48), 80))
    expanded = explicit.network_address.exploded.upper() + '/80'
    interface = api.create_network_interface(
        SubnetId=subnet['SubnetId'], Ipv6Prefixes=[{'Ipv6Prefix': expanded}])['NetworkInterface']
    identifier = interface['NetworkInterfaceId']
    assert interface['Ipv6Prefixes'] == [{'Ipv6Prefix': str(explicit)}]
    assigned = api.assign_ipv6_addresses(NetworkInterfaceId=identifier, Ipv6PrefixCount=2)
    prefixes = assigned['AssignedIpv6Prefixes']
    assert len(set(prefixes)) == 2
    assert str(explicit) not in prefixes
    assert all(ipaddress.IPv6Network(p).prefixlen == 80 and
               ipaddress.IPv6Network(p).subnet_of(cidr) for p in prefixes)
    current = api.describe_network_interfaces(NetworkInterfaceIds=[identifier])['NetworkInterfaces'][0]
    assert {p['Ipv6Prefix'] for p in current['Ipv6Prefixes']} == {str(explicit), *prefixes}
    failure('DependencyViolation', api.disassociate_subnet_cidr_block,
            AssociationId=ranges(subnet)[0]['AssociationId'])
    process.kill()
    process.wait(timeout=10)
    start(emulator)
    assert api.describe_network_interfaces(NetworkInterfaceIds=[identifier])['NetworkInterfaces'] == [current]
    removed = api.unassign_ipv6_addresses(NetworkInterfaceId=identifier, Ipv6Prefixes=[expanded])
    assert removed['UnassignedIpv6Prefixes'] == [str(explicit)]
    replacement = api.create_network_interface(
        SubnetId=subnet['SubnetId'], Ipv6Prefixes=[{'Ipv6Prefix': str(explicit)}])['NetworkInterface']
    assert replacement['Ipv6Prefixes'] == [{'Ipv6Prefix': str(explicit)}]
    api.delete_network_interface(NetworkInterfaceId=replacement['NetworkInterfaceId'])
    assert api.assign_ipv6_addresses(NetworkInterfaceId=identifier,
                                     Ipv6Prefixes=[str(explicit)])['AssignedIpv6Prefixes'] == [str(explicit)]


def test_ipv6_prefixes_conflict_with_addresses_and_other_interfaces(prefix_network):
    _, api, _, subnet, cidr = prefix_network
    sid = subnet['SubnetId']
    prefix = ipaddress.IPv6Network((int(cidr.network_address) + (3 << 48), 80))
    address = str(prefix.network_address + 20)
    owner = api.create_network_interface(SubnetId=sid, Ipv6Addresses=[{'Ipv6Address': address}])['NetworkInterface']
    other = api.create_network_interface(SubnetId=sid)['NetworkInterface']['NetworkInterfaceId']
    for target in [owner['NetworkInterfaceId'], other]:
        failure('InvalidIPAddress.InUse', api.assign_ipv6_addresses,
                NetworkInterfaceId=target, Ipv6Prefixes=[str(prefix)])
    api.unassign_ipv6_addresses(NetworkInterfaceId=owner['NetworkInterfaceId'], Ipv6Addresses=[address])
    api.assign_ipv6_addresses(NetworkInterfaceId=other, Ipv6Prefixes=[str(prefix)])
    failure('InvalidIPAddress.InUse', api.create_network_interface, SubnetId=sid,
            Ipv6Prefixes=[{'Ipv6Prefix': str(prefix)}])
    for target in [owner['NetworkInterfaceId'], other]:
        failure('InvalidIPAddress.InUse', api.assign_ipv6_addresses,
                NetworkInterfaceId=target, Ipv6Addresses=[address])
    failure('InvalidIPAddress.InUse', api.create_network_interface, SubnetId=sid,
            Ipv6Addresses=[{'Ipv6Address': address}])
    failure('InvalidParameterCombination', api.create_network_interface,
            SubnetId=sid, Ipv6PrefixCount=2, Ipv6AddressCount=2)
    automatic = api.create_network_interface(SubnetId=sid, Ipv6PrefixCount=2)['NetworkInterface']
    eni = automatic['NetworkInterfaceId']
    api.assign_ipv6_addresses(NetworkInterfaceId=eni, Ipv6AddressCount=2)
    automatic = api.describe_network_interfaces(NetworkInterfaceIds=[eni])['NetworkInterfaces'][0]
    delegated = [ipaddress.IPv6Network(p['Ipv6Prefix']) for p in automatic['Ipv6Prefixes']]
    assert len(delegated) == 2 and all(p != prefix for p in delegated)
    assert all(ipaddress.IPv6Address(a['Ipv6Address']) not in p
               for a in automatic['Ipv6Addresses'] for p in [prefix, *delegated])


def test_ipv6_prefix_reservations_select_delegated_space(prefix_network):
    _, api, _, subnet, cidr = prefix_network
    sid = subnet['SubnetId']
    reserved = ipaddress.IPv6Network((int(cidr.network_address) + (12 << 48), 80))
    api.create_subnet_cidr_reservation(SubnetId=sid, Cidr=str(reserved), ReservationType='prefix')
    failure('InvalidParameterCombination', api.create_network_interface,
            SubnetId=sid, Ipv6PrefixCount=1, Ipv6AddressCount=1)
    interface = api.create_network_interface(SubnetId=sid, Ipv6PrefixCount=1)['NetworkInterface']
    eni = interface['NetworkInterfaceId']
    api.assign_ipv6_addresses(NetworkInterfaceId=eni, Ipv6AddressCount=1)
    interface = api.describe_network_interfaces(NetworkInterfaceIds=[eni])['NetworkInterfaces'][0]
    assert interface['Ipv6Prefixes'] == [{'Ipv6Prefix': str(reserved)}]
    assert ipaddress.IPv6Address(interface['Ipv6Addresses'][0]['Ipv6Address']) not in reserved
    failure('InvalidParameterValue', api.assign_ipv6_addresses,
            NetworkInterfaceId=interface['NetworkInterfaceId'],
            Ipv6Addresses=[str(reserved.network_address + 10)])
    explicit = ipaddress.IPv6Network((int(cidr.network_address) + (15 << 48), 80))
    api.create_subnet_cidr_reservation(SubnetId=sid, Cidr=str(explicit), ReservationType='explicit')
    failure('InvalidParameterValue', api.assign_ipv6_addresses,
            NetworkInterfaceId=interface['NetworkInterfaceId'], Ipv6Prefixes=[str(explicit)])


def test_ipv6_prefix_validation_and_failed_batches_are_atomic(prefix_network):
    _, api, database, subnet, cidr = prefix_network
    sid = subnet['SubnetId']
    prefix = str(ipaddress.IPv6Network((int(cidr.network_address) + (6 << 48), 80)))
    interface = api.create_network_interface(SubnetId=sid)['NetworkInterface']
    identifier = interface['NetworkInterfaceId']
    for invalid in [str(cidr), '2001:db8:ffff:ffff:1::/80', '10.0.0.0/80', 'invalid']:
        failure('InvalidParameterValue', api.assign_ipv6_addresses,
                NetworkInterfaceId=identifier, Ipv6Prefixes=[prefix, invalid])
        assert api.describe_network_interfaces(NetworkInterfaceIds=[identifier])['NetworkInterfaces'] == [interface]
    failure('InvalidParameterCombination', api.assign_ipv6_addresses,
            NetworkInterfaceId=identifier, Ipv6Prefixes=[prefix], Ipv6PrefixCount=1)
    failure('InvalidParameterCombination', api.create_network_interface,
            SubnetId=sid, Ipv6Prefixes=[{'Ipv6Prefix': prefix}], Ipv6PrefixCount=1)
    before = api.describe_subnets(SubnetIds=[sid])['Subnets'][0]
    failure('InvalidParameterValue', api.create_network_interface, SubnetId=sid,
            Ipv6Prefixes=[{'Ipv6Prefix': prefix}, {'Ipv6Prefix': str(cidr)}])
    assert api.describe_subnets(SubnetIds=[sid])['Subnets'] == [before]
    assert api.describe_network_interfaces()['NetworkInterfaces'] == [interface]
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_prefix BEFORE UPDATE ON ec2_resources WHEN NEW.kind='network-interface' BEGIN SELECT RAISE(ABORT,'prefix rollback'); END")
    failure('InternalError', api.assign_ipv6_addresses, NetworkInterfaceId=identifier,
            Ipv6Prefixes=[prefix], Ipv6AddressCount=1)
    assert api.describe_network_interfaces(NetworkInterfaceIds=[identifier])['NetworkInterfaces'] == [interface]
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_prefix')
    assert api.assign_ipv6_addresses(NetworkInterfaceId=identifier,
                                     Ipv6Prefixes=[prefix])['AssignedIpv6Prefixes'] == [prefix]


def test_reserved_pool_exhaustion_and_mixed_assignment_rollback(prefix_network):
    _, api, _, subnet, cidr = prefix_network
    sid = subnet['SubnetId']
    pool = ipaddress.IPv6Network((int(cidr.network_address) + (10 << 48), 79))
    api.create_subnet_cidr_reservation(SubnetId=sid, Cidr=str(pool), ReservationType='prefix')
    eni = api.create_network_interface(SubnetId=sid)['NetworkInterface']['NetworkInterfaceId']
    failure('InsufficientFreeAddressesInSubnet', api.assign_ipv6_addresses,
            NetworkInterfaceId=eni, Ipv6PrefixCount=3)
    failure('InvalidParameterValue', api.assign_ipv6_addresses, NetworkInterfaceId=eni,
            Ipv6PrefixCount=1, Ipv6Addresses=['::1'])
    assigned = api.assign_ipv6_addresses(NetworkInterfaceId=eni, Ipv6PrefixCount=2, Ipv6AddressCount=1)
    assert set(assigned['AssignedIpv6Prefixes']) == {str(p) for p in pool.subnets()}
    assert len(assigned['AssignedIpv6Addresses']) == 1
    removed = api.unassign_ipv6_addresses(NetworkInterfaceId=eni, Ipv6Prefixes=assigned['AssignedIpv6Prefixes'],
                                         Ipv6Addresses=assigned['AssignedIpv6Addresses'])
    assert sorted(removed['UnassignedIpv6Prefixes']) == sorted(assigned['AssignedIpv6Prefixes'])
    assert removed['UnassignedIpv6Addresses'] == assigned['AssignedIpv6Addresses']


def test_prefix_launch_metadata_and_non_nitro_resize(stopped):
    api, iid, database = stopped
    prefix = '2001:db8:0:0:4::/80'
    with sqlite3.connect(database) as db:
        delegated = json.dumps([{'ipv6Prefix': prefix}])
        db.execute("UPDATE ec2_resources SET document=json_set(document,'$.ipv6PrefixSet',json(?)) "
                   "WHERE kind='network-interface'", (delegated,))
        db.execute("UPDATE ec2_resources SET document=json_set(document,'$.networkInterfaceSet[0].ipv6PrefixSet',json(?)) "
                   "WHERE kind='instance' AND id=?", (delegated, iid))
    data = api.get_launch_template_data(InstanceId=iid)['LaunchTemplateData']
    assert data['NetworkInterfaces'][0]['Ipv6Prefixes'] == [{'Ipv6Prefix': prefix}]
    api.create_launch_template(LaunchTemplateName='delegated', LaunchTemplateData=data)
    version, = api.describe_launch_template_versions(LaunchTemplateName='delegated')['LaunchTemplateVersions']
    assert version['LaunchTemplateData'] == data
    failure('InvalidParameterValue', api.modify_instance_attribute,
            InstanceId=iid, InstanceType={'Value': 't2.medium'})


def test_concurrent_prefix_allocation_jumps_reserved_half_and_replays(prefix_network):
    _, api, _, subnet, cidr = prefix_network
    sid = subnet['SubnetId']
    lower, upper = cidr.subnets()
    api.create_subnet_cidr_reservation(SubnetId=sid, Cidr=str(lower), ReservationType='explicit')

    def create(index):
        return api.create_network_interface(SubnetId=sid, ClientToken=f'prefix-{index}',
                                            Ipv6PrefixCount=2)['NetworkInterface']

    with ThreadPoolExecutor(max_workers=8) as workers:
        interfaces = list(workers.map(create, range(8)))
    prefixes = [ipaddress.IPv6Network(p['Ipv6Prefix']) for eni in interfaces for p in eni['Ipv6Prefixes']]
    assert len(set(prefixes)) == 16
    assert all(p.subnet_of(upper) for p in prefixes)
    assert create(0) == interfaces[0]
    assert len(api.describe_network_interfaces()['NetworkInterfaces']) == 8
    failure('IdempotentParameterMismatch', api.create_network_interface, SubnetId=sid,
            Ipv6PrefixCount=1, ClientToken='prefix-0')
