from concurrent.futures import ThreadPoolExecutor
import ipaddress
import sqlite3

import pytest

from test_ec2_acls import client, failure
from test_ec2_ipv6 import start
from test_ec2_launch_data import stopped


@pytest.fixture
def ipv4_prefix_network(emulator):
    process, endpoint, database = start(emulator)
    api = client(endpoint)
    vpc = api.create_vpc(CidrBlock='10.95.0.0/16')['Vpc']
    subnet = api.create_subnet(VpcId=vpc['VpcId'], CidrBlock='10.95.0.0/24')['Subnet']
    return process, api, database, subnet['SubnetId']


def free(api, subnet):
    return api.describe_subnets(SubnetIds=[subnet])['Subnets'][0]['AvailableIpAddressCount']


def describe(api, identifier):
    return api.describe_network_interfaces(NetworkInterfaceIds=[identifier])['NetworkInterfaces'][0]


def test_ipv4_prefix_create_assign_unassign_capacity_and_restart(emulator, ipv4_prefix_network):
    process, api, _, sid = ipv4_prefix_network
    assert free(api, sid) == 251
    prefix = {'Ipv4Prefix': '10.95.0.64/28'}
    eni = api.create_network_interface(SubnetId=sid, Ipv4Prefixes=[prefix])['NetworkInterface']
    identifier = eni['NetworkInterfaceId']
    assert eni['Ipv4Prefixes'] == [prefix]
    assert free(api, sid) == 234
    result = api.assign_private_ip_addresses(NetworkInterfaceId=identifier, Ipv4PrefixCount=2)
    assert result['NetworkInterfaceId'] == identifier
    assigned = result['AssignedIpv4Prefixes']
    networks = [ipaddress.IPv4Network(p['Ipv4Prefix']) for p in assigned]
    assert len(set(networks)) == 2
    assert all(p.prefixlen == 28 and p.subnet_of(ipaddress.IPv4Network('10.95.0.0/24'))
               and str(p) != prefix['Ipv4Prefix'] for p in networks)
    assert free(api, sid) == 202
    current = describe(api, identifier)
    assert {p['Ipv4Prefix'] for p in current['Ipv4Prefixes']} == {
        prefix['Ipv4Prefix'], *(p['Ipv4Prefix'] for p in assigned)}
    process.kill()
    process.wait(timeout=10)
    start(emulator)
    assert describe(api, identifier) == current
    assert free(api, sid) == 202
    api.unassign_private_ip_addresses(NetworkInterfaceId=identifier, Ipv4Prefixes=[prefix['Ipv4Prefix']])
    assert free(api, sid) == 218
    assert prefix not in describe(api, identifier)['Ipv4Prefixes']
    replacement = api.create_network_interface(SubnetId=sid, Ipv4Prefixes=[prefix])['NetworkInterface']
    assert replacement['Ipv4Prefixes'] == [prefix]
    assert free(api, sid) == 201
    api.delete_network_interface(NetworkInterfaceId=replacement['NetworkInterfaceId'])
    assert free(api, sid) == 218
    assert api.assign_private_ip_addresses(NetworkInterfaceId=identifier,
        Ipv4Prefixes=[prefix['Ipv4Prefix']])['AssignedIpv4Prefixes'] == [prefix]
    api.delete_network_interface(NetworkInterfaceId=identifier)
    assert free(api, sid) == 251


def test_ipv4_prefix_address_conflicts_and_reassignment(ipv4_prefix_network):
    _, api, _, sid = ipv4_prefix_network
    prefix = '10.95.0.64/28'
    address = '10.95.0.70'
    owner = api.create_network_interface(SubnetId=sid)['NetworkInterface']['NetworkInterfaceId']
    other = api.create_network_interface(SubnetId=sid)['NetworkInterface']['NetworkInterfaceId']
    api.assign_private_ip_addresses(NetworkInterfaceId=owner, PrivateIpAddresses=[address])
    for identifier in [owner, other]:
        failure('InvalidIPAddress.InUse', api.assign_private_ip_addresses,
                NetworkInterfaceId=identifier, Ipv4Prefixes=[prefix], AllowReassignment=True)
    api.unassign_private_ip_addresses(NetworkInterfaceId=owner, PrivateIpAddresses=[address])
    api.assign_private_ip_addresses(NetworkInterfaceId=other, Ipv4Prefixes=[prefix])
    failure('InvalidIPAddress.InUse', api.create_network_interface,
            SubnetId=sid, Ipv4Prefixes=[{'Ipv4Prefix': prefix}])
    for identifier in [owner, other]:
        failure('InvalidIPAddress.InUse', api.assign_private_ip_addresses,
                NetworkInterfaceId=identifier, PrivateIpAddresses=[address], AllowReassignment=True)
    failure('InvalidIPAddress.InUse', api.create_network_interface, SubnetId=sid, PrivateIpAddress=address)
    assigned = api.assign_private_ip_addresses(NetworkInterfaceId=owner, SecondaryPrivateIpAddressCount=20)
    assert all(ipaddress.IPv4Address(a['PrivateIpAddress']) not in ipaddress.IPv4Network(prefix)
               for a in assigned['AssignedPrivateIpAddresses'])


def test_ipv4_prefix_reservations_do_not_double_count_capacity(ipv4_prefix_network):
    _, api, _, sid = ipv4_prefix_network
    pool = '10.95.0.64/27'
    reserved = api.create_subnet_cidr_reservation(
        SubnetId=sid, Cidr=pool, ReservationType='prefix')['SubnetCidrReservation']
    assert free(api, sid) == 219
    failure('InsufficientFreeAddressesInSubnet', api.create_network_interface,
            SubnetId=sid, Ipv4PrefixCount=3)
    assert api.describe_network_interfaces()['NetworkInterfaces'] == []
    assert free(api, sid) == 219
    eni = api.create_network_interface(SubnetId=sid, Ipv4PrefixCount=2)['NetworkInterface']
    identifier = eni['NetworkInterfaceId']
    prefixes = {p['Ipv4Prefix'] for p in eni['Ipv4Prefixes']}
    assert prefixes == {'10.95.0.64/28', '10.95.0.80/28'}
    assert free(api, sid) == 218
    failure('InsufficientFreeAddressesInSubnet', api.assign_private_ip_addresses,
            NetworkInterfaceId=identifier, Ipv4PrefixCount=1)
    api.unassign_private_ip_addresses(NetworkInterfaceId=identifier, Ipv4Prefixes=['10.95.0.64/28'])
    assert free(api, sid) == 218
    api.delete_subnet_cidr_reservation(SubnetCidrReservationId=reserved['SubnetCidrReservationId'])
    assert free(api, sid) == 234
    api.create_subnet_cidr_reservation(SubnetId=sid, Cidr='10.95.0.128/28', ReservationType='explicit')
    assert free(api, sid) == 234
    failure('InvalidParameterValue', api.assign_private_ip_addresses,
            NetworkInterfaceId=identifier, Ipv4Prefixes=['10.95.0.128/28'])
    api.assign_private_ip_addresses(NetworkInterfaceId=identifier, PrivateIpAddresses=['10.95.0.130'])
    assert free(api, sid) == 233


def test_ipv4_prefix_validation_and_failed_batches_are_atomic(ipv4_prefix_network):
    _, api, _, sid = ipv4_prefix_network
    eni = api.create_network_interface(SubnetId=sid)['NetworkInterface']
    identifier = eni['NetworkInterfaceId']
    prefix = '10.95.0.64/28'
    for invalid in ['10.95.0.64/27', '10.95.1.64/28', '10.95.0.0/28',
                    '10.95.0.240/28', '2001:db8::/28', 'invalid']:
        failure('InvalidParameterValue', api.assign_private_ip_addresses,
                NetworkInterfaceId=identifier, Ipv4Prefixes=[prefix, invalid])
        assert describe(api, identifier) == eni
        assert free(api, sid) == 250
    failure('InvalidParameterCombination', api.assign_private_ip_addresses,
            NetworkInterfaceId=identifier, Ipv4Prefixes=[prefix], Ipv4PrefixCount=1)
    for options in [dict(Ipv4PrefixCount=1), dict(SecondaryPrivateIpAddressCount=1),
                    dict(PrivateIpAddress='10.95.0.100'),
                    dict(PrivateIpAddresses=[{'PrivateIpAddress': '10.95.0.100', 'Primary': True}])]:
        failure('InvalidParameterCombination', api.create_network_interface,
                SubnetId=sid, Ipv4Prefixes=[{'Ipv4Prefix': prefix}], **options)
    failure('InvalidParameterValue', api.create_network_interface, SubnetId=sid,
            Ipv4Prefixes=[{'Ipv4Prefix': prefix}, {'Ipv4Prefix': 'invalid'}])
    assert api.describe_network_interfaces()['NetworkInterfaces'] == [eni]
    assert free(api, sid) == 250
    api.assign_private_ip_addresses(NetworkInterfaceId=identifier, Ipv4Prefixes=[prefix])
    before = describe(api, identifier)
    failure('InvalidParameterValue', api.unassign_private_ip_addresses,
            NetworkInterfaceId=identifier, Ipv4Prefixes=[prefix, '10.95.0.96/28'])
    assert describe(api, identifier) == before
    assert free(api, sid) == 234


def test_ipv4_prefix_storage_failure_rolls_back_addresses_and_capacity(ipv4_prefix_network):
    _, api, database, sid = ipv4_prefix_network
    eni = api.create_network_interface(SubnetId=sid)['NetworkInterface']
    identifier = eni['NetworkInterfaceId']
    prefix = '10.95.0.64/28'
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_prefix BEFORE UPDATE ON ec2_resources "
                   "WHEN NEW.kind='network-interface' BEGIN SELECT RAISE(ABORT,'prefix rollback'); END")
    failure('InternalError', api.assign_private_ip_addresses, NetworkInterfaceId=identifier,
            Ipv4Prefixes=[prefix], SecondaryPrivateIpAddressCount=1)
    assert describe(api, identifier) == eni
    assert free(api, sid) == 250
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_prefix')
    assigned = api.assign_private_ip_addresses(NetworkInterfaceId=identifier,
                                               Ipv4Prefixes=[prefix], SecondaryPrivateIpAddressCount=1)
    assert assigned['AssignedIpv4Prefixes'] == [{'Ipv4Prefix': prefix}]
    assert len(assigned['AssignedPrivateIpAddresses']) == 1
    assert free(api, sid) == 233
    api.unassign_private_ip_addresses(NetworkInterfaceId=identifier, Ipv4Prefixes=[prefix],
        PrivateIpAddresses=[p['PrivateIpAddress'] for p in assigned['AssignedPrivateIpAddresses']])
    current = describe(api, identifier)
    assert not current.get('Ipv4Prefixes')
    assert current['PrivateIpAddresses'] == eni['PrivateIpAddresses']
    assert free(api, sid) == 250


def test_ipv4_prefix_excluded_before_automatic_primary_and_secondary(ipv4_prefix_network):
    _, api, _, sid = ipv4_prefix_network
    api.create_subnet_cidr_reservation(SubnetId=sid, Cidr='10.95.0.0/28', ReservationType='explicit')
    first = {'Ipv4Prefix': '10.95.0.16/28'}
    eni = api.create_network_interface(SubnetId=sid, Ipv4Prefixes=[first], ClientToken='first')['NetworkInterface']
    assert eni['PrivateIpAddress'] == '10.95.0.32'
    assert api.create_network_interface(SubnetId=sid, Ipv4Prefixes=[first], ClientToken='first')['NetworkInterface'] == eni
    second = '10.95.0.48/28'
    result = api.assign_private_ip_addresses(NetworkInterfaceId=eni['NetworkInterfaceId'],
                                             Ipv4Prefixes=[second], SecondaryPrivateIpAddressCount=16)
    assert result['AssignedIpv4Prefixes'] == [{'Ipv4Prefix': second}]
    assert result['AssignedPrivateIpAddresses'][-1] == {'PrivateIpAddress': '10.95.0.64'}
    assert free(api, sid) == 251 - 32 - 17


def test_ipv4_prefix_metadata_and_resize(stopped):
    api, iid, database = stopped
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ec2_resources SET document=json_set(document,'$.ipv4PrefixSet',"
                   "json_array(json_object('ipv4Prefix','10.20.0.32/28'))) WHERE kind='network-interface'")
        db.execute("UPDATE ec2_resources SET document=json_set(document,'$.networkInterfaceSet[0].ipv4PrefixSet',"
                   "json_array(json_object('ipv4Prefix','10.20.0.32/28'))) WHERE kind='instance' AND id=?", (iid,))
    data = api.get_launch_template_data(InstanceId=iid)['LaunchTemplateData']
    assert data['NetworkInterfaces'][0]['Ipv4Prefixes'] == [{'Ipv4Prefix': '10.20.0.32/28'}]
    api.create_launch_template(LaunchTemplateName='delegated', LaunchTemplateData=data)
    version, = api.describe_launch_template_versions(LaunchTemplateName='delegated')['LaunchTemplateVersions']
    assert version['LaunchTemplateData'] == data
    failure('InvalidParameterValue', api.modify_instance_attribute, InstanceId=iid, InstanceType={'Value': 't2.medium'})
    failure('PrivateIpAddressLimitExceeded', api.modify_instance_attribute,
            InstanceId=iid, InstanceType={'Value': 't3.nano'})


def test_ipv4_prefix_concurrent_claims_and_request_identity(ipv4_prefix_network):
    _, api, _, sid = ipv4_prefix_network
    blocks = [{'Ipv4Prefix': '10.95.0.32/28'}, {'Ipv4Prefix': '10.95.0.64/28'}]

    def create(index):
        return api.create_network_interface(SubnetId=sid, ClientToken='prefix-retry',
            Ipv4Prefixes=blocks if index % 2 else blocks[::-1])['NetworkInterface']

    with ThreadPoolExecutor(max_workers=8) as workers:
        retries = list(workers.map(create, range(8)))
        assert all(eni == retries[0] for eni in retries)
        interfaces = list(workers.map(lambda _: api.create_network_interface(
            SubnetId=sid, Ipv4PrefixCount=1)['NetworkInterface'], range(8)))
    assert len({p['Ipv4Prefix'] for eni in [retries[0], *interfaces] for p in eni['Ipv4Prefixes']}) == 10
    assert free(api, sid) == 251 - 9 - 10 * 16
    failure('IdempotentParameterMismatch', api.create_network_interface, SubnetId=sid,
            ClientToken='prefix-retry', Ipv4Prefixes=blocks[:1])
