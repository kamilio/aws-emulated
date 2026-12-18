import ipaddress
import json
import sqlite3

import pytest

from test_ec2_acls import client, failure
from test_ec2_ipv6 import start, subnet_range, vpc
from test_ec2_launch_data import stopped


@pytest.fixture
def primary_network(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint)
    network = vpc(api)
    cidr = subnet_range(network)
    subnet = api.create_subnet(VpcId=network['VpcId'], CidrBlock='10.94.1.0/24',
                               Ipv6CidrBlock=str(cidr))['Subnet']['SubnetId']
    return process, api, subnet, cidr


@pytest.mark.parametrize('automatic', [False, True])
def test_create_primary_ipv6_persists_and_cannot_be_unassigned(emulator, primary_network, automatic):
    process, api, subnet, _ = primary_network
    if automatic:
        api.modify_subnet_attribute(SubnetId=subnet, AssignIpv6AddressOnCreation={'Value': True})
    interface = api.create_network_interface(
        SubnetId=subnet, EnablePrimaryIpv6=True,
        **({} if automatic else {'Ipv6AddressCount': 2}))['NetworkInterface']
    addresses = interface['Ipv6Addresses']
    assert len(addresses) == (1 if automatic else 2)
    assert addresses[0]['IsPrimaryIpv6'] is True
    assert sum(a.get('IsPrimaryIpv6', False) for a in addresses) == 1
    identifier = interface['NetworkInterfaceId']
    primary = addresses[0]['Ipv6Address']

    process.kill()
    process.wait(timeout=10)
    start(emulator)
    assert api.describe_network_interfaces(NetworkInterfaceIds=[identifier])['NetworkInterfaces'] == [interface]
    failure('InvalidParameterValue', api.unassign_ipv6_addresses,
            NetworkInterfaceId=identifier,
            Ipv6Addresses=[ipaddress.IPv6Address(primary).exploded.upper()])
    if not automatic:
        secondary = addresses[1]['Ipv6Address']
        failure('InvalidParameterValue', api.unassign_ipv6_addresses,
                NetworkInterfaceId=identifier, Ipv6Addresses=[secondary, primary])
        assert api.describe_network_interfaces(NetworkInterfaceIds=[identifier])['NetworkInterfaces'] == [interface]
        assert api.unassign_ipv6_addresses(NetworkInterfaceId=identifier, Ipv6Addresses=[secondary])['UnassignedIpv6Addresses'] == [secondary]
    api.delete_network_interface(NetworkInterfaceId=identifier)
    replacement = api.create_network_interface(
        SubnetId=subnet, Ipv6Addresses=[{'Ipv6Address': primary, 'IsPrimaryIpv6': True}])['NetworkInterface']
    assert replacement['Ipv6Addresses'] == [{'Ipv6Address': primary, 'IsPrimaryIpv6': True}]


def test_explicit_primary_ipv6_uses_requested_address(primary_network):
    _, api, subnet, cidr = primary_network
    first, primary = str(cidr.network_address + 20), str(cidr.network_address + 30)
    interface = api.create_network_interface(SubnetId=subnet, Ipv6Addresses=[
        {'Ipv6Address': first, 'IsPrimaryIpv6': False},
        {'Ipv6Address': ipaddress.IPv6Address(primary).exploded.upper(), 'IsPrimaryIpv6': True},
    ])['NetworkInterface']
    identifier = interface['NetworkInterfaceId']
    assert [a['Ipv6Address'] for a in interface['Ipv6Addresses']] == [first, primary]
    assert [a['Ipv6Address'] for a in interface['Ipv6Addresses'] if a.get('IsPrimaryIpv6')] == [primary]
    api.modify_network_interface_attribute(NetworkInterfaceId=identifier, EnablePrimaryIpv6=True)
    assert api.describe_network_interfaces(NetworkInterfaceIds=[identifier])['NetworkInterfaces'] == [interface]
    failure('InvalidParameterValue', api.modify_network_interface_attribute,
            NetworkInterfaceId=identifier, EnablePrimaryIpv6=False)
    assert api.describe_network_interfaces(NetworkInterfaceIds=[identifier])['NetworkInterfaces'] == [interface]


def test_enable_primary_ipv6_on_existing_interface(primary_network):
    _, api, subnet, _ = primary_network
    interface = api.create_network_interface(SubnetId=subnet, Ipv6AddressCount=2,
                                             EnablePrimaryIpv6=False)['NetworkInterface']
    identifier = interface['NetworkInterfaceId']
    addresses = interface['Ipv6Addresses']
    assert not any(a.get('IsPrimaryIpv6') for a in addresses)
    api.modify_network_interface_attribute(NetworkInterfaceId=identifier, EnablePrimaryIpv6=True)
    current = api.describe_network_interfaces(NetworkInterfaceIds=[identifier])['NetworkInterfaces'][0]
    assert [a['Ipv6Address'] for a in current['Ipv6Addresses']] == [a['Ipv6Address'] for a in addresses]
    assert [a['Ipv6Address'] for a in current['Ipv6Addresses'] if a.get('IsPrimaryIpv6')] == [addresses[0]['Ipv6Address']]
    assigned = api.assign_ipv6_addresses(NetworkInterfaceId=identifier, Ipv6AddressCount=1)
    assert len(assigned['AssignedIpv6Addresses']) == 1
    current = api.describe_network_interfaces(NetworkInterfaceIds=[identifier])['NetworkInterfaces'][0]
    assert [a['Ipv6Address'] for a in current['Ipv6Addresses'] if a.get('IsPrimaryIpv6')] == [addresses[0]['Ipv6Address']]


def test_invalid_primary_ipv6_requests_leave_interface_and_subnet_unchanged(primary_network):
    _, api, subnet, cidr = primary_network
    before = api.describe_subnets(SubnetIds=[subnet])['Subnets'][0]
    addresses = [str(cidr.network_address + offset) for offset in [20, 30]]
    for options in [
        {'EnablePrimaryIpv6': True, 'Ipv6AddressCount': 0},
        {'Ipv6Addresses': [{'Ipv6Address': address, 'IsPrimaryIpv6': True} for address in addresses]},
        {'EnablePrimaryIpv6': False, 'Ipv6Addresses': [{'Ipv6Address': addresses[0], 'IsPrimaryIpv6': True}]},
    ]:
        failure('InvalidParameterValue', api.create_network_interface, SubnetId=subnet, **options)
        assert api.describe_subnets(SubnetIds=[subnet])['Subnets'] == [before]
        assert api.describe_network_interfaces(Filters=[{'Name': 'subnet-id', 'Values': [subnet]}])['NetworkInterfaces'] == []
    interface = api.create_network_interface(SubnetId=subnet)['NetworkInterface']
    identifier = interface['NetworkInterfaceId']
    failure('InvalidParameterValue', api.modify_network_interface_attribute,
            NetworkInterfaceId=identifier, EnablePrimaryIpv6=True)
    assert api.describe_network_interfaces(NetworkInterfaceIds=[identifier])['NetworkInterfaces'] == [interface]


def test_primary_ipv6_launch_data_preserves_explicit_selection(stopped, emulator):
    api, identifier, database = stopped
    addresses = [
        {'ipv6Address': '2001:db8::10', 'isPrimaryIpv6': False},
        {'ipv6Address': '2001:db8::20', 'isPrimaryIpv6': True},
    ]
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ec2_resources SET document=json_set(document, '$.ipv6AddressesSet', json(?)) "
                   "WHERE kind='network-interface' AND id='eni-0123456789abcdef0'",
                   (json.dumps(addresses),))
    data = api.get_launch_template_data(InstanceId=identifier)['LaunchTemplateData']
    assert data['NetworkInterfaces'][0]['Ipv6Addresses'] == [
        {'Ipv6Address': '2001:db8::10', 'IsPrimaryIpv6': False},
        {'Ipv6Address': '2001:db8::20', 'IsPrimaryIpv6': True},
    ]
    interface = data['NetworkInterfaces'][0]
    assert interface['PrimaryIpv6'] is True
    # The request model only accepts PrimaryIpv6 on the interface. Put the selected GUA first.
    request = {**data, 'NetworkInterfaces': [{**interface, 'Ipv6Addresses': [
        {'Ipv6Address': '2001:db8::20'}, {'Ipv6Address': '2001:db8::10'}]}]}
    api.create_launch_template(LaunchTemplateName='primary-ipv6', LaunchTemplateData=request)
    emulator.stop()
    emulator()
    assert api.get_launch_template_data(InstanceId=identifier)['LaunchTemplateData'] == data
    version, = api.describe_launch_template_versions(LaunchTemplateName='primary-ipv6')['LaunchTemplateVersions']
    assert version['LaunchTemplateData'] == request
