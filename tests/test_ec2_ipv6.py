import concurrent.futures
import ipaddress
import os
import sqlite3

import pytest
from test_ec2_acls import client, failure


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))


def vpc(api, cidr='10.94.0.0/16', **kwargs):
    return api.create_vpc(CidrBlock=cidr, AmazonProvidedIpv6CidrBlock=True, **kwargs)['Vpc']


def ranges(resource):
    return resource.get('Ipv6CidrBlockAssociationSet', [])


def subnet_range(vpc, index=0):
    block = ipaddress.IPv6Network(ranges(vpc)[0]['Ipv6CidrBlock'])
    return ipaddress.IPv6Network((int(block.network_address) + (index << 64), 64))


def describe(api, vid):
    return api.describe_vpcs(VpcIds=[vid])['Vpcs'][0]


@pytest.mark.parametrize('host_bits', [0, 0xABCD])
def test_canonical_ipv6_subnets_routes_filters_and_restart(emulator, host_bits):
    process, endpoint, _ = start(emulator)
    api = client(endpoint)
    network = vpc(api); vid = network['VpcId']
    block, = ranges(network)
    assert ipaddress.IPv6Network(block['Ipv6CidrBlock']).prefixlen == 56
    assert block['Ipv6Pool'] == 'Amazon' and block['NetworkBorderGroup'] == 'us-east-1'
    assert block['Ipv6CidrBlockState']['State'] == 'associated'
    subnet_net = subnet_range(network)
    expanded = (subnet_net.network_address + host_bits).exploded.upper() + '/64'
    subnet = api.create_subnet(VpcId=vid, CidrBlock='10.94.1.0/24', Ipv6CidrBlock=expanded)['Subnet']
    assert ranges(subnet)[0]['Ipv6CidrBlock'] == str(subnet_net)
    assert ranges(subnet)[0]['Ipv6CidrBlockState'] == {'State': 'associated'}
    for field, value in [('ipv6-cidr-block', str(subnet_net)), ('association-id', ranges(subnet)[0]['AssociationId']), ('state', 'associated')]:
        found = api.describe_subnets(Filters=[{'Name': 'ipv6-cidr-block-association.' + field, 'Values': [value]}])['Subnets']
        assert [s['SubnetId'] for s in found] == [subnet['SubnetId']]
    assert [v['VpcId'] for v in api.describe_vpcs(Filters=[{'Name': 'ipv6-cidr-block-association.ipv6-cidr-block', 'Values': [block['Ipv6CidrBlock']]}])['Vpcs']] == [vid]
    table = api.create_route_table(VpcId=vid)['RouteTable']
    tables = api.describe_route_tables(Filters=[{'Name': 'vpc-id', 'Values': [vid]}])['RouteTables']
    assert len(tables) == 2
    for table in tables:
        local, = [r for r in table['Routes'] if 'DestinationIpv6CidrBlock' in r]
        assert local == dict(DestinationIpv6CidrBlock=block['Ipv6CidrBlock'], GatewayId='local', State='active', Origin='CreateRouteTable')
    process.kill(); process.wait(timeout=10); start(emulator)
    assert describe(api, vid) == network
    assert api.describe_subnets(SubnetIds=[subnet['SubnetId']])['Subnets'] == [subnet]
    failure('DependencyViolation', api.disassociate_vpc_cidr_block, AssociationId=block['AssociationId'])
    result = api.disassociate_subnet_cidr_block(AssociationId=ranges(subnet)[0]['AssociationId'])
    assert result['SubnetId'] == subnet['SubnetId'] and result['Ipv6CidrBlockAssociation']['Ipv6CidrBlockState']['State'] == 'disassociated'
    result = api.disassociate_vpc_cidr_block(AssociationId=block['AssociationId'])
    assert result['VpcId'] == vid and result['Ipv6CidrBlockAssociation']['Ipv6CidrBlockState']['State'] == 'disassociated'
    assert ranges(describe(api, vid)) == []
    for table in api.describe_route_tables(Filters=[{'Name': 'vpc-id', 'Values': [vid]}])['RouteTables']:
        assert not any('DestinationIpv6CidrBlock' in r for r in table['Routes'])


def test_ipv6_association_defaults_preserve_custom_rules_and_rollback(emulator):
    _, endpoint, database = start(emulator)
    api = client(endpoint)
    network = api.create_vpc(CidrBlock='10.94.0.0/16')['Vpc']; vid = network['VpcId']
    untouched = api.create_security_group(VpcId=vid, GroupName='untouched', Description='Default egress')['GroupId']
    customized = api.create_security_group(VpcId=vid, GroupName='customized', Description='Custom egress')['GroupId']
    api.revoke_security_group_egress(GroupId=customized, IpPermissions=[{'IpProtocol': '-1', 'IpRanges': [{'CidrIp': '0.0.0.0/0'}]}])
    table = api.create_route_table(VpcId=vid)['RouteTable']['RouteTableId']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_ipv6_route BEFORE UPDATE ON ec2_resources WHEN NEW.kind='route-table' AND NEW.id=? BEGIN SELECT RAISE(ABORT,'injected route write failure'); END".replace('?', "'" + table + "'"))
    failure('InternalError', api.associate_vpc_cidr_block, VpcId=vid, AmazonProvidedIpv6CidrBlock=True)
    assert not ranges(describe(api, vid))
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_ipv6_route')
    associated = api.associate_vpc_cidr_block(VpcId=vid, AmazonProvidedIpv6CidrBlock=True)['Ipv6CidrBlockAssociation']
    groups = {g['GroupId']: g for g in api.describe_security_groups(Filters=[{'Name': 'vpc-id', 'Values': [vid]}])['SecurityGroups']}
    assert groups[customized]['IpPermissionsEgress'] == []
    assert groups[untouched]['IpPermissionsEgress'][0]['Ipv6Ranges'] == [{'CidrIpv6': '::/0'}]
    new = api.create_security_group(VpcId=vid, GroupName='new', Description='New IPv6 group')['GroupId']
    assert api.describe_security_groups(GroupIds=[new])['SecurityGroups'][0]['IpPermissionsEgress'][0]['Ipv6Ranges'] == [{'CidrIpv6': '::/0'}]
    acl, = api.describe_network_acls(Filters=[{'Name': 'vpc-id', 'Values': [vid]}])['NetworkAcls']
    assert len([r for r in acl['Entries'] if r.get('Ipv6CidrBlock') == '::/0' and r['RuleAction'] == 'allow']) == 2
    # Further associations must neither duplicate default rules nor change custom policy.
    api.associate_vpc_cidr_block(VpcId=vid, AmazonProvidedIpv6CidrBlock=True)
    assert len(api.describe_security_groups(GroupIds=[new])['SecurityGroups'][0]['IpPermissionsEgress'][0]['Ipv6Ranges']) == 1
    assert len(ranges(describe(api, vid))) == 2
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, account='999999999999')]:
        failure('InvalidVpcCidrBlockAssociationID.NotFound', other.disassociate_vpc_cidr_block, AssociationId=associated['AssociationId'])
    failure('InvalidParameterValue', api.associate_vpc_cidr_block, VpcId=vid, AmazonProvidedIpv6CidrBlock=True, Ipv6CidrBlockNetworkBorderGroup='eu-west-1')
    assert len(ranges(describe(api, vid))) == 2


def test_ipv6_subnet_validation_concurrent_claims_and_address_lifecycle(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint)
    network = vpc(api); vid = network['VpcId']; cidr = subnet_range(network)
    subnet = api.create_subnet(VpcId=vid, CidrBlock='10.94.1.0/24', Ipv6CidrBlock=str(cidr))['Subnet']
    sid = subnet['SubnetId']
    failure('InvalidSubnet.Conflict', api.create_subnet, VpcId=vid, CidrBlock='10.94.2.0/24', Ipv6CidrBlock=str(cidr))
    failure('InvalidSubnet.Range', api.create_subnet, VpcId=vid, CidrBlock='10.94.2.0/24', Ipv6CidrBlock='2001:db8:ffff:ffff::/64')
    failure('InvalidParameterValue', api.create_subnet, VpcId=vid, CidrBlock='10.94.2.0/24', Ipv6CidrBlock=str(cidr).replace('/64', '/65'))
    failure('SubnetCidrLimitExceeded', api.associate_subnet_cidr_block, SubnetId=sid, Ipv6CidrBlock=str(subnet_range(network, 1)))
    api.modify_subnet_attribute(SubnetId=sid, AssignIpv6AddressOnCreation={'Value': True})
    automatic = api.create_network_interface(SubnetId=sid)['NetworkInterface']
    assert len(automatic['Ipv6Addresses']) == 1
    assert automatic['Ipv6Addresses'][0]['Ipv6Address'] == str(cidr.network_address + 4)
    suppressed = api.create_network_interface(SubnetId=sid, Ipv6AddressCount=0)['NetworkInterface']
    assert suppressed['Ipv6Addresses'] == []
    def allocate(_):
        return api.create_network_interface(SubnetId=sid, Ipv6AddressCount=2)['NetworkInterface']
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        interfaces = list(pool.map(allocate, range(8)))
    addresses = [a['Ipv6Address'] for i in [automatic, *interfaces] for a in i['Ipv6Addresses']]
    assert len(addresses) == len(set(addresses)) == 17
    target = suppressed['NetworkInterfaceId']
    explicit = cidr.network_address + 123
    assigned = api.assign_ipv6_addresses(NetworkInterfaceId=target, Ipv6Addresses=[explicit.exploded.upper()])
    assert assigned['AssignedIpv6Addresses'] == [str(explicit)]
    assert [i['NetworkInterfaceId'] for i in api.describe_network_interfaces(Filters=[{'Name':'ipv6-addresses.ipv6-address','Values':[str(explicit)]}])['NetworkInterfaces']]==[target]

    assert api.assign_ipv6_addresses(NetworkInterfaceId=target, Ipv6Addresses=[str(explicit)])['AssignedIpv6Addresses'] == []
    failure('InvalidIPAddress.InUse', api.assign_ipv6_addresses, NetworkInterfaceId=automatic['NetworkInterfaceId'], Ipv6Addresses=[str(explicit)])
    failure('InvalidParameterValue', api.assign_ipv6_addresses, NetworkInterfaceId=target, Ipv6Addresses=[str(cidr.network_address + 1)])
    failure('InvalidParameterCombination', api.assign_ipv6_addresses, NetworkInterfaceId=target, Ipv6Addresses=[str(explicit + 1)], Ipv6AddressCount=1)
    failure('DependencyViolation', api.disassociate_subnet_cidr_block, AssociationId=ranges(subnet)[0]['AssociationId'])
    current = api.describe_network_interfaces(NetworkInterfaceIds=[target])['NetworkInterfaces'][0]
    process.kill(); process.wait(timeout=10); start(emulator)
    assert api.describe_network_interfaces(NetworkInterfaceIds=[target])['NetworkInterfaces'][0] == current
    removed = api.unassign_ipv6_addresses(NetworkInterfaceId=target, Ipv6Addresses=[explicit.exploded.upper()])
    assert removed['UnassignedIpv6Addresses'] == [str(explicit)]
    assert api.unassign_ipv6_addresses(NetworkInterfaceId=target, Ipv6Addresses=[str(explicit)])['UnassignedIpv6Addresses'] == []
    api.assign_ipv6_addresses(NetworkInterfaceId=automatic['NetworkInterfaceId'], Ipv6Addresses=[str(explicit)])
    for interface in [automatic, suppressed, *interfaces]:
        api.delete_network_interface(NetworkInterfaceId=interface['NetworkInterfaceId'])
    api.disassociate_subnet_cidr_block(AssociationId=ranges(subnet)[0]['AssociationId'])
    assert api.describe_subnets(SubnetIds=[sid])['Subnets'][0]['AssignIpv6AddressOnCreation'] is False
    failure('InvalidParameterValue', api.modify_subnet_attribute, SubnetId=sid, AssignIpv6AddressOnCreation={'Value': True})


def test_ipv6_allocations_are_unique_across_scopes_and_failure_is_atomic(emulator):
    _, endpoint, database = start(emulator)
    apis = [client(endpoint), client(endpoint, region='eu-west-1'), client(endpoint, account='999999999999')]
    created = [vpc(api) for api in apis]
    assert len({ranges(v)[0]['Ipv6CidrBlock'] for v in created}) == 3
    api = apis[0]; network = created[0]
    sid = api.create_subnet(VpcId=network['VpcId'], CidrBlock='10.94.1.0/24')['Subnet']['SubnetId']
    result = api.associate_subnet_cidr_block(SubnetId=sid, Ipv6CidrBlock=str(subnet_range(network)))
    assert result['SubnetId'] == sid
    cidr = subnet_range(network)
    before = api.describe_subnets(SubnetIds=[sid])['Subnets'][0]['AvailableIpAddressCount']
    failure('InvalidParameterValue', api.create_network_interface, SubnetId=sid,
            Ipv6Addresses=[{'Ipv6Address': str(cidr.network_address + 10)}, {'Ipv6Address': str(cidr.network_address + 1)}])
    assert api.describe_subnets(SubnetIds=[sid])['Subnets'][0]['AvailableIpAddressCount'] == before
    assert api.describe_network_interfaces(Filters=[{'Name': 'subnet-id', 'Values': [sid]}])['NetworkInterfaces'] == []
    for _ in range(4):
        api.associate_vpc_cidr_block(VpcId=network['VpcId'], AmazonProvidedIpv6CidrBlock=True)
    failure('VpcCidrLimitExceeded', api.associate_vpc_cidr_block, VpcId=network['VpcId'], AmazonProvidedIpv6CidrBlock=True)
    assert len(ranges(describe(api, network['VpcId']))) == 5


def test_larger_ipv6_subnet_ranges_and_duplicate_interface_addresses(emulator):
    _, endpoint, _ = start(emulator)
    api=client(endpoint); network=vpc(api)
    block=ipaddress.IPv6Network(ranges(network)[0]['Ipv6CidrBlock'])
    cidr=next(block.subnets(new_prefix=60))
    subnet=api.create_subnet(VpcId=network['VpcId'],CidrBlock='10.94.1.0/24',Ipv6CidrBlock=str(cidr))['Subnet']
    ip=str(cidr.network_address+10)
    failure('NotImplemented', api.create_network_interface, SubnetId=subnet['SubnetId'], Ipv6Addresses=[{'Ipv6Address':ip,'IsPrimaryIpv6':True}])
    interface=api.create_network_interface(SubnetId=subnet['SubnetId'],Ipv6Addresses=[{'Ipv6Address':ip}]*2)['NetworkInterface']
    assert interface['Ipv6Addresses']==[{'Ipv6Address':ip}]
    failure('InvalidSubnet.Conflict', api.create_subnet,VpcId=network['VpcId'],CidrBlock='10.94.2.0/24',Ipv6CidrBlock=str(next(cidr.subnets(new_prefix=64))))
