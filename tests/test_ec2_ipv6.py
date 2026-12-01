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


def test_ipv6_routes_canonicalize_replace_restore_and_preserve_atomicity(emulator):
    process, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    api = client(endpoint)
    network = vpc(api); block = ipaddress.ip_network(ranges(network)[0]['Ipv6CidrBlock'])
    subnet = api.create_subnet(VpcId=network['VpcId'], CidrBlock='10.94.1.0/24', Ipv6CidrBlock=str(subnet_range(network)))['Subnet']
    interface = api.create_network_interface(SubnetId=subnet['SubnetId'])['NetworkInterface']['NetworkInterfaceId']
    table = api.create_route_table(VpcId=network['VpcId'])['RouteTable']['RouteTableId']
    gateway = api.create_internet_gateway()['InternetGateway']['InternetGatewayId']
    api.attach_internet_gateway(InternetGatewayId=gateway, VpcId=network['VpcId'])
    def routes():
        return {r.get('DestinationIpv6CidrBlock', r.get('DestinationCidrBlock')):r for r in api.describe_route_tables(RouteTableIds=[table])['RouteTables'][0]['Routes']}
    original = routes()
    args = dict(RouteTableId=table, DestinationIpv6CidrBlock=str(block.network_address + 7)+'/56')
    api.replace_route(**args, NetworkInterfaceId=interface)
    assert routes()[str(block)] == {'DestinationIpv6CidrBlock':str(block), 'NetworkInterfaceId':interface, 'Origin':'CreateRouteTable', 'State':'active'}
    failure('RouteAlreadyExists', api.create_route, **args, NetworkInterfaceId=interface)
    failure('InvalidParameterValue', api.delete_route, **args)
    failure('InvalidParameterValue', api.replace_route, **args, GatewayId=gateway)
    for cidr in ['fd00:ec2::/32', 'fd00:ec2::254/128', str(block.network_address + 9)+'/128']:
        failure('InvalidParameterValue', api.create_route, RouteTableId=table, DestinationIpv6CidrBlock=cidr, NetworkInterfaceId=interface)
    failure('InvalidParameterValue', api.create_route, RouteTableId=table, DestinationIpv6CidrBlock='10.94.0.0/16', GatewayId=gateway)
    failure('InvalidParameterValue', api.create_route, RouteTableId=table, DestinationCidrBlock='::/0', GatewayId=gateway)
    subnet_cidr = str(subnet_range(network))
    failure('InvalidParameterValue', api.create_route, RouteTableId=table, DestinationIpv6CidrBlock=subnet_cidr, GatewayId=gateway)
    api.create_route(RouteTableId=table, DestinationIpv6CidrBlock=subnet_cidr, NetworkInterfaceId=interface)
    api.create_route(RouteTableId=table, DestinationIpv6CidrBlock='::abcd/0', GatewayId=gateway)
    assert routes()['::/0']['GatewayId'] == gateway
    for name, value in [('route.destination-ipv6-cidr-block',subnet_cidr), ('route.destination-cidr-block','10.94.0.0/16')]:
        assert [r['RouteTableId'] for r in api.describe_route_tables(RouteTableIds=[table], Filters=[{'Name':name,'Values':[value]}])['RouteTables']] == [table]
    before = routes()
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_route BEFORE UPDATE ON ec2_resources WHEN NEW.kind='route-table' BEGIN SELECT RAISE(ABORT,'route rollback'); END")
    failure('InternalError', api.replace_route, **args, LocalTarget=True)
    assert routes() == before
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_route')
    process.kill(); process.wait(timeout=15); emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    assert routes() == before
    api.delete_network_interface(NetworkInterfaceId=interface)
    assert routes()[str(block)]['State'] == routes()[subnet_cidr]['State'] == 'blackhole'
    api.replace_route(**args, LocalTarget=True)
    assert routes()[str(block)] == original[str(block)]
    for cidr in [subnet_cidr, '::/0']: api.delete_route(RouteTableId=table, DestinationIpv6CidrBlock=cidr)
    assert routes() == original


def test_ipv6_prefix_routes_validate_updates_and_retain_version_on_failure(emulator):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    api = client(endpoint)
    network = vpc(api)
    subnet = api.create_subnet(VpcId=network['VpcId'], CidrBlock='10.94.1.0/24', Ipv6CidrBlock=str(subnet_range(network)))['Subnet']['SubnetId']
    interface = api.create_network_interface(SubnetId=subnet)['NetworkInterface']['NetworkInterfaceId']
    table = api.create_route_table(VpcId=network['VpcId'])['RouteTable']['RouteTableId']
    prefix = api.create_managed_prefix_list(PrefixListName='ipv6-routes', AddressFamily='IPv6', MaxEntries=4, Entries=[{'Cidr':'2001:db8:ffff::/48'}])['PrefixList']['PrefixListId']
    api.create_route(RouteTableId=table, DestinationPrefixListId=prefix, NetworkInterfaceId=interface)
    assert api.describe_route_tables(Filters=[{'Name':'route.destination-prefix-list-id','Values':[prefix]}])['RouteTables'][0]['RouteTableId'] == table
    for cidr in ['fd00:ec2::/32', str(subnet_range(network).network_address + 9)+'/128']:
        failure('InvalidParameterValue', api.modify_managed_prefix_list, PrefixListId=prefix, CurrentVersion=1, AddEntries=[{'Cidr':cidr}])
        assert api.describe_managed_prefix_lists(PrefixListIds=[prefix])['PrefixLists'][0]['Version'] == 1
    cidr = str(subnet_range(network))
    api.modify_managed_prefix_list(PrefixListId=prefix, CurrentVersion=1, AddEntries=[{'Cidr':cidr}])
    assert {e['Cidr'] for e in api.get_managed_prefix_list_entries(PrefixListId=prefix)['Entries']} == {'2001:db8:ffff::/48', cidr}
    api.restore_managed_prefix_list_version(PrefixListId=prefix, CurrentVersion=2, PreviousVersion=1)
    assert api.get_managed_prefix_list_entries(PrefixListId=prefix)['Entries'] == [{'Cidr':'2001:db8:ffff::/48'}]
    failure('DependencyViolation', api.delete_managed_prefix_list, PrefixListId=prefix)
    api.delete_route(RouteTableId=table, DestinationPrefixListId=prefix)
    api.delete_managed_prefix_list(PrefixListId=prefix)
