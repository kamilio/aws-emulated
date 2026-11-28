import os
import ipaddress
import sqlite3

from test_ec2_acls import client, failure


def describe(ec2, identifier):
    return ec2.describe_managed_prefix_lists(PrefixListIds=[identifier])['PrefixLists'][0]


def entries(ec2, identifier, version=None):
    return ec2.get_managed_prefix_list_entries(PrefixListId=identifier, **({'TargetVersion': version} if version else {}))['Entries']


def test_prefix_list_versions_tags_restore_scope_and_restart(emulator):
    binary = os.environ.get('AWS_MOCK_EC2_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    ec2 = client(endpoint)
    request = dict(PrefixListName='offices', AddressFamily='IPv4', MaxEntries=3, ClientToken='offices',
                   Entries=[{'Cidr': '10.80.1.9/24', 'Description': 'office'}],
                   TagSpecifications=[{'ResourceType': 'prefix-list', 'Tags': [{'Key': 'Environment', 'Value': 'development'}]}])
    original = ec2.create_managed_prefix_list(**request)['PrefixList']
    identifier = original['PrefixListId']
    assert original['Version'] == 1 and original['State'] == 'create-complete'
    assert original['OwnerId'] == '123456789012'
    assert ec2.create_managed_prefix_list(**request)['PrefixList']['PrefixListId'] == identifier
    failure('IdempotentParameterMismatch', ec2.create_managed_prefix_list, **dict(request, MaxEntries=4))
    assert entries(ec2, identifier) == [{'Cidr': '10.80.1.0/24', 'Description': 'office'}]
    changed = ec2.modify_managed_prefix_list(PrefixListId=identifier, CurrentVersion=1,
        AddEntries=[{'Cidr': '10.80.2.7/24', 'Description': 'second'}])['PrefixList']
    assert changed['Version'] == 2 and changed['State'] == 'modify-complete'
    assert entries(ec2, identifier, 1) == [{'Cidr': '10.80.1.0/24', 'Description': 'office'}]
    assert len(entries(ec2, identifier)) == 2
    failure('PrefixListVersionMismatch', ec2.modify_managed_prefix_list, PrefixListId=identifier, CurrentVersion=1, RemoveEntries=[{'Cidr': '10.80.1.0/24'}])
    ec2.modify_managed_prefix_list(PrefixListId=identifier, PrefixListName='renamed', MaxEntries=5)
    assert describe(ec2, identifier)['Version'] == 2
    ec2.create_tags(Resources=[identifier], Tags=[{'Key': 'Name', 'Value': 'offices'}])
    assert ec2.describe_managed_prefix_lists(Filters=[{'Name': 'tag:Name', 'Values': ['offices']}])['PrefixLists'][0]['PrefixListId'] == identifier
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, account='999999999999')]:
        failure('InvalidPrefixListID.NotFound', other.describe_managed_prefix_lists, PrefixListIds=[identifier])
    restored = ec2.restore_managed_prefix_list_version(PrefixListId=identifier, CurrentVersion=2, PreviousVersion=1)['PrefixList']
    assert restored['Version'] == 3 and restored['State'] == 'restore-complete'
    assert entries(ec2, identifier) == entries(ec2, identifier, 1)
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    assert describe(ec2, identifier)['PrefixListName'] == 'renamed'
    assert len(entries(ec2, identifier, 2)) == 2
    ec2.delete_managed_prefix_list(PrefixListId=identifier)
    failure('InvalidPrefixListID.NotFound', ec2.describe_managed_prefix_lists, PrefixListIds=[identifier])


def test_invalid_prefix_updates_and_failed_checkpoints_are_atomic(emulator):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    ec2 = client(endpoint)
    request = dict(PrefixListName='atomic', AddressFamily='IPv4', MaxEntries=2,
                   ClientToken='atomic', Entries=[{'Cidr': '10.81.0.0/24'}])
    for override in [dict(AddressFamily='invalid'), dict(MaxEntries=0),
                     dict(PrefixListName='com.amazonaws.reserved'), dict(ClientToken='x'*65),
                     dict(Entries=[{'Cidr': '::/0'}]),
                     dict(Entries=[{'Cidr': '10.81.0.1/24'}, {'Cidr': '10.81.0.2/24'}]),
                     dict(Entries=[{'Cidr': '10.81.0.0/24', 'Description': 'x'*256}])]:
        failure('InvalidParameterValue', ec2.create_managed_prefix_list, **dict(request, **override))
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_prefix BEFORE UPDATE OF attributes ON ec2_resources WHEN NEW.kind='prefix-list' BEGIN SELECT RAISE(FAIL,'prefix checkpoint failed'); END")
    failure('InternalError', ec2.create_managed_prefix_list, **request)
    assert not ec2.describe_managed_prefix_lists(Filters=[{'Name': 'owner-id', 'Values': ['123456789012']}])['PrefixLists']
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_prefix')
    prefix = ec2.create_managed_prefix_list(**request)['PrefixList']
    identifier = prefix['PrefixListId']
    for override in [dict(MaxEntries=0), dict(MaxEntries=3, AddEntries=[{'Cidr': '10.81.1.0/24'}]),
                     dict(AddEntries=[{'Cidr': '::/0'}]), dict(AddEntries=[{'Cidr': '10.81.0.9/24'}]),
                     dict(RemoveEntries=[{'Cidr': '10.81.1.0/24'}]),
                     dict(AddEntries=[{'Cidr': '10.81.0.0/24'}], RemoveEntries=[{'Cidr': '10.81.0.0/24'}]),
                     dict(AddEntries=[{'Cidr': '10.81.1.0/24'}, {'Cidr': '10.81.2.0/24'}])]:
        failure('InvalidParameterValue', ec2.modify_managed_prefix_list, PrefixListId=identifier,
                PrefixListName='should-not-change', CurrentVersion=1, **override)
        assert describe(ec2, identifier) == prefix
        assert entries(ec2, identifier) == request['Entries']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_prefix BEFORE UPDATE OF attributes ON ec2_resources WHEN NEW.kind='prefix-list' BEGIN SELECT RAISE(FAIL,'prefix checkpoint failed'); END")
    failure('InternalError', ec2.modify_managed_prefix_list, PrefixListId=identifier,
            PrefixListName='should-not-change', CurrentVersion=1, AddEntries=[{'Cidr': '10.81.1.0/24'}])
    assert describe(ec2, identifier) == prefix
    assert entries(ec2, identifier) == request['Entries']
    failure('InvalidParameterValue', ec2.get_managed_prefix_list_entries, PrefixListId=identifier, TargetVersion=2)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_prefix')
    ec2.modify_managed_prefix_list(PrefixListId=identifier, CurrentVersion=1, AddEntries=[{'Cidr': '10.81.1.0/24'}])
    failure('InvalidParameterValue', ec2.modify_managed_prefix_list, PrefixListId=identifier, MaxEntries=1)
    ec2.modify_managed_prefix_list(PrefixListId=identifier, CurrentVersion=2, RemoveEntries=[{'Cidr': '10.81.1.0/24'}])
    ec2.modify_managed_prefix_list(PrefixListId=identifier, MaxEntries=1)
    failure('InvalidParameterValue', ec2.restore_managed_prefix_list_version, PrefixListId=identifier, CurrentVersion=3, PreviousVersion=2)
    assert describe(ec2, identifier)['Version'] == 3
    assert entries(ec2, identifier) == request['Entries']


def test_prefix_list_pagination_ipv6_and_aws_managed_reads(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    ec2 = client(endpoint)
    created = []
    for index in range(7):
        created.append(ec2.create_managed_prefix_list(PrefixListName=f'ipv6-{index}', AddressFamily='IPv6',
            MaxEntries=8, Entries=[{'Cidr': f'2001:db8:{i}::abcd/64'} for i in range(7)])['PrefixList']['PrefixListId'])
    query = dict(MaxResults=5, Filters=[{'Name': 'prefix-list-name', 'Values': ['ipv6-*']}])
    page = ec2.describe_managed_prefix_lists(**query)
    assert len(page['PrefixLists']) == 5
    tail = ec2.describe_managed_prefix_lists(**query, NextToken=page['NextToken'])
    assert len(tail['PrefixLists']) == 2 and not tail.get('NextToken')
    assert sorted(p['PrefixListId'] for p in page['PrefixLists']+tail['PrefixLists']) == sorted(created)
    page = ec2.get_managed_prefix_list_entries(PrefixListId=created[0], MaxResults=5)
    tail = ec2.get_managed_prefix_list_entries(PrefixListId=created[0], MaxResults=5, NextToken=page['NextToken'])
    assert page['Entries']+tail['Entries'] == [{'Cidr': cidr} for cidr in sorted(str(ipaddress.ip_network(f'2001:db8:{i}::/64')) for i in range(7))]
    failure('InvalidParameterValue', ec2.modify_managed_prefix_list, PrefixListId=created[0],
            CurrentVersion=1, AddEntries=[{'Cidr': '10.0.0.0/8'}])
    builtins = ec2.describe_prefix_lists()['PrefixLists']
    assert len(builtins) == 2
    for prefix in builtins:
        identifier = prefix['PrefixListId']
        assert describe(ec2, identifier)['OwnerId'] == 'AWS'
        assert [entry['Cidr'] for entry in entries(ec2, identifier)] == prefix['Cidrs']
        failure('OperationNotPermitted', ec2.modify_managed_prefix_list, PrefixListId=identifier, PrefixListName='renamed')
        failure('OperationNotPermitted', ec2.delete_managed_prefix_list, PrefixListId=identifier)
    for identifier in created: ec2.delete_managed_prefix_list(PrefixListId=identifier)


def test_security_group_prefix_references_prevent_delete(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    ec2 = client(endpoint)
    identifier = ec2.create_managed_prefix_list(PrefixListName='security', AddressFamily='IPv4', MaxEntries=2)['PrefixList']['PrefixListId']
    other = ec2.create_managed_prefix_list(PrefixListName='replacement', AddressFamily='IPv4', MaxEntries=2)['PrefixList']['PrefixListId']
    vpc = ec2.create_vpc(CidrBlock='10.82.0.0/16')['Vpc']['VpcId']
    group = ec2.create_security_group(VpcId=vpc, GroupName='prefix', Description='prefix references')['GroupId']
    permission = dict(IpProtocol='tcp', FromPort=443, ToPort=443, PrefixListIds=[{'PrefixListId': identifier}])
    ingress = ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[permission])['SecurityGroupRules'][0]['SecurityGroupRuleId']
    egress = ec2.authorize_security_group_egress(GroupId=group, IpPermissions=[permission])['SecurityGroupRules'][0]['SecurityGroupRuleId']
    assert ec2.get_managed_prefix_list_associations(PrefixListId=identifier)['PrefixListAssociations'] == [{'ResourceId': group, 'ResourceOwner': '123456789012'}]
    failure('DependencyViolation', ec2.delete_managed_prefix_list, PrefixListId=identifier)
    ec2.modify_security_group_rules(GroupId=group, SecurityGroupRules=[{'SecurityGroupRuleId': ingress,
        'SecurityGroupRule': dict(IpProtocol='tcp', FromPort=443, ToPort=443, PrefixListId=other)}])
    ec2.revoke_security_group_egress(GroupId=group, SecurityGroupRuleIds=[egress])
    assert not ec2.get_managed_prefix_list_associations(PrefixListId=identifier)['PrefixListAssociations']
    ec2.delete_managed_prefix_list(PrefixListId=identifier)
    failure('DependencyViolation', ec2.delete_managed_prefix_list, PrefixListId=other)
    ec2.delete_security_group(GroupId=group)
    ec2.delete_managed_prefix_list(PrefixListId=other)
    ec2.delete_vpc(VpcId=vpc)


def test_concurrent_prefix_versions_and_token_replay(emulator):
    from concurrent.futures import ThreadPoolExecutor
    from botocore.exceptions import ClientError
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    ec2 = client(endpoint)
    request = dict(PrefixListName='concurrent', AddressFamily='IPv4', MaxEntries=10, ClientToken='concurrent')
    with ThreadPoolExecutor(max_workers=6) as pool:
        prefixes = list(pool.map(lambda _: ec2.create_managed_prefix_list(**request)['PrefixList'], range(6)))
    assert len({p['PrefixListId'] for p in prefixes}) == 1
    identifier = prefixes[0]['PrefixListId']
    def change(index):
        try:
            return ec2.modify_managed_prefix_list(PrefixListId=identifier, CurrentVersion=1, AddEntries=[{'Cidr': f'10.83.{index}.0/24'}])['PrefixList']['Version']
        except ClientError as error:
            return error.response['Error']['Code']
    with ThreadPoolExecutor(max_workers=6) as pool: results = list(pool.map(change, range(6)))
    assert results.count(2) == 1 and results.count('PrefixListVersionMismatch') == 5
    assert len(entries(ec2, identifier)) == 1


def test_prefix_routes_validate_updates_and_protect_dependencies(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    ec2 = client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.84.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.84.1.0/24')['Subnet']['SubnetId']
    interface = ec2.create_network_interface(SubnetId=subnet)['NetworkInterface']['NetworkInterfaceId']
    table = ec2.create_route_table(VpcId=vpc)['RouteTable']['RouteTableId']
    gateway = ec2.create_internet_gateway()['InternetGateway']['InternetGatewayId']
    ec2.attach_internet_gateway(InternetGatewayId=gateway, VpcId=vpc)
    prefix = ec2.create_managed_prefix_list(PrefixListName='routes', AddressFamily='IPv4', MaxEntries=3,
                                          Entries=[{'Cidr': '10.84.1.0/24'}])['PrefixList']['PrefixListId']
    route = dict(RouteTableId=table, DestinationPrefixListId=prefix)
    failure('InvalidParameterValue', ec2.create_route, **route, GatewayId=gateway)
    failure('InvalidParameterValue', ec2.create_route, **route, DestinationCidrBlock='0.0.0.0/0', GatewayId=gateway)
    failure('InvalidPrefixListID.NotFound', ec2.create_route, RouteTableId=table, DestinationPrefixListId='pl-missing', GatewayId=gateway)
    ec2.create_route(**route, NetworkInterfaceId=interface)
    failure('RouteAlreadyExists', ec2.create_route, **route, NetworkInterfaceId=interface)
    assert ec2.get_managed_prefix_list_associations(PrefixListId=prefix)['PrefixListAssociations'] == [{'ResourceId': table, 'ResourceOwner': '123456789012'}]
    failure('DependencyViolation', ec2.delete_managed_prefix_list, PrefixListId=prefix)
    for cidr in ['10.84.1.0/25', '169.254.169.254/32']:
        failure('InvalidParameterValue', ec2.modify_managed_prefix_list, PrefixListId=prefix, CurrentVersion=1, AddEntries=[{'Cidr': cidr}])
        assert describe(ec2, prefix)['Version'] == 1
    failure('InvalidParameterValue', ec2.replace_route, **route, GatewayId=gateway)
    found = ec2.describe_route_tables(RouteTableIds=[table])['RouteTables'][0]['Routes']
    assert next(r for r in found if r.get('DestinationPrefixListId') == prefix)['NetworkInterfaceId'] == interface
    ec2.modify_managed_prefix_list(PrefixListId=prefix, CurrentVersion=1, RemoveEntries=[{'Cidr': '10.84.1.0/24'}], AddEntries=[{'Cidr': '192.0.2.0/24'}])
    ec2.replace_route(**route, GatewayId=gateway)
    failure('InvalidParameterValue', ec2.restore_managed_prefix_list_version, PrefixListId=prefix, CurrentVersion=2, PreviousVersion=1)
    assert describe(ec2, prefix)['Version'] == 2
    ec2.delete_route(**route)
    failure('InvalidRoute.NotFound', ec2.delete_route, **route)
    ec2.delete_managed_prefix_list(PrefixListId=prefix)
    endpoint = ec2.create_vpc_endpoint(VpcId=vpc, ServiceName='com.amazonaws.us-east-1.s3',
        VpcEndpointType='Gateway', RouteTableIds=[table])['VpcEndpoint']['VpcEndpointId']
    builtin = ec2.describe_prefix_lists(Filters=[{'Name': 'prefix-list-name', 'Values': ['com.amazonaws.us-east-1.s3']}])['PrefixLists'][0]['PrefixListId']
    failure('OperationNotPermitted', ec2.delete_route, RouteTableId=table, DestinationPrefixListId=builtin)
    failure('OperationNotPermitted', ec2.replace_route, RouteTableId=table, DestinationPrefixListId=builtin, GatewayId=gateway)
    ec2.delete_vpc_endpoints(VpcEndpointIds=[endpoint])
    ec2.delete_network_interface(NetworkInterfaceId=interface)
    ec2.delete_route_table(RouteTableId=table)
    ec2.detach_internet_gateway(InternetGatewayId=gateway, VpcId=vpc)
    ec2.delete_internet_gateway(InternetGatewayId=gateway)
    ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=vpc)
