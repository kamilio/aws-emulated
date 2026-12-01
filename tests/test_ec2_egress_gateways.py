import concurrent.futures
import sqlite3

from test_ec2_acls import client
from test_ec2_defaults import open_emulator
from test_launch_templates import error


KIND = 'egress-only-internet-gateway'


def tagged(**values):
    return [{'ResourceType': KIND, 'Tags': [{'Key': k, 'Value': v} for k, v in values.items()]}]


def test_gateway_lifecycle_tags_dependencies_and_restart(emulator):
    process, endpoint, _, ec2 = open_emulator(emulator)
    vpc = ec2.create_vpc(CidrBlock='10.98.0.0/16')['Vpc']['VpcId']
    args = dict(VpcId=vpc, ClientToken='persistent-gateway', TagSpecifications=tagged(Name='app', Env='dev'))
    response = ec2.create_egress_only_internet_gateway(**args)
    gateway = response['EgressOnlyInternetGateway']; gid = gateway['EgressOnlyInternetGatewayId']
    assert response['ClientToken'] == args['ClientToken']
    assert gateway['Attachments'] == [{'VpcId': vpc, 'State': 'attached'}]
    assert ec2.describe_egress_only_internet_gateways(EgressOnlyInternetGatewayIds=[gid])['EgressOnlyInternetGateways'] == [gateway]
    for name, value in [('attachment.vpc-id', vpc), ('attachment.state', 'attached'), ('egress-only-internet-gateway-id', gid), ('tag:Name', 'ap*'), ('tag-key', 'Env'), ('tag-value', 'dev')]:
        assert ec2.describe_egress_only_internet_gateways(Filters=[{'Name': name, 'Values': [value]}])['EgressOnlyInternetGateways'] == [gateway]
    assert {t['ResourceType'] for t in ec2.describe_tags(Filters=[{'Name': 'resource-id', 'Values': [gid]}])['Tags']} == {KIND}
    error('DependencyViolation', ec2.delete_vpc, VpcId=vpc)
    ec2.create_tags(Resources=[gid], Tags=[{'Key': 'Name', 'Value': 'changed'}])
    ec2.delete_tags(Resources=[gid], Tags=[{'Key': 'Env', 'Value': 'dev'}])
    replay = ec2.create_egress_only_internet_gateway(**{**args, 'TagSpecifications': tagged(Env='dev', Name='app')})['EgressOnlyInternetGateway']
    assert replay['EgressOnlyInternetGatewayId'] == gid and replay['Tags'] == [{'Key': 'Name', 'Value': 'changed'}]
    error('IdempotentParameterMismatch', ec2.create_egress_only_internet_gateway, **{**args, 'TagSpecifications': tagged(Name='different')})
    process.kill(); process.wait(timeout=15); open_emulator(emulator)
    assert ec2.create_egress_only_internet_gateway(**args)['EgressOnlyInternetGateway'] == replay
    assert ec2.delete_egress_only_internet_gateway(EgressOnlyInternetGatewayId=gid)['ReturnCode']
    assert not ec2.describe_egress_only_internet_gateways(EgressOnlyInternetGatewayIds=[gid])['EgressOnlyInternetGateways']
    assert not ec2.describe_tags(Filters=[{'Name': 'resource-id', 'Values': [gid]}])['Tags']
    error('InvalidGatewayID.NotFound', ec2.delete_egress_only_internet_gateway, EgressOnlyInternetGatewayId=gid)
    ec2.delete_vpc(VpcId=vpc)


def test_gateway_scope_pagination_and_deleted_cursor(emulator):
    _, endpoint, _, ec2 = open_emulator(emulator)
    vpc = ec2.create_vpc(CidrBlock='10.98.0.0/16')['Vpc']['VpcId']
    ids = sorted(ec2.create_egress_only_internet_gateway(VpcId=vpc)['EgressOnlyInternetGateway']['EgressOnlyInternetGatewayId'] for _ in range(7))
    page = ec2.describe_egress_only_internet_gateways(MaxResults=5)
    assert [g['EgressOnlyInternetGatewayId'] for g in page['EgressOnlyInternetGateways']] == ids[:5]
    token = page['NextToken']
    ec2.delete_egress_only_internet_gateway(EgressOnlyInternetGatewayId=ids[4])
    tail = ec2.describe_egress_only_internet_gateways(MaxResults=5, NextToken=token)
    assert [g['EgressOnlyInternetGatewayId'] for g in tail['EgressOnlyInternetGateways']] == ids[5:] and 'NextToken' not in tail
    for other in [client(endpoint, account='999999999999'), client(endpoint, account='test', region='eu-west-1')]:
        assert not other.describe_egress_only_internet_gateways(EgressOnlyInternetGatewayIds=[ids[0]])['EgressOnlyInternetGateways']
        error('InvalidGatewayID.NotFound', other.delete_egress_only_internet_gateway, EgressOnlyInternetGatewayId=ids[0])
        error('InvalidNextToken', other.describe_egress_only_internet_gateways, NextToken=token)
        error('InvalidVpcID.NotFound', other.create_egress_only_internet_gateway, VpcId=vpc)
    error('InvalidNextToken', ec2.describe_egress_only_internet_gateways, NextToken=token, Filters=[{'Name': 'attachment.state', 'Values': ['attached']}])
    error('InvalidNextToken', ec2.describe_egress_only_internet_gateways, NextToken='invalid')
    error('InvalidMaxResults', ec2.describe_egress_only_internet_gateways, MaxResults=256)
    error('InvalidParameterValue', ec2.describe_egress_only_internet_gateways, Filters=[{'Name': 'unknown', 'Values': ['x']}])
    assert len(ec2.describe_egress_only_internet_gateways(EgressOnlyInternetGatewayIds=[ids[0], ids[0], 'eigw-00000000000000000'])['EgressOnlyInternetGateways']) == 1


def test_gateway_concurrent_retries_and_failed_writes(emulator):
    _, _, database, ec2 = open_emulator(emulator)
    vpc = ec2.create_vpc(CidrBlock='10.98.0.0/16')['Vpc']['VpcId']
    args = dict(VpcId=vpc, ClientToken='retry-creation')
    # Fail after saving the resource, while saving its replay metadata.
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_gateway BEFORE UPDATE ON ec2_resources WHEN NEW.kind='egress-only-internet-gateway' BEGIN SELECT RAISE(FAIL,'gateway write failed'); END")
    error('InternalError', ec2.create_egress_only_internet_gateway, **args)
    assert not ec2.describe_egress_only_internet_gateways()['EgressOnlyInternetGateways']
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_gateway')
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        replies = list(pool.map(lambda _: ec2.create_egress_only_internet_gateway(**args)['EgressOnlyInternetGateway'], range(12)))
    assert all(g == replies[0] for g in replies)
    gid = replies[0]['EgressOnlyInternetGatewayId']
    assert len(ec2.describe_egress_only_internet_gateways()['EgressOnlyInternetGateways']) == 1
    other = ec2.create_vpc(CidrBlock='10.99.0.0/16')['Vpc']['VpcId']
    error('IdempotentParameterMismatch', ec2.create_egress_only_internet_gateway, **{**args, 'VpcId': other})
    error('InvalidParameterValue', ec2.create_egress_only_internet_gateway, VpcId=vpc, TagSpecifications=[{'ResourceType': 'vpc', 'Tags': [{'Key': 'Name', 'Value': 'bad'}]}])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_gateway_delete BEFORE DELETE ON ec2_resources WHEN OLD.kind='egress-only-internet-gateway' BEGIN SELECT RAISE(FAIL,'gateway delete failed'); END")
    error('InternalError', ec2.delete_egress_only_internet_gateway, EgressOnlyInternetGatewayId=gid)
    assert ec2.describe_egress_only_internet_gateways(EgressOnlyInternetGatewayIds=[gid])['EgressOnlyInternetGateways'] == [replies[0]]
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_gateway_delete')


def test_gateway_routes_validate_targets_and_become_blackholes(emulator):
    process, _, _, ec2 = open_emulator(emulator)
    vpcs = [ec2.create_vpc(CidrBlock=f'10.{n}.0.0/16', AmazonProvidedIpv6CidrBlock=True)['Vpc'] for n in [98, 99]]
    gateways = [ec2.create_egress_only_internet_gateway(VpcId=v['VpcId'])['EgressOnlyInternetGateway']['EgressOnlyInternetGatewayId'] for v in vpcs]
    table = ec2.describe_route_tables(Filters=[{'Name': 'vpc-id', 'Values': [vpcs[0]['VpcId']]}])['RouteTables'][0]['RouteTableId']
    args = dict(RouteTableId=table, DestinationIpv6CidrBlock='::/0', EgressOnlyInternetGatewayId=gateways[0])
    def route():
        return next(r for r in ec2.describe_route_tables(RouteTableIds=[table])['RouteTables'][0]['Routes'] if r.get('DestinationIpv6CidrBlock') == '::/0')
    error('InvalidParameterValue', ec2.create_route, **{**args, 'EgressOnlyInternetGatewayId': gateways[1]})
    error('InvalidGatewayID.NotFound', ec2.create_route, **{**args, 'EgressOnlyInternetGatewayId': 'eigw-00000000000000000'})
    error('InvalidParameterValue', ec2.create_route, RouteTableId=table, DestinationCidrBlock='0.0.0.0/0', EgressOnlyInternetGatewayId=gateways[0])
    for family in ['IPv4', 'IPv6']:
        prefix = ec2.create_managed_prefix_list(PrefixListName='egress-'+family, AddressFamily=family, MaxEntries=1)['PrefixList']['PrefixListId']
        prefix_route = dict(RouteTableId=table, DestinationPrefixListId=prefix, EgressOnlyInternetGatewayId=gateways[0])
        if family == 'IPv4':
            error('InvalidParameterValue', ec2.create_route, **prefix_route)
        else:
            ec2.create_route(**prefix_route)
            ec2.modify_managed_prefix_list(PrefixListId=prefix, CurrentVersion=1, AddEntries=[{'Cidr': '2001:db8::/32'}])
            error('InvalidParameterValue', ec2.modify_managed_prefix_list, PrefixListId=prefix, CurrentVersion=2, RemoveEntries=[{'Cidr': '2001:db8::/32'}], AddEntries=[{'Cidr': 'fd00:ec2::/32'}])
            assert ec2.get_managed_prefix_list_entries(PrefixListId=prefix)['Entries'] == [{'Cidr': '2001:db8::/32'}]
            ec2.delete_route(RouteTableId=table, DestinationPrefixListId=prefix)
        ec2.delete_managed_prefix_list(PrefixListId=prefix)
    ec2.create_route(**args)
    current = route(); assert current['State'] == 'active' and current['EgressOnlyInternetGatewayId'] == gateways[0]
    error('InvalidParameterValue', ec2.replace_route, **{**args, 'EgressOnlyInternetGatewayId': gateways[1]})
    assert route() == current
    replacement = ec2.create_egress_only_internet_gateway(VpcId=vpcs[0]['VpcId'])['EgressOnlyInternetGateway']['EgressOnlyInternetGatewayId']
    ec2.replace_route(**{**args, 'EgressOnlyInternetGatewayId': replacement})
    ec2.delete_egress_only_internet_gateway(EgressOnlyInternetGatewayId=replacement)
    assert route()['State'] == 'blackhole'
    process.kill(); process.wait(timeout=15); open_emulator(emulator)
    assert route()['State'] == 'blackhole'
    ec2.replace_route(**args); assert route()['State'] == 'active'
    ec2.delete_route(RouteTableId=table, DestinationIpv6CidrBlock='::/0')
    for gateway in gateways: ec2.delete_egress_only_internet_gateway(EgressOnlyInternetGatewayId=gateway)
    for vpc in vpcs: ec2.delete_vpc(VpcId=vpc['VpcId'])
