import sqlite3

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError

from test_instances import ec2_client


def failure(code, operation, **kwargs):
    with pytest.raises(ClientError) as error:
        operation(**kwargs)
    assert error.value.response['Error']['Code'] == code, error.value.response
    return error.value.response['Error']['Message']


def setup(ec2):
    vpc = ec2.create_vpc(CidrBlock='10.97.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.97.1.0/24')['Subnet']['SubnetId']
    interface = ec2.create_network_interface(SubnetId=subnet)['NetworkInterface']['NetworkInterfaceId']
    table = ec2.create_route_table(VpcId=vpc)['RouteTable']['RouteTableId']
    return vpc, subnet, interface, table


def routes(ec2, table, ipv6=False):
    key = 'DestinationIpv6CidrBlock' if ipv6 else 'DestinationCidrBlock'
    return {route[key]: route for route in ec2.describe_route_tables(RouteTableIds=[table])['RouteTables'][0]['Routes'] if key in route}


def test_local_route_replacement_restore_blackhole_restart_and_delete(emulator):
    process, endpoint, _ = emulator()
    ec2 = ec2_client(endpoint)
    vpc, subnet, interface, table = setup(ec2)
    original = routes(ec2, table)['10.97.0.0/16']
    args = {'RouteTableId': table, 'DestinationCidrBlock': '10.97.0.7/16'}
    ec2.replace_route(**args, NetworkInterfaceId=interface)
    replaced = routes(ec2, table)['10.97.0.0/16']
    assert replaced == {'DestinationCidrBlock': '10.97.0.0/16', 'NetworkInterfaceId': interface, 'Origin': 'CreateRouteTable', 'State': 'active'}
    process.kill(); process.wait(timeout=15); emulator()
    assert routes(ec2, table)['10.97.0.0/16'] == replaced
    message = failure('InvalidParameterValue', ec2.delete_route, **args)
    assert 'cannot remove local route' in message
    failure('RouteAlreadyExists', ec2.create_route, **args, NetworkInterfaceId=interface)
    ec2.delete_network_interface(NetworkInterfaceId=interface)
    assert routes(ec2, table)['10.97.0.0/16']['State'] == 'blackhole'
    ec2.replace_route(**args, LocalTarget=True)
    assert routes(ec2, table)['10.97.0.0/16'] == original
    ec2.replace_route(**args, LocalTarget=True)
    assert routes(ec2, table)['10.97.0.0/16'] == original
    failure('InvalidParameterValue', ec2.delete_route, **args)
    ec2.delete_route_table(RouteTableId=table)
    ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=vpc)


def test_failed_route_replacements_preserve_local_and_custom_targets(emulator):
    _, endpoint, database = emulator()
    ec2 = ec2_client(endpoint)
    vpc, _, interface, table = setup(ec2)
    other_vpc = ec2.create_vpc(CidrBlock='10.98.0.0/16')['Vpc']['VpcId']
    other_subnet = ec2.create_subnet(VpcId=other_vpc, CidrBlock='10.98.0.0/24')['Subnet']['SubnetId']
    other_interface = ec2.create_network_interface(SubnetId=other_subnet)['NetworkInterface']['NetworkInterfaceId']
    gateway = ec2.create_internet_gateway()['InternetGateway']['InternetGatewayId']
    ec2.attach_internet_gateway(InternetGatewayId=gateway, VpcId=vpc)
    args = {'RouteTableId': table, 'DestinationCidrBlock': '10.97.0.0/16'}
    ec2.replace_route(**args, NetworkInterfaceId=interface)
    ec2.create_route(RouteTableId=table, DestinationCidrBlock='0.0.0.0/0', GatewayId=gateway)
    before = routes(ec2, table)
    for target in [{}, {'LocalTarget': False}, {'LocalTarget': True, 'NetworkInterfaceId': interface}, {'GatewayId': gateway}, {'NetworkInterfaceId': other_interface}]:
        failure('InvalidParameterValue', ec2.replace_route, **args, **target)
        assert routes(ec2, table) == before
    failure('InvalidNetworkInterfaceID.NotFound', ec2.replace_route, **args, NetworkInterfaceId='eni-missing')
    failure('InvalidParameterValue', ec2.replace_route, RouteTableId=table, DestinationCidrBlock='0.0.0.0/0', LocalTarget=True)
    failure('InvalidRoute.NotFound', ec2.replace_route, RouteTableId=table, DestinationCidrBlock='192.0.2.0/24', LocalTarget=True)
    for account, region in [('222222222222', 'us-east-1'), ('test', 'us-west-2')]:
        client = boto3.client('ec2', endpoint_url=endpoint, region_name=region, aws_access_key_id=account, aws_secret_access_key='test', config=Config(retries={'max_attempts': 0}))
        failure('InvalidRouteTableID.NotFound', client.replace_route, **args, LocalTarget=True)
    assert routes(ec2, table) == before
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_route BEFORE UPDATE ON ec2_resources WHEN NEW.kind='route-table' BEGIN SELECT RAISE(FAIL, 'route write failed'); END")
    failure('InternalError', ec2.replace_route, **args, LocalTarget=True)
    assert routes(ec2, table) == before
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER fail_route')
    ec2.replace_route(**args, LocalTarget=True)
    ec2.replace_route(RouteTableId=table, DestinationCidrBlock='0.0.0.0/0', NetworkInterfaceId=interface, LocalTarget=False)
    assert routes(ec2, table)['0.0.0.0/0']['Origin'] == 'CreateRoute'
    ec2.delete_route(RouteTableId=table, DestinationCidrBlock='0.0.0.0/0')


@pytest.mark.parametrize('destination', ['10.97.1.7/32', '10.97.0.0/20', '10.97.2.0/24', '169.254.168.0/22', '169.254.169.254/32'])
def test_invalid_specific_and_reserved_routes_do_not_mutate_table(emulator, destination):
    _, endpoint, _ = emulator()
    ec2 = ec2_client(endpoint)
    _, _, interface, table = setup(ec2)
    before = routes(ec2, table)
    failure('InvalidParameterValue', ec2.create_route, RouteTableId=table, DestinationCidrBlock=destination, NetworkInterfaceId=interface)
    assert routes(ec2, table) == before


def test_subnet_routes_require_appliance_target_and_preserve_other_routes(emulator):
    _, endpoint, _ = emulator()
    ec2 = ec2_client(endpoint)
    vpc, _, interface, table = setup(ec2)
    gateway = ec2.create_internet_gateway()['InternetGateway']['InternetGatewayId']
    ec2.attach_internet_gateway(InternetGatewayId=gateway, VpcId=vpc)
    args = {'RouteTableId': table, 'DestinationCidrBlock': '10.97.1.42/24'}
    failure('InvalidParameterValue', ec2.create_route, **args, GatewayId=gateway)
    ec2.create_route(**args, NetworkInterfaceId=interface)
    before = routes(ec2, table)
    failure('InvalidParameterValue', ec2.replace_route, **args, GatewayId=gateway)
    assert routes(ec2, table) == before
    for destination in ['0.0.0.0/0', '10.0.0.0/8', '169.254.0.0/16', '192.0.2.0/24']:
        ec2.create_route(RouteTableId=table, DestinationCidrBlock=destination, GatewayId=gateway)
    ec2.delete_route(**args)
    assert '10.97.1.0/24' not in routes(ec2, table)
    assert len(routes(ec2, table)) == 5


def test_local_and_subnet_routes_accept_nat_target_and_recover_from_deletion(emulator):
    _, endpoint, _ = emulator()
    ec2 = ec2_client(endpoint)
    _, subnet, _, table = setup(ec2)
    nat = ec2.create_nat_gateway(SubnetId=subnet, ConnectivityType='private')['NatGateway']['NatGatewayId']
    local = {'RouteTableId': table, 'DestinationCidrBlock': '10.97.0.0/16'}
    specific = {'RouteTableId': table, 'DestinationCidrBlock': '10.97.1.0/24'}
    ec2.replace_route(**local, NatGatewayId=nat)
    ec2.create_route(**specific, NatGatewayId=nat)
    current = routes(ec2, table)
    assert all(r['NatGatewayId'] == nat and r['State'] == 'active' for r in current.values())
    assert current['10.97.0.0/16']['Origin'] == 'CreateRouteTable'
    assert current['10.97.1.0/24']['Origin'] == 'CreateRoute'
    ec2.delete_nat_gateway(NatGatewayId=nat)
    assert all(r['State'] == 'blackhole' for r in routes(ec2, table).values())
    failure('InvalidParameterValue', ec2.replace_route, **local, NatGatewayId=nat)
    ec2.replace_route(**local, LocalTarget=True)
    ec2.delete_route(**specific)
    assert routes(ec2, table) == {'10.97.0.0/16': {'DestinationCidrBlock': '10.97.0.0/16', 'GatewayId': 'local', 'State': 'active', 'Origin': 'CreateRouteTable'}}


def test_missing_instance_route_targets_preserve_existing_routes(emulator):
    _, endpoint, _ = emulator()
    ec2 = ec2_client(endpoint)
    _, _, interface, table = setup(ec2)
    destination = {'RouteTableId': table, 'DestinationCidrBlock': '192.0.2.0/24'}
    before = routes(ec2, table)
    failure('InvalidInstanceID.NotFound', ec2.create_route, **destination, InstanceId='i-00000000000000000')
    assert routes(ec2, table) == before
    ec2.create_route(**destination, NetworkInterfaceId=interface)
    before = routes(ec2, table)
    failure('InvalidInstanceID.NotFound', ec2.replace_route, **destination, InstanceId='i-00000000000000000')
    assert routes(ec2, table) == before
