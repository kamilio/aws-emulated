from concurrent.futures import ThreadPoolExecutor

from botocore.exceptions import ClientError

from test_ec2_acls import client, failure
from test_ec2_ipv6 import ranges, start, subnet_range, vpc


def reserve(api, subnet, cidr, kind='explicit', **kwargs):
    return api.create_subnet_cidr_reservation(
        SubnetId=subnet, Cidr=cidr, ReservationType=kind, **kwargs)['SubnetCidrReservation']


def test_reserved_ranges_affect_real_allocations_and_capacity(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint)
    vid = vpc(api)['VpcId']
    subnet = api.create_subnet(VpcId=vid, CidrBlock='10.94.0.0/27')['Subnet']['SubnetId']

    def free():
        return api.describe_subnets(SubnetIds=[subnet])['Subnets'][0]['AvailableIpAddressCount']

    def allocate(**kwargs):
        return api.create_network_interface(SubnetId=subnet, **kwargs)['NetworkInterface']

    original = allocate()
    assert original['PrivateIpAddress'] == '10.94.0.4' and free() == 26
    prefix = reserve(api, subnet, '10.94.0.0/28', 'prefix')
    assert free() == 15
    explicit = reserve(api, subnet, '10.94.0.16/29', Description='workers')
    assert explicit['Description'] == 'workers' and free() == 15
    failure('InvalidParameterValue', allocate, PrivateIpAddress='10.94.0.7')
    failure('InvalidParameterValue', reserve, api=api, subnet=subnet, cidr='10.94.0.16/30')
    failure('InvalidParameterValue', reserve, api=api, subnet=subnet, cidr='10.94.1.0/28')
    assert allocate()['PrivateIpAddress'] == '10.94.0.24'
    manual = allocate(PrivateIpAddress='10.94.0.17')
    assert free() == 13
    process.kill()
    process.wait(timeout=10)
    start(emulator)
    assert free() == 13
    for item in (explicit, prefix):
        deleted = api.delete_subnet_cidr_reservation(SubnetCidrReservationId=item['SubnetCidrReservationId'])
        assert deleted['DeletedSubnetCidrReservation'] == item
    assert free() == 24
    assert allocate()['PrivateIpAddress'] == '10.94.0.5'
    for eni in (original, manual):
        found = api.describe_network_interfaces(NetworkInterfaceIds=[eni['NetworkInterfaceId']])
        assert found['NetworkInterfaces'][0]['PrivateIpAddress'] == eni['PrivateIpAddress']


def test_ipv6_reservation_jump_exhaustion_and_disassociation(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    network = vpc(api)
    block = subnet_range(network)
    subnet = api.create_subnet(VpcId=network['VpcId'], CidrBlock='10.94.0.0/28',
                               Ipv6CidrBlock=str(block))['Subnet']
    sid = subnet['SubnetId']
    lower, upper = block.subnets()
    first = reserve(api, sid, str(lower))
    assert api.get_subnet_cidr_reservations(SubnetId=sid)['SubnetIpv6CidrReservations'] == [first]
    failure('DependencyViolation', api.disassociate_subnet_cidr_block, AssociationId=ranges(subnet)[0]['AssociationId'])
    eni = api.create_network_interface(SubnetId=sid, Ipv6AddressCount=1)['NetworkInterface']
    assert eni['Ipv6Addresses'][0]['Ipv6Address'] == str(upper.network_address)
    reserve(api, sid, str(upper), 'prefix')
    failure('InsufficientFreeAddressesInSubnet', api.create_network_interface, SubnetId=sid, Ipv6AddressCount=1)
    manual = str(lower.network_address + 9)
    assert api.assign_ipv6_addresses(NetworkInterfaceId=eni['NetworkInterfaceId'],
                                     Ipv6Addresses=[manual])['AssignedIpv6Addresses'] == [manual]
    assert len(api.describe_network_interfaces()['NetworkInterfaces']) == 1


def test_concurrent_claims_tags_scoped_pagination_and_subnet_delete(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    sid = api.create_subnet(VpcId=vpc(api)['VpcId'], CidrBlock='10.94.0.0/24')['Subnet']['SubnetId']

    def claim(_):
        try:
            return reserve(api, sid, '10.94.0.16/28')['SubnetCidrReservationId']
        except ClientError as exc:
            assert exc.response['Error']['Code'] == 'InvalidParameterValue'
    with ThreadPoolExecutor(max_workers=6) as pool:
        winner, = filter(None, pool.map(claim, range(6)))
    api.create_tags(Resources=[winner], Tags=[{'Key':'pool', 'Value':'jobs'}])
    for i in range(2, 7):
        reserve(api, sid, f'10.94.0.{16*i}/28', 'prefix')
    key = 'SubnetIpv4CidrReservations'
    page = api.get_subnet_cidr_reservations(SubnetId=sid, MaxResults=5)
    assert len(page[key]) == 5
    tail = api.get_subnet_cidr_reservations(SubnetId=sid, NextToken=page['NextToken'])
    assert len({r['SubnetCidrReservationId'] for r in page[key] + tail[key]}) == 6
    filters = [{'Name':'tag:pool','Values':['jobs']}, {'Name':'reservationType','Values':['explicit']}]
    assert api.get_subnet_cidr_reservations(SubnetId=sid, Filters=filters)[key][0]['SubnetCidrReservationId'] == winner
    failure('InvalidNextToken', api.get_subnet_cidr_reservations, SubnetId=sid, Filters=filters, NextToken=page['NextToken'])
    failure('InvalidSubnetID.NotFound', client(endpoint, region='us-west-2').get_subnet_cidr_reservations, SubnetId=sid)
    api.delete_subnet(SubnetId=sid)
    failure('InvalidSubnetCidrReservationId.NotFound', api.delete_subnet_cidr_reservation, SubnetCidrReservationId=winner)


def test_explicit_range_can_exhaust_automatic_allocation(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    subnet = api.create_subnet(VpcId=vpc(api)['VpcId'], CidrBlock='10.94.0.0/28')['Subnet']['SubnetId']
    reservation = reserve(api, subnet, '10.94.0.0/28')
    failure('InsufficientFreeAddressesInSubnet', api.create_network_interface, SubnetId=subnet)
    assert api.describe_subnets(SubnetIds=[subnet])['Subnets'][0]['AvailableIpAddressCount'] == 11
    api.create_network_interface(SubnetId=subnet, PrivateIpAddress='10.94.0.4')
    api.delete_subnet_cidr_reservation(SubnetCidrReservationId=reservation['SubnetCidrReservationId'])
    assert api.create_network_interface(SubnetId=subnet)['NetworkInterface']['PrivateIpAddress'] == '10.94.0.5'
