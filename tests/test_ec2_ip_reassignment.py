import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor

import pytest
from botocore.exceptions import ClientError
from test_ec2_acls import client, failure


def network(ec2):
    vpc = ec2.create_vpc(CidrBlock='10.96.0.0/16')['Vpc']['VpcId']
    return ec2.create_subnet(VpcId=vpc, CidrBlock='10.96.0.0/24')['Subnet']['SubnetId']


def interface(ec2, subnet, primary, secondary=None):
    return ec2.create_network_interface(SubnetId=subnet, PrivateIpAddress=primary,
        **({'PrivateIpAddresses':[{'PrivateIpAddress':secondary, 'Primary':False}]} if secondary else {}))['NetworkInterface']['NetworkInterfaceId']


def snapshot(ec2, subnet):
    interfaces = ec2.describe_network_interfaces(Filters=[{'Name':'subnet-id', 'Values':[subnet]}])['NetworkInterfaces']
    return {i['NetworkInterfaceId']: i['PrivateIpAddresses'] for i in interfaces}, ec2.describe_subnets(SubnetIds=[subnet])['Subnets'][0]['AvailableIpAddressCount']


def test_reassign_multiple_owners_replay_scope_capacity_and_restart(emulator):
    process, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    ec2 = client(endpoint)
    subnet = network(ec2)
    a = interface(ec2, subnet, '10.96.0.10', '10.96.0.99')
    b = interface(ec2, subnet, '10.96.0.11', '10.96.0.100')
    target = interface(ec2, subnet, '10.96.0.12')
    isolated = []
    for other in [ec2, client(endpoint, region='us-west-2'), client(endpoint, account='234567890123')]:
        other_subnet = network(other)
        interface(other, other_subnet, '10.96.0.10', '10.96.0.99')
        isolated.append((other, other_subnet, snapshot(other, other_subnet)))
    initial, free = snapshot(ec2, subnet)
    failure('InvalidIPAddress.InUse', ec2.assign_private_ip_addresses, NetworkInterfaceId=target, PrivateIpAddresses=['10.96.0.99'])
    assert snapshot(ec2, subnet) == (initial, free)
    requested = ['10.96.0.99', '10.96.0.100', '10.96.0.12']
    for options in [{'AllowReassignment':True}, {}, {'AllowReassignment':False}]:
        result = ec2.assign_private_ip_addresses(NetworkInterfaceId=target, PrivateIpAddresses=requested, **options)
        assert result['AssignedPrivateIpAddresses'] == [{'PrivateIpAddress':ip} for ip in requested]
        state, available = snapshot(ec2, subnet)
        assert available == free
        assert [ip['PrivateIpAddress'] for ip in state[a]] == ['10.96.0.10']
        assert [ip['PrivateIpAddress'] for ip in state[b]] == ['10.96.0.11']
        assert [ip['PrivateIpAddress'] for ip in state[target]] == ['10.96.0.12', *requested[:2]]
        assert state[target][0]['Primary'] and not any(ip['Primary'] for ip in state[target][1:])
    for other, other_subnet, before in isolated:
        assert snapshot(other, other_subnet) == before
        if other is not ec2:
            failure('InvalidNetworkInterfaceID.NotFound', other.assign_private_ip_addresses, NetworkInterfaceId=target, PrivateIpAddresses=['10.96.0.99'], AllowReassignment=True)
    process.kill(); process.wait(timeout=15); emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    assert snapshot(ec2, subnet) == (state, free)
    # Moving one address and allocating another consumes just one new slot.
    ec2.assign_private_ip_addresses(NetworkInterfaceId=a, PrivateIpAddresses=['10.96.0.99', '10.96.0.101'], AllowReassignment=True)
    assert snapshot(ec2, subnet)[1] == free - 1
    result = ec2.assign_private_ip_addresses(NetworkInterfaceId=a, SecondaryPrivateIpAddressCount=2, AllowReassignment=True)
    assert len(result['AssignedPrivateIpAddresses']) == 2
    assert snapshot(ec2, subnet)[1] == free - 3


def test_invalid_reassignment_batches_are_atomic(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    ec2 = client(endpoint)
    subnet = network(ec2)
    interface(ec2, subnet, '10.96.0.10', '10.96.0.99')
    target = interface(ec2, subnet, '10.96.0.11', '10.96.0.100')
    before = snapshot(ec2, subnet)
    for invalid, code in [
        ('10.96.0.10', 'InvalidIPAddress.InUse'),
        ('10.96.0.99', 'InvalidIPAddress.InUse'),
        ('10.96.1.99', 'InvalidParameterValue'),
        ('10.96.0.0', 'InvalidParameterValue'),
        ('10.96.0.255', 'InvalidParameterValue'),
        ('invalid', 'InvalidParameterValue'),
    ]:
        failure(code, ec2.assign_private_ip_addresses, NetworkInterfaceId=target, PrivateIpAddresses=['10.96.0.99', invalid], AllowReassignment=True)
        assert snapshot(ec2, subnet) == before
    failure('InvalidIPAddress.InUse', ec2.assign_private_ip_addresses, NetworkInterfaceId=target, PrivateIpAddresses=['10.96.0.100'] * 2, AllowReassignment=True)
    failure('InvalidParameterValue', ec2.assign_private_ip_addresses, NetworkInterfaceId=target, PrivateIpAddresses=['10.96.0.99'], SecondaryPrivateIpAddressCount=1, AllowReassignment=True)
    assert snapshot(ec2, subnet) == before


@pytest.mark.parametrize('failed_write', ['source', 'target', 'subnet'])
def test_reassignment_storage_failure_rolls_back_every_interface(emulator, failed_write):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    ec2 = client(endpoint)
    subnet = network(ec2)
    sources = [interface(ec2, subnet, '10.96.0.'+str(10+n), '10.96.0.'+str(99+n)) for n in range(2)]
    target = interface(ec2, subnet, '10.96.0.12')
    before = snapshot(ec2, subnet)
    rejected = {'source':sorted(sources)[-1], 'target':target, 'subnet':subnet}[failed_write]
    with sqlite3.connect(database) as db:
        db.execute(f"CREATE TRIGGER reject_move BEFORE UPDATE ON ec2_resources WHEN NEW.id='{rejected}' BEGIN SELECT RAISE(FAIL,'injected move write failure'); END")
    failure('InternalError', ec2.assign_private_ip_addresses, NetworkInterfaceId=target, PrivateIpAddresses=['10.96.0.99', '10.96.0.100', '10.96.0.101'], AllowReassignment=True)
    assert snapshot(ec2, subnet) == before
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_move')
    ec2.assign_private_ip_addresses(NetworkInterfaceId=target, PrivateIpAddresses=['10.96.0.99', '10.96.0.100'], AllowReassignment=True)
    assert snapshot(ec2, subnet)[1] == before[1]


@pytest.mark.parametrize('managed', ['requester', 'eks'])
def test_reassignment_cannot_take_service_owned_addresses(emulator, managed):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    ec2 = client(endpoint)
    subnet = network(ec2)
    source = interface(ec2, subnet, '10.96.0.10', '10.96.0.99')
    target = interface(ec2, subnet, '10.96.0.11')
    # Seed ownership directly so this guard also runs in EC2-only builds.
    with sqlite3.connect(database) as db:
        if managed == 'requester':
            db.execute("UPDATE ec2_resources SET document=json_set(document,'$.requesterManaged',json('true')) WHERE id=?", (source,))
        else:
            db.execute("UPDATE ec2_resources SET attributes=json_set(attributes,'$.runtime','eks') WHERE id=?", (source,))
    before = snapshot(ec2, subnet)
    failure('OperationNotPermitted', ec2.assign_private_ip_addresses, NetworkInterfaceId=target, PrivateIpAddresses=['10.96.0.99'], AllowReassignment=True)
    assert snapshot(ec2, subnet) == before


def test_concurrent_moves_leave_one_owner_and_preserve_capacity(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    ec2 = client(endpoint)
    subnet = network(ec2)
    targets = [interface(ec2, subnet, '10.96.0.'+str(10+n)) for n in range(3)]
    free = snapshot(ec2, subnet)[1]

    def assign(target, allow):
        try:
            ec2.assign_private_ip_addresses(NetworkInterfaceId=target, PrivateIpAddresses=['10.96.0.99'], AllowReassignment=allow)
            return target
        except ClientError as error:
            assert error.response['Error']['Code'] == 'InvalidIPAddress.InUse'
            return None

    with ThreadPoolExecutor(max_workers=3) as pool:
        claimed = list(pool.map(lambda target: assign(target, False), targets))
        assert len([owner for owner in claimed if owner]) == 1
        for _ in range(3):
            assert list(pool.map(lambda target: assign(target, True), targets)) == targets
            state, available = snapshot(ec2, subnet)
            assert available == free - 1
            assert sum(ip['PrivateIpAddress'] == '10.96.0.99' for ips in state.values() for ip in ips) == 1
