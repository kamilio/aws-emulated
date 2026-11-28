import os
import sqlite3

from test_ec2_acls import client, failure


def test_secondary_eips_are_independent_follow_private_moves_and_release(emulator):
    process, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    ec2 = client(endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.96.0.0/16')['Vpc']['VpcId']
    ec2.modify_vpc_attribute(VpcId=vpc, EnableDnsHostnames={'Value':True})
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.96.0.0/24')['Subnet']['SubnetId']
    gateway = ec2.create_internet_gateway()['InternetGateway']['InternetGatewayId']
    ec2.attach_internet_gateway(InternetGatewayId=gateway, VpcId=vpc)
    interfaces = [ec2.create_network_interface(SubnetId=subnet, PrivateIpAddress='10.96.0.'+str(10+n))['NetworkInterface']['NetworkInterfaceId'] for n in range(2)]
    ec2.assign_private_ip_addresses(NetworkInterfaceId=interfaces[0], PrivateIpAddresses=['10.96.0.99', '10.96.0.100'])
    allocations = [ec2.allocate_address()['AllocationId'] for _ in range(3)]

    def interface(index):
        return ec2.describe_network_interfaces(NetworkInterfaceIds=[interfaces[index]])['NetworkInterfaces'][0]

    def address(index):
        return ec2.describe_addresses(AllocationIds=[allocations[index]])['Addresses'][0]

    bindings = []
    for n, ip in enumerate(['10.96.0.10', '10.96.0.99', '10.96.0.100']):
        binding = ec2.associate_address(AllocationId=allocations[n], NetworkInterfaceId=interfaces[0], PrivateIpAddress=ip)['AssociationId']
        bindings.append(binding)
        assert ec2.associate_address(AllocationId=allocations[n], NetworkInterfaceId=interfaces[0], PrivateIpAddress=ip, AllowReassociation=False)['AssociationId'] == binding
    assert interface(0)['Association']['AssociationId'] == bindings[0]
    for ip, binding in zip(interface(0)['PrivateIpAddresses'], bindings):
        assert ip['Association']['AssociationId'] == binding
        assert ip['Association']['PublicDnsName'].startswith('ec2-')
    failure('Resource.AlreadyAssociated', ec2.associate_address, AllocationId=allocations[1], NetworkInterfaceId=interfaces[0], PrivateIpAddress='10.96.0.100', AllowReassociation=False)
    before = [address(i) for i in range(3)]
    before_interfaces = [interface(i) for i in range(2)]
    # Fail after planning removal from the source, before committing the EIP owner.
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_secondary BEFORE UPDATE ON ec2_resources WHEN NEW.kind='elastic-ip' BEGIN SELECT RAISE(FAIL,'injected secondary move failure'); END")
    failure('InternalError', ec2.assign_private_ip_addresses, NetworkInterfaceId=interfaces[1], PrivateIpAddresses=['10.96.0.99'], AllowReassignment=True)
    assert [address(i) for i in range(3)] == before
    assert [interface(i) for i in range(2)] == before_interfaces
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_secondary')
    ec2.assign_private_ip_addresses(NetworkInterfaceId=interfaces[1], PrivateIpAddresses=['10.96.0.99'], AllowReassignment=True)
    assert address(1)['NetworkInterfaceId'] == interfaces[1]
    assert address(1)['AssociationId'] == bindings[1]
    assert address(0) == before[0] and address(2) == before[2]
    assert interface(0)['Association']['AssociationId'] == bindings[0]
    assert 'Association' not in interface(1)
    assert interface(1)['PrivateIpAddresses'][1]['Association']['AssociationId'] == bindings[1]
    failure('InvalidParameterValue', ec2.unassign_private_ip_addresses, NetworkInterfaceId=interfaces[1], PrivateIpAddresses=['10.96.0.99'])
    # Reassociation on one ENI must distinguish primary and secondary addresses.
    primary = ec2.associate_address(AllocationId=allocations[2], NetworkInterfaceId=interfaces[0])['AssociationId']
    assert primary != bindings[2] and 'AssociationId' not in address(0)
    assert interface(0)['Association']['AssociationId'] == primary
    assert 'Association' not in interface(0)['PrivateIpAddresses'][1]
    process.kill(); process.wait(timeout=15); emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'))
    assert address(1)['AssociationId'] == bindings[1]
    assert address(2)['AssociationId'] == primary
    ec2.disassociate_address(AssociationId=primary)
    # A secondary EIP alone still prevents detaching its internet gateway.
    failure('DependencyViolation', ec2.detach_internet_gateway, InternetGatewayId=gateway, VpcId=vpc)
    ec2.delete_network_interface(NetworkInterfaceId=interfaces[1])
    assert 'AssociationId' not in address(1)
    ec2.delete_network_interface(NetworkInterfaceId=interfaces[0])
    for allocation in allocations:
        ec2.release_address(AllocationId=allocation)
    ec2.delete_subnet(SubnetId=subnet)
    ec2.detach_internet_gateway(InternetGatewayId=gateway, VpcId=vpc)
    ec2.delete_internet_gateway(InternetGatewayId=gateway)
    ec2.delete_vpc(VpcId=vpc)
