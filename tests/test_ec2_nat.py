import os
from test_ec2_acls import client, failure


def test_nat_gateway_ownership_routes_idempotency_restart_and_cleanup(emulator):
    process, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    ec2 = client(endpoint)
    vpc = ec2.create_vpc(CidrBlock="10.232.0.0/16")["Vpc"]["VpcId"]
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock="10.232.1.0/24")["Subnet"]["SubnetId"]
    eip = ec2.allocate_address(Domain="vpc")["AllocationId"]
    request = dict(SubnetId=subnet, AllocationId=eip, PrivateIpAddress="10.232.1.10", ClientToken="nat-create", TagSpecifications=[{"ResourceType": "natgateway", "Tags": [{"Key": "Name", "Value": "public"}]}])
    failure("Gateway.NotAttached", ec2.create_nat_gateway, **request)
    assert not ec2.describe_network_interfaces()["NetworkInterfaces"]
    igw = ec2.create_internet_gateway()["InternetGateway"]["InternetGatewayId"]
    ec2.attach_internet_gateway(InternetGatewayId=igw, VpcId=vpc)
    gateway = ec2.create_nat_gateway(**request)["NatGateway"]
    nat = gateway["NatGatewayId"]
    assert gateway["State"] == "available" and gateway["ConnectivityType"] == "public"
    assert gateway["AvailabilityMode"] == "zonal"
    address = gateway["NatGatewayAddresses"][0]
    eni = address["NetworkInterfaceId"]
    assert address["AllocationId"] == eip and address["PrivateIp"] == "10.232.1.10"
    assert address["IsPrimary"] and address["Status"] == "succeeded"
    assert ec2.create_nat_gateway(**request)["NatGateway"]["NatGatewayId"] == nat
    failure("IdempotentParameterMismatch", ec2.create_nat_gateway, **dict(request, PrivateIpAddress="10.232.1.11"))
    failure("Resource.AlreadyAssociated", ec2.create_nat_gateway, SubnetId=subnet, AllocationId=eip)
    assert len(ec2.describe_network_interfaces()["NetworkInterfaces"]) == 1
    interface = ec2.describe_network_interfaces(NetworkInterfaceIds=[eni])["NetworkInterfaces"][0]
    assert interface["RequesterManaged"] and interface["Status"] == "in-use"
    assert interface["InterfaceType"] == "nat_gateway" and interface["Groups"] == []
    assert interface["Association"]["AllocationId"] == eip
    failure("InvalidParameterValue", ec2.delete_network_interface, NetworkInterfaceId=eni)
    failure("OperationNotPermitted", ec2.modify_network_interface_attribute, NetworkInterfaceId=eni, Description={"Value": "changed"})
    failure("OperationNotPermitted", ec2.disassociate_address, AssociationId=address["AssociationId"])
    failure("InvalidIPAddress.InUse", ec2.release_address, AllocationId=eip)
    failure("DependencyViolation", ec2.delete_subnet, SubnetId=subnet)
    failure("DependencyViolation", ec2.detach_internet_gateway, InternetGatewayId=igw, VpcId=vpc)
    assert ec2.describe_subnets(SubnetIds=[subnet])["Subnets"][0]["AvailableIpAddressCount"] == 250
    table = ec2.create_route_table(VpcId=vpc)["RouteTable"]["RouteTableId"]
    ec2.create_route(RouteTableId=table, DestinationCidrBlock="0.0.0.0/0", NatGatewayId=nat)
    def route():
        return next(r for r in ec2.describe_route_tables(RouteTableIds=[table])["RouteTables"][0]["Routes"] if r.get("DestinationCidrBlock") == "0.0.0.0/0")
    assert route()["NatGatewayId"] == nat and route()["State"] == "active"
    for other in [client(endpoint, region="us-west-2"), client(endpoint, account="999999999999")]:
        failure("NatGatewayNotFound", other.describe_nat_gateways, NatGatewayIds=[nat])
        assert other.describe_nat_gateways()["NatGateways"] == []
    ec2.create_tags(Resources=[nat], Tags=[{"Key": "Name", "Value": "updated"}])
    process.kill(); process.wait(timeout=15); emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    assert ec2.create_nat_gateway(**request)["NatGateway"]["NatGatewayId"] == nat
    assert ec2.describe_addresses(AllocationIds=[eip])["Addresses"][0]["AssociationId"] == address["AssociationId"]
    found = ec2.describe_nat_gateways(Filter=[{"Name": "tag:Name", "Values": ["updated"]}])["NatGateways"]
    assert [g["NatGatewayId"] for g in found] == [nat]
    ec2.delete_nat_gateway(NatGatewayId=nat)
    ec2.delete_nat_gateway(NatGatewayId=nat)
    assert ec2.create_nat_gateway(**request)["NatGateway"]["State"] == "deleted"
    assert route()["State"] == "blackhole"
    failure("InvalidAssociationID.NotFound", ec2.disassociate_address, AssociationId=address["AssociationId"])
    assert "AssociationId" not in ec2.describe_addresses(AllocationIds=[eip])["Addresses"][0]
    failure("InvalidNetworkInterfaceID.NotFound", ec2.describe_network_interfaces, NetworkInterfaceIds=[eni])
    assert ec2.describe_subnets(SubnetIds=[subnet])["Subnets"][0]["AvailableIpAddressCount"] == 251
    ec2.release_address(AllocationId=eip)
    ec2.delete_route_table(RouteTableId=table)
    ec2.delete_subnet(SubnetId=subnet)
    ec2.detach_internet_gateway(InternetGatewayId=igw, VpcId=vpc)
    ec2.delete_internet_gateway(InternetGatewayId=igw)
    ec2.delete_vpc(VpcId=vpc)
    ec2.delete_nat_gateway(NatGatewayId=nat)


def test_private_nat_rejects_invalid_creates_without_leaking_interfaces(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    ec2 = client(endpoint)
    vpc = ec2.create_vpc(CidrBlock="10.233.0.0/16")["Vpc"]["VpcId"]
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock="10.233.1.0/28")["Subnet"]["SubnetId"]
    for kwargs in [dict(AllocationId="eipalloc-missing"), dict(PrivateIpAddress="10.233.1.0")]:
        failure("InvalidParameterValue", ec2.create_nat_gateway, SubnetId=subnet, ConnectivityType="private", **kwargs)
    failure("NotImplemented", ec2.create_nat_gateway, SubnetId=subnet, AvailabilityMode="regional")
    failure("NotImplemented", ec2.create_nat_gateway, SubnetId=subnet, ConnectivityType="private", SecondaryPrivateIpAddressCount=2)
    assert not ec2.describe_network_interfaces()["NetworkInterfaces"]
    gateway = ec2.create_nat_gateway(SubnetId=subnet, ConnectivityType="private")["NatGateway"]
    assert "PublicIp" not in gateway["NatGatewayAddresses"][0]
    assert "AllocationId" not in gateway["NatGatewayAddresses"][0]
    other_vpc = ec2.create_vpc(CidrBlock="10.234.0.0/16")["Vpc"]["VpcId"]
    table = ec2.create_route_table(VpcId=other_vpc)["RouteTable"]["RouteTableId"]
    failure("InvalidParameterValue", ec2.create_route, RouteTableId=table, DestinationCidrBlock="0.0.0.0/0", NatGatewayId=gateway["NatGatewayId"])
    ec2.delete_nat_gateway(NatGatewayId=gateway["NatGatewayId"])
    ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=vpc)
    ec2.delete_route_table(RouteTableId=table)
    ec2.delete_vpc(VpcId=other_vpc)


def test_nat_failed_writes_rollback_addresses_interfaces_and_capacity(emulator):
    import sqlite3

    _, endpoint, database = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    ec2 = client(endpoint)
    vpc = ec2.create_vpc(CidrBlock="10.235.0.0/16")["Vpc"]["VpcId"]
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock="10.235.1.0/24")["Subnet"]["SubnetId"]
    igw = ec2.create_internet_gateway()["InternetGateway"]["InternetGatewayId"]
    ec2.attach_internet_gateway(InternetGatewayId=igw, VpcId=vpc)
    eip = ec2.allocate_address()["AllocationId"]
    request = dict(SubnetId=subnet, AllocationId=eip, ClientToken="rollback-nat")

    def capacity():
        return ec2.describe_subnets(SubnetIds=[subnet])["Subnets"][0]["AvailableIpAddressCount"]

    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_nat_insert BEFORE INSERT ON ec2_resources WHEN NEW.kind='natgateway' BEGIN SELECT RAISE(ABORT,'injected NAT write failure'); END")
    failure("InternalError", ec2.create_nat_gateway, **request)
    assert not ec2.describe_nat_gateways()["NatGateways"]
    assert not ec2.describe_network_interfaces()["NetworkInterfaces"]
    assert "AssociationId" not in ec2.describe_addresses(AllocationIds=[eip])["Addresses"][0]
    assert capacity() == 251
    with sqlite3.connect(database) as db:
        db.execute("DROP TRIGGER fail_nat_insert")
    gateway = ec2.create_nat_gateway(**request)["NatGateway"]
    nat = gateway["NatGatewayId"]
    address = gateway["NatGatewayAddresses"][0]
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_nat_delete BEFORE UPDATE ON ec2_resources WHEN NEW.kind='natgateway' BEGIN SELECT RAISE(ABORT,'injected NAT deletion failure'); END")
    failure("InternalError", ec2.delete_nat_gateway, NatGatewayId=nat)
    assert ec2.describe_nat_gateways(NatGatewayIds=[nat])["NatGateways"][0]["State"] == "available"
    assert ec2.describe_network_interfaces(NetworkInterfaceIds=[address["NetworkInterfaceId"]])["NetworkInterfaces"]
    assert ec2.describe_addresses(AllocationIds=[eip])["Addresses"][0]["AssociationId"] == address["AssociationId"]
    assert capacity() == 250
    with sqlite3.connect(database) as db:
        db.execute("DROP TRIGGER fail_nat_delete")
    ec2.delete_nat_gateway(NatGatewayId=nat)
    assert capacity() == 251
    ec2.release_address(AllocationId=eip)
    ec2.delete_subnet(SubnetId=subnet)
    ec2.detach_internet_gateway(InternetGatewayId=igw, VpcId=vpc)
    ec2.delete_internet_gateway(InternetGatewayId=igw)
    ec2.delete_vpc(VpcId=vpc)
