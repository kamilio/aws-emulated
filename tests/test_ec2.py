import pytest
from botocore.exceptions import ClientError


def test_vpc_subnets_and_filters(aws, network):
    ec2 = aws("ec2")
    vpc, subnets = network
    ec2.create_tags(Resources=[vpc], Tags=[{"Key": "Name", "Value": "local-vpc"}])
    described = ec2.describe_vpcs(VpcIds=[vpc])["Vpcs"][0]
    assert described["CidrBlock"] == "10.88.0.0/16"
    found_tags = ec2.describe_tags(Filters=[{"Name": "resource-id", "Values": [vpc]}, {"Name": "key", "Values": ["Name"]}])["Tags"]
    assert found_tags == [{"ResourceId": vpc, "ResourceType": "vpc", "Key": "Name", "Value": "local-vpc"}]
    assert {tag["Key"]: tag["Value"] for tag in described["Tags"]}["Name"] == "local-vpc"
    listed = ec2.describe_subnets(Filters=[{"Name": "vpc-id", "Values": [vpc]}])["Subnets"]
    assert {subnet["SubnetId"] for subnet in listed} == set(subnets)
    assert all(subnet["AvailableIpAddressCount"] == 251 for subnet in listed)


def test_security_group_rule_lifecycle(aws, network, name):
    ec2 = aws("ec2")
    vpc, _ = network
    group = ec2.create_security_group(GroupName=name, Description="local", VpcId=vpc)["GroupId"]
    permission = {"IpProtocol": "tcp", "FromPort": 9092, "ToPort": 9092, "IpRanges": [{"CidrIp": "10.88.0.0/16"}]}
    try:
        ec2.authorize_security_group_ingress(GroupId=group, IpPermissions=[permission])
        described = ec2.describe_security_groups(GroupIds=[group])["SecurityGroups"][0]
        assert described["IpPermissions"][0]["FromPort"] == 9092
        ec2.revoke_security_group_ingress(GroupId=group, IpPermissions=[permission])
        assert not ec2.describe_security_groups(GroupIds=[group])["SecurityGroups"][0]["IpPermissions"]
    finally:
        ec2.delete_security_group(GroupId=group)


def test_vpc_deletion_preserves_dependencies(aws, network):
    ec2 = aws("ec2")
    vpc, subnets = network
    with pytest.raises(ClientError) as error:
        ec2.delete_vpc(VpcId=vpc)
    assert error.value.response["Error"]["Code"] == "DependencyViolation"
    assert len(ec2.describe_subnets(SubnetIds=subnets)["Subnets"]) == 2


def test_revoke_all_protocols_ignores_ports(aws, network, name):
    ec2 = aws("ec2")
    vpc, _ = network
    group = ec2.create_security_group(GroupName=name, Description="local", VpcId=vpc)["GroupId"]
    try:
        ec2.revoke_security_group_egress(GroupId=group, IpPermissions=[{
            "IpProtocol": "-1", "FromPort": 0, "ToPort": 0,
            "IpRanges": [{"CidrIp": "0.0.0.0/0"}],
        }])
        assert not ec2.describe_security_groups(GroupIds=[group])["SecurityGroups"][0]["IpPermissionsEgress"]
    finally:
        ec2.delete_security_group(GroupId=group)


def test_network_interface_addresses_attributes_and_dependencies(aws, network, name):
    ec2 = aws("ec2")
    vpc, subnets = network
    group = ec2.create_security_group(GroupName=name, Description="interface", VpcId=vpc)["GroupId"]
    eni = ec2.create_network_interface(SubnetId=subnets[0], Groups=[group], PrivateIpAddress="10.88.0.10", SecondaryPrivateIpAddressCount=2, TagSpecifications=[{"ResourceType": "network-interface", "Tags": [{"Key": "Name", "Value": name}]}])["NetworkInterface"]
    interface = eni["NetworkInterfaceId"]
    try:
        assert eni["PrivateIpAddress"] == "10.88.0.10"
        assert len(eni["PrivateIpAddresses"]) == 3
        assert sum(a["Primary"] for a in eni["PrivateIpAddresses"]) == 1
        assert eni["SourceDestCheck"] is True
        assert ec2.describe_subnets(SubnetIds=[subnets[0]])["Subnets"][0]["AvailableIpAddressCount"] == 248
        for operation, params in [(ec2.delete_subnet, {"SubnetId": subnets[0]}), (ec2.delete_security_group, {"GroupId": group})]:
            with pytest.raises(ClientError) as error:
                operation(**params)
            assert error.value.response["Error"]["Code"] == "DependencyViolation"
        ec2.modify_network_interface_attribute(NetworkInterfaceId=interface, SourceDestCheck={"Value": False})
        ec2.modify_network_interface_attribute(NetworkInterfaceId=interface, Description={"Value": "modified"})
        assert ec2.describe_network_interface_attribute(NetworkInterfaceId=interface, Attribute="sourceDestCheck")["SourceDestCheck"]["Value"] is False
        filtered = ec2.describe_network_interfaces(Filters=[{"Name": "group-id", "Values": [group]}, {"Name": "tag:Name", "Values": [name]}])["NetworkInterfaces"]
        assert [item["NetworkInterfaceId"] for item in filtered] == [interface]
        assert filtered[0]["Description"] == "modified"
        added = ec2.assign_private_ip_addresses(NetworkInterfaceId=interface, PrivateIpAddresses=["10.88.0.20"])["AssignedPrivateIpAddresses"]
        assert added == [{"PrivateIpAddress": "10.88.0.20"}]
        ec2.unassign_private_ip_addresses(NetworkInterfaceId=interface, PrivateIpAddresses=["10.88.0.20"])
        with pytest.raises(ClientError):
            ec2.unassign_private_ip_addresses(NetworkInterfaceId=interface, PrivateIpAddresses=["10.88.0.10"])
        with pytest.raises(ClientError):
            ec2.assign_private_ip_addresses(NetworkInterfaceId=interface, PrivateIpAddresses=["10.88.0.21", "10.88.0.10"])
        addresses = ec2.describe_network_interfaces(NetworkInterfaceIds=[interface])["NetworkInterfaces"][0]["PrivateIpAddresses"]
        assert len(addresses) == 3
        assert "10.88.0.21" not in {a["PrivateIpAddress"] for a in addresses}
    finally:
        ec2.delete_network_interface(NetworkInterfaceId=interface)
        ec2.delete_security_group(GroupId=group)
    assert ec2.describe_subnets(SubnetIds=[subnets[0]])["Subnets"][0]["AvailableIpAddressCount"] == 251
    with pytest.raises(ClientError) as error:
        ec2.describe_network_interfaces(NetworkInterfaceIds=[interface])
    assert error.value.response["Error"]["Code"] == "InvalidNetworkInterfaceID.NotFound"


def test_network_interface_allocation_exhaustion_and_reserved_addresses(aws):
    ec2 = aws("ec2")
    vpc = ec2.create_vpc(CidrBlock="10.91.0.0/16")["Vpc"]["VpcId"]
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock="10.91.0.0/28")["Subnet"]["SubnetId"]
    interfaces = []
    try:
        for address in ("10.91.0.0", "10.91.0.3", "10.91.0.15", "10.91.1.10"):
            with pytest.raises(ClientError):
                ec2.create_network_interface(SubnetId=subnet, PrivateIpAddress=address)
        eni = ec2.create_network_interface(SubnetId=subnet, SecondaryPrivateIpAddressCount=10)["NetworkInterface"]
        interfaces.append(eni["NetworkInterfaceId"])
        assert len(eni["PrivateIpAddresses"]) == 11
        assert len(eni["Groups"]) == 1 and eni["Groups"][0]["GroupName"] == "default"
        with pytest.raises(ClientError) as error:
            ec2.create_network_interface(SubnetId=subnet)
        assert error.value.response["Error"]["Code"] == "InsufficientFreeAddressesInSubnet"
        assert ec2.describe_subnets(SubnetIds=[subnet])["Subnets"][0]["AvailableIpAddressCount"] == 0
    finally:
        for interface in interfaces:
            ec2.delete_network_interface(NetworkInterfaceId=interface)
        ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)


def test_route_tables_gateway_and_association_replacement(aws, network):
    ec2 = aws("ec2")
    vpc, subnets = network
    gateway = ec2.create_internet_gateway()["InternetGateway"]["InternetGatewayId"]
    tables = [ec2.create_route_table(VpcId=vpc)["RouteTable"]["RouteTableId"] for _ in range(2)]
    association = None
    attached = False
    try:
        ec2.attach_internet_gateway(InternetGatewayId=gateway, VpcId=vpc)
        attached = True
        with pytest.raises(ClientError) as error:
            ec2.delete_internet_gateway(InternetGatewayId=gateway)
        assert error.value.response["Error"]["Code"] == "DependencyViolation"
        ec2.create_route(RouteTableId=tables[0], DestinationCidrBlock="0.0.0.7/0", GatewayId=gateway)
        with pytest.raises(ClientError) as error:
            ec2.create_route(RouteTableId=tables[0], DestinationCidrBlock="0.0.0.0/0", GatewayId=gateway)
        assert error.value.response["Error"]["Code"] == "RouteAlreadyExists"
        association = ec2.associate_route_table(RouteTableId=tables[0], SubnetId=subnets[0])["AssociationId"]
        with pytest.raises(ClientError) as error:
            ec2.delete_route_table(RouteTableId=tables[0])
        assert error.value.response["Error"]["Code"] == "DependencyViolation"
        old = association
        association = ec2.replace_route_table_association(AssociationId=association, RouteTableId=tables[1])["NewAssociationId"]
        assert association != old
        found = ec2.describe_route_tables(Filters=[{"Name": "association.subnet-id", "Values": [subnets[0]]}])["RouteTables"]
        assert [table["RouteTableId"] for table in found] == [tables[1]]
        assert found[0]["Associations"][0]["RouteTableAssociationId"] == association
        ec2.detach_internet_gateway(InternetGatewayId=gateway, VpcId=vpc)
        attached = False
        routes = ec2.describe_route_tables(RouteTableIds=[tables[0]])["RouteTables"][0]["Routes"]
        assert next(r for r in routes if r["DestinationCidrBlock"] == "0.0.0.0/0")["State"] == "blackhole"
        ec2.delete_route(RouteTableId=tables[0], DestinationCidrBlock="0.0.0.0/0")
        with pytest.raises(ClientError):
            ec2.delete_route(RouteTableId=tables[0], DestinationCidrBlock="10.88.0.0/16")
    finally:
        if association:
            ec2.disassociate_route_table(AssociationId=association)
        for table in tables:
            ec2.delete_route_table(RouteTableId=table)
        if attached:
            ec2.detach_internet_gateway(InternetGatewayId=gateway, VpcId=vpc)
        ec2.delete_internet_gateway(InternetGatewayId=gateway)


def test_main_route_table_replacement_and_zone_ids(aws, network):
    ec2 = aws("ec2")
    vpc, _ = network
    main = ec2.describe_route_tables(Filters=[{"Name": "vpc-id", "Values": [vpc]}, {"Name": "association.main", "Values": ["true"]}])["RouteTables"][0]
    replacement = ec2.create_route_table(VpcId=vpc)["RouteTable"]["RouteTableId"]
    association = ec2.replace_route_table_association(AssociationId=main["Associations"][0]["RouteTableAssociationId"], RouteTableId=replacement)["NewAssociationId"]
    try:
        table = ec2.describe_route_tables(RouteTableIds=[replacement])["RouteTables"][0]
        assert table["Associations"][0]["Main"] is True
        with pytest.raises(ClientError):
            ec2.disassociate_route_table(AssociationId=association)
    finally:
        ec2.replace_route_table_association(AssociationId=association, RouteTableId=main["RouteTableId"])
        ec2.delete_route_table(RouteTableId=replacement)
    zones = ec2.describe_availability_zones()["AvailabilityZones"]
    zone = zones[3]
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock="10.88.20.0/24", AvailabilityZoneId=zone["ZoneId"])["Subnet"]
    try:
        assert subnet["AvailabilityZoneId"] == zone["ZoneId"]
        assert subnet["AvailabilityZone"] == zone["ZoneName"]
    finally:
        ec2.delete_subnet(SubnetId=subnet["SubnetId"])
