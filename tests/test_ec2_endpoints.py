import json
import os
import sqlite3

from test_ec2_acls import client, failure


def test_gateway_endpoint_routes_policy_scope_and_restart(emulator):
    process, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    ec2 = client(endpoint)
    name = "com.amazonaws.us-east-1.s3"
    service = ec2.describe_vpc_endpoint_services(ServiceNames=[name], Filters=[{"Name": "service-type", "Values": ["Gateway"]}])
    assert service["ServiceNames"] == [name]
    assert service["ServiceDetails"][0]["ServiceType"] == [{"ServiceType": "Gateway"}]
    assert not ec2.describe_vpc_endpoint_services(Filters=[{"Name": "service-type", "Values": ["Interface"]}])["ServiceDetails"]
    prefix = ec2.describe_prefix_lists(Filters=[{"Name": "prefix-list-name", "Values": [name]}])["PrefixLists"][0]
    assert prefix["Cidrs"] == ["198.51.100.0/25"]
    vpc = ec2.create_vpc(CidrBlock="10.238.0.0/16")["Vpc"]["VpcId"]
    tables = [ec2.create_route_table(VpcId=vpc)["RouteTable"]["RouteTableId"] for _ in range(2)]
    request = dict(VpcId=vpc, ServiceName=name, VpcEndpointType="Gateway", RouteTableIds=[tables[0]], ClientToken="endpoint-token")
    endpoint_id = ec2.create_vpc_endpoint(**request)["VpcEndpoint"]["VpcEndpointId"]
    assert ec2.create_vpc_endpoint(**request)["VpcEndpoint"]["VpcEndpointId"] == endpoint_id
    filters = [{"Name": "vpc-endpoint-state", "Values": ["available"]}, {"Name": "service-region", "Values": ["us-east-1"]}, {"Name": "ip-address-type", "Values": ["ipv4"]}]
    assert [e["VpcEndpointId"] for e in ec2.describe_vpc_endpoints(Filters=filters)["VpcEndpoints"]] == [endpoint_id]
    failure("IdempotentParameterMismatch", ec2.create_vpc_endpoint, **dict(request, RouteTableIds=tables))

    def routes(table):
        return [r for r in ec2.describe_route_tables(RouteTableIds=[table])["RouteTables"][0]["Routes"] if r.get("GatewayId") == endpoint_id]

    assert routes(tables[0]) == [{"DestinationPrefixListId": prefix["PrefixListId"], "GatewayId": endpoint_id, "State": "active", "Origin": "CreateRoute"}]
    assert not routes(tables[1])
    failure("RouteAlreadyExists", ec2.create_vpc_endpoint, **dict(request, ClientToken="other"))
    assert len(ec2.describe_vpc_endpoints()["VpcEndpoints"]) == 1
    policy = {"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Principal": "*", "Action": "s3:GetObject", "Resource": "*"}]}
    ec2.modify_vpc_endpoint(VpcEndpointId=endpoint_id, AddRouteTableIds=[tables[1]], RemoveRouteTableIds=[tables[0]], PolicyDocument=json.dumps(policy))
    assert not routes(tables[0]) and routes(tables[1])
    failure("InvalidParameterValue", ec2.modify_vpc_endpoint, VpcEndpointId=endpoint_id, PolicyDocument="{}", AddRouteTableIds=[tables[0]])
    assert not routes(tables[0])
    other_vpc = ec2.create_vpc(CidrBlock="10.239.0.0/16")["Vpc"]["VpcId"]
    other_table = ec2.create_route_table(VpcId=other_vpc)["RouteTable"]["RouteTableId"]
    failure("InvalidParameterValue", ec2.modify_vpc_endpoint, VpcEndpointId=endpoint_id, AddRouteTableIds=[other_table])
    for other in [client(endpoint, region="us-west-2"), client(endpoint, account="999999999999")]:
        failure("InvalidVpcEndpointId.NotFound", other.describe_vpc_endpoints, VpcEndpointIds=[endpoint_id])
        assert not other.describe_vpc_endpoints()["VpcEndpoints"]
    ec2.create_tags(Resources=[endpoint_id], Tags=[{"Key": "Name", "Value": "storage"}])
    process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    found = ec2.describe_vpc_endpoints(Filters=[{"Name": "tag:Name", "Values": ["storage"]}])["VpcEndpoints"][0]
    assert json.loads(found["PolicyDocument"]) == policy and found["RouteTableIds"] == [tables[1]]
    assert routes(tables[1])
    ec2.modify_vpc_endpoint(VpcEndpointId=endpoint_id, ResetPolicy=True)
    reset = ec2.describe_vpc_endpoints(VpcEndpointIds=[endpoint_id])["VpcEndpoints"][0]
    assert json.loads(reset["PolicyDocument"])["Statement"][0]["Action"] == "*"
    ec2.delete_route_table(RouteTableId=tables[1])
    assert not ec2.describe_vpc_endpoints(VpcEndpointIds=[endpoint_id])["VpcEndpoints"][0]["RouteTableIds"]
    ec2.delete_route_table(RouteTableId=tables[0])
    failure("DependencyViolation", ec2.delete_vpc, VpcId=vpc)
    deleted = ec2.delete_vpc_endpoints(VpcEndpointIds=[endpoint_id, "vpce-00000000000000000"])
    assert len(deleted["Unsuccessful"]) == 1
    assert deleted["Unsuccessful"][0]["ResourceId"] == "vpce-00000000000000000"
    assert deleted["Unsuccessful"][0]["Error"]["Code"] == "InvalidVpcEndpointId.NotFound"
    ec2.delete_vpc(VpcId=vpc)
    ec2.delete_route_table(RouteTableId=other_table)
    ec2.delete_vpc(VpcId=other_vpc)


def test_gateway_endpoint_failed_writes_preserve_routes(emulator):
    _, endpoint, database = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    ec2 = client(endpoint)
    vpc = ec2.create_vpc(CidrBlock="10.240.0.0/16")["Vpc"]["VpcId"]
    table = ec2.create_route_table(VpcId=vpc)["RouteTable"]["RouteTableId"]
    request = dict(VpcId=vpc, ServiceName="com.amazonaws.us-east-1.dynamodb", RouteTableIds=[table])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_endpoint BEFORE INSERT ON ec2_resources WHEN NEW.kind='vpc-endpoint' BEGIN SELECT RAISE(ABORT,'injected endpoint failure'); END")
    failure("InternalError", ec2.create_vpc_endpoint, **request)
    assert len(ec2.describe_route_tables(RouteTableIds=[table])["RouteTables"][0]["Routes"]) == 1
    with sqlite3.connect(database) as db:
        db.execute("DROP TRIGGER fail_endpoint")
    endpoint_id = ec2.create_vpc_endpoint(**request)["VpcEndpoint"]["VpcEndpointId"]
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_endpoint_delete BEFORE DELETE ON ec2_resources WHEN OLD.kind='vpc-endpoint' BEGIN SELECT RAISE(ABORT,'injected endpoint failure'); END")
    failure("InternalError", ec2.delete_vpc_endpoints, VpcEndpointIds=[endpoint_id])
    assert len(ec2.describe_route_tables(RouteTableIds=[table])["RouteTables"][0]["Routes"]) == 2
    assert ec2.describe_vpc_endpoints(VpcEndpointIds=[endpoint_id])["VpcEndpoints"][0]["State"] == "available"
    with sqlite3.connect(database) as db:
        db.execute("DROP TRIGGER fail_endpoint_delete")
    ec2.delete_vpc_endpoints(VpcEndpointIds=[endpoint_id])
    assert len(ec2.describe_route_tables(RouteTableIds=[table])["RouteTables"][0]["Routes"]) == 1
    ec2.delete_route_table(RouteTableId=table)
    ec2.delete_vpc(VpcId=vpc)
