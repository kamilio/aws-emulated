import os
import ipaddress

from test_ec2_acls import client, failure


def test_elastic_ip_allocation_tags_restart_and_scope(emulator):
    process, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    ec2 = client(endpoint)
    first = ec2.allocate_address(Domain="vpc", TagSpecifications=[{"ResourceType": "elastic-ip", "Tags": [{"Key": "Name", "Value": "nat"}]}])
    second = ec2.allocate_address()
    allocation = first["AllocationId"]
    assert first["Domain"] == "vpc" and first["PublicIpv4Pool"] == "amazon"
    assert first["NetworkBorderGroup"] == "us-east-1"
    assert first["PublicIp"] != second["PublicIp"]
    assert ipaddress.ip_address(first["PublicIp"]) in ipaddress.ip_network("203.0.113.0/24")
    assert ec2.describe_addresses(PublicIps=[first["PublicIp"]])["Addresses"][0]["AllocationId"] == allocation
    filtered = ec2.describe_addresses(Filters=[{"Name": "tag:Name", "Values": ["nat"]}])["Addresses"]
    assert [a["AllocationId"] for a in filtered] == [allocation]
    attrs = ec2.describe_addresses_attribute(AllocationIds=[allocation], Attribute="domain-name")["Addresses"]
    assert attrs == [{"AllocationId": allocation, "PublicIp": first["PublicIp"]}]
    ec2.create_tags(Resources=[allocation], Tags=[{"Key": "Name", "Value": "updated"}])
    for other in [client(endpoint, region="us-west-2"), client(endpoint, account="999999999999")]:
        assert other.describe_addresses()["Addresses"] == []
        failure("InvalidAllocationID.NotFound", other.release_address, AllocationId=allocation)
    failure("InvalidParameterValue", ec2.release_address, AllocationId=allocation, NetworkBorderGroup="us-west-2")
    for kwargs in [dict(Address="8.8.8.8"), dict(PublicIpv4Pool="custom"), dict(NetworkBorderGroup="us-west-2")]:
        failure("NotImplemented", ec2.allocate_address, **kwargs)
    process.kill(); process.wait(timeout=15); emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    persisted = ec2.describe_addresses(AllocationIds=[allocation])["Addresses"][0]
    assert persisted["Tags"] == [{"Key": "Name", "Value": "updated"}]
    assert persisted["PublicIp"] == first["PublicIp"]
    ec2.release_address(AllocationId=allocation)
    failure("InvalidAllocationID.NotFound", ec2.describe_addresses, AllocationIds=[allocation])
    failure("InvalidAddress.NotFound", ec2.describe_addresses, PublicIps=[first["PublicIp"]])
    ec2.release_address(AllocationId=second["AllocationId"])
    assert ec2.describe_addresses()["Addresses"] == []
