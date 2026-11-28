import os
import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError


def client(endpoint, region="us-east-1", account="123456789012"):
    return boto3.client("ec2", endpoint_url=endpoint, region_name=region,
                        aws_access_key_id=account, aws_secret_access_key="local",
                        config=Config(retries={"max_attempts": 0}))


def failure(code, operation, **kwargs):
    with pytest.raises(ClientError) as error:
        operation(**kwargs)
    assert error.value.response["Error"]["Code"] == code


def test_acl_rules_associations_restart_and_scope(emulator):
    process, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    ec2 = client(endpoint)
    vpc = ec2.create_vpc(CidrBlock="10.230.0.0/16")["Vpc"]["VpcId"]
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock="10.230.1.0/24")["Subnet"]["SubnetId"]
    default = ec2.describe_network_acls(Filters=[{"Name": "default", "Values": ["true"]}, {"Name": "vpc-id", "Values": [vpc]}])["NetworkAcls"][0]
    assert default["IsDefault"] is True
    assert len([r for r in default["Entries"] if r["RuleNumber"] == 32767]) == 4
    acl = ec2.create_network_acl(VpcId=vpc, TagSpecifications=[{"ResourceType": "network-acl", "Tags": [{"Key": "Name", "Value": "custom"}]}])["NetworkAcl"]
    assert acl["IsDefault"] is False
    acl_id = acl["NetworkAclId"]
    rule = dict(NetworkAclId=acl_id, RuleNumber=100, Protocol="tcp", RuleAction="allow", Egress=False, CidrBlock="10.230.1.9/24", PortRange={"From": 80, "To": 443})
    ec2.create_network_acl_entry(**rule)
    ec2.create_network_acl_entry(NetworkAclId=acl_id, RuleNumber=100, Protocol="-1", RuleAction="allow", Egress=True, Ipv6CidrBlock="2001:db8::1234/64")
    failure("NetworkAclEntryAlreadyExists", ec2.create_network_acl_entry, **rule)
    failure("InvalidParameterValue", ec2.replace_network_acl_entry, **dict(rule, PortRange={"From": 443, "To": 80}))
    failure("InvalidParameterValue", ec2.create_network_acl_entry, **dict(rule, RuleNumber=32767))
    failure("InvalidParameterValue", ec2.create_network_acl_entry, **dict(rule, RuleNumber=101, Ipv6CidrBlock="::/0"))
    entries = ec2.describe_network_acls(NetworkAclIds=[acl_id])["NetworkAcls"][0]["Entries"]
    assert entries[0]["CidrBlock"] == "10.230.1.0/24" and entries[0]["PortRange"] == {"From": 80, "To": 443}
    ec2.replace_network_acl_entry(**dict(rule, Protocol="icmp", IcmpTypeCode={"Type": 8, "Code": -1}))
    assert ec2.describe_network_acls(NetworkAclIds=[acl_id])["NetworkAcls"][0]["Entries"][0]["IcmpTypeCode"] == {"Type": 8, "Code": -1}
    old = default["Associations"][0]["NetworkAclAssociationId"]
    new = ec2.replace_network_acl_association(AssociationId=old, NetworkAclId=acl_id)["NewAssociationId"]
    assert new != old
    assert not ec2.describe_network_acls(Filters=[{"Name":"association.association-id","Values":[old]}])["NetworkAcls"]
    assert [row["NetworkAclId"] for row in ec2.describe_network_acls(Filters=[{"Name":"association.association-id","Values":[new]}])["NetworkAcls"]] == [acl_id]
    failure("InvalidAssociationID.NotFound", ec2.replace_network_acl_association, AssociationId=old, NetworkAclId=acl_id)
    failure("DependencyViolation", ec2.delete_network_acl, NetworkAclId=acl_id)
    failure("CannotDelete", ec2.delete_network_acl, NetworkAclId=default["NetworkAclId"])
    foreign = ec2.create_vpc(CidrBlock="10.231.0.0/16")["Vpc"]["VpcId"]
    foreign_acl = ec2.describe_network_acls(Filters=[{"Name": "vpc-id", "Values": [foreign]}])["NetworkAcls"][0]["NetworkAclId"]
    failure("InvalidParameterValue", ec2.replace_network_acl_association, AssociationId=new, NetworkAclId=foreign_acl)
    for other in [client(endpoint, region="us-west-2"), client(endpoint, account="999999999999")]:
        failure("InvalidNetworkAclID.NotFound", other.describe_network_acls, NetworkAclIds=[acl_id])
    process.kill(); process.wait(timeout=15); emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    found = ec2.describe_network_acls(Filters=[{"Name": "association.network-acl-association-id", "Values": [new]}])["NetworkAcls"]
    assert [a["NetworkAclId"] for a in found] == [acl_id]
    same = ec2.replace_network_acl_association(AssociationId=new, NetworkAclId=acl_id)["NewAssociationId"]
    assert same != new
    ec2.delete_network_acl_entry(NetworkAclId=acl_id, RuleNumber=100, Egress=True)
    failure("InvalidNetworkAclEntry.NotFound", ec2.delete_network_acl_entry, NetworkAclId=acl_id, RuleNumber=100, Egress=True)
    ec2.delete_subnet(SubnetId=subnet)
    failure("DependencyViolation", ec2.delete_vpc, VpcId=vpc)
    ec2.delete_network_acl(NetworkAclId=acl_id)
    ec2.delete_vpc(VpcId=vpc)
    ec2.delete_vpc(VpcId=foreign)
