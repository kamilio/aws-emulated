import os

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError

from test_ec2_acls import client


def test_instance_type_filters_select_runtime_capabilities(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    api = client(endpoint)
    catalog = api.describe_instance_types()["InstanceTypes"]
    assert {item["InstanceType"] for item in catalog} == {"t2.micro", "t2.small", "t3.micro", "t3.small", "t3.medium"}

    for item in catalog:
        assert item["EbsInfo"] == {"EbsOptimizedSupport": "unsupported", "EncryptionSupport": "unsupported", "NvmeSupport": "unsupported"}
        assert item["PlacementGroupInfo"].get("SupportedStrategies", []) == []

    def names(**arguments):
        return [item["InstanceType"] for item in api.describe_instance_types(**arguments)["InstanceTypes"]]

    def filters(*conditions):
        return [{"Name": name, "Values": values} for name, values in conditions]

    assert names(Filters=filters(("instance-type", ["t3.*"]), ("memory-info.size-in-mib", ["2048", "4096"]))) == ["t3.small", "t3.medium"]
    assert names(Filters=filters(("processor-info.supported-architecture", ["arm64"]))) == []
    assert names(Filters=filters(("processor-info.supported-architecture", ["x86_64"]), ("vcpu-info.default-vcpus", ["1"]))) == ["t2.micro", "t2.small"]
    assert names(Filters=filters(("supported-usage-class", ["spot"]))) == []
    assert names(InstanceTypes=["t3.small", "t2.micro"], Filters=filters(("memory-info.size-in-mib", ["1024"]))) == ["t2.micro"]
    assert names(InstanceTypes=["t3.small", "t3.small"]) == ["t3.small"]
    for name, value in [("current-generation", "true"), ("burstable-performance-supported", "true"),
                        ("supported-root-device-type", "ebs"), ("supported-virtualization-type", "hvm"),
                        ("vcpu-info.default-cores", "1"), ("network-info.ipv6-supported", "true")]:
        assert len(names(Filters=filters((name, [value])))) == len(catalog)
    assert names(Filters=filters(("free-tier-eligible", ["true"]))) == ["t2.micro", "t3.micro"]
    assert names(Filters=filters(("network-info.maximum-network-interfaces", ["3"]))) == ["t2.small", "t3.small", "t3.medium"]
    assert names(Filters=filters(("network-info.ipv4-addresses-per-interface", ["2"]))) == ["t2.micro", "t3.micro"]
    assert names(Filters=filters(("vcpu-info.default-threads-per-core", ["2"]))) == ["t3.micro", "t3.small", "t3.medium"]
    assert names(Filters=filters(("instance-type", ["T3.*"]))) == []
    for field in ["ebs-info.ebs-optimized-support", "ebs-info.encryption-support", "ebs-info.nvme-support"]:
        assert len(names(Filters=filters((field, ["unsupported"])))) == len(catalog)
        assert names(Filters=filters((field, ["supported"]))) == []


def test_instance_type_paginator_and_invalid_requests(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    api = client(endpoint)
    api = boto3.client("ec2", endpoint_url=endpoint, region_name="us-east-1", aws_access_key_id="test",
                       aws_secret_access_key="test", config=Config(parameter_validation=False, retries={"max_attempts": 0}))
    pages = list(api.get_paginator("describe_instance_types").paginate(PaginationConfig={"PageSize": 5}))
    assert len(pages) == 1 and len(pages[0]["InstanceTypes"]) == 5
    assert not pages[0].get("NextToken")
    for arguments in [{"MaxResults": 4}, {"MaxResults": 101}, {"NextToken": "1"}, {"NextToken": ""},
                      {"InstanceTypes": ["t3.small", "m7g.large"]},
                      {"Filters": [{"Name": "unsupported", "Values": ["true"]}]}]:
        with pytest.raises(ClientError) as error:
            api.describe_instance_types(**arguments)
        assert error.value.response["Error"]["Code"] == "InvalidParameterValue"
