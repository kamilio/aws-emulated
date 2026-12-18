import os

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError

from test_ec2_acls import client


def test_instance_type_filters_select_runtime_capabilities(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    api = client(endpoint)
    catalog = [item for page in api.get_paginator("describe_instance_types").paginate() for item in page["InstanceTypes"]]
    assert len(catalog) == 126
    assert {item["InstanceType"].split('.')[0] for item in catalog} == set('t2 t3 t3a c5 c5a c6a c6i m5 m5a m6a m6i r5 r5a r6a r6i'.split())

    for item in catalog:
        family = item["InstanceType"].split('.')[0]
        assert item["ProcessorInfo"]["Manufacturer"] == ("AMD" if family in {"c5a", "c6a", "m5a", "m6a", "r5a", "r6a", "t3a"} else "Intel")
        assert not item["BareMetal"] and not item["InstanceStorageSupported"]
        assert item["EbsInfo"] == {"EbsOptimizedSupport": "unsupported", "EncryptionSupport": "unsupported", "NvmeSupport": "unsupported"}
        assert item["PlacementGroupInfo"].get("SupportedStrategies", []) == []

    def names(**arguments):
        return sorted(item["InstanceType"] for page in api.get_paginator("describe_instance_types").paginate(**arguments) for item in page["InstanceTypes"])

    def filters(*conditions):
        return [{"Name": name, "Values": values} for name, values in conditions]

    assert names(Filters=filters(("instance-type", ["t3.*"]), ("memory-info.size-in-mib", ["2048", "4096"]))) == ["t3.medium", "t3.small"]
    assert names(Filters=filters(("processor-info.supported-architecture", ["arm64"]))) == []
    for field in ["bare-metal", "instance-storage-supported"]:
        assert len(names(Filters=filters((field, ["false"])))) == len(catalog)
        assert names(Filters=filters((field, ["true"]))) == []
    assert names(Filters=filters(("processor-info.supported-architecture", ["x86_64"]), ("vcpu-info.default-vcpus", ["1"]))) == ["t2.micro", "t2.nano", "t2.small"]
    assert names(Filters=filters(("supported-usage-class", ["spot"]))) == []
    assert names(InstanceTypes=["t3.small", "t2.micro"], Filters=filters(("memory-info.size-in-mib", ["1024"]))) == ["t2.micro"]
    assert names(InstanceTypes=["t3.small", "t3.small"]) == ["t3.small"]
    for name, value in [("current-generation", "true"),
                        ("supported-root-device-type", "ebs"), ("supported-virtualization-type", "hvm"),
                        ("network-info.ipv6-supported", "true")]:
        assert len(names(Filters=filters((name, [value])))) == len(catalog)
    assert names(Filters=filters(("free-tier-eligible", ["true"]))) == ["t2.micro", "t3.micro"]
    assert len(names(Filters=filters(("burstable-performance-supported", ["true"])))) == 21
    assert names(Filters=filters(("instance-type", ["t3.*"]), ("network-info.maximum-network-interfaces", ["3"]))) == ["t3.large", "t3.medium", "t3.small"]
    assert names(Filters=filters(("network-info.ipv4-addresses-per-interface", ["2"]))) == ["t2.micro", "t2.nano", "t3.micro", "t3.nano", "t3a.micro", "t3a.nano"]
    assert names(Filters=filters(("instance-type", ["t3.*"]), ("vcpu-info.default-threads-per-core", ["2"]))) == sorted(["t3.nano", "t3.micro", "t3.small", "t3.medium", "t3.large", "t3.xlarge", "t3.2xlarge"])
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
    assert len(pages) == 26 and len(pages[0]["InstanceTypes"]) == 5
    assert not pages[-1].get("NextToken")
    rows = [item for page in pages for item in page["InstanceTypes"]]
    assert len(rows) == len({item['InstanceType'] for item in rows}) == 126
    assert [item['InstanceType'] for item in rows] == sorted(item['InstanceType'] for item in rows)
    for arguments in [{"MaxResults": 4}, {"MaxResults": 101}, {"NextToken": "1"}, {"NextToken": ""},
                      {"InstanceTypes": ["t3.small", "m7g.large"]},
                      {"Filters": [{"Name": "unsupported", "Values": ["true"]}]}]:
        with pytest.raises(ClientError) as error:
            api.describe_instance_types(**arguments)
        assert error.value.response["Error"]["Code"] == "InvalidParameterValue"


def test_instance_type_sizes_topology_and_cursor_scope_survive_restart(emulator):
    binary = os.environ.get("AWS_MOCK_EC2_BINARY")
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    expected = {
        "t2.nano": (1, 512, 1, 1, 2, 2),
        "t2.xlarge": (4, 16384, 4, 1, 3, 15),
        "t3.medium": (2, 4096, 1, 2, 3, 6),
        "t3a.small": (2, 2048, 1, 2, 2, 4),
        "c5.large": (2, 4096, 1, 2, 3, 10),
        "c6a.48xlarge": (192, 393216, 96, 2, 15, 50),
        "m5.large": (2, 8192, 1, 2, 3, 10),
        "m6i.xlarge": (4, 16384, 2, 2, 4, 15),
        "r5.large": (2, 16384, 1, 2, 3, 10),
        "r6a.48xlarge": (192, 1572864, 96, 2, 15, 50),
    }
    for row in api.describe_instance_types(InstanceTypes=list(expected))["InstanceTypes"]:
        cpu, network = row['VCpuInfo'], row['NetworkInfo']
        assert (cpu['DefaultVCpus'], row['MemoryInfo']['SizeInMiB'], cpu['DefaultCores'], cpu['DefaultThreadsPerCore'], network['MaximumNetworkInterfaces'], network['Ipv4AddressesPerInterface']) == expected[row['InstanceType']]
    arguments = dict(Filters=[{'Name':'instance-type','Values':['m*','r*']}])
    first = api.describe_instance_types(**arguments, MaxResults=5)
    token = first['NextToken']
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    rest = api.describe_instance_types(**arguments, NextToken=token, MaxResults=100)
    whole = api.describe_instance_types(**arguments)['InstanceTypes']
    assert first['InstanceTypes'] + rest['InstanceTypes'] == whole
    for other, request in [(api, {}), (api, dict(InstanceTypes=['m5.large'])),
                           (client(endpoint, region='eu-west-1'), arguments),
                           (client(endpoint, account='999999999999'), arguments)]:
        with pytest.raises(ClientError) as error:
            other.describe_instance_types(**request, NextToken=token)
        assert error.value.response['Error']['Code'] == 'InvalidParameterValue'
    with pytest.raises(ClientError) as error:
        api.describe_instance_type_offerings(NextToken=token)
    assert error.value.response['Error']['Code'] == 'InvalidParameterValue'
