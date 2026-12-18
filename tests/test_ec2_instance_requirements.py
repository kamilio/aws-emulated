import os

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError

from test_ec2_acls import client


def test_instance_requirements_match_catalog_and_inclusive_bounds(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    api = client(endpoint)
    catalog = [row for page in api.get_paginator("describe_instance_types").paginate() for row in page["InstanceTypes"]]

    def names(**requirements):
        request = dict(ArchitectureTypes=["x86_64"], VirtualizationTypes=["hvm"],
                       InstanceRequirements=dict(VCpuCount={"Min": 0}, MemoryMiB={"Min": 0}, **requirements))
        return [row["InstanceType"] for page in api.get_paginator("get_instance_types_from_instance_requirements").paginate(**request)
                for row in page["InstanceTypes"]]

    all_names = sorted(row["InstanceType"] for row in catalog)
    assert names(BurstablePerformance="included") == all_names
    assert names() == sorted(row["InstanceType"] for row in catalog if not row["BurstablePerformanceSupported"])
    assert names(BurstablePerformance="required") == sorted(row["InstanceType"] for row in catalog if row["BurstablePerformanceSupported"])
    for manufacturer in ["intel", "amd"]:
        assert names(BurstablePerformance="included", CpuManufacturers=[manufacturer]) == sorted(
            row["InstanceType"] for row in catalog
            if row["ProcessorInfo"]["Manufacturer"].lower() == manufacturer)
    assert names(CpuManufacturers=["amazon-web-services"]) == []
    assert names(InstanceGenerations=["previous"]) == []
    assert names(BurstablePerformance="included", InstanceGenerations=["current"]) == all_names
    for requirement, value in [("BareMetal", "required"), ("LocalStorage", "required"),
                               ("AcceleratorCount", {"Min": 1}), ("AcceleratorTotalMemoryMiB", {"Min": 1}),
                               ("LocalStorageTypes", ["ssd"]), ("AcceleratorTypes", ["gpu"]),
                               ("AcceleratorManufacturers", ["nvidia"]), ("AcceleratorNames", ["h100"]),
                               ("TotalLocalStorageGB", {"Min": 0.5})]:
        assert names(**{requirement: value}) == []
    assert names(BurstablePerformance="included", BareMetal="excluded", LocalStorage="excluded",
                 AcceleratorCount={"Max": 0}, TotalLocalStorageGB={"Max": 0}) == all_names

    cases = [
        ({"VCpuCount": {"Min": 2, "Max": 4}}, lambda row: 2 <= row["VCpuInfo"]["DefaultVCpus"] <= 4),
        ({"MemoryMiB": {"Min": 2048, "Max": 4096}}, lambda row: 2048 <= row["MemoryInfo"]["SizeInMiB"] <= 4096),
        ({"MemoryGiBPerVCpu": {"Min": 0.5, "Max": 2}},
         lambda row: 0.5 <= row["MemoryInfo"]["SizeInMiB"] / 1024 / row["VCpuInfo"]["DefaultVCpus"] <= 2),
        ({"NetworkInterfaceCount": {"Min": 3, "Max": 3}}, lambda row: row["NetworkInfo"]["MaximumNetworkInterfaces"] == 3),
    ]
    for requirements, matches in cases:
        request = dict(ArchitectureTypes=["x86_64"], VirtualizationTypes=["hvm"],
                       InstanceRequirements={"VCpuCount": {"Min": 0}, "MemoryMiB": {"Min": 0},
                                             "BurstablePerformance": "included", **requirements})
        found = [row["InstanceType"] for page in api.get_paginator("get_instance_types_from_instance_requirements").paginate(**request)
                 for row in page["InstanceTypes"]]
        assert found == sorted(row["InstanceType"] for row in catalog if matches(row))


def test_instance_requirements_patterns_and_architecture(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    api = client(endpoint)
    requirements = dict(VCpuCount={"Min": 2, "Max": 4}, MemoryMiB={"Min": 4096, "Max": 16384},
                        BurstablePerformance="included")
    request = dict(ArchitectureTypes=["x86_64"], VirtualizationTypes=["hvm"], InstanceRequirements=requirements)
    for patterns, expected in [(["m5.*", "m5.*", "t3.*"], ["m5.large", "m5.xlarge", "t3.large", "t3.medium", "t3.xlarge"]),
                               (["m*.*large"], ["m5.large", "m5.xlarge", "m5a.large", "m5a.xlarge", "m6a.large", "m6a.xlarge", "m6i.large", "m6i.xlarge"]),
                               (["m5.**large"], ["m5.large", "m5.xlarge"]), (["M5.*"], []), (["does-not-exist.*"], [])]:
        response = api.get_instance_types_from_instance_requirements(**dict(request, InstanceRequirements=dict(requirements, AllowedInstanceTypes=patterns)))
        assert response["InstanceTypes"] == [{"InstanceType": name} for name in expected]
    combined = dict(requirements, AllowedInstanceTypes=["m5*", "c5*"], CpuManufacturers=["amd"],
                    MemoryGiBPerVCpu={"Min": 4}, VCpuCount={"Min": 4, "Max": 4})
    matching = api.get_instance_types_from_instance_requirements(
        ArchitectureTypes=["arm64", "x86_64"], VirtualizationTypes=["paravirtual", "hvm"],
        InstanceRequirements=combined)
    assert matching["InstanceTypes"] == [{"InstanceType": "m5a.xlarge"}]
    all_rows = api.get_instance_types_from_instance_requirements(**request)["InstanceTypes"]
    excluded = api.get_instance_types_from_instance_requirements(**dict(request, InstanceRequirements=dict(requirements, ExcludedInstanceTypes=["m*", "t*"])))
    assert excluded["InstanceTypes"] == [row for row in all_rows if not row["InstanceType"].startswith(("m", "t"))]
    for overrides in [{"ArchitectureTypes": ["arm64"]}, {"VirtualizationTypes": ["paravirtual"]}]:
        response = api.get_instance_types_from_instance_requirements(**dict(request, **overrides))
        assert response["InstanceTypes"] == []
        assert not response.get("NextToken")


def test_instance_requirements_pagination_restart_and_scope(emulator):
    binary = os.environ.get("AWS_MOCK_EC2_BINARY")
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    request = dict(ArchitectureTypes=["x86_64"], VirtualizationTypes=["hvm"],
                   InstanceRequirements=dict(VCpuCount={"Min": 0}, MemoryMiB={"Min": 0}, BurstablePerformance="included"))
    pages = list(api.get_paginator("get_instance_types_from_instance_requirements").paginate(**request, PaginationConfig={"PageSize": 5}))
    rows = [row for page in pages for row in page["InstanceTypes"]]
    assert len(pages) == 26 and len(pages[0]["InstanceTypes"]) == 5
    assert not pages[-1].get("NextToken")
    assert len(rows) == len({row["InstanceType"] for row in rows}) == 126
    assert rows == sorted(rows, key=lambda row: row["InstanceType"])
    token = pages[0]["NextToken"]
    process.kill()
    process.wait(timeout=15)
    emulator(executable=binary)
    rest = [row for page in api.get_paginator("get_instance_types_from_instance_requirements").paginate(
        **request, NextToken=token, PaginationConfig={"PageSize": 100}) for row in page["InstanceTypes"]]
    assert pages[0]["InstanceTypes"] + rest == rows
    for other, arguments in [
        (client(endpoint, region="eu-west-1"), request),
        (client(endpoint, account="999999999999"), request),
        (api, dict(request, ArchitectureTypes=["arm64"])),
        (api, dict(request, VirtualizationTypes=["paravirtual"])),
        (api, dict(request, InstanceRequirements=dict(request["InstanceRequirements"], VCpuCount={"Min": 4}))),
    ]:
        with pytest.raises(ClientError) as error:
            other.get_instance_types_from_instance_requirements(**arguments, NextToken=token)
        assert error.value.response["Error"]["Code"] == "InvalidParameterValue"
    for operation in [api.describe_instance_types, api.describe_instance_type_offerings]:
        with pytest.raises(ClientError) as error:
            operation(NextToken=token)
        assert error.value.response["Error"]["Code"] == "InvalidParameterValue"
    foreign_token = api.describe_instance_types(MaxResults=5)["NextToken"]
    with pytest.raises(ClientError) as error:
        api.get_instance_types_from_instance_requirements(**request, NextToken=foreign_token)
    assert error.value.response["Error"]["Code"] == "InvalidParameterValue"


def test_instance_requirements_reject_invalid_and_unsupported_requests(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    api = boto3.client("ec2", endpoint_url=endpoint, region_name="us-east-1", aws_access_key_id="123456789012",
                       aws_secret_access_key="local", config=Config(parameter_validation=False, retries={"max_attempts": 0}))
    requirements = dict(VCpuCount={"Min": 0}, MemoryMiB={"Min": 0})
    request = dict(ArchitectureTypes=["x86_64"], VirtualizationTypes=["hvm"], InstanceRequirements=requirements)
    invalid = [dict(request, MaxResults=0), dict(request, NextToken=""), dict(request, NextToken="invalid"),
               dict(request, ArchitectureTypes=["unknown"]), dict(request, VirtualizationTypes=["unknown"])]
    for overrides in [
        {"VCpuCount": {"Min": -1}}, {"VCpuCount": {"Min": 4, "Max": 2}},
        {"MemoryMiB": {"Min": 4096, "Max": 2048}}, {"MemoryGiBPerVCpu": {"Min": 1.5, "Max": 0.5}},
        {"NetworkInterfaceCount": {"Min": -1}}, {"AcceleratorCount": {"Min": 2, "Max": 1}},
        {"TotalLocalStorageGB": {"Min": -0.5}}, {"CpuManufacturers": ["unknown"]},
        {"InstanceGenerations": ["unknown"]}, {"BareMetal": "unknown"}, {"BurstablePerformance": "unknown"},
        {"LocalStorage": "unknown"}, {"LocalStorageTypes": ["unknown"]}, {"AcceleratorTypes": ["unknown"]},
        {"AcceleratorManufacturers": ["unknown"]}, {"AcceleratorNames": ["unknown"]},
        {"AllowedInstanceTypes": ["m?.large"]},
    ]:
        invalid.append(dict(request, InstanceRequirements=dict(requirements, **overrides)))
    for arguments in invalid:
        with pytest.raises(ClientError) as error:
            api.get_instance_types_from_instance_requirements(**arguments)
        assert error.value.response["Error"]["Code"] == "InvalidParameterValue"

    for overrides in [
        {"BaselineEbsBandwidthMbps": {"Min": 1}}, {"NetworkBandwidthGbps": {"Min": 0.5}},
        {"SpotMaxPricePercentageOverLowestPrice": 100}, {"OnDemandMaxPricePercentageOverLowestPrice": 100},
        {"MaxSpotPriceAsPercentageOfOptimalOnDemandPrice": 100},
        {"BaselinePerformanceFactors": {"Cpu": {"References": [{"InstanceFamily": "m5"}]}}},
        {"RequireHibernateSupport": True}, {"RequireEncryptionInTransit": True},
    ]:
        with pytest.raises(ClientError) as error:
            api.get_instance_types_from_instance_requirements(**dict(request, InstanceRequirements=dict(requirements, **overrides)))
        assert error.value.response["Error"]["Code"] == "NotImplemented"

    missing = [{key: value for key, value in request.items() if key != field}
               for field in ["ArchitectureTypes", "VirtualizationTypes", "InstanceRequirements"]]
    for field in ["VCpuCount", "MemoryMiB"]:
        missing.append(dict(request, InstanceRequirements={key: value for key, value in requirements.items() if key != field}))
        missing.append(dict(request, InstanceRequirements=dict(requirements, **{field: {"Max": 4}})))
    for arguments in missing:
        with pytest.raises(ClientError) as error:
            api.get_instance_types_from_instance_requirements(**arguments)
        assert error.value.response["Error"]["Code"] == "MissingParameter"

    with pytest.raises(ClientError) as error:
        api.get_instance_types_from_instance_requirements(**dict(
            request, InstanceRequirements=dict(requirements, AllowedInstanceTypes=["m5.*"], ExcludedInstanceTypes=["m5.large"])))
    assert error.value.response["Error"]["Code"] == "InvalidParameterCombination"
