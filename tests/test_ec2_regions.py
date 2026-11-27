import os

import pytest
from botocore.exceptions import ClientError

from test_ec2_acls import client


def test_regions_selectors_filters_partitions_and_local_availability(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    api = client(endpoint)
    regions = api.describe_regions()["Regions"]
    by_name = {region["RegionName"]: region for region in regions}
    assert len(by_name) == len(regions) and len(regions) >= 34
    assert by_name["us-east-1"]["OptInStatus"] == "opt-in-not-required"
    assert by_name["ap-east-1"]["OptInStatus"] == "opted-in"
    assert all(region["OptInStatus"] != "not-opted-in" for region in regions)
    assert api.describe_regions(AllRegions=True)["Regions"] == regions
    assert api.describe_regions(RegionNames=["eu-west-1", "eu-west-1"])["Regions"] == [by_name["eu-west-1"]]
    selected = api.describe_regions(Filters=[{"Name": "region-name", "Values": ["us-east-?", "eu-west-1"]},
                                             {"Name": "opt-in-status", "Values": ["opt-in-not-required"]}])["Regions"]
    assert {region["RegionName"] for region in selected} == {"us-east-1", "us-east-2", "eu-west-1"}
    assert api.describe_regions(RegionNames=["eu-west-1"], Filters=[{"Name": "region-name", "Values": ["us-*"]}])["Regions"] == []
    assert api.describe_regions(Filters=[{"Name": "endpoint", "Values": ["ec2.eu-west-1.amazonaws.com"]}])["Regions"] == [by_name["eu-west-1"]]
    for region in ["us-east-1", "ap-east-1"]:
        regional = client(endpoint, region=region)
        vpc = regional.create_vpc(CidrBlock="10.219.0.0/16")["Vpc"]["VpcId"]
        regional.delete_vpc(VpcId=vpc)
    for region, expected, suffix in [("cn-north-1", {"cn-north-1", "cn-northwest-1"}, "amazonaws.com.cn"),
                                      ("us-gov-west-1", {"us-gov-east-1", "us-gov-west-1"}, "amazonaws.com")]:
        regional = client(endpoint, region=region)
        result = regional.describe_regions()["Regions"]
        assert {item["RegionName"] for item in result} == expected
        for item in result:
            assert item["OptInStatus"] == "opt-in-not-required"
            assert item["Endpoint"] == "ec2." + item["RegionName"] + "." + suffix
        with pytest.raises(ClientError) as error:
            regional.describe_regions(RegionNames=["us-east-1"])
        assert error.value.response["Error"]["Code"] == "InvalidParameterValue"


def test_region_discovery_rejects_unknown_selectors_and_filters(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    api = client(endpoint)
    for arguments in [{"RegionNames": ["us-east-1", "missing"]}, {"RegionNames": ["cn-north-1"]},
                      {"Filters": [{"Name": "unsupported", "Values": ["anything"]}]}]:
        with pytest.raises(ClientError) as error:
            api.describe_regions(**arguments)
        assert error.value.response["Error"]["Code"] == "InvalidParameterValue"
