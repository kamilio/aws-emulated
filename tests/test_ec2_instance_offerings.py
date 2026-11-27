import os

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError

from test_ec2_acls import client


def test_offerings_match_runtime_types_and_zones_with_restart_pagination(emulator):
    binary = os.environ.get("AWS_MOCK_EC2_BINARY")
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    kinds = {item["InstanceType"] for item in [item for page in api.get_paginator("describe_instance_types").paginate() for item in page["InstanceTypes"]]}
    zones = api.describe_availability_zones()["AvailabilityZones"]
    regional = api.describe_instance_type_offerings()["InstanceTypeOfferings"]
    assert {item["InstanceType"] for item in regional} == kinds
    assert all(item["Location"] == "us-east-1" and item["LocationType"] == "region" for item in regional)
    for location_type, field in [("availability-zone", "ZoneName"), ("availability-zone-id", "ZoneId")]:
        pages = list(api.get_paginator("describe_instance_type_offerings").paginate(
            LocationType=location_type, PaginationConfig={"PageSize": 5}))
        assert len(pages) == (len(kinds) * len(zones) + 4) // 5
        rows = [row for page in pages for row in page["InstanceTypeOfferings"]]
        assert {(row["InstanceType"], row["Location"]) for row in rows} == {(kind, zone[field]) for kind in kinds for zone in zones}
        assert len(rows) == len(kinds) * len(zones)
        assert all(row["LocationType"] == location_type for row in rows)
        selected = api.describe_instance_type_offerings(LocationType=location_type, Filters=[
            {"Name": "instance-type", "Values": ["t3.micro", "t3.small"]},
            {"Name": "location", "Values": [zones[1][field], zones[2][field]]}])["InstanceTypeOfferings"]
        assert {(row["InstanceType"], row["Location"]) for row in selected} == {(kind, zone[field]) for kind in ["t3.micro", "t3.small"] for zone in zones[1:3]}
    arguments = dict(LocationType="availability-zone", Filters=[{"Name": "instance-type", "Values": ["t3.*"]}])
    first = api.describe_instance_type_offerings(**arguments, MaxResults=5)
    process.kill()
    process.wait(timeout=15)
    emulator(executable=binary)
    rest = api.describe_instance_type_offerings(**arguments, MaxResults=1000, NextToken=first["NextToken"])
    all_rows = api.describe_instance_type_offerings(**arguments)["InstanceTypeOfferings"]
    assert first["InstanceTypeOfferings"] + rest["InstanceTypeOfferings"] == all_rows
    assert "NextToken" not in rest
    large_filter = [{"Name": "instance-type", "Values": ["t3.*", *[str(i) + "x" * 200 for i in range(100)]]}]
    page = api.describe_instance_type_offerings(LocationType="availability-zone", Filters=large_filter, MaxResults=5)
    assert len(page["NextToken"]) < 4096
    remaining = api.describe_instance_type_offerings(LocationType="availability-zone", Filters=large_filter, NextToken=page["NextToken"])
    assert page["InstanceTypeOfferings"] + remaining["InstanceTypeOfferings"] == all_rows
    assert api.describe_instance_type_offerings(LocationType="outpost")["InstanceTypeOfferings"] == []
    assert api.describe_instance_type_offerings(Filters=[{"Name": "location", "Values": ["eu-west-1"]}])["InstanceTypeOfferings"] == []
    assert api.describe_instance_type_offerings(Filters=[{"Name": "instance-type", "Values": ["m7g.*"]}])["InstanceTypeOfferings"] == []


def test_offerings_tokens_are_scoped_and_requests_are_validated(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    api = boto3.client("ec2", endpoint_url=endpoint, region_name="us-east-1", aws_access_key_id="123456789012",
                       aws_secret_access_key="local", config=Config(parameter_validation=False, retries={"max_attempts": 0}))
    token = api.describe_instance_type_offerings(LocationType="availability-zone", MaxResults=5)["NextToken"]
    invalid = [{"MaxResults": 4}, {"MaxResults": 1001}, {"NextToken": ""}, {"NextToken": "invalid"},
               {"LocationType": "unknown"}, {"Filters": [{"Name": "unsupported", "Values": ["true"]}]},
               {"NextToken": token}, {"NextToken": token, "LocationType": "availability-zone-id"},
               {"NextToken": token, "LocationType": "availability-zone", "Filters": [{"Name": "instance-type", "Values": ["t3.*"]}]}]
    for arguments in invalid:
        with pytest.raises(ClientError) as error:
            api.describe_instance_type_offerings(**arguments)
        assert error.value.response["Error"]["Code"] == "InvalidParameterValue"
    for other in [client(endpoint, region="eu-west-1"), client(endpoint, account="999999999999")]:
        with pytest.raises(ClientError) as error:
            other.describe_instance_type_offerings(LocationType="availability-zone", NextToken=token)
        assert error.value.response["Error"]["Code"] == "InvalidParameterValue"
