import os

import pytest
from botocore.exceptions import ClientError

from test_ec2_acls import client


def test_zone_names_ids_filters_and_regional_subnet_placement(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    for region in ["us-east-1", "eu-west-1"]:
        api = client(endpoint, region=region)
        zones = api.describe_availability_zones()["AvailabilityZones"]
        selected = zones[1]
        assert api.describe_availability_zones(ZoneNames=[selected["ZoneName"]])["AvailabilityZones"] == [selected]
        assert api.describe_availability_zones(ZoneIds=[selected["ZoneId"]])["AvailabilityZones"] == [selected]
        assert api.describe_availability_zones(ZoneNames=[zones[0]["ZoneName"], selected["ZoneName"]], ZoneIds=[selected["ZoneId"]])["AvailabilityZones"] == [selected]
        assert api.describe_availability_zones(ZoneNames=[zones[0]["ZoneName"]], ZoneIds=[selected["ZoneId"]])["AvailabilityZones"] == []
        for field, value in [("zone-name", selected["ZoneName"]), ("zone-id", selected["ZoneId"])]:
            assert api.describe_availability_zones(Filters=[{"Name": field, "Values": [value]}])["AvailabilityZones"] == [selected]
        for field, value in [("state", "available"), ("region-name", region), ("zone-type", "availability-zone"),
                             ("opt-in-status", "opt-in-not-required"), ("group-name", region), ("network-border-group", region)]:
            assert api.describe_availability_zones(Filters=[{"Name": field, "Values": [value]}])["AvailabilityZones"] == zones
        filters = [{"Name": "zone-name", "Values": [zone["ZoneName"] for zone in zones[1:3]]},
                   {"Name": "state", "Values": ["available"]}, {"Name": "zone-type", "Values": ["availability-zone"]}]
        assert api.describe_availability_zones(Filters=filters)["AvailabilityZones"] == zones[1:3]
        assert api.describe_availability_zones(Filters=[{"Name": "zone-name", "Values": [region + "?"]}])["AvailabilityZones"] == zones
        assert api.describe_availability_zones(Filters=[{"Name": "zone-type", "Values": ["local-zone"]}])["AvailabilityZones"] == []
        assert api.describe_availability_zones(AllAvailabilityZones=True)["AvailabilityZones"] == zones
        vpc = api.create_vpc(CidrBlock="10.222.0.0/16")["Vpc"]["VpcId"]
        subnet = api.create_subnet(VpcId=vpc, CidrBlock="10.222.1.0/24", AvailabilityZoneId=selected["ZoneId"])["Subnet"]
        assert subnet["AvailabilityZone"] == selected["ZoneName"] and subnet["AvailabilityZoneId"] == selected["ZoneId"]
        api.delete_subnet(SubnetId=subnet["SubnetId"])
        api.delete_vpc(VpcId=vpc)


def test_unknown_zone_selectors_and_filters_fail_explicitly(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    api = client(endpoint)
    for arguments in [{"ZoneNames": ["missing"]}, {"ZoneIds": ["missing"]},
                      {"ZoneNames": ["us-east-1a", "eu-west-1a"]},
                      {"Filters": [{"Name": "unsupported", "Values": ["anything"]}]}]:
        with pytest.raises(ClientError) as error:
            api.describe_availability_zones(**arguments)
        assert error.value.response["Error"]["Code"] == "InvalidParameterValue"
