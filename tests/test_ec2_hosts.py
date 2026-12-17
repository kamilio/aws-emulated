import os

from test_ec2_acls import client, failure


def test_hosts_lifecycle_tags_associations_scope_and_restart(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    api = client(endpoint)
    args = dict(AvailabilityZone="us-east-1a", InstanceType="m5.large", Quantity=2,
                AutoPlacement="on", HostRecovery="on", ClientToken="hosts-test",
                TagSpecifications=[{"ResourceType": "host", "Tags": [{"Key": "team", "Value": "ops"}]}])
    ids = api.allocate_hosts(**args)["HostIds"]
    assert len(set(ids)) == 2
    assert api.allocate_hosts(**args)["HostIds"] == ids
    failure("IdempotentParameterMismatch", api.allocate_hosts, **{**args, "Quantity": 1})
    hosts = api.describe_hosts(HostIds=ids)["Hosts"]
    assert all(h["State"] == "available" and h["AutoPlacement"] == "on" for h in hosts)
    assert hosts[0]["HostProperties"]["InstanceType"] == "m5.large"
    assert hosts[0]["Tags"] == [{"Key": "team", "Value": "ops"}]
    api.create_tags(Resources=[ids[0]], Tags=[{"Key": "name", "Value": "one"}])
    assert [h["HostId"] for h in api.describe_hosts(Filter=[{"Name": "tag:name", "Values": ["one"]}])["Hosts"]] == [ids[0]]
    api.delete_tags(Resources=[ids[0]], Tags=[{"Key": "name"}])
    for other in [client(endpoint, region="us-west-2"), client(endpoint, account="222222222222")]:
        assert other.describe_hosts()["Hosts"] == []
        failure("InvalidHostID.NotFound", other.describe_hosts, HostIds=[ids[0]])
    window = api.create_instance_event_window(CronExpression="* 0-4 * * MON")["InstanceEventWindow"]["InstanceEventWindowId"]
    api.associate_instance_event_window(InstanceEventWindowId=window, AssociationTarget={"DedicatedHostIds": [ids[0]]})
    assert api.modify_hosts(HostIds=ids, AutoPlacement="off", HostMaintenance="on")["Successful"] == ids
    emulator.stop()
    _, endpoint, _ = emulator()
    api = client(endpoint)
    assert all(h["AutoPlacement"] == "off" and h["HostMaintenance"] == "on" for h in api.describe_hosts(HostIds=ids)["Hosts"])
    assert api.allocate_hosts(**args)["HostIds"] == ids
    result = api.release_hosts(HostIds=[ids[0], "h-00000000000000000"])
    assert result["Successful"] == [ids[0]]
    assert result["Unsuccessful"][0]["Error"]["Code"] == "InvalidHostID.NotFound"
    released = api.describe_hosts(HostIds=[ids[0]])["Hosts"][0]
    assert released["State"] == "released" and released["ReleaseTime"]
    assert api.describe_instance_event_windows(InstanceEventWindowIds=[window])["InstanceEventWindows"][0]["AssociationTarget"]["DedicatedHostIds"] == []
    failure("IncorrectState", api.associate_instance_event_window, InstanceEventWindowId=window,
            AssociationTarget={"DedicatedHostIds": [ids[0]]})
    assert api.modify_hosts(HostIds=[ids[0]], AutoPlacement="on")["Unsuccessful"][0]["Error"]["Code"] == "IncorrectState"


def test_hosts_validation_pagination_and_filters(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    api = client(endpoint)
    args = dict(AvailabilityZone="us-east-1a", InstanceType="m5.large", Quantity=1)
    for changes in [{"AvailabilityZone": "us-west-2a"}, {"Quantity": 0}, {"AutoPlacement": "bad"},
                    {"HostRecovery": "bad"}, {"InstanceFamily": "m5"}, {"InstanceType": "bad"},
                    {"TagSpecifications": [{"ResourceType": "instance", "Tags": [{"Key": "x", "Value": "y"}]}]}]:
        failure("InvalidParameterValue", api.allocate_hosts, **{**args, **changes})
    assert api.describe_hosts()["Hosts"] == []
    ids = api.allocate_hosts(AvailabilityZone="us-east-1a", InstanceFamily="m5", Quantity=6)["HostIds"]
    page = api.describe_hosts(MaxResults=5)
    assert len(page["Hosts"]) == 5
    tail = api.describe_hosts(MaxResults=5, NextToken=page["NextToken"])
    assert len(tail["Hosts"]) == 1 and "NextToken" not in tail
    assert {h["HostId"] for h in page["Hosts"] + tail["Hosts"]} == set(ids)
    assert len(api.describe_hosts(Filter=[{"Name": "instance-family", "Values": ["m*"]}, {"Name": "state", "Values": ["available"]}])["Hosts"]) == 6
    for arguments in [{"NextToken": "invalid"}, {"Filter": [{"Name": "unknown", "Values": ["x"]}]}]:
        failure("InvalidParameterValue", api.describe_hosts, **arguments)
    failure("InvalidParameterValue", api.modify_hosts, HostIds=ids, AutoPlacement="invalid")
    assert all(h["AutoPlacement"] == "off" for h in api.describe_hosts()["Hosts"])
