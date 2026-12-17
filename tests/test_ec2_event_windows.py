import os

import boto3
from botocore.config import Config
from test_ec2_acls import client, failure


def test_event_window_lifecycle_associations_scope_and_restart(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    api = client(endpoint)
    window = api.create_instance_event_window(
        Name="maintenance", CronExpression="* 0-4 * * MON",
        TagSpecifications=[{"ResourceType": "instance-event-window", "Tags": [{"Key": "owner", "Value": "ops"}]}],
    )["InstanceEventWindow"]
    window_id = window["InstanceEventWindowId"]
    assert window_id.startswith("iew-")
    assert window["State"] == "active"
    assert window["Tags"] == [{"Key": "owner", "Value": "ops"}]
    targets = {"InstanceTags": [{"Key": "maintenance", "Value": "night"}]}
    associated = api.associate_instance_event_window(InstanceEventWindowId=window_id, AssociationTarget=targets)["InstanceEventWindow"]
    assert associated["AssociationTarget"]["Tags"] == targets["InstanceTags"]
    assert api.associate_instance_event_window(InstanceEventWindowId=window_id, AssociationTarget=targets)["InstanceEventWindow"] == associated
    failure("IncorrectState", api.delete_instance_event_window, InstanceEventWindowId=window_id)
    for name, value in [("event-window-name", "maint*"), ("instance-tag-key", "maintenance"),
                        ("instance-tag-value", "night"), ("instance-tag", "maintenance=night"),
                        ("tag:owner", "ops"), ("tag-key", "owner"), ("tag-value", "ops")]:
        assert api.describe_instance_event_windows(Filters=[{"Name": name, "Values": [value]}])["InstanceEventWindows"] == [associated]
    for other in [client(endpoint, region="us-west-2"), client(endpoint, account="222222222222")]:
        assert other.describe_instance_event_windows()["InstanceEventWindows"] == []
        failure("InvalidInstanceEventWindowId.NotFound", other.modify_instance_event_window,
                InstanceEventWindowId=window_id, Name="invisible")
    ranges = [{"StartWeekDay": "saturday", "StartHour": 22, "EndWeekDay": "sunday", "EndHour": 2}]
    modified = api.modify_instance_event_window(InstanceEventWindowId=window_id, Name="weekend", TimeRanges=ranges)["InstanceEventWindow"]
    assert modified["TimeRanges"] == ranges
    assert "CronExpression" not in modified
    emulator.stop()
    _, endpoint, _ = emulator()
    api = client(endpoint)
    assert api.describe_instance_event_windows(InstanceEventWindowIds=[window_id])["InstanceEventWindows"] == [modified]
    api.disassociate_instance_event_window(InstanceEventWindowId=window_id, AssociationTarget=targets)
    deleted = api.delete_instance_event_window(InstanceEventWindowId=window_id)["InstanceEventWindowState"]
    assert deleted == {"InstanceEventWindowId": window_id, "State": "deleted"}
    assert api.describe_instance_event_windows()["InstanceEventWindows"] == []


def test_event_window_validation_is_atomic_and_force_delete(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    api = client(endpoint)
    valid = {"StartWeekDay": "monday", "StartHour": 0, "EndWeekDay": "monday", "EndHour": 4}
    for arguments in [{}, {"CronExpression": "* 0-4 * * MON", "TimeRanges": [valid]},
                      {"CronExpression": "0 0-4 * * MON"}, {"CronExpression": "* 0-1 * * MON"},
                      {"CronExpression": "* 0-24 * * MON"}, {"CronExpression": "* 0-4 * * 7"},
                      {"TimeRanges": [{**valid, "EndHour": 2}]},
                      {"TimeRanges": [{**valid, "StartWeekDay": "invalid"}]},
                      {"TimeRanges": [{**valid, "EndHour": 24}]}]:
        failure("InvalidParameterValue", api.create_instance_event_window, **arguments)
    assert api.describe_instance_event_windows()["InstanceEventWindows"] == []
    window = api.create_instance_event_window(TimeRanges=[valid])["InstanceEventWindow"]
    window_id = window["InstanceEventWindowId"]
    failure("InvalidParameterValue", api.modify_instance_event_window, InstanceEventWindowId=window_id,
            Name="must-not-stick", CronExpression="bad")
    assert api.describe_instance_event_windows(InstanceEventWindowIds=[window_id])["InstanceEventWindows"] == [window]
    failure("InvalidParameterValue", api.associate_instance_event_window, InstanceEventWindowId=window_id, AssociationTarget={})
    failure("InvalidParameterValue", api.associate_instance_event_window, InstanceEventWindowId=window_id,
            AssociationTarget={"InstanceIds": ["i-00000000000000000"], "InstanceTags": [{"Key": "x", "Value": "y"}]})
    failure("InvalidInstanceID.NotFound", api.associate_instance_event_window, InstanceEventWindowId=window_id,
            AssociationTarget={"InstanceIds": ["i-00000000000000000"]})
    api.associate_instance_event_window(InstanceEventWindowId=window_id,
                                      AssociationTarget={"InstanceTags": [{"Key": "aws:existing", "Value": "yes"}]})
    api.delete_instance_event_window(InstanceEventWindowId=window_id, ForceDelete=True)
    # Send out-of-range page sizes to the service instead of rejecting them locally.
    api = boto3.client("ec2", endpoint_url=endpoint, region_name="us-east-1",
                       aws_access_key_id="123456789012", aws_secret_access_key="local",
                       config=Config(parameter_validation=False, retries={"max_attempts": 0}))
    for arguments in [{"MaxResults": 19}, {"MaxResults": 501}, {"NextToken": "bad"},
                      {"Filters": [{"Name": "unknown", "Values": ["x"]}]}]:
        failure("InvalidParameterValue", api.describe_instance_event_windows, **arguments)


def test_event_window_pagination_and_target_exclusivity(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    api = client(endpoint)
    windows = [api.create_instance_event_window(Name=str(i), CronExpression="* 20-23 * * 1,5")["InstanceEventWindow"] for i in range(21)]
    page = api.describe_instance_event_windows(MaxResults=20)
    assert len(page["InstanceEventWindows"]) == 20
    tail = api.describe_instance_event_windows(MaxResults=20, NextToken=page["NextToken"])
    assert len(tail["InstanceEventWindows"]) == 1
    assert "NextToken" not in tail
    assert {w["InstanceEventWindowId"] for w in page["InstanceEventWindows"] + tail["InstanceEventWindows"]} == {w["InstanceEventWindowId"] for w in windows}
    one, two = [w["InstanceEventWindowId"] for w in windows[:2]]
    failure("InvalidParameterValue", api.describe_instance_event_windows, MaxResults=20, InstanceEventWindowIds=[one])
    target = {"InstanceTags": [{"Key": "team", "Value": "one"}]}
    api.associate_instance_event_window(InstanceEventWindowId=one, AssociationTarget=target)
    failure("InvalidParameterValue", api.associate_instance_event_window, InstanceEventWindowId=two, AssociationTarget=target)
    api.disassociate_instance_event_window(InstanceEventWindowId=one, AssociationTarget=target)
    api.associate_instance_event_window(InstanceEventWindowId=two, AssociationTarget=target)
