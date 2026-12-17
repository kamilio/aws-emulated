import pytest
from botocore.exceptions import ClientError
from test_ssm import client


def create(ssm, **kwargs):
    return ssm.create_maintenance_window(**dict(Name="weekly-maintenance", Schedule="cron(0 2 ? * SUN *)", Duration=3, Cutoff=1, AllowUnassociatedTargets=False, **kwargs))["WindowId"]


def test_windows_crud_restart_isolation_tags(emulator):
    process, endpoint, _ = emulator()
    ssm = client(endpoint)
    window = create(ssm, Description="weekly patching", ScheduleTimezone="UTC", Tags=[{"Key": "team", "Value": "infra"}])
    before = ssm.get_maintenance_window(WindowId=window)
    assert before["Enabled"] is True
    assert before["Duration"] == 3
    assert before["CreatedDate"] <= before["ModifiedDate"]
    changed = ssm.update_maintenance_window(WindowId=window, Enabled=False, Description="paused")
    assert changed["Schedule"] == before["Schedule"]
    assert changed["Enabled"] is False
    assert ssm.describe_maintenance_windows(Filters=[{"Key": "Enabled", "Values": ["False"]}])["WindowIdentities"][0]["WindowId"] == window
    ssm.add_tags_to_resource(ResourceType="MaintenanceWindow", ResourceId=window, Tags=[{"Key": "env", "Value": "test"}])
    ssm.remove_tags_from_resource(ResourceType="MaintenanceWindow", ResourceId=window, TagKeys=["team"])
    assert ssm.list_tags_for_resource(ResourceType="MaintenanceWindow", ResourceId=window)["TagList"] == [{"Key": "env", "Value": "test"}]
    for other in (client(endpoint, account="111222333444"), client(endpoint, region="us-west-2")):
        assert other.describe_maintenance_windows()["WindowIdentities"] == []
        with pytest.raises(ClientError) as error:
            other.get_maintenance_window(WindowId=window)
        assert error.value.response["Error"]["Code"] == "DoesNotExistException"
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert ssm.get_maintenance_window(WindowId=window)["Description"] == "paused"
    assert ssm.delete_maintenance_window(WindowId=window)["WindowId"] == window
    assert ssm.delete_maintenance_window(WindowId=window)["WindowId"] == window
    with pytest.raises(ClientError) as error:
        ssm.get_maintenance_window(WindowId=window)
    assert error.value.response["Error"]["Code"] == "DoesNotExistException"


def test_targets_replace_filter_and_cascade(emulator):
    _, endpoint, _ = emulator()
    ssm = client(endpoint)
    window = create(ssm)
    targets = [{"Key": "InstanceIds", "Values": ["i-0123456789abcdef0"]}]
    target = ssm.register_target_with_maintenance_window(WindowId=window, ResourceType="INSTANCE", Targets=targets, Name="patch-group", OwnerInformation="owner", Description="old")["WindowTargetId"]
    assert ssm.describe_maintenance_windows_for_target(Targets=targets, ResourceType="INSTANCE")["WindowIdentities"] == [{"WindowId": window, "Name": "weekly-maintenance"}]
    assert ssm.describe_maintenance_windows_for_target(Targets=targets, ResourceType="RESOURCE_GROUP")["WindowIdentities"] == []
    updated = ssm.update_maintenance_window_target(WindowId=window, WindowTargetId=target, Name="renamed")
    assert updated["Targets"] == targets and updated["OwnerInformation"] == "owner"
    replaced = ssm.update_maintenance_window_target(WindowId=window, WindowTargetId=target, Targets=targets, Replace=True)
    assert "Name" not in replaced and "OwnerInformation" not in replaced
    found = ssm.describe_maintenance_window_targets(WindowId=window, Filters=[{"Key": "Type", "Values": ["INSTANCE"]}, {"Key": "WindowTargetId", "Values": [target]}])["Targets"]
    assert len(found) == 1 and found[0]["ResourceType"] == "INSTANCE"
    ssm.deregister_target_from_maintenance_window(WindowId=window, WindowTargetId=target, Safe=True)
    assert ssm.describe_maintenance_windows_for_target(Targets=targets, ResourceType="INSTANCE")["WindowIdentities"] == []
    with pytest.raises(ClientError) as error:
        ssm.update_maintenance_window_target(WindowId=window, WindowTargetId=target, Name="missing")
    assert error.value.response["Error"]["Code"] == "DoesNotExistException"
    ssm.register_target_with_maintenance_window(WindowId=window, ResourceType="INSTANCE", Targets=targets)
    ssm.delete_maintenance_window(WindowId=window)
    with pytest.raises(ClientError):
        ssm.describe_maintenance_window_targets(WindowId=window)


def test_idempotency_pagination_validation_and_replace(emulator):
    process, endpoint, _ = emulator()
    ssm = client(endpoint)
    window = create(ssm, ClientToken="window-token", Description="old")
    assert create(ssm, ClientToken="window-token", Description="old") == window
    with pytest.raises(ClientError) as error:
        create(ssm, ClientToken="window-token", Description="different")
    assert error.value.response["Error"]["Code"] == "IdempotentParameterMismatch"
    args = dict(WindowId=window, ResourceType="INSTANCE", Targets=[{"Key": "tag:env", "Values": ["dev"]}], ClientToken="target-token")
    target = ssm.register_target_with_maintenance_window(**args)["WindowTargetId"]
    assert ssm.register_target_with_maintenance_window(**args)["WindowTargetId"] == target
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert ssm.register_target_with_maintenance_window(**args)["WindowTargetId"] == target
    with pytest.raises(ClientError):
        ssm.update_maintenance_window(WindowId=window, Replace=True, Name="incomplete")
    assert ssm.get_maintenance_window(WindowId=window)["Name"] == "weekly-maintenance"
    replaced = ssm.update_maintenance_window(WindowId=window, Replace=True, Name="replacement", Schedule="rate(7 days)", Duration=2, Cutoff=0, AllowUnassociatedTargets=True)
    assert "Description" not in replaced
    for i in range(11):
        ssm.create_maintenance_window(Name=f"window-{i}", Schedule="rate(7 days)", Duration=1, Cutoff=0, AllowUnassociatedTargets=True)
    first = ssm.describe_maintenance_windows(MaxResults=10)
    second = ssm.describe_maintenance_windows(MaxResults=10, NextToken=first["NextToken"])
    ids = [v["WindowId"] for page in [first, second] for v in page["WindowIdentities"]]
    assert len(ids) == len(set(ids)) == 12
    with pytest.raises(ClientError):
        ssm.describe_maintenance_windows(NextToken=first["NextToken"], Filters=[{"Key": "Name", "Values": ["replacement"]}])
    with pytest.raises(ClientError):
        ssm.describe_maintenance_windows(Filters=[{"Key": "Unsupported", "Values": ["value"]}])
    with pytest.raises(ClientError):
        ssm.update_maintenance_window(WindowId=window, Cutoff=2)
    assert ssm.get_maintenance_window(WindowId=window)["Cutoff"] == 0
