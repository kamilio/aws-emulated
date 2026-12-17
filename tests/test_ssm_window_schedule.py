from datetime import datetime, timedelta, timezone

import pytest
from botocore.exceptions import ClientError
from test_ssm import client


def create(ssm, schedule, **kwargs):
    return ssm.create_maintenance_window(
        Name="scheduled-window", Schedule=schedule, Duration=1, Cutoff=0,
        AllowUnassociatedTargets=True, **kwargs,
    )["WindowId"]


def test_one_time_schedule_and_disabled_window(emulator):
    _, endpoint, _ = emulator()
    ssm = client(endpoint)
    when = (datetime.now(timezone.utc) + timedelta(days=2)).replace(microsecond=0)
    window = create(ssm, f"at({when.strftime('%Y-%m-%dT%H:%M:%S')})")
    expected = when.isoformat().replace("+00:00", "Z")
    assert ssm.get_maintenance_window(WindowId=window)["NextExecutionTime"] == expected
    listed = ssm.describe_maintenance_windows()["WindowIdentities"]
    assert next(v for v in listed if v["WindowId"] == window)["NextExecutionTime"] == expected
    schedule = ssm.describe_maintenance_window_schedule(WindowId=window)["ScheduledWindowExecutions"]
    assert schedule == [{"WindowId": window, "Name": "scheduled-window", "ExecutionTime": expected}]
    ssm.update_maintenance_window(WindowId=window, Enabled=False)
    assert "NextExecutionTime" not in ssm.get_maintenance_window(WindowId=window)
    assert ssm.describe_maintenance_window_schedule(WindowId=window)["ScheduledWindowExecutions"] == []


def test_rate_start_end_and_pagination(emulator):
    _, endpoint, _ = emulator()
    ssm = client(endpoint)
    start = (datetime.now(timezone.utc) + timedelta(days=1)).replace(microsecond=0)
    end = start + timedelta(hours=11)
    window = create(ssm, "rate(1 hour)", StartDate=start.isoformat(), EndDate=end.isoformat())
    first = ssm.describe_maintenance_window_schedule(WindowId=window, MaxResults=10)
    second = ssm.describe_maintenance_window_schedule(WindowId=window, MaxResults=10, NextToken=first["NextToken"])
    times = [v["ExecutionTime"] for page in (first, second) for v in page["ScheduledWindowExecutions"]]
    assert len(times) == 12
    assert times[0] == start.isoformat().replace("+00:00", "Z")
    assert times[-1] == end.isoformat().replace("+00:00", "Z")


@pytest.mark.parametrize("schedule,extra", [
    ("nonsense", {}), ("rate(0 hours)", {}),
    ("cron(0 25 ? * * *)", {}),
    ("rate(1 day)", {"ScheduleTimezone": "No/Such_Zone"}),
    ("rate(1 day)", {"ScheduleOffset": 1}),
    ("rate(1 day)", {"StartDate": "broken"}),
])
def test_invalid_schedule(emulator, schedule, extra):
    _, endpoint, _ = emulator()
    with pytest.raises(ClientError) as error:
        create(client(endpoint), schedule, **extra)
    assert error.value.response["Error"]["Code"] == "ValidationException"


def test_schedule_by_target_pages_simultaneous_windows(emulator):
    _, endpoint, _ = emulator()
    ssm = client(endpoint)
    when = datetime.now(timezone.utc) + timedelta(days=1)
    schedule = f"at({when:%Y-%m-%dT%H:%M:%S})"
    target = dict(ResourceType="INSTANCE", Targets=[dict(Key="tag:Group", Values=["cleanup"])])
    ids = [create(ssm, schedule) for _ in range(3)]
    for window in ids[:2]:
        ssm.register_target_with_maintenance_window(WindowId=window, **target)
    first = ssm.describe_maintenance_window_schedule(**target, MaxResults=1)
    second = ssm.describe_maintenance_window_schedule(**target, MaxResults=1, NextToken=first["NextToken"])
    assert "NextToken" not in second
    assert [row["WindowId"] for page in (first, second)
            for row in page["ScheduledWindowExecutions"]] == sorted(ids[:2])
    with pytest.raises(ClientError):
        ssm.describe_maintenance_window_schedule(WindowId=ids[2], NextToken=first["NextToken"])
