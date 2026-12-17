import pytest
from botocore.exceptions import ClientError
from test_ssm import client
from test_ssm_maintenance_windows import create


def target(ssm, window):
    return ssm.register_target_with_maintenance_window(
        WindowId=window, ResourceType="INSTANCE",
        Targets=[{"Key": "tag:env", "Values": ["test"]}],
    )["WindowTargetId"]


def register(ssm, window, target_id, **kwargs):
    return ssm.register_task_with_maintenance_window(
        WindowId=window, Targets=[{"Key": "WindowTargetIds", "Values": [target_id]}],
        TaskArn="AWS-RunShellScript", TaskType="RUN_COMMAND",
        MaxConcurrency="10%", MaxErrors="0", **kwargs,
    )["WindowTaskId"]


def test_tasks_crud_restart_isolation_and_cleanup(emulator):
    process, endpoint, _ = emulator()
    ssm = client(endpoint)
    window = create(ssm)
    target_id = target(ssm, window)
    invocation = {"RunCommand": {"Parameters": {"commands": ["echo hello"]}, "TimeoutSeconds": 60}}
    task = register(ssm, window, target_id, Name="patching", Description="old", Priority=3,
                    TaskInvocationParameters=invocation, ClientToken="task-token")
    assert register(ssm, window, target_id, Name="patching", Description="old", Priority=3,
                    TaskInvocationParameters=invocation, ClientToken="task-token") == task
    with pytest.raises(ClientError) as error:
        register(ssm, window, target_id, Name="changed", ClientToken="task-token")
    assert error.value.response["Error"]["Code"] == "IdempotentParameterMismatch"
    args = dict(WindowId=window, WindowTaskId=task)
    detail = ssm.get_maintenance_window_task(**args)
    assert detail["TaskInvocationParameters"] == invocation
    assert detail["TaskType"] == "RUN_COMMAND"
    assert detail["MaxErrors"] == "0"
    updated = ssm.update_maintenance_window_task(**args, Description="new")
    assert updated["TaskInvocationParameters"] == invocation and updated["Description"] == "new"
    found = ssm.describe_maintenance_window_tasks(WindowId=window, Filters=[
        {"Key": "TaskType", "Values": ["RUN_COMMAND"]}, {"Key": "Priority", "Values": ["3"]}
    ])["Tasks"]
    assert len(found) == 1 and found[0]["Type"] == "RUN_COMMAND"
    assert "TaskInvocationParameters" not in found[0]
    for other in (client(endpoint, account="111222333444"), client(endpoint, region="us-west-2")):
        with pytest.raises(ClientError) as error:
            other.get_maintenance_window_task(**args)
        assert error.value.response["Error"]["Code"] == "DoesNotExistException"
    with pytest.raises(ClientError) as error:
        ssm.deregister_target_from_maintenance_window(WindowId=window, WindowTargetId=target_id, Safe=True)
    assert error.value.response["Error"]["Code"] == "TargetInUseException"
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert ssm.get_maintenance_window_task(**args)["Description"] == "new"
    assert register(ssm, window, target_id, Name="patching", Description="old", Priority=3,
                    TaskInvocationParameters=invocation, ClientToken="task-token") == task
    replaced = ssm.update_maintenance_window_task(**args, Replace=True, TaskArn="AWS-RunShellScript",
        Targets=[{"Key": "WindowTargetIds", "Values": [target_id]}], MaxConcurrency="1", MaxErrors="1")
    assert "Description" not in replaced and "TaskInvocationParameters" not in replaced
    ssm.deregister_task_from_maintenance_window(**args)
    assert ssm.describe_maintenance_window_tasks(WindowId=window)["Tasks"] == []
    ssm.deregister_target_from_maintenance_window(WindowId=window, WindowTargetId=target_id, Safe=True)
    with pytest.raises(ClientError) as error:
        ssm.get_maintenance_window_task(**args)
    assert error.value.response["Error"]["Code"] == "DoesNotExistException"
    second = ssm.register_task_with_maintenance_window(WindowId=window, TaskType="AUTOMATION", TaskArn="runbook")["WindowTaskId"]
    ssm.delete_maintenance_window(WindowId=window)
    with pytest.raises(ClientError):
        ssm.get_maintenance_window_task(WindowId=window, WindowTaskId=second)


@pytest.mark.parametrize("task_type,invocation", [
    ("AUTOMATION", {"Automation": {"DocumentVersion": "$LATEST", "Parameters": {"name": ["value"]}}}),
    ("STEP_FUNCTIONS", {"StepFunctions": {"Name": "execution", "Input": '{"answer":42}'}}),
    ("LAMBDA", {"Lambda": {"Qualifier": "$LATEST", "Payload": b'{"answer":42}'}}),
])
def test_targetless_tasks_preserve_invocation(emulator, task_type, invocation):
    _, endpoint, _ = emulator()
    ssm = client(endpoint)
    window = create(ssm)
    task = ssm.register_task_with_maintenance_window(WindowId=window, TaskArn="task-resource",
        TaskType=task_type, TaskInvocationParameters=invocation,
        AlarmConfiguration={"IgnorePollAlarmFailure": True, "Alarms": [{"Name": "task-alarm"}]})["WindowTaskId"]
    result = ssm.get_maintenance_window_task(WindowId=window, WindowTaskId=task)
    assert result["TaskInvocationParameters"] == invocation
    assert result["MaxConcurrency"] == result["MaxErrors"] == "1"
    assert result["AlarmConfiguration"]["Alarms"] == [{"Name": "task-alarm"}]


def test_task_validation_atomicity_and_pagination(emulator):
    _, endpoint, _ = emulator()
    ssm = client(endpoint)
    window = create(ssm)
    target_id = target(ssm, window)
    task = register(ssm, window, target_id)
    args = dict(WindowId=window, WindowTaskId=task)
    for change in (
        {"MaxConcurrency": "101%"}, {"MaxErrors": "-1"},
        {"TaskInvocationParameters": {"Lambda": {"Qualifier": "version"}}},
        {"Targets": [{"Key": "WindowTargetIds", "Values": ["00000000-0000-0000-0000-000000000000"]}]},
        {"Replace": True},
    ):
        with pytest.raises(ClientError):
            ssm.update_maintenance_window_task(**args, **change)
    assert ssm.get_maintenance_window_task(**args)["MaxConcurrency"] == "10%"
    with pytest.raises(ClientError):
        ssm.register_task_with_maintenance_window(WindowId=window, TaskArn="runbook", TaskType="AUTOMATION", MaxErrors="1")
    with pytest.raises(ClientError):
        ssm.register_task_with_maintenance_window(WindowId=window, TaskArn="AWS-RunShellScript", TaskType="RUN_COMMAND")
    other_window = create(ssm)
    with pytest.raises(ClientError) as error:
        register(ssm, other_window, target_id)
    assert error.value.response["Error"]["Code"] == "DoesNotExistException"
    with pytest.raises(ClientError):
        ssm.register_task_with_maintenance_window(WindowId=window, TaskArn="AWS-RunShellScript",
            TaskType="RUN_COMMAND", Targets=[{"Key": "InstanceIds", "Values": ["i-0123456789abcdef0"]}],
            MaxConcurrency="1", MaxErrors="0")
    for i in range(10):
        register(ssm, window, target_id, Name=f"task-{i}")
    first = ssm.describe_maintenance_window_tasks(WindowId=window, MaxResults=10)
    second = ssm.describe_maintenance_window_tasks(WindowId=window, MaxResults=10, NextToken=first["NextToken"])
    ids = [v["WindowTaskId"] for page in [first, second] for v in page["Tasks"]]
    assert len(ids) == len(set(ids)) == 11
    with pytest.raises(ClientError):
        ssm.describe_maintenance_window_tasks(WindowId=window, MaxResults=10, NextToken=first["NextToken"],
            Filters=[{"Key": "TaskType", "Values": ["AUTOMATION"]}])
    with pytest.raises(ClientError):
        ssm.describe_maintenance_window_tasks(WindowId=window, Filters=[{"Key": "Unsupported", "Values": ["x"]}])
