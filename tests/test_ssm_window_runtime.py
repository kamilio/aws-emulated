import json
import sqlite3
import time
from datetime import datetime, timedelta, timezone

import pytest

from test_ssm import client
from test_stepfunctions import finished, machine, wait_for_history


def schedule(ssm, arn, value):
    due = datetime.now(timezone.utc) + timedelta(seconds=3)
    window = ssm.create_maintenance_window(
        Name="workflow-maintenance",
        Schedule=f"at({due:%Y-%m-%dT%H:%M:%S})",
        ScheduleTimezone="UTC", Duration=1, Cutoff=0,
        AllowUnassociatedTargets=True,
    )["WindowId"]
    task = ssm.register_task_with_maintenance_window(
        WindowId=window, TaskArn=arn, TaskType="STEP_FUNCTIONS",
        TaskInvocationParameters={"StepFunctions": {"Input": json.dumps(value)}},
    )["WindowTaskId"]
    assert ssm.describe_maintenance_window_targets(WindowId=window)["Targets"] == []
    return window, task


def execution(ssm, window, status):
    deadline = time.monotonic() + 20
    rows = []
    while time.monotonic() < deadline:
        rows = ssm.describe_maintenance_window_executions(WindowId=window)["WindowExecutions"]
        if rows and rows[0]["Status"] == status:
            assert len(rows) == 1, rows
            result = ssm.get_maintenance_window_execution(WindowExecutionId=rows[0]["WindowExecutionId"])
            if result["Status"] == status:
                return result
        time.sleep(.1)
    raise AssertionError(rows)


def invocation(ssm, run, arn, status):
    args = {"WindowExecutionId": run["WindowExecutionId"]}
    tasks = ssm.describe_maintenance_window_execution_tasks(**args)["WindowExecutionTaskIdentities"]
    assert len(tasks) == 1, tasks
    task = tasks[0]
    assert task["TaskArn"] == arn
    assert task["TaskType"] == "STEP_FUNCTIONS"
    assert task["Status"] == status
    assert run["TaskIds"] == [task["TaskExecutionId"]]
    args["TaskId"] = task["TaskExecutionId"]
    detail = ssm.get_maintenance_window_execution_task(**args)
    assert detail["Status"] == status
    assert detail["TaskArn"] == arn
    rows = ssm.describe_maintenance_window_execution_task_invocations(**args)["WindowExecutionTaskInvocationIdentities"]
    assert len(rows) == 1, rows
    assert rows[0]["Status"] == status
    args["InvocationId"] = rows[0]["InvocationId"]
    result = ssm.get_maintenance_window_execution_task_invocation(**args)
    assert result["Status"] == status
    assert result["ExecutionId"] == rows[0]["ExecutionId"]
    assert result["ExecutionId"].startswith("arn:aws:states:us-east-1:")
    assert ":execution:" in result["ExecutionId"]
    return result


def test_scheduled_stepfunctions_success_history_and_restart_without_replay(emulator):
    process, endpoint, _ = emulator()
    ssm, sfn = client(endpoint), client(endpoint, service="stepfunctions")
    arn = machine(sfn)["stateMachineArn"]
    value = {"maintenance": "scheduled", "answer": 42}
    window, task = schedule(ssm, arn, value)
    registered = ssm.get_maintenance_window_task(WindowId=window, WindowTaskId=task)
    assert json.loads(registered["TaskInvocationParameters"]["StepFunctions"]["Input"]) == value
    run = execution(ssm, window, "SUCCESS")
    result = invocation(ssm, run, arn, "SUCCESS")
    workflow = finished(sfn, result["ExecutionId"])
    assert json.loads(workflow["input"]) == value
    assert json.loads(workflow["output"]) == value
    assert workflow["stateMachineArn"] == arn
    assert run["StartTime"] <= run["EndTime"]
    assert result["StartTime"] <= result["EndTime"]
    process.kill()
    process.wait(timeout=10)
    emulator()
    # Observe multiple scheduler ticks after the due time to catch replay.
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        restored = execution(ssm, window, "SUCCESS")
        assert restored["WindowExecutionId"] == run["WindowExecutionId"]
        assert invocation(ssm, restored, arn, "SUCCESS")["ExecutionId"] == result["ExecutionId"]
        workflows = sfn.list_executions(stateMachineArn=arn)["executions"]
        assert [item["executionArn"] for item in workflows] == [result["ExecutionId"]]
        time.sleep(.2)


def test_scheduled_stepfunctions_failure_is_reported_in_window_history(emulator):
    _, endpoint, _ = emulator()
    ssm, sfn = client(endpoint), client(endpoint, service="stepfunctions")
    arn = machine(sfn, {"Fail": {"Type": "Fail", "Error": "MaintenanceFailed", "Cause": "test failure"}})["stateMachineArn"]
    window, _ = schedule(ssm, arn, {"fail": True})
    run = execution(ssm, window, "FAILED")
    result = invocation(ssm, run, arn, "FAILED")
    workflow = finished(sfn, result["ExecutionId"], status="FAILED")
    assert workflow["error"] == "MaintenanceFailed"
    assert workflow["cause"] == "test failure"


def test_cancel_window_stops_running_stepfunctions_execution(emulator):
    _, endpoint, _ = emulator()
    ssm, sfn = client(endpoint), client(endpoint, service="stepfunctions")
    arn = machine(sfn, {"Wait": {"Type": "Wait", "Seconds": 300, "End": True}})["stateMachineArn"]
    window, _ = schedule(ssm, arn, {"cancel": True})
    deadline = time.monotonic() + 20
    workflows = []
    while time.monotonic() < deadline:
        workflows = sfn.list_executions(stateMachineArn=arn)["executions"]
        if workflows:
            break
        time.sleep(.1)
    assert len(workflows) == 1, workflows
    workflow_arn = workflows[0]["executionArn"]
    wait_for_history(sfn, workflow_arn, "WaitStateEntered")
    run = execution(ssm, window, "IN_PROGRESS")
    cancelled = ssm.cancel_maintenance_window_execution(WindowExecutionId=run["WindowExecutionId"])
    assert cancelled["WindowExecutionId"] == run["WindowExecutionId"]
    run = execution(ssm, window, "CANCELLED")
    result = invocation(ssm, run, arn, "CANCELLED")
    assert result["ExecutionId"] == workflow_arn
    finished(sfn, workflow_arn, status="ABORTED")


@pytest.mark.parametrize("legacy", [False, True])
def test_running_stepfunctions_resumes_before_lower_priority_task(emulator, legacy):
    process, endpoint, state = emulator()
    ssm, sfn = client(endpoint), client(endpoint, service="stepfunctions")
    slow = machine(sfn, {"Wait": {"Type": "Wait", "Seconds": 5, "End": True}}, name="first")["stateMachineArn"]
    fast = machine(sfn, name="second")["stateMachineArn"]
    window, task = schedule(ssm, slow, {"first": True})
    ssm.update_maintenance_window_task(WindowId=window, WindowTaskId=task, Priority=1)
    ssm.register_task_with_maintenance_window(WindowId=window, TaskArn=fast,
                                              TaskType="STEP_FUNCTIONS", Priority=2)
    run = execution(ssm, window, "IN_PROGRESS")
    workflows = sfn.list_executions(stateMachineArn=slow)["executions"]
    assert len(workflows) == 1
    wait_for_history(sfn, workflows[0]["executionArn"], "WaitStateEntered")
    assert sfn.list_executions(stateMachineArn=fast)["executions"] == []
    process.kill()
    process.wait(timeout=10)
    if legacy:
        # Prior releases only populated invocation records when the task started.
        with sqlite3.connect(state) as db:
            db.execute("UPDATE ssm_window_executions SET document=json_set(document,'$._Tasks[1]._Invocations',json('[]')) WHERE execution_id=?",
                       (run["WindowExecutionId"],))
    emulator()
    restored = execution(ssm, window, "SUCCESS")
    assert restored["WindowExecutionId"] == run["WindowExecutionId"]
    assert restored["TaskIds"] == run["TaskIds"] and len(restored["TaskIds"]) == 2
    assert len(sfn.list_executions(stateMachineArn=slow)["executions"]) == 1
    later = sfn.list_executions(stateMachineArn=fast)["executions"]
    assert len(later) == 1 and later[0]["status"] == "SUCCEEDED"


def test_cutoff_keeps_running_workflow_and_blocks_pending_task(emulator):
    _, endpoint, state = emulator()
    ssm, sfn = client(endpoint), client(endpoint, service="stepfunctions")
    slow = machine(sfn, {"Wait": {"Type": "Wait", "Seconds": 3, "End": True}}, name="running")["stateMachineArn"]
    pending = machine(sfn, name="pending")["stateMachineArn"]
    window, task = schedule(ssm, slow, {})
    ssm.update_maintenance_window_task(WindowId=window, WindowTaskId=task, Priority=1,
                                       CutoffBehavior="CANCEL_TASK")
    ssm.register_task_with_maintenance_window(WindowId=window, TaskArn=pending,
                                              TaskType="STEP_FUNCTIONS", Priority=2)
    run = execution(ssm, window, "IN_PROGRESS")
    # The minimum window duration is an hour. Move only its stored cutoff into the past.
    with sqlite3.connect(state) as db:
        db.execute("UPDATE ssm_window_executions SET document=json_set(document,'$._Cutoff',0) WHERE execution_id=?",
                   (run["WindowExecutionId"],))
    result = execution(ssm, window, "TIMED_OUT")
    args = dict(WindowExecutionId=result["WindowExecutionId"])
    tasks = ssm.describe_maintenance_window_execution_tasks(**args)["WindowExecutionTaskIdentities"]
    assert {t["TaskArn"]: t["Status"] for t in tasks} == {slow: "SUCCESS", pending: "TIMED_OUT"}
    assert not sfn.list_executions(stateMachineArn=pending)["executions"]
    assert sfn.list_executions(stateMachineArn=slow)["executions"][0]["status"] == "SUCCEEDED"


def test_missing_workflow_is_a_failed_invocation(emulator):
    _, endpoint, _ = emulator()
    ssm = client(endpoint)
    arn = "arn:aws:states:us-east-1:000000000000:stateMachine:missing"
    window, _ = schedule(ssm, arn, {})
    run = execution(ssm, window, "FAILED")
    args = dict(WindowExecutionId=run["WindowExecutionId"], TaskId=run["TaskIds"][0])
    task = ssm.get_maintenance_window_execution_task(**args)
    assert task["Status"] == "FAILED" and "StateMachineDoesNotExist" in task["StatusDetails"]
    calls = ssm.describe_maintenance_window_execution_task_invocations(**args)
    call, = calls["WindowExecutionTaskInvocationIdentities"]
    assert call["Status"] == "FAILED" and "ExecutionId" not in call


def test_instance_fanout_bounds_and_resolved_parameters(emulator):
    _, endpoint, _ = emulator()
    ssm, sfn = client(endpoint), client(endpoint, service="stepfunctions")
    arn = machine(sfn, {"Wait": {"Type": "Wait", "Seconds": 2, "End": True}})["stateMachineArn"]
    payload = {"resource": "{{RESOURCE_ID}}", "target": "{{TARGET_ID}}", "type": "{{TARGET_TYPE}}",
               "window": "{{WINDOW_ID}}", "task": "{{WINDOW_TASK_ID}}", "run": "{{WINDOW_EXECUTION_ID}}",
               "execution": "{{TASK_EXECUTION_ID}}", "call": "{{INVOCATION_ID}}"}
    window, task = schedule(ssm, arn, payload)
    ids = [f"i-{n:017d}" for n in range(1, 5)]
    ssm.update_maintenance_window_task(
        WindowId=window, WindowTaskId=task, Targets=[{"Key": "InstanceIds", "Values": ids + ids[:1]}],
        MaxConcurrency="50%", MaxErrors="0", TaskInvocationParameters={
            "StepFunctions": {"Input": json.dumps(payload), "Name": "job-{{RESOURCE_ID}}"}})
    run = execution(ssm, window, "SUCCESS")
    args = dict(WindowExecutionId=run["WindowExecutionId"], TaskId=run["TaskIds"][0])
    calls = ssm.describe_maintenance_window_execution_task_invocations(**args)["WindowExecutionTaskInvocationIdentities"]
    assert len(calls) == len(ids)
    assert len(sfn.list_executions(stateMachineArn=arn)["executions"]) == len(ids)
    assert calls[0]["StartTime"] == calls[1]["StartTime"]
    assert min(row["EndTime"] for row in calls[:2]) <= min(row["StartTime"] for row in calls[2:])
    for call, resource in zip(calls, ids):
        result = finished(sfn, call["ExecutionId"])
        assert result["name"] == "job-" + resource
        assert json.loads(result["input"]) == dict(resource=resource, target=resource, type="INSTANCE",
            window=window, task=task, run=args["WindowExecutionId"], execution=args["TaskId"], call=call["InvocationId"])


def test_error_limit_stops_new_targets_after_failure(emulator):
    _, endpoint, _ = emulator()
    ssm, sfn = client(endpoint), client(endpoint, service="stepfunctions")
    arn = machine(sfn, {"Fail": {"Type": "Fail", "Error": "StopBatch"}})["stateMachineArn"]
    window, task = schedule(ssm, arn, {})
    ssm.update_maintenance_window_task(
        WindowId=window, WindowTaskId=task, MaxConcurrency="1", MaxErrors="0",
        Targets=[{"Key": "InstanceIds", "Values": [f"i-{i:017d}" for i in range(1, 4)]}])
    run = execution(ssm, window, "FAILED")
    args = dict(WindowExecutionId=run["WindowExecutionId"], TaskId=run["TaskIds"][0])
    calls = ssm.describe_maintenance_window_execution_task_invocations(**args)["WindowExecutionTaskInvocationIdentities"]
    assert [row["Status"] for row in calls] == ["FAILED", "CANCELLED", "CANCELLED"]
    assert len(sfn.list_executions(stateMachineArn=arn)["executions"]) == 1
    assert all("ExecutionId" not in row for row in calls[1:])


def test_inventory_selectors_resolve_at_execution_with_account_isolation(emulator):
    from test_ssm_inventory import STAMP, item

    _, endpoint, _ = emulator()
    ssm, sfn = client(endpoint), client(endpoint, service="stepfunctions")
    arn = machine(sfn)["stateMachineArn"]
    window, task = schedule(ssm, arn, {"id": "{{RESOURCE_ID}}", "group": "{{WINDOW_TARGET_ID}}"})
    tag_id = ssm.register_target_with_maintenance_window(
        WindowId=window, ResourceType="INSTANCE",
        Targets=[{"Key": "tag:team", "Values": ["jobs"]}, {"Key": "tag:stage", "Values": ["dev"]}],
    )["WindowTargetId"]
    ssm.update_maintenance_window_task(WindowId=window, WindowTaskId=task, MaxConcurrency="2", MaxErrors="0",
        Targets=[{"Key": "WindowTargetIds", "Values": [tag_id]}])
    ssm.register_task_with_maintenance_window(WindowId=window, TaskType="STEP_FUNCTIONS", TaskArn=arn,
        Targets=[{"Key": "InstanceIds", "Values": ["*"]}], MaxConcurrency="2", MaxErrors="0",
        TaskInvocationParameters={"StepFunctions": {"Input": '{"id":"{{TARGET_ID}}","group":"all"}'}})
    for n, stage in enumerate(["dev", "prod", "dev"], start=1):
        api = ssm if n < 3 else client(endpoint, account="111122223333")
        api.put_inventory(InstanceId=f"i-{n:017d}", Items=[
            item("worker", kind="AWS:InstanceInformation"),
            dict(TypeName="AWS:Tag", SchemaVersion="1.0", CaptureTime=STAMP,
                 Content=[dict(Key="team", Value="jobs"), dict(Key="stage", Value=stage)])])
    run = execution(ssm, window, "SUCCESS")
    assert len(run["TaskIds"]) == 2
    workflows = sfn.list_executions(stateMachineArn=arn)["executions"]
    values = [json.loads(finished(sfn, row["executionArn"])["input"]) for row in workflows]
    assert len(values) == 3
    assert {(v["id"], v["group"]) for v in values} == {
        ("i-00000000000000001", tag_id), ("i-00000000000000001", "all"), ("i-00000000000000002", "all")}
