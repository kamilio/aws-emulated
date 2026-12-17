import json
import time
from datetime import datetime, timedelta, timezone

from test_ssm import client
from test_ssm_window_runtime import execution
from test_stepfunctions import finished, machine, wait_for_history


def schedule(ssm, arn):
    name = "window-automation"
    ssm.create_document(Name=name, DocumentType="Automation", Content=json.dumps({
        "schemaVersion": "0.3",
        "parameters": {"Payload": {"type": "String"}},
        "mainSteps": [{"name": "workflow", "action": "aws:executeStateMachine", "inputs": {
            "stateMachineArn": arn, "input": "{{ Payload }}",
        }}],
    }))
    due = datetime.now(timezone.utc) + timedelta(seconds=3)
    window = ssm.create_maintenance_window(
        Name="automation-maintenance", Schedule=f"at({due:%Y-%m-%dT%H:%M:%S})",
        ScheduleTimezone="UTC", Duration=1, Cutoff=0, AllowUnassociatedTargets=True,
    )["WindowId"]
    target = ssm.register_target_with_maintenance_window(
        WindowId=window, ResourceType="INSTANCE",
        Targets=[{"Key": "InstanceIds", "Values": ["i-0123456789abcdef0"]}],
    )["WindowTargetId"]
    ssm.register_task_with_maintenance_window(
        WindowId=window, TaskArn=name, TaskType="AUTOMATION",
        Targets=[{"Key": "WindowTargetIds", "Values": [target]}],
        MaxConcurrency="1", MaxErrors="0",
        TaskInvocationParameters={"Automation": {"DocumentVersion": "1", "Parameters": {
            "Payload": [json.dumps({"target": "{{ RESOURCE_ID }}", "window": "{{ WINDOW_ID }}"})],
        }}},
    )
    return window


def invocation(ssm, run):
    args = {"WindowExecutionId": run["WindowExecutionId"]}
    tasks = ssm.describe_maintenance_window_execution_tasks(**args)["WindowExecutionTaskIdentities"]
    assert len(tasks) == 1
    assert tasks[0]["TaskType"] == "AUTOMATION"
    args["TaskId"] = tasks[0]["TaskExecutionId"]
    calls = ssm.describe_maintenance_window_execution_task_invocations(**args)["WindowExecutionTaskInvocationIdentities"]
    assert len(calls) == 1
    args["InvocationId"] = calls[0]["InvocationId"]
    return ssm.get_maintenance_window_execution_task_invocation(**args)


def workflow(sfn, arn):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        workflows = sfn.list_executions(stateMachineArn=arn)["executions"]
        if workflows:
            assert len(workflows) == 1
            return workflows[0]["executionArn"]
        time.sleep(.1)
    raise AssertionError("Maintenance window did not launch the state machine")


def test_window_automation_substitution_restart_and_history(emulator):
    process, endpoint, _ = emulator()
    ssm, sfn = client(endpoint), client(endpoint, service="stepfunctions")
    arn = machine(sfn, {"Wait": {"Type": "Wait", "Seconds": 5, "End": True}})["stateMachineArn"]
    window = schedule(ssm, arn)
    workflow_arn = workflow(sfn, arn)
    wait_for_history(sfn, workflow_arn, "WaitStateEntered")
    run = execution(ssm, window, "IN_PROGRESS")
    automation_id = invocation(ssm, run)["ExecutionId"]
    process.kill()
    process.wait(timeout=10)
    emulator()
    run = execution(ssm, window, "SUCCESS")
    call = invocation(ssm, run)
    assert call["ExecutionId"] == automation_id
    assert call["Status"] == "SUCCESS"
    automation = ssm.get_automation_execution(AutomationExecutionId=automation_id)["AutomationExecution"]
    assert automation["AutomationExecutionStatus"] == "Success"
    expected = {"target": "i-0123456789abcdef0", "window": window}
    assert json.loads(automation["Parameters"]["Payload"][0]) == expected
    result = finished(sfn, workflow_arn)
    assert json.loads(result["input"]) == expected
    assert json.loads(result["output"]) == expected
    assert len(sfn.list_executions(stateMachineArn=arn)["executions"]) == 1
    assert len(ssm.describe_automation_executions()["AutomationExecutionMetadataList"]) == 1


def test_cancel_window_stops_automation_and_state_machine(emulator):
    _, endpoint, _ = emulator()
    ssm, sfn = client(endpoint), client(endpoint, service="stepfunctions")
    arn = machine(sfn, {"Wait": {"Type": "Wait", "Seconds": 300, "End": True}})["stateMachineArn"]
    window = schedule(ssm, arn)
    workflow_arn = workflow(sfn, arn)
    wait_for_history(sfn, workflow_arn, "WaitStateEntered")
    run = execution(ssm, window, "IN_PROGRESS")
    automation_id = invocation(ssm, run)["ExecutionId"]
    ssm.cancel_maintenance_window_execution(WindowExecutionId=run["WindowExecutionId"])
    call = invocation(ssm, execution(ssm, window, "CANCELLED"))
    assert call["ExecutionId"] == automation_id
    assert call["Status"] == "CANCELLED"
    assert ssm.get_automation_execution(AutomationExecutionId=automation_id)["AutomationExecution"]["AutomationExecutionStatus"] == "Cancelled"
    finished(sfn, workflow_arn, status="ABORTED")
