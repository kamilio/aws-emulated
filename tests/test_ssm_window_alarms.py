import pytest

from test_cloudwatch_alarms import recent, state as wait_for_alarm
from test_ssm import client
from test_ssm_window_runtime import execution, schedule
from test_stepfunctions import finished, machine, wait_for_history


def alarm(cloudwatch, state):
    name = "maintenance-health"
    cloudwatch.put_metric_alarm(
        AlarmName=name, Namespace="Maintenance", MetricName="Errors",
        Statistic="Sum", Period=60, EvaluationPeriods=1, Threshold=1, TreatMissingData="ignore",
        ComparisonOperator="GreaterThanOrEqualToThreshold",
    )
    cloudwatch.set_alarm_state(AlarmName=name, StateValue=state, StateReason="maintenance test")
    return name


@pytest.mark.parametrize("ignore", [False, True])
def test_alarm_blocks_dispatch_and_records_triggered_alarm(emulator, ignore):
    _, endpoint, _ = emulator()
    ssm, sfn = client(endpoint), client(endpoint, service="stepfunctions")
    name = alarm(client(endpoint, service="cloudwatch"), "ALARM")
    arn = machine(sfn)["stateMachineArn"]
    window, task = schedule(ssm, arn, {})
    configuration = {"Alarms": [{"Name": name}], "IgnorePollAlarmFailure": ignore}
    ssm.update_maintenance_window_task(
        WindowId=window, WindowTaskId=task, AlarmConfiguration=configuration)

    run = execution(ssm, window, "CANCELLED")
    args = {"WindowExecutionId": run["WindowExecutionId"]}
    identity, = ssm.describe_maintenance_window_execution_tasks(**args)["WindowExecutionTaskIdentities"]
    args["TaskId"] = identity["TaskExecutionId"]
    detail = ssm.get_maintenance_window_execution_task(**args)
    for row in (identity, detail):
        assert row["Status"] == "CANCELLED"
        assert row["AlarmConfiguration"] == configuration
        assert row["TriggeredAlarms"] == [{"Name": name, "State": "ALARM"}]
    calls = ssm.describe_maintenance_window_execution_task_invocations(**args)["WindowExecutionTaskInvocationIdentities"]
    assert all(row["Status"] == "CANCELLED" and "ExecutionId" not in row for row in calls)
    assert sfn.list_executions(stateMachineArn=arn)["executions"] == []


@pytest.mark.parametrize("state", ["OK", "INSUFFICIENT_DATA"])
@pytest.mark.parametrize("ignore", [False, True])
def test_non_triggered_alarm_allows_dispatch(emulator, state, ignore):
    _, endpoint, _ = emulator()
    ssm, sfn = client(endpoint), client(endpoint, service="stepfunctions")
    name = alarm(client(endpoint, service="cloudwatch"), state)
    arn = machine(sfn)["stateMachineArn"]
    window, task = schedule(ssm, arn, {"alarm": state})
    ssm.update_maintenance_window_task(WindowId=window, WindowTaskId=task,
        AlarmConfiguration={"Alarms": [{"Name": name}], "IgnorePollAlarmFailure": ignore})

    run = execution(ssm, window, "SUCCESS")
    detail = ssm.get_maintenance_window_execution_task(
        WindowExecutionId=run["WindowExecutionId"], TaskId=run["TaskIds"][0])
    assert detail["Status"] == "SUCCESS"
    assert not detail.get("TriggeredAlarms")
    workflow, = sfn.list_executions(stateMachineArn=arn)["executions"]
    finished(sfn, workflow["executionArn"])


@pytest.mark.parametrize("ignore", [False, True])
def test_missing_alarm_obeys_poll_failure_setting(emulator, ignore):
    _, endpoint, _ = emulator()
    ssm, sfn = client(endpoint), client(endpoint, service="stepfunctions")
    arn = machine(sfn)["stateMachineArn"]
    window, task = schedule(ssm, arn, {})
    ssm.update_maintenance_window_task(WindowId=window, WindowTaskId=task,
        AlarmConfiguration={"Alarms": [{"Name": "missing"}], "IgnorePollAlarmFailure": ignore})

    status = "SUCCESS" if ignore else "FAILED"
    run = execution(ssm, window, status)
    detail = ssm.get_maintenance_window_execution_task(
        WindowExecutionId=run["WindowExecutionId"], TaskId=run["TaskIds"][0])
    assert detail["Status"] == status
    workflows = sfn.list_executions(stateMachineArn=arn)["executions"]
    if ignore:
        workflow, = workflows
        finished(sfn, workflow["executionArn"])
    else:
        assert workflows == []
        assert detail["TriggeredAlarms"] == [{"Name": "missing", "State": "UNKNOWN"}]


def test_alarm_cancels_running_workflow_and_pending_invocations(emulator):
    _, endpoint, _ = emulator()
    ssm, sfn = client(endpoint), client(endpoint, service="stepfunctions")
    cloudwatch = client(endpoint, service="cloudwatch")
    name = alarm(cloudwatch, "OK")
    arn = machine(sfn, {"Wait": {"Type": "Wait", "Seconds": 300, "End": True}})["stateMachineArn"]
    window, task = schedule(ssm, arn, {})
    ssm.update_maintenance_window_task(
        WindowId=window, WindowTaskId=task, MaxConcurrency="1", MaxErrors="0",
        Targets=[{"Key": "InstanceIds", "Values": [f"i-{n:017d}" for n in range(1, 4)]}],
        AlarmConfiguration={"Alarms": [{"Name": name}], "IgnorePollAlarmFailure": True})
    run = execution(ssm, window, "IN_PROGRESS")
    workflow, = sfn.list_executions(stateMachineArn=arn)["executions"]
    wait_for_history(sfn, workflow["executionArn"], "WaitStateEntered")
    cloudwatch.put_metric_data(Namespace="Maintenance", MetricData=[
        {"MetricName": "Errors", "Value": 2, "Timestamp": recent()}])
    wait_for_alarm(cloudwatch, "ALARM", name)

    cancelled = execution(ssm, window, "CANCELLED")
    assert cancelled["WindowExecutionId"] == run["WindowExecutionId"]
    args = {"WindowExecutionId": run["WindowExecutionId"]}
    identity, = ssm.describe_maintenance_window_execution_tasks(**args)["WindowExecutionTaskIdentities"]
    args["TaskId"] = identity["TaskExecutionId"]
    detail = ssm.get_maintenance_window_execution_task(**args)
    for row in (identity, detail):
        assert row["Status"] == "CANCELLED"
        assert row["TriggeredAlarms"] == [{"Name": name, "State": "ALARM"}]
    calls = ssm.describe_maintenance_window_execution_task_invocations(**args)["WindowExecutionTaskInvocationIdentities"]
    assert len(calls) == 3
    assert all(row["Status"] == "CANCELLED" for row in calls)
    assert [row["ExecutionId"] for row in calls if "ExecutionId" in row] == [workflow["executionArn"]]
    for row in calls:
        result = ssm.get_maintenance_window_execution_task_invocation(**args, InvocationId=row["InvocationId"])
        assert result["Status"] == "CANCELLED"
    finished(sfn, workflow["executionArn"], status="ABORTED")
    assert len(sfn.list_executions(stateMachineArn=arn)["executions"]) == 1


def test_alarm_scope_is_one_task_and_region(emulator):
    _, endpoint, _ = emulator()
    ssm, sfn = client(endpoint), client(endpoint, service="stepfunctions")
    name = alarm(client(endpoint, service="cloudwatch"), "ALARM")
    alarm(client(endpoint, service="cloudwatch", region="eu-west-1"), "OK")
    blocked = machine(sfn, name="blocked")["stateMachineArn"]
    sibling = machine(sfn, name="sibling")["stateMachineArn"]
    window, task = schedule(ssm, blocked, {})
    ssm.update_maintenance_window_task(WindowId=window, WindowTaskId=task,
        AlarmConfiguration={"Alarms": [{"Name": name}]})
    ssm.register_task_with_maintenance_window(WindowId=window, TaskType="STEP_FUNCTIONS", TaskArn=sibling)
    run = execution(ssm, window, "CANCELLED")
    rows = ssm.describe_maintenance_window_execution_tasks(
        WindowExecutionId=run["WindowExecutionId"])["WindowExecutionTaskIdentities"]
    assert {t["TaskArn"]: t["Status"] for t in rows} == {blocked: "CANCELLED", sibling: "SUCCESS"}
    assert not sfn.list_executions(stateMachineArn=blocked)["executions"]
    assert len(sfn.list_executions(stateMachineArn=sibling)["executions"]) == 1
