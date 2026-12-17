import json
from datetime import datetime, timedelta, timezone

import pytest

from test_lambda_native import native, native_create
from test_lambda_runtime import deployment
from test_ssm import client
from test_ssm_window_runtime import execution


SOURCE = '''import json, os
def handler(event, context):
 record = {'event': event, 'version': context.function_version, 'request_id': context.aws_request_id}
 with open(os.environ['RESULT_FILE'], 'a') as output:
  output.write(json.dumps(record) + '\\n')
 if event.get('fail'): raise ValueError('maintenance function failed')
 return record
'''


def window(ssm):
    due = datetime.now(timezone.utc) + timedelta(seconds=3)
    return ssm.create_maintenance_window(
        Name="lambda-maintenance", Schedule=f"at({due:%Y-%m-%dT%H:%M:%S})",
        ScheduleTimezone="UTC", Duration=1, Cutoff=0,
        AllowUnassociatedTargets=True,
    )["WindowId"]


def history(ssm, run, arn, status, count=1):
    args = {"WindowExecutionId": run["WindowExecutionId"]}
    task, = ssm.describe_maintenance_window_execution_tasks(**args)["WindowExecutionTaskIdentities"]
    assert task["TaskArn"] == arn
    assert task["TaskType"] == "LAMBDA"
    assert task["Status"] == status
    assert run["TaskIds"] == [task["TaskExecutionId"]]
    assert run["StartTime"] <= run["EndTime"]
    args["TaskId"] = task["TaskExecutionId"]
    detail = ssm.get_maintenance_window_execution_task(**args)
    assert detail["Status"] == status
    assert detail["TaskArn"] == arn
    assert detail["StartTime"] <= detail["EndTime"]
    rows = ssm.describe_maintenance_window_execution_task_invocations(**args)["WindowExecutionTaskInvocationIdentities"]
    assert len(rows) == count, rows
    assert len({row["InvocationId"] for row in rows}) == count
    results = []
    for row in rows:
        assert row["Status"] == status
        result = ssm.get_maintenance_window_execution_task_invocation(
            **args, InvocationId=row["InvocationId"])
        assert result["Status"] == status
        assert result["TaskType"] == "LAMBDA"
        assert result.get("ExecutionId") == row.get("ExecutionId")
        assert result["StartTime"] <= result["EndTime"]
        results.append(result)
    return results


def test_scheduled_lambda_payload_and_published_qualifier(native, name, tmp_path):
    _, api, _ = native
    ssm = client(api.meta.endpoint_url)
    output = tmp_path / "invocations.jsonl"
    created = native_create(api, name, SOURCE, Publish=True,
                           Environment={"Variables": {"RESULT_FILE": str(output)}})
    arn = created["FunctionArn"].removesuffix(":1")
    api.update_function_code(FunctionName=name, ZipFile=deployment(
        'def handler(event, context):\n raise RuntimeError("wrong version")\n'))
    value = {"maintenance": "scheduled", "answer": 42, "nested": [True, "界"]}
    window_id = window(ssm)
    task_id = ssm.register_task_with_maintenance_window(
        WindowId=window_id, TaskArn=arn, TaskType="LAMBDA",
        TaskInvocationParameters={"Lambda": {"Qualifier": "1", "Payload": json.dumps(value).encode()}},
    )["WindowTaskId"]
    registered = ssm.get_maintenance_window_task(WindowId=window_id, WindowTaskId=task_id)
    parameters = registered["TaskInvocationParameters"]["Lambda"]
    assert parameters["Qualifier"] == "1"
    assert json.loads(parameters["Payload"]) == value
    run = execution(ssm, window_id, "SUCCESS")
    result, = history(ssm, run, arn, "SUCCESS")
    record, = [json.loads(line) for line in output.read_text().splitlines()]
    assert record == {"event": value, "version": "1", "request_id": result["ExecutionId"]}


def test_scheduled_lambda_expands_registered_instance_targets(native, name, tmp_path):
    _, api, _ = native
    ssm = client(api.meta.endpoint_url)
    output = tmp_path / "targets.jsonl"
    arn = native_create(api, name, SOURCE,
                        Environment={"Variables": {"RESULT_FILE": str(output)}})["FunctionArn"]
    window_id = window(ssm)
    instances = ["i-00000000000000001", "i-00000000000000002"]
    target_id = ssm.register_target_with_maintenance_window(
        WindowId=window_id, ResourceType="INSTANCE", OwnerInformation="lambda-owner",
        Targets=[{"Key": "InstanceIds", "Values": instances}],
    )["WindowTargetId"]
    ssm.register_task_with_maintenance_window(
        WindowId=window_id, TaskArn=arn, TaskType="LAMBDA",
        Targets=[{"Key": "WindowTargetIds", "Values": [target_id]}],
        MaxConcurrency="1", MaxErrors="1",
        TaskInvocationParameters={"Lambda": {"Payload": json.dumps({
            "instance": "{{RESOURCE_ID}}", "nested": {"instance": "{{RESOURCE_ID}}"},
        }).encode()}},
    )
    run = execution(ssm, window_id, "SUCCESS")
    results = history(ssm, run, arn, "SUCCESS", count=2)
    records = [json.loads(line) for line in output.read_text().splitlines()]
    assert len(records) == 2
    assert {record["event"]["instance"] for record in records} == set(instances)
    assert {record["request_id"] for record in records} == {result["ExecutionId"] for result in results}
    for record in records:
        assert record["event"]["nested"]["instance"] == record["event"]["instance"]
    for result in results:
        assert result["WindowTargetId"] == target_id
        assert result["OwnerInformation"] == "lambda-owner"


@pytest.mark.parametrize("failure", ["missing-function", "missing-qualifier", "function-error"])
def test_scheduled_lambda_errors_fail_invocation(native, name, tmp_path, failure):
    _, api, _ = native
    ssm = client(api.meta.endpoint_url)
    output = tmp_path / "failure.jsonl"
    arn = f"arn:aws:lambda:us-east-1:000000000000:function:{name}"
    if failure != "missing-function":
        arn = native_create(api, name, SOURCE,
                            Environment={"Variables": {"RESULT_FILE": str(output)}})["FunctionArn"]
    parameters = {"Payload": json.dumps({"fail": True}).encode()}
    if failure == "missing-qualifier":
        parameters["Qualifier"] = "99"
    window_id = window(ssm)
    ssm.register_task_with_maintenance_window(
        WindowId=window_id, TaskArn=arn, TaskType="LAMBDA",
        TaskInvocationParameters={"Lambda": parameters},
    )
    run = execution(ssm, window_id, "FAILED")
    result, = history(ssm, run, arn, "FAILED")
    assert result["StatusDetails"]
    if failure == "function-error":
        record, = [json.loads(line) for line in output.read_text().splitlines()]
        assert result["ExecutionId"] == record["request_id"]
        assert "maintenance function failed" in result["StatusDetails"]
    else:
        assert not output.exists()
        assert "ResourceNotFoundException" in result["StatusDetails"]
        assert "ExecutionId" not in result


def test_interrupted_lambda_records_uncertainty_without_replay(native, emulator, name, tmp_path):
    import time

    process, api, _ = native
    ssm = client(api.meta.endpoint_url)
    output = tmp_path / "started"
    source = '''import os, time
def handler(event, context):
 with open(os.environ["RESULT_FILE"], "a") as log:
  log.write(context.aws_request_id + "\\n")
 time.sleep(2)
'''
    arn = native_create(api, name, source, Environment={"Variables": {"RESULT_FILE": str(output)}})["FunctionArn"]
    window_id = window(ssm)
    ssm.register_task_with_maintenance_window(WindowId=window_id, TaskArn=arn, TaskType="LAMBDA")
    deadline = time.monotonic() + 15
    while (not output.exists() or not output.stat().st_size) and time.monotonic() < deadline:
        time.sleep(.05)
    request, = output.read_text().splitlines()
    process.kill()
    process.wait(timeout=10)
    emulator("--docker", "/nonexistent/docker")
    run = execution(ssm, window_id, "FAILED")
    call, = history(ssm, run, arn, "FAILED")
    assert "InvocationInterrupted" in call["StatusDetails"]
    assert call["ExecutionId"] == request
    assert output.read_text().splitlines() == [request]


def test_alarm_stops_remaining_lambda_targets_after_running_call(native, name, tmp_path):
    import time
    from test_ssm_window_alarms import alarm

    _, api, _ = native
    ssm = client(api.meta.endpoint_url)
    cw = client(api.meta.endpoint_url, service="cloudwatch")
    alarm_name = alarm(cw, "OK")
    output = tmp_path / "events"
    source = '''import os, time
def handler(event, context):
 with open(os.environ["RESULT_FILE"], "a") as log:
  log.write(event["id"] + "\\n")
 time.sleep(1.5)
 return event
'''
    arn = native_create(api, name, source,
                        Environment={"Variables": {"RESULT_FILE": str(output)}})["FunctionArn"]
    window_id = window(ssm)
    instances = ["i-00000000000000001", "i-00000000000000002"]
    ssm.register_task_with_maintenance_window(
        WindowId=window_id, TaskArn=arn, TaskType="LAMBDA", MaxConcurrency="1", MaxErrors="0",
        Targets=[{"Key": "InstanceIds", "Values": instances}],
        AlarmConfiguration={"Alarms": [{"Name": alarm_name}]},
        TaskInvocationParameters={"Lambda": {"Payload": b'{"id":"{{RESOURCE_ID}}"}'}})
    deadline = time.monotonic() + 15
    while not output.exists() and time.monotonic() < deadline:
        time.sleep(.05)
    assert output.exists()
    cw.set_alarm_state(AlarmName=alarm_name, StateValue="ALARM", StateReason="stop pending targets")
    run = execution(ssm, window_id, "CANCELLED")
    assert output.read_text().splitlines() == instances[:1]
    args = dict(WindowExecutionId=run["WindowExecutionId"], TaskId=run["TaskIds"][0])
    task = ssm.get_maintenance_window_execution_task(**args)
    assert task["TriggeredAlarms"] == [{"Name": alarm_name, "State": "ALARM"}]
    calls = ssm.describe_maintenance_window_execution_task_invocations(**args)["WindowExecutionTaskInvocationIdentities"]
    assert [call["Status"] for call in calls] == ["SUCCESS", "CANCELLED"]
    assert "ExecutionId" not in calls[1]
