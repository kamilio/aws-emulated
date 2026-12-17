import json
import sqlite3
import uuid

import pytest
from botocore.exceptions import ClientError
from test_ssm import client
from test_ssm_maintenance_windows import create


@pytest.fixture
def history(emulator):
    process, endpoint, database = emulator()
    ssm = client(endpoint)
    window = create(ssm)
    execution_id, task_id = str(uuid.uuid4()), str(uuid.uuid4())
    invocations = [dict(WindowExecutionId=execution_id, TaskExecutionId=task_id,
                        InvocationId=str(uuid.uuid4()), ExecutionId=str(uuid.uuid4()),
                        TaskType="RUN_COMMAND", Parameters='{"commands":["echo history"]}',
                        Status="SUCCESS" if i < 10 else "FAILED", StartTime=1700000000 + i,
                        EndTime=1700000020 + i, OwnerInformation="history-owner",
                        WindowTargetId=str(uuid.uuid4())) for i in range(11)]
    task = dict(WindowExecutionId=execution_id, TaskExecutionId=task_id,
                TaskArn="AWS-RunShellScript", ServiceRole="arn:aws:iam::000000000000:role/test",
                Type="RUN_COMMAND", TaskParameters=[], Priority=1, MaxConcurrency="1",
                MaxErrors="1", Status="FAILED", StartTime=1700000000, EndTime=1700000040,
                _Invocations=invocations)
    executions = [dict(WindowId=window, WindowExecutionId=execution_id,
                       TaskIds=[task_id], Status="FAILED", StatusDetails="One invocation failed",
                       StartTime=1700000000, EndTime=1700000040, _Tasks=[task])]
    executions += [dict(WindowId=window, WindowExecutionId=str(uuid.uuid4()), TaskIds=[],
                        Status="SUCCESS", StartTime=1700000100 + i, EndTime=1700000200 + i,
                        _Tasks=[]) for i in range(10)]
    with sqlite3.connect(database) as db:
        account, region = db.execute("SELECT account,region FROM ssm_maintenance_windows WHERE window_id=?", (window,)).fetchone()
        db.executemany("INSERT INTO ssm_window_executions(account,region,window_id,execution_id,document) VALUES(?,?,?,?,?)",
                       [(account, region, window, doc["WindowExecutionId"], json.dumps(doc)) for doc in executions])
    return ssm, endpoint, database, window, executions, task, process


def test_history_shapes_filters_paging_and_restart(history, emulator):
    ssm, _, _, window, executions, task, process = history
    execution_id = executions[0]["WindowExecutionId"]
    args = dict(WindowExecutionId=execution_id)
    got = ssm.get_maintenance_window_execution(**args)
    assert got["TaskIds"] == [task["TaskExecutionId"]]
    assert got["StatusDetails"] == "One invocation failed"
    assert "WindowId" not in got and "_Tasks" not in got
    first = ssm.describe_maintenance_window_executions(WindowId=window, MaxResults=10)
    second = ssm.describe_maintenance_window_executions(WindowId=window, MaxResults=10, NextToken=first["NextToken"])
    assert len({e["WindowExecutionId"] for page in (first, second) for e in page["WindowExecutions"]}) == 11
    selected = ssm.describe_maintenance_window_executions(WindowId=window, Filters=[dict(Key="ExecutedBefore", Values=["2023-11-14T22:14:00Z"])])["WindowExecutions"]
    assert [e["WindowExecutionId"] for e in selected] == [execution_id]
    assert ssm.describe_maintenance_window_executions(WindowId=window, Filters=[dict(Key="ExecutedAfter", Values=["2023-11-14T22:14:00Z"])])["WindowExecutions"]
    tasks = ssm.describe_maintenance_window_execution_tasks(**args, Filters=[dict(Key="STATUS", Values=["FAILED"])])["WindowExecutionTaskIdentities"]
    assert len(tasks) == 1 and tasks[0]["TaskType"] == "RUN_COMMAND"
    assert "Type" not in tasks[0] and "TaskParameters" not in tasks[0]
    args["TaskId"] = task["TaskExecutionId"]
    got = ssm.get_maintenance_window_execution_task(**args)
    assert got["Type"] == "RUN_COMMAND" and got["Priority"] == 1
    assert "_Invocations" not in got
    first = ssm.describe_maintenance_window_execution_task_invocations(**args, MaxResults=10)
    second = ssm.describe_maintenance_window_execution_task_invocations(**args, MaxResults=10, NextToken=first["NextToken"])
    assert len(first["WindowExecutionTaskInvocationIdentities"]) == 10
    assert len(second["WindowExecutionTaskInvocationIdentities"]) == 1
    failed = ssm.describe_maintenance_window_execution_task_invocations(**args, Filters=[dict(Key="STATUS", Values=["FAILED"])])["WindowExecutionTaskInvocationIdentities"]
    assert len(failed) == 1
    invocation = ssm.get_maintenance_window_execution_task_invocation(**args, InvocationId=failed[0]["InvocationId"])
    assert invocation["Parameters"] == task["_Invocations"][-1]["Parameters"]
    assert invocation["OwnerInformation"] == "history-owner"
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert ssm.get_maintenance_window_execution_task(**args)["Status"] == "FAILED"


def test_history_isolation_missing_and_invalid_filters(history):
    ssm, endpoint, _, window, executions, task, _ = history
    args = dict(WindowExecutionId=executions[0]["WindowExecutionId"])
    for other in (client(endpoint, account="111222333444"), client(endpoint, region="us-west-2")):
        with pytest.raises(ClientError) as error:
            other.get_maintenance_window_execution(**args)
        assert error.value.response["Error"]["Code"] == "DoesNotExistException"
    for operation, kwargs in [
        (ssm.get_maintenance_window_execution, dict(WindowExecutionId=str(uuid.uuid4()))),
        (ssm.get_maintenance_window_execution_task, dict(**args, TaskId=str(uuid.uuid4()))),
        (ssm.get_maintenance_window_execution_task_invocation, dict(**args, TaskId=task["TaskExecutionId"], InvocationId=str(uuid.uuid4()))),
    ]:
        with pytest.raises(ClientError) as error:
            operation(**kwargs)
        assert error.value.response["Error"]["Code"] == "DoesNotExistException"
    for key, values in [("STATUS", ["SUCCESS"]), ("ExecutedBefore", ["not-a-date"]), ("ExecutedAfter", [])]:
        with pytest.raises(ClientError):
            ssm.describe_maintenance_window_executions(WindowId=window, Filters=[dict(Key=key, Values=values)])
    with pytest.raises(ClientError):
        ssm.describe_maintenance_window_execution_tasks(**args, Filters=[dict(Key="STATUS", Values=["unknown"])])
    with pytest.raises(ClientError):
        ssm.describe_maintenance_window_executions(WindowId=window, NextToken="invalid")
    with pytest.raises(ClientError):
        ssm.cancel_maintenance_window_execution(**args)


def test_cancel_running_history(history):
    ssm, _, database, _, executions, _, _ = history
    execution = executions[0]
    execution["Status"] = "IN_PROGRESS"
    execution.pop("EndTime")
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ssm_window_executions SET document=? WHERE execution_id=?",
                   (json.dumps(execution), execution["WindowExecutionId"]))
    args = dict(WindowExecutionId=execution["WindowExecutionId"])
    assert ssm.cancel_maintenance_window_execution(**args)["WindowExecutionId"] == execution["WindowExecutionId"]
    assert ssm.get_maintenance_window_execution(**args)["Status"] in ("CANCELLING", "CANCELLED")
