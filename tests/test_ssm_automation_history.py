import json
import time

import pytest
from botocore.exceptions import ClientError
from test_ssm import client


def start(ssm, name="history-runbook", count=3):
    ssm.create_document(
        Name=name,
        DocumentType="Automation",
        Content=json.dumps({
            "schemaVersion": "0.3",
            "mainSteps": [
                {"name": f"pause{i}", "action": "aws:sleep", "inputs": {"Duration": "PT1S"}}
                for i in range(count)
            ],
        }),
    )
    return ssm.start_automation_execution(DocumentName=name)["AutomationExecutionId"]


def completed(ssm, execution):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        result = ssm.get_automation_execution(AutomationExecutionId=execution)["AutomationExecution"]
        if result["AutomationExecutionStatus"] == "Success":
            return result
        assert result["AutomationExecutionStatus"] not in ("Failed", "TimedOut", "Cancelled"), result
        time.sleep(0.1)
    raise AssertionError("Automation did not complete")


def test_execution_and_step_history(emulator):
    _, endpoint, _ = emulator()
    ssm = client(endpoint)
    execution = start(ssm)
    result = completed(ssm, execution)
    assert result["AutomationExecutionId"] == execution
    assert result["DocumentName"] == "history-runbook"
    assert result["ExecutionEndTime"] >= result["ExecutionStartTime"]
    assert [step["StepName"] for step in result["StepExecutions"]] == ["pause0", "pause1", "pause2"]
    first = ssm.describe_automation_step_executions(AutomationExecutionId=execution, MaxResults=1)
    rest = ssm.describe_automation_step_executions(AutomationExecutionId=execution, NextToken=first["NextToken"], MaxResults=2)
    assert first["StepExecutions"] + rest["StepExecutions"] == result["StepExecutions"]
    assert "NextToken" not in rest
    reverse = ssm.describe_automation_step_executions(AutomationExecutionId=execution, ReverseOrder=True)
    assert reverse["StepExecutions"] == result["StepExecutions"][::-1]
    selected = ssm.describe_automation_step_executions(AutomationExecutionId=execution, Filters=[
        {"Key": "StepName", "Values": ["pause1"]},
        {"Key": "StepExecutionStatus", "Values": ["Success"]},
        {"Key": "Action", "Values": ["aws:sleep"]},
    ])
    assert selected["StepExecutions"] == [result["StepExecutions"][1]]
    with pytest.raises(ClientError):
        ssm.describe_automation_step_executions(AutomationExecutionId=execution, ReverseOrder=True, NextToken=first["NextToken"])


def test_execution_filters_pagination_and_isolation(emulator):
    process, endpoint, _ = emulator()
    ssm = client(endpoint)
    executions = {start(ssm, f"history-{i}", count=1) for i in range(3)}
    for execution in executions:
        completed(ssm, execution)
    first = ssm.describe_automation_executions(MaxResults=1)
    rest = ssm.describe_automation_executions(MaxResults=2, NextToken=first["NextToken"])
    metadata = first["AutomationExecutionMetadataList"] + rest["AutomationExecutionMetadataList"]
    assert {item["AutomationExecutionId"] for item in metadata} == executions
    assert all("StepExecutions" not in item for item in metadata)
    selected = ssm.describe_automation_executions(Filters=[
        {"Key": "DocumentNamePrefix", "Values": ["history-1"]},
        {"Key": "ExecutionStatus", "Values": ["Success"]},
        {"Key": "StartTimeAfter", "Values": ["2000-01-01T00:00:00Z"]},
        {"Key": "StartTimeBefore", "Values": ["2100-01-01T00:00:00Z"]},
    ])["AutomationExecutionMetadataList"]
    assert len(selected) == 1 and selected[0]["DocumentName"] == "history-1"
    for other in (client(endpoint, account="111222333444"), client(endpoint, region="us-west-2")):
        assert other.describe_automation_executions()["AutomationExecutionMetadataList"] == []
        with pytest.raises(ClientError) as error:
            other.get_automation_execution(AutomationExecutionId=execution)
        assert error.value.response["Error"]["Code"] == "AutomationExecutionNotFoundException"
    with pytest.raises(ClientError):
        ssm.describe_automation_executions(NextToken=first["NextToken"], Filters=[{"Key": "ExecutionStatus", "Values": ["Failed"]}])
    with pytest.raises(ClientError):
        ssm.describe_automation_executions(Filters=[{"Key": "StartTimeAfter", "Values": ["invalid"]}])
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert ssm.get_automation_execution(AutomationExecutionId=execution)["AutomationExecution"]["AutomationExecutionStatus"] == "Success"
