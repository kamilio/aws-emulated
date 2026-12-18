import json
import sqlite3
import time

from test_ssm import client
from test_ssm_automation_inputs import book


def test_cron_association_waits_until_due_and_runs_once_after_restart(emulator):
    _, endpoint, state = emulator()
    ssm = client(endpoint)
    ssm.create_document(Name="scheduled-pause", DocumentType="Automation", Content=json.dumps({
        "schemaVersion": "0.3",
        "mainSteps": [{"name": "pause", "action": "aws:sleep",
                       "inputs": {"Duration": "PT1S"}}],
    }))
    association = ssm.create_association(
        Name="scheduled-pause", ScheduleExpression="cron(0 0 ? * SUN *)",
        ApplyOnlyAtCronInterval=True,
    )["AssociationDescription"]
    association_id = association["AssociationId"]
    assert association["ApplyOnlyAtCronInterval"] is True
    for _ in range(10):
        assert ssm.describe_association_executions(
            AssociationId=association_id)["AssociationExecutions"] == []
        assert ssm.describe_automation_executions()["AutomationExecutionMetadataList"] == []
        time.sleep(.1)

    emulator.stop()
    with sqlite3.connect(state) as db:
        assert db.execute("UPDATE ssm_associations SET due=1 WHERE id=?",
                          (association_id,)).rowcount == 1
    emulator()
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        runs = ssm.describe_association_executions(
            AssociationId=association_id)["AssociationExecutions"]
        if runs and runs[0]["Status"] == "Success":
            break
        time.sleep(.1)
    else:
        raise AssertionError(f"Scheduled association did not succeed: {runs}")
    assert len(runs) == 1
    execution_id = runs[0]["ExecutionId"]
    automations = ssm.describe_automation_executions()["AutomationExecutionMetadataList"]
    assert len(automations) == 1
    assert automations[0]["AutomationExecutionStatus"] == "Success"

    emulator.stop()
    emulator()
    for _ in range(10):
        runs = ssm.describe_association_executions(
            AssociationId=association_id)["AssociationExecutions"]
        assert len(runs) == 1
        assert runs[0]["ExecutionId"] == execution_id
        assert runs[0]["Status"] == "Success"
        assert len(ssm.describe_automation_executions()["AutomationExecutionMetadataList"]) == 1
        time.sleep(.1)


def test_batch_associations_validate_all_targets_before_creating_execution(emulator):
    _, endpoint, _ = emulator()
    ssm = client(endpoint)
    content = book()
    del content["parameters"]["Delay"]["default"]
    ssm.create_document(Name="batch-pause", DocumentType="Automation", Content=json.dumps(content))
    result = ssm.create_association_batch(Entries=[
        {"Name": "batch-pause", "AssociationName": "good", "Parameters": {"Delay": ["PT1S"]}},
        {"Name": "missing-runbook", "AssociationName": "missing"},
        {"Name": "batch-pause", "AssociationName": "invalid-target",
         "AutomationTargetParameterName": "Delay",
         "Targets": [{"Key": "ParameterValues", "Values": ["PT1S", "invalid"]}]},
    ])
    assert len(result["Successful"]) == 1
    association_id = result["Successful"][0]["AssociationId"]
    assert result["Successful"][0]["AssociationName"] == "good"
    failed = {row["Entry"]["AssociationName"]: row for row in result["Failed"]}
    assert set(failed) == {"missing", "invalid-target"}
    assert "InvalidDocument" in failed["missing"]["Message"]
    assert "InvalidParameters" in failed["invalid-target"]["Message"]
    assert all(row["Fault"] == "Client" for row in failed.values())
    assert [row["AssociationId"] for row in ssm.list_associations()["Associations"]] == [association_id]
    for _ in range(10):
        automations = ssm.describe_automation_executions()["AutomationExecutionMetadataList"]
        assert len(automations) == 1
        assert automations[0]["DocumentName"] == "batch-pause"
        time.sleep(.1)
