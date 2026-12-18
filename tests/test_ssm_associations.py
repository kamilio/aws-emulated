import json
import time

import pytest
from botocore.exceptions import ClientError

from test_ssm import client


def runbook(ssm):
    ssm.create_document(Name="association-sleep", DocumentType="Automation", Content=json.dumps({
        "schemaVersion": "0.3",
        "parameters": {"Duration": {"type": "String"}},
        "mainSteps": [{"name": "pause", "action": "aws:sleep", "inputs": {
            "Duration": "{{ Duration }}",
        }}],
    }))


def completed(ssm, association, count):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        runs = ssm.describe_association_executions(AssociationId=association)["AssociationExecutions"]
        assert all(run["Status"] not in ("Failed", "TimedOut", "Cancelled") for run in runs), runs
        if len(runs) == count and all(run["Status"] == "Success" for run in runs):
            return runs
        time.sleep(.1)
    raise AssertionError(f"Association did not finish {count} executions: {runs}")


def test_association_runs_automation_restart_and_isolation(emulator):
    process, endpoint, _ = emulator()
    ssm = client(endpoint)
    runbook(ssm)
    association = ssm.create_association(
        Name="association-sleep", AssociationName="sleep-targets",
        AutomationTargetParameterName="Duration",
        Targets=[{"Key": "ParameterValues", "Values": ["PT1S", "PT2S"]}],
    )["AssociationDescription"]["AssociationId"]
    first = completed(ssm, association, 1)[0]
    ssm.start_associations_once(AssociationIds=[association])
    runs = completed(ssm, association, 2)
    assert first["ExecutionId"] in {run["ExecutionId"] for run in runs}
    automation_ids = set()
    for run in runs:
        targets = ssm.describe_association_execution_targets(
            AssociationId=association, ExecutionId=run["ExecutionId"],
        )["AssociationExecutionTargets"]
        assert len(targets) == 2
        durations = set()
        for target in targets:
            assert target["Status"] == "Success"
            automation_id = target["OutputSource"]["OutputSourceId"]
            assert automation_id not in automation_ids
            automation_ids.add(automation_id)
            execution = ssm.get_automation_execution(AutomationExecutionId=automation_id)["AutomationExecution"]
            assert execution["DocumentName"] == "association-sleep"
            assert execution["AutomationExecutionStatus"] == "Success"
            assert execution["StepExecutions"][0]["Action"] == "aws:sleep"
            assert execution["StepExecutions"][0]["StepStatus"] == "Success"
            durations.add(execution["Parameters"]["Duration"][0])
        assert durations == {"PT1S", "PT2S"}
    for other in (client(endpoint, account="111222333444"), client(endpoint, region="us-west-2")):
        assert other.list_associations()["Associations"] == []
        for operation, arguments in (
            (other.describe_association, {"AssociationId": association}),
            (other.describe_association_executions, {"AssociationId": association}),
            (other.describe_association_execution_targets, {
                "AssociationId": association, "ExecutionId": first["ExecutionId"],
            }),
            (other.start_associations_once, {"AssociationIds": [association]}),
        ):
            with pytest.raises(ClientError):
                operation(**arguments)
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert ssm.describe_association(AssociationId=association)["AssociationDescription"]["AssociationName"] == "sleep-targets"
    assert {run["ExecutionId"] for run in completed(ssm, association, 2)} == {run["ExecutionId"] for run in runs}
    persisted_ids = {
        target["OutputSource"]["OutputSourceId"]
        for run in runs
        for target in ssm.describe_association_execution_targets(
            AssociationId=association, ExecutionId=run["ExecutionId"],
        )["AssociationExecutionTargets"]
    }
    assert persisted_ids == automation_ids
    assert {run["AutomationExecutionId"] for run in ssm.describe_automation_executions()["AutomationExecutionMetadataList"]} == automation_ids


def test_association_crud_versions_pagination_and_filters(emulator):
    _, endpoint, _ = emulator()
    ssm = client(endpoint)
    runbook(ssm)
    associations = []
    for index in range(3):
        description = ssm.create_association(
            Name="association-sleep", AssociationName=f"scheduled-{index}",
            AutomationTargetParameterName="Duration",
            Targets=[{"Key": "ParameterValues", "Values": ["PT1S"]}],
            ScheduleExpression="cron(0 0 ? * SUN *)", ApplyOnlyAtCronInterval=True,
        )["AssociationDescription"]
        assert description["AssociationVersion"] == "1"
        associations.append(description["AssociationId"])
    association = associations[0]
    updated = ssm.update_association(
        AssociationId=association, AssociationVersion="1",
        Name="association-sleep", AssociationName="updated-sleep",
        AutomationTargetParameterName="Duration",
        Targets=[{"Key": "ParameterValues", "Values": ["PT2S"]}],
        ScheduleExpression="cron(0 0 ? * SUN *)", ApplyOnlyAtCronInterval=True,
    )["AssociationDescription"]
    assert updated["AssociationVersion"] == "2"
    with pytest.raises(ClientError) as error:
        ssm.update_association(
            AssociationId=association, AssociationVersion="1", Name="association-sleep",
            AutomationTargetParameterName="Duration",
            Targets=[{"Key": "ParameterValues", "Values": ["PT1S"]}],
        )
    assert error.value.response["Error"]["Code"] == "InvalidAssociationVersion"
    old = ssm.describe_association(AssociationId=association, AssociationVersion="1")["AssociationDescription"]
    assert old["AssociationName"] == "scheduled-0"
    assert old["Targets"] == [{"Key": "ParameterValues", "Values": ["PT1S"]}]
    latest = ssm.describe_association(AssociationId=association)["AssociationDescription"]
    assert latest["AssociationName"] == "updated-sleep"
    assert latest["Targets"] == [{"Key": "ParameterValues", "Values": ["PT2S"]}]
    first = ssm.list_association_versions(AssociationId=association, MaxResults=1)
    rest = ssm.list_association_versions(AssociationId=association, MaxResults=1, NextToken=first["NextToken"])
    assert {version["AssociationVersion"] for version in first["AssociationVersions"] + rest["AssociationVersions"]} == {"1", "2"}
    assert "NextToken" not in rest
    first = ssm.list_associations(MaxResults=1)
    rest = ssm.list_associations(MaxResults=2, NextToken=first["NextToken"])
    assert {item["AssociationId"] for item in first["Associations"] + rest["Associations"]} == set(associations)
    assert "NextToken" not in rest
    selected = ssm.list_associations(AssociationFilterList=[
        {"key": "Name", "value": "association-sleep"},
        {"key": "AssociationName", "value": "updated-sleep"},
    ])["Associations"]
    assert [item["AssociationId"] for item in selected] == [association]
    assert ssm.list_associations(AssociationFilterList=[{"key": "AssociationId", "value": associations[1]}])["Associations"][0]["AssociationId"] == associations[1]
    ssm.delete_association(AssociationId=association)
    assert {item["AssociationId"] for item in ssm.list_associations()["Associations"]} == set(associations[1:])
    with pytest.raises(ClientError) as error:
        ssm.describe_association(AssociationId=association)
    assert error.value.response["Error"]["Code"] == "AssociationDoesNotExist"


def test_association_concurrency_survives_restart(emulator):
    process, endpoint, _ = emulator()
    ssm = client(endpoint)
    runbook(ssm)
    association = ssm.create_association(
        Name="association-sleep", AutomationTargetParameterName="Duration",
        Targets=[{"Key": "ParameterValues", "Values": ["PT10S", "PT1S"]}],
        MaxConcurrency="1", MaxErrors="0",
    )["AssociationDescription"]["AssociationId"]
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        launched = ssm.describe_automation_executions()["AutomationExecutionMetadataList"]
        assert len(launched) <= 1, launched
        if launched and launched[0]["AutomationExecutionStatus"] == "InProgress":
            break
        time.sleep(.1)
    else:
        raise AssertionError("First Automation execution did not start")
    first_id = launched[0]["AutomationExecutionId"]
    assert ssm.get_automation_execution(AutomationExecutionId=first_id)["AutomationExecution"]["Parameters"]["Duration"] == ["PT10S"]
    process.kill()
    process.wait(timeout=10)
    emulator()
    deadline = time.monotonic() + 20
    observed_running_after_restart = False
    while time.monotonic() < deadline:
        launched = ssm.describe_automation_executions()["AutomationExecutionMetadataList"]
        first = next(run for run in launched if run["AutomationExecutionId"] == first_id)
        if first["AutomationExecutionStatus"] == "Success":
            break
        observed_running_after_restart = True
        assert len(launched) == 1, launched
        assert first["AutomationExecutionStatus"] in ("Pending", "InProgress"), first
        time.sleep(.1)
    else:
        raise AssertionError("First Automation execution did not complete after restart")
    assert observed_running_after_restart
    run = completed(ssm, association, 1)[0]
    launched = ssm.describe_automation_executions()["AutomationExecutionMetadataList"]
    assert len(launched) == 2
    assert all(item["AutomationExecutionStatus"] == "Success" for item in launched)
    targets = ssm.describe_association_execution_targets(
        AssociationId=association, ExecutionId=run["ExecutionId"],
    )["AssociationExecutionTargets"]
    assert {target["OutputSource"]["OutputSourceId"] for target in targets} == {
        item["AutomationExecutionId"] for item in launched
    }


def test_association_error_limit_prevents_next_target(emulator):
    _, endpoint, _ = emulator()
    ssm = client(endpoint)
    runbook(ssm)
    association = ssm.create_association(
        Name="association-sleep", AutomationTargetParameterName="Duration",
        Targets=[{"Key": "ParameterValues", "Values": ["invalid-duration", "PT1S"]}],
        MaxConcurrency="50%", MaxErrors="0",
    )["AssociationDescription"]["AssociationId"]
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        runs = ssm.describe_association_executions(AssociationId=association)["AssociationExecutions"]
        if runs and runs[0]["Status"] == "Failed":
            break
        time.sleep(.1)
    else:
        raise AssertionError(f"Association did not fail: {runs}")
    assert len(runs) == 1
    launched = ssm.describe_automation_executions()["AutomationExecutionMetadataList"]
    assert len(launched) == 1
    execution = ssm.get_automation_execution(
        AutomationExecutionId=launched[0]["AutomationExecutionId"],
    )["AutomationExecution"]
    assert execution["AutomationExecutionStatus"] == "Failed"
    assert execution["Parameters"]["Duration"] == ["invalid-duration"]
    assert execution["StepExecutions"][0]["StepStatus"] == "Failed"


def test_association_target_maps_history_filters_and_document_dependency(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    runbook(api)
    association = api.create_association(
        Name="association-sleep", TargetMaps=[{"Duration": ["PT1S", "PT2S"]}],
    )["AssociationDescription"]["AssociationId"]
    with pytest.raises(ClientError) as error:
        api.delete_document(Name="association-sleep")
    assert error.value.response["Error"]["Code"] == "AssociatedInstances"
    run = completed(api, association, 1)[0]
    assert json.loads(run["ResourceCountByStatus"]) == {"Success": 2}
    overview = api.describe_association(AssociationId=association)["AssociationDescription"]["Overview"]
    assert overview["AssociationStatusAggregatedCount"] == {"Success": 2}
    assert api.describe_association_executions(AssociationId=association, Filters=[
        {"Key": "Status", "Value": "Failed", "Type": "EQUAL"}])["AssociationExecutions"] == []
    args = dict(AssociationId=association, ExecutionId=run["ExecutionId"])
    page = api.describe_association_execution_targets(**args, MaxResults=1)
    rest = api.describe_association_execution_targets(**args, NextToken=page["NextToken"])
    assert {t["ResourceId"] for t in page["AssociationExecutionTargets"] + rest["AssociationExecutionTargets"]} == {"PT1S", "PT2S"}
    selected = api.describe_association_execution_targets(**args, Filters=[
        {"Key": "ResourceId", "Value": "PT2S"}])["AssociationExecutionTargets"]
    assert len(selected) == 1 and selected[0]["ResourceId"] == "PT2S"
    api.delete_association(AssociationId=association)
    api.delete_document(Name="association-sleep")
