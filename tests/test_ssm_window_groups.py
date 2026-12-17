import json

import pytest

from test_ssm import client
from test_ssm_window_runtime import execution, schedule
from test_stepfunctions import finished, machine


@pytest.mark.parametrize("types", [["AWS::SQS::Queue", "AWS::Logs::LogGroup"], ["AWS::AllSupported"]])
def test_resource_group_targets_use_current_native_tags_and_scope(emulator, types):
    _, endpoint, _ = emulator()
    ssm = client(endpoint)
    sfn = client(endpoint, service="stepfunctions")
    groups = client(endpoint, service="resource-groups")
    sqs = client(endpoint, service="sqs")
    queues = {}
    for name, stage in [("selected", "dev"), ("retagged", "prod"), ("removed", "dev")]:
        queues[name] = sqs.create_queue(QueueName=name, tags={"stage": stage})["QueueUrl"]
    for other in [client(endpoint, service="sqs", account="111122223333"),
                  client(endpoint, service="sqs", region="us-west-2")]:
        other.create_queue(QueueName="foreign", tags={"stage": "dev"})
    client(endpoint, service="logs").create_log_group(logGroupName="excluded", tags={"stage": "dev"})
    groups.create_group(Name="maintenance", ResourceQuery={
        "Type": "TAG_FILTERS_1_0", "Query": json.dumps({
            "ResourceTypeFilters": types,
            "TagFilters": [{"Key": "stage", "Values": ["dev"]}]})})
    arn = machine(sfn)["stateMachineArn"]
    window, task = schedule(ssm, arn, {
        "id": "{{RESOURCE_ID}}", "target": "{{TARGET_ID}}", "type": "{{TARGET_TYPE}}",
        "group": "{{WINDOW_TARGET_ID}}"})
    target = ssm.register_target_with_maintenance_window(
        WindowId=window, ResourceType="RESOURCE_GROUP", OwnerInformation="maintenance-owner",
        Targets=[{"Key": "resource-groups:Name", "Values": ["maintenance"]},
                 {"Key": "resource-groups:ResourceTypeFilters", "Values": ["AWS::SQS::Queue"]}],
    )["WindowTargetId"]
    ssm.update_maintenance_window_task(WindowId=window, WindowTaskId=task,
        Targets=[{"Key": "WindowTargetIds", "Values": [target, target]}],
        MaxConcurrency="2", MaxErrors="0")
    sqs.tag_queue(QueueUrl=queues["retagged"], Tags={"stage": "dev"})
    sqs.untag_queue(QueueUrl=queues["removed"], TagKeys=["stage"])
    run = execution(ssm, window, "SUCCESS")
    args = dict(WindowExecutionId=run["WindowExecutionId"], TaskId=run["TaskIds"][0])
    calls = ssm.describe_maintenance_window_execution_task_invocations(**args)["WindowExecutionTaskInvocationIdentities"]
    assert len(calls) == 2
    expected = {}
    for name in ["selected", "retagged"]:
        resource = sqs.get_queue_attributes(QueueUrl=queues[name], AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
        expected[name] = {"id": name, "target": resource, "type": "RESOURCE_GROUP", "group": target}
    for call in calls:
        detail = ssm.get_maintenance_window_execution_task_invocation(**args, InvocationId=call["InvocationId"])
        assert detail["WindowTargetId"] == target
        assert detail["OwnerInformation"] == "maintenance-owner"
        payload = json.loads(finished(sfn, call["ExecutionId"])["input"])
        assert payload == expected.pop(payload["id"])
    assert not expected
    assert len(sfn.list_executions(stateMachineArn=arn)["executions"]) == 2


def test_missing_resource_group_fails_without_launching_workflow(emulator):
    _, endpoint, _ = emulator()
    ssm = client(endpoint)
    sfn = client(endpoint, service="stepfunctions")
    arn = machine(sfn)["stateMachineArn"]
    window, task = schedule(ssm, arn, {})
    target = ssm.register_target_with_maintenance_window(WindowId=window,
        ResourceType="RESOURCE_GROUP", Targets=[{"Key": "resource-groups:Name", "Values": ["missing"]}])["WindowTargetId"]
    ssm.update_maintenance_window_task(WindowId=window, WindowTaskId=task,
        Targets=[{"Key": "WindowTargetIds", "Values": [target]}], MaxConcurrency="1", MaxErrors="0")
    run = execution(ssm, window, "FAILED")
    detail = ssm.get_maintenance_window_execution_task(WindowExecutionId=run["WindowExecutionId"], TaskId=run["TaskIds"][0])
    assert "NotFoundException" in detail["StatusDetails"]
    assert sfn.list_executions(stateMachineArn=arn)["executions"] == []
