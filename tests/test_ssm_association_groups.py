import json

import pytest

from test_ssm import client
from test_ssm_associations import completed


@pytest.mark.parametrize("types", [["AWS::SQS::Queue", "AWS::Logs::LogGroup"], ["AWS::AllSupported"], None])
def test_association_and_preview_resolve_current_resource_group_targets(emulator, types):
    _, endpoint, _ = emulator()
    ssm = client(endpoint)
    sqs = client(endpoint, service="sqs")
    groups = client(endpoint, service="resource-groups")
    queues = {}
    arns = {}
    for name, stage in [("selected", "dev"), ("retagged", "prod"), ("removed", "dev")]:
        queues[name] = sqs.create_queue(QueueName=name, tags={"stage": stage})["QueueUrl"]
        arns[name] = sqs.get_queue_attributes(
            QueueUrl=queues[name], AttributeNames=["QueueArn"],
        )["Attributes"]["QueueArn"]
    for other in [client(endpoint, service="sqs", account="111122223333"),
                  client(endpoint, service="sqs", region="us-west-2")]:
        other.create_queue(QueueName="foreign", tags={"stage": "dev"})
    client(endpoint, service="logs").create_log_group(logGroupName="excluded", tags={"stage": "dev"})
    if types:
        groups.create_group(Name="workers", ResourceQuery={
            "Type": "TAG_FILTERS_1_0", "Query": json.dumps({
                "ResourceTypeFilters": types,
                "TagFilters": [{"Key": "stage", "Values": ["dev"]}]}),
        })
    ssm.create_document(Name="queue-group-sleep", DocumentType="Automation",
        TargetType="/AWS::SQS::Queue", Content=json.dumps({
            "schemaVersion": "0.3",
            "parameters": {"QueueArn": {"type": "String"}},
            "mainSteps": [{"name": "pause", "action": "aws:sleep",
                           "inputs": {"Duration": "PT1S"}}],
        }))
    targets = ([{"Key": "ResourceGroup", "Values": ["workers"]}] if types
               else [{"Key": "tag:stage", "Values": ["dev"]}])

    def preview(count):
        preview_id = ssm.start_execution_preview(DocumentName="queue-group-sleep",
            ExecutionInputs={"Automation": {
                "TargetParameterName": "QueueArn", "Targets": targets,
            }})["ExecutionPreviewId"]
        result = ssm.get_execution_preview(ExecutionPreviewId=preview_id)
        assert result["Status"] == "Success"
        assert result["ExecutionPreview"]["Automation"]["TargetPreviews"] == [
            {"Count": count, "TargetType": "/AWS::SQS::Queue"}]

    preview(2)
    assert ssm.describe_automation_executions()["AutomationExecutionMetadataList"] == []
    association = ssm.create_association(Name="queue-group-sleep",
        AutomationTargetParameterName="QueueArn", Targets=targets,
    )["AssociationDescription"]["AssociationId"]
    first = completed(ssm, association, 1)[0]

    def assert_parameters(run, expected):
        calls = ssm.describe_association_execution_targets(
            AssociationId=association, ExecutionId=run["ExecutionId"],
        )["AssociationExecutionTargets"]
        assert len(calls) == len(expected)
        actual = set()
        for call in calls:
            assert call["Status"] == "Success"
            execution = ssm.get_automation_execution(
                AutomationExecutionId=call["OutputSource"]["OutputSourceId"],
            )["AutomationExecution"]
            assert execution["AutomationExecutionStatus"] == "Success"
            assert len(execution["Parameters"]["QueueArn"]) == 1
            actual.add(execution["Parameters"]["QueueArn"][0])
        assert actual == expected

    assert_parameters(first, {arns["selected"], arns["removed"]})
    sqs.tag_queue(QueueUrl=queues["selected"], Tags={"stage": "prod"})
    sqs.tag_queue(QueueUrl=queues["retagged"], Tags={"stage": "dev"})
    sqs.untag_queue(QueueUrl=queues["removed"], TagKeys=["stage"])
    preview(1)
    ssm.start_associations_once(AssociationIds=[association])
    runs = completed(ssm, association, 2)
    second = next(run for run in runs if run["ExecutionId"] != first["ExecutionId"])
    assert_parameters(second, {arns["retagged"]})
    assert_parameters(first, {arns["selected"], arns["removed"]})
    assert len(ssm.describe_automation_executions()["AutomationExecutionMetadataList"]) == 3
