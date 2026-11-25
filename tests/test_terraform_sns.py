import json
import shutil
import subprocess
from pathlib import Path

import boto3
import pytest


def test_terraform_sns_topic_subscription_updates_and_real_delivery(emulator, tmp_path):
    terraform = shutil.which("terraform") or str(Path(".tools/terraform").resolve())
    if not Path(terraform).is_file():
        pytest.skip("Terraform is required")
    process, endpoint, _ = emulator()
    session = boto3.Session(aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
    sns, sqs = [session.client(service, endpoint_url=endpoint) for service in ("sns", "sqs")]
    work = tmp_path / "terraform"
    shutil.copytree("tests/terraform/sns", work, ignore=shutil.ignore_patterns(".terraform", "terraform.tfstate*"))

    def run(*arguments):
        result = subprocess.run([terraform, *arguments, "-input=false", "-no-color"], cwd=work, capture_output=True, text=True, timeout=150)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr

    run("init", "-lockfile=readonly")
    variables = ["-var=endpoint=" + endpoint]
    run("apply", "-auto-approve", *variables)
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    outputs = json.loads(subprocess.check_output([terraform, "output", "-json"], cwd=work))
    arn, url = outputs["topic_arn"]["value"], outputs["queue_url"]["value"]

    def deliver(environment):
        sns.publish(TopicArn=arn, Message="real local delivery", MessageAttributes={"environment": {"DataType": "String", "StringValue": environment}})
        received = sqs.receive_message(QueueUrl=url, WaitTimeSeconds=5).get("Messages", [])
        assert len(received) == 1 and received[0]["Body"] == "real local delivery"
        sqs.delete_message(QueueUrl=url, ReceiptHandle=received[0]["ReceiptHandle"])

    deliver("development")
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    variables.append("-var=environment=staging")
    run("apply", "-auto-approve", *variables)
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    deliver("staging")
    assert sns.get_topic_attributes(TopicArn=arn)["Attributes"]["DisplayName"] == "staging"
    assert {tag["Key"]: tag["Value"] for tag in sns.list_tags_for_resource(ResourceArn=arn)["Tags"]} == {"Environment": "local", "Team": "staging"}
    run("destroy", "-auto-approve", *variables)
    assert not sns.list_topics()["Topics"]
    assert not sns.list_subscriptions()["Subscriptions"]
    assert not sqs.list_queues().get("QueueUrls", [])
