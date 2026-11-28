import json
import os
import shutil
import sqlite3
import subprocess
from pathlib import Path

import boto3
import pytest
import requests
from test_sqs_redrive import wait_task


@pytest.mark.parametrize("version", ["6.70.0", "6.74.0"])
@pytest.mark.parametrize("fifo", [False, True], ids=["standard", "fifo"])
def test_standard_sqs_module_apply_import_update_restart_redrive_and_destroy(emulator, tmp_path, fifo, version):
    binary = os.environ.get("AWS_MOCK_SQS_STS_BINARY")
    process, endpoint, database = emulator(executable=binary)
    terraform = str(Path(".tools/terraform").resolve())
    work = tmp_path / "terraform"
    shutil.copytree("tests/terraform/sqs-module", work, ignore=shutil.ignore_patterns(".terraform", "terraform.tfstate*"))
    if version != "6.70.0":
        main = work / "main.tf"
        main.write_text(main.read_text().replace("= 6.70.0", "= " + version))
        shutil.copyfile(Path("tests/terraform/provider-compatibility") / (version + ".lock.hcl"), work / ".terraform.lock.hcl")
    variables = ["-var=endpoint=" + endpoint, "-var=fifo=" + str(fifo).lower()]
    sqs = boto3.client("sqs", endpoint_url=endpoint, region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")

    def run(*arguments, variables=variables):
        result = subprocess.run([terraform, arguments[0], "-input=false", "-no-color", *variables, *arguments[1:]], cwd=work, text=True, capture_output=True, timeout=240)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    run("init", "-lockfile=readonly", variables=[])
    run("apply", "-auto-approve")
    outputs = {key: value["value"] for key, value in json.loads(subprocess.check_output([terraform, "output", "-json"], cwd=work)).items()}
    queue = outputs["queue"]
    dead_arn = outputs["dead_letter_arn"]
    assert queue.endswith(".fifo") == fifo
    assert "No changes" in run("plan", "-detailed-exitcode")
    resource = "module.queue.aws_sqs_queue.this[0]"
    subprocess.run([terraform, "state", "rm", resource], cwd=work, capture_output=True, check=True)
    import_url = "https://sqs.us-east-1.amazonaws.com/" + queue.split("/", 3)[3]
    run("import", resource, import_url)
    # The provider requires a regional HTTPS import ID. Its separate redrive
    # resource must reconcile that queue URL after importing a local queue.
    run("apply", "-auto-approve")
    assert "No changes" in run("plan", "-detailed-exitcode")
    original = sqs.send_message(QueueUrl=queue, MessageBody="persisted module message", **({"MessageGroupId": "jobs"} if fifo else {}))["MessageId"]
    if fifo:
        assert sqs.send_message(QueueUrl=queue, MessageBody="persisted module message", MessageGroupId="jobs")["MessageId"] == original
    with sqlite3.connect(database) as db:
        rows = db.execute("SELECT body,encryption FROM messages").fetchall()
        assert len(rows) == 1 and rows[0][0] != "persisted module message" and rows[0][1]
    variables += ["-var=environment=staging", "-var=visibility=45", "-var=delay=900"]
    run("apply", "-auto-approve")
    process.kill()
    process.wait(timeout=15)
    emulator(executable=binary)
    assert "No changes" in run("plan", "-detailed-exitcode")
    attrs = sqs.get_queue_attributes(QueueUrl=queue, AttributeNames=["All"])["Attributes"]
    assert attrs["VisibilityTimeout"] == "45" and attrs["SqsManagedSseEnabled"] == "true"
    assert attrs["DelaySeconds"] == "900"
    assert attrs["ApproximateNumberOfMessagesDelayed"] == str(int(fifo))
    assert attrs["ApproximateNumberOfMessages"] == str(int(not fifo))
    assert json.loads(attrs["RedrivePolicy"]) == {"deadLetterTargetArn": dead_arn, "maxReceiveCount": 2}
    assert sqs.list_queue_tags(QueueUrl=queue)["Tags"] == {"ManagedBy": "Terraform", "Environment": "staging"}
    variables += ["-var=delay=0"]
    run("apply", "-auto-approve")
    assert "No changes" in run("plan", "-detailed-exitcode")
    for count in [1, 2]:
        attempt = {"ReceiveRequestAttemptId": f"module-{count}"} if fifo else {}
        message = sqs.receive_message(QueueUrl=queue, VisibilityTimeout=0, MessageSystemAttributeNames=["All"], **attempt)["Messages"][0]
        assert message["Body"] == "persisted module message"
        assert message["Attributes"]["ApproximateReceiveCount"] == str(count)
        if fifo:
            assert sqs.receive_message(QueueUrl=queue, VisibilityTimeout=0, MessageSystemAttributeNames=["All"], **attempt)["Messages"] == [message]
    assert not sqs.receive_message(QueueUrl=queue).get("Messages")
    sqs.start_message_move_task(SourceArn=dead_arn)
    assert wait_task(sqs, dead_arn)["ApproximateNumberOfMessagesMoved"] == 1
    message = sqs.receive_message(QueueUrl=queue, MessageSystemAttributeNames=["All"])["Messages"][0]
    assert message["Body"] == "persisted module message" and message["MessageId"] != original
    assert message["Attributes"]["ApproximateReceiveCount"] == "1"
    if fifo:
        assert message["Attributes"]["MessageGroupId"] == "jobs"
    sqs.delete_message(QueueUrl=queue, ReceiptHandle=message["ReceiptHandle"])
    if binary:
        assert set(requests.get(endpoint + "/health", timeout=5).json()["services"]) == {"sqs", "sts"}
    run("destroy", "-auto-approve")
    assert not sqs.list_queues().get("QueueUrls")
