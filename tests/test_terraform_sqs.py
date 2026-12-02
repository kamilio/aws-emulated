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
from test_stepfunctions_discovered_events import status_services


@pytest.mark.parametrize("mode", ["managed", "kms", "independent-kms"])
@pytest.mark.parametrize("version", ["5.100.0", "6.74.0"])
def test_terraform_queue_encryption_import_redrive_updates_and_restart(emulator, status_services, tmp_path, monkeypatch, mode, version):
    temporary=tmp_path.parent/'terraform-tmp';temporary.mkdir(exist_ok=True);monkeypatch.setenv('TMPDIR',str(temporary))
    kms_encryption=mode!='managed'
    independent=mode=='independent-kms'
    terraform = shutil.which("terraform") or str(Path(".tools/terraform").resolve())
    if not Path(terraform).is_file():
        pytest.skip("Terraform is required")
    binary = None if kms_encryption else os.environ.get("AWS_MOCK_SQS_BINARY")
    if independent:
        key_process,key_endpoint,_=status_services('kms')
        process,endpoint,database=status_services('sqs')
    else:
        process, endpoint, database = emulator(executable=binary)
        key_endpoint=endpoint
    if kms_encryption and not independent and "kms" not in requests.get(endpoint + "/health", timeout=5).json()["services"]:
        pytest.skip("KMS feature is required")
    sqs = boto3.client("sqs", endpoint_url=endpoint, aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
    work = tmp_path / "terraform"
    shutil.copytree("tests/terraform/sqs", work, ignore=shutil.ignore_patterns(".terraform", "terraform.tfstate*"))

    config=work/'main.tf';config.write_text(config.read_text().replace('= 6.70.0','= '+version))
    shutil.copyfile(f'tests/terraform/provider-compatibility/{version}.lock.hcl',work/'.terraform.lock.hcl')

    def run(*arguments):
        result = subprocess.run([terraform, *arguments, "-input=false", "-no-color"], cwd=work, capture_output=True, text=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr

    run("init", "-lockfile=readonly")
    variables = ["-var=endpoint=" + endpoint, "-var=enable_kms=" + str(kms_encryption).lower(),"-var=kms_endpoint="+key_endpoint]
    run("apply", "-auto-approve", *variables)
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    outputs = json.loads(subprocess.check_output([terraform, "output", "-json"], cwd=work))
    expected_names = ["rust-terraform-dead-letter", "rust-terraform-jobs"]
    if kms_encryption: expected_names.append("rust-terraform-default-kms")
    assert sorted(url.rsplit("/",1)[-1] for url in outputs["discovered_queue_urls"]["value"]) == sorted(expected_names)
    queues = [outputs["queue_url"]["value"]]
    if kms_encryption:
        queues.append(outputs["default_kms_url"]["value"])
    managed_policy = json.loads(sqs.get_queue_attributes(QueueUrl=queues[0], AttributeNames=["Policy"])["Attributes"]["Policy"])
    sqs.add_permission(QueueUrl=queues[0], Label="outside-terraform", AWSAccountIds=["222222222222"], Actions=["ReceiveMessage"])
    run("plan", "-out=policy.tfplan", *variables)
    plan = json.loads(subprocess.check_output([terraform, "show", "-json", "policy.tfplan"], cwd=work))
    change = next(r for r in plan["resource_changes"] if r["address"] == "aws_sqs_queue_policy.jobs")
    assert change["change"]["actions"] == ["update"]
    run("apply", "-auto-approve", *variables)
    assert json.loads(sqs.get_queue_attributes(QueueUrl=queues[0], AttributeNames=["Policy"])["Attributes"]["Policy"]) == managed_policy
    subprocess.run([terraform, "state", "rm", "aws_sqs_queue.jobs"], cwd=work, capture_output=True, check=True)
    # Provider 6.70 validates the import ID locally as an HTTPS regional SQS URL.
    # Its configured SQS endpoint still sends the API requests to this emulator.
    import_url = "https://sqs.us-east-1.amazonaws.com/" + queues[0].split("/", 3)[3]
    imported = subprocess.run([terraform, "import", "-input=false", "-no-color", *variables, "aws_sqs_queue.jobs", import_url], cwd=work, capture_output=True, text=True, timeout=120)
    assert imported.returncode == 0, imported.stdout + imported.stderr
    subprocess.run([terraform, "state", "rm", "aws_sqs_queue_policy.jobs"], cwd=work, capture_output=True, check=True)
    imported_policy = subprocess.run([terraform, "import", "-input=false", "-no-color", *variables, "aws_sqs_queue_policy.jobs", import_url], cwd=work, capture_output=True, text=True, timeout=120)
    assert imported_policy.returncode == 0, imported_policy.stdout + imported_policy.stderr
    run("apply", "-refresh-only", "-auto-approve", *variables)
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    for queue in queues:
        sqs.send_message(QueueUrl=queue, MessageBody="terraform encrypted traffic")
    with sqlite3.connect(database) as db:
        rows = db.execute("SELECT body,encryption FROM messages").fetchall()
        assert len(rows) == len(queues)
        assert all(body != "terraform encrypted traffic" and encryption for body, encryption in rows)
    process.kill()
    process.wait(timeout=10)
    if independent:
        key_process.kill();key_process.wait(timeout=10)
        status_services('kms');status_services('sqs')
    else: emulator(executable=binary)
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    variables += ["-var=visibility=45", "-var=key_reuse_seconds=600"]
    run("apply", "-auto-approve", *variables)
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    attrs = sqs.get_queue_attributes(QueueUrl=queues[0], AttributeNames=["All"])["Attributes"]
    assert attrs["VisibilityTimeout"] == "45"
    if kms_encryption:
        assert attrs["KmsDataKeyReusePeriodSeconds"] == "600"
    for queue in queues:
        message = sqs.receive_message(QueueUrl=queue)["Messages"][0]
        assert message["Body"] == "terraform encrypted traffic"
        sqs.delete_message(QueueUrl=queue, ReceiptHandle=message["ReceiptHandle"])
    # The Terraform-managed redrive policy must drive real failed deliveries and recovery.
    original = sqs.send_message(QueueUrl=queues[0], MessageBody="terraform recovery")["MessageId"]
    for count in range(1, 4):
        message = sqs.receive_message(QueueUrl=queues[0], VisibilityTimeout=0, MessageSystemAttributeNames=["All"])["Messages"][0]
        assert message["Attributes"]["ApproximateReceiveCount"] == str(count)
    assert not sqs.receive_message(QueueUrl=queues[0]).get("Messages")
    dead_arn = json.loads(attrs["RedrivePolicy"])["deadLetterTargetArn"]
    sqs.start_message_move_task(SourceArn=dead_arn)
    assert wait_task(sqs, dead_arn)["ApproximateNumberOfMessagesMoved"] == 1
    recovered = sqs.receive_message(QueueUrl=queues[0], MessageSystemAttributeNames=["All"])["Messages"][0]
    assert recovered["Body"] == "terraform recovery" and recovered["MessageId"] != original
    assert recovered["Attributes"]["ApproximateReceiveCount"] == "1"
    assert recovered["Attributes"]["DeadLetterQueueSourceArn"] == attrs["QueueArn"]
    sqs.delete_message(QueueUrl=queues[0], ReceiptHandle=recovered["ReceiptHandle"])
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    if kms_encryption:
        # Terraform removes KMS settings while enabling SQS-managed encryption.
        variables[1] = "-var=enable_kms=false"
        run("apply", "-auto-approve", *variables)
        assert "No changes" in run("plan", "-detailed-exitcode", *variables)
        sqs.send_message(QueueUrl=queues[0], MessageBody="managed after kms")
        assert sqs.receive_message(QueueUrl=queues[0])["Messages"][0]["Body"] == "managed after kms"
    run("destroy", "-auto-approve", *variables)
    assert not sqs.list_queues().get("QueueUrls")
