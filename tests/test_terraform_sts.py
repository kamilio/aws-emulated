import json
import shutil
import subprocess
from pathlib import Path

import boto3
import pytest


def test_terraform_assumed_role_provider_lifecycle(emulator, tmp_path):
    terraform = shutil.which("terraform") or str(Path(".tools/terraform").resolve())
    if not Path(terraform).is_file():
        pytest.skip("Terraform is required for this test")
    process, endpoint, _ = emulator()
    session = boto3.Session(aws_access_key_id="111222333444", aws_secret_access_key="test", region_name="us-east-1")
    sqs = session.client("sqs", endpoint_url=endpoint)
    iam = session.client("iam", endpoint_url=endpoint)
    work = tmp_path / "terraform"
    shutil.copytree("tests/terraform/sts", work, ignore=shutil.ignore_patterns(".terraform", "terraform.tfstate*"))

    def run(*arguments, directory=work):
        result = subprocess.run([terraform, *arguments, "-input=false", "-no-color"], cwd=directory, capture_output=True, text=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr

    variables = ["-var=endpoint=" + endpoint]
    bootstrap = work / "bootstrap"
    run("init", "-lockfile=readonly", directory=bootstrap)
    run("apply", "-auto-approve", *variables, directory=bootstrap)
    run("init", "-lockfile=readonly")
    run("apply", "-auto-approve", *variables)
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    outputs = json.loads(subprocess.check_output([terraform, "output", "-json"], cwd=work))
    assert outputs["account"]["value"] == "111222333444"
    assert outputs["caller_arn"]["value"] == "arn:aws:sts::111222333444:assumed-role/rust-terraform-assumed-role/terraform-application"
    queue = outputs["queue_url"]["value"]
    assert sqs.list_queues()["QueueUrls"] == [queue]
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    variables.append("-var=retention=7200")
    run("apply", "-auto-approve", *variables)
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    assert sqs.get_queue_attributes(QueueUrl=queue, AttributeNames=["MessageRetentionPeriod"])["Attributes"]["MessageRetentionPeriod"] == "7200"
    run("destroy", "-auto-approve", *variables)
    assert not sqs.list_queues().get("QueueUrls", [])
    run("destroy", "-auto-approve", "-var=endpoint=" + endpoint, directory=bootstrap)
    assert not iam.list_roles()["Roles"]
