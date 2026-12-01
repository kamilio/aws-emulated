import json
import shutil
import subprocess
from pathlib import Path

import boto3
import pytest
import requests


@pytest.mark.parametrize("kms_encryption", [False, True], ids=["plain", "kms"])
def test_terraform_secret_values_policy_updates_and_restart(emulator, tmp_path, kms_encryption):
    terraform = shutil.which("terraform") or str(Path(".tools/terraform").resolve())
    if not Path(terraform).is_file():
        pytest.skip("Terraform is required for this test")
    process, endpoint, _ = emulator()
    if kms_encryption and "kms" not in requests.get(endpoint + "/health", timeout=5).json()["services"]:
        pytest.skip("KMS is not enabled in this build")
    client = boto3.client("secretsmanager", endpoint_url=endpoint, aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
    work = tmp_path / "terraform"
    shutil.copytree("tests/terraform/secretsmanager", work, ignore=shutil.ignore_patterns(".terraform", "terraform.tfstate*"))

    def run(*arguments):
        result = subprocess.run([terraform, *arguments, "-input=false", "-no-color"], cwd=work, capture_output=True, text=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr

    run("init", "-lockfile=readonly")
    variables = ["-var=endpoint=" + endpoint, "-var=enable_kms=" + str(kms_encryption).lower()]
    run("apply", "-auto-approve", *variables)
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    outputs = json.loads(subprocess.check_output([terraform, "output", "-json"], cwd=work))
    arn = outputs["secret_arn"]["value"]
    assert outputs["matching_arns"]["value"] == [arn]
    assert outputs["resolved_arn"]["value"] == arn
    batch = client.batch_get_secret_value(SecretIdList=[arn])
    assert batch["Errors"] == []
    assert json.loads(batch["SecretValues"][0]["SecretString"])["password"] == "local-development-password"
    assert json.loads(client.get_secret_value(SecretId=arn)["SecretString"])["password"] == "local-development-password"
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    variables.append("-var=password=rotated-local-password")
    run("apply", "-auto-approve", *variables)
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    assert json.loads(client.get_secret_value(SecretId=arn)["SecretString"])["password"] == "rotated-local-password"
    batch = client.batch_get_secret_value(Filters=[{"Key": "all", "Values": ["terraform"]}])
    assert batch["Errors"] == []
    assert json.loads(batch["SecretValues"][0]["SecretString"])["password"] == "rotated-local-password"
    run("destroy", "-auto-approve", *variables)
    assert not client.list_secrets(IncludePlannedDeletion=True)["SecretList"]
