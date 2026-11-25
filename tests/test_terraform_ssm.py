import json
import shutil
import subprocess
from pathlib import Path

import boto3
import pytest
import requests


@pytest.mark.parametrize("kms_encryption", [False, True], ids=["plain", "kms"])
def test_terraform_parameter_values_tags_updates_and_restart(emulator, tmp_path, kms_encryption):
    terraform = shutil.which("terraform") or str(Path(".tools/terraform").resolve())
    if not Path(terraform).is_file():
        pytest.skip("Terraform is required")
    process, endpoint, _ = emulator()
    if kms_encryption and "kms" not in requests.get(endpoint + "/health", timeout=5).json()["services"]:
        pytest.skip("KMS feature is required")
    ssm = boto3.client("ssm", endpoint_url=endpoint, aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
    work = tmp_path / "terraform"
    shutil.copytree("tests/terraform/ssm", work, ignore=shutil.ignore_patterns(".terraform", "terraform.tfstate*"))

    def run(*arguments):
        result = subprocess.run([terraform, *arguments, "-input=false", "-no-color"], cwd=work, capture_output=True, text=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr

    run("init", "-lockfile=readonly")
    variables = ["-var=endpoint=" + endpoint, "-var=enable_kms=" + str(kms_encryption).lower()]
    run("apply", "-auto-approve", *variables)
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    outputs = json.loads(subprocess.check_output([terraform, "output", "-json"], cwd=work))
    assert outputs["parameter_value"]["value"] == "development"
    assert set(outputs["names"]["value"]) == {"/rust-terraform/config/environment", "/rust-terraform/config/services"}
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    variables.append("-var=value=staging")
    run("apply", "-auto-approve", *variables)
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    name = "/rust-terraform/config/environment"
    assert ssm.get_parameter(Name=name)["Parameter"]["Value"] == "staging"
    assert {t["Key"]: t["Value"] for t in ssm.list_tags_for_resource(ResourceType="Parameter", ResourceId=name)["TagList"]} == {"Environment": "local", "Team": "staging"}
    if kms_encryption:
        assert ssm.get_parameter(Name="/rust-terraform/secret/password", WithDecryption=True)["Parameter"]["Value"] == "staging-local-password"
        assert ssm.get_parameter(Name="/rust-terraform/secret/default-password", WithDecryption=True)["Parameter"]["Value"] == "staging-default-key-password"
    run("destroy", "-auto-approve", *variables)
    assert not ssm.describe_parameters()["Parameters"]
