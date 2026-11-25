import json
import shutil
import subprocess
from pathlib import Path

import boto3
import pytest


def test_terraform_iam_lifecycle_versions_updates_and_restart(emulator, tmp_path):
    terraform = shutil.which("terraform") or str(Path(".tools/terraform").resolve())
    if not Path(terraform).is_file():
        pytest.skip("Terraform is required for this test")
    process, endpoint, _ = emulator()
    iam = boto3.client("iam", endpoint_url=endpoint, aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
    work = tmp_path / "terraform"
    shutil.copytree("tests/terraform/iam", work, ignore=shutil.ignore_patterns(".terraform", "terraform.tfstate*"))

    def run(*arguments):
        result = subprocess.run([terraform, *arguments, "-input=false", "-no-color"], cwd=work, capture_output=True, text=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr

    run("init", "-lockfile=readonly")
    variables = ["-var=endpoint=" + endpoint]
    run("apply", "-auto-approve", *variables)
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    variables += ["-var=description=Updated application role", "-var=action=s3:PutObject"]
    run("apply", "-auto-approve", *variables)
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    outputs = json.loads(subprocess.check_output([terraform, "output", "-json"], cwd=work))
    policy = iam.get_policy(PolicyArn=outputs["policy_arn"]["value"])["Policy"]
    assert policy["DefaultVersionId"] != "v1"
    assert iam.get_policy_version(PolicyArn=policy["Arn"], VersionId=policy["DefaultVersionId"])["PolicyVersion"]["Document"]["Statement"][0]["Action"] == "s3:PutObject"
    run("destroy", "-auto-approve", *variables)
    assert not iam.list_roles()["Roles"]
    assert not iam.list_users()["Users"]
    assert not iam.list_groups()["Groups"]
    assert not iam.list_instance_profiles()["InstanceProfiles"]
    assert not iam.list_policies(Scope="Local")["Policies"]
