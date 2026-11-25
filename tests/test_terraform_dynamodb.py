import json
import shutil
import subprocess
from pathlib import Path

import boto3
import pytest


def test_terraform_dynamodb_table_item_updates_and_restart(emulator, tmp_path):
    terraform = shutil.which("terraform") or str(Path(".tools/terraform").resolve())
    if not Path(terraform).is_file():
        pytest.skip("Terraform is required")
    process, endpoint, _ = emulator()
    ddb = boto3.client("dynamodb", endpoint_url=endpoint, aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
    work = tmp_path / "terraform"
    shutil.copytree("tests/terraform/dynamodb", work, ignore=shutil.ignore_patterns(".terraform", "terraform.tfstate*"))

    def run(*arguments):
        result = subprocess.run([terraform, *arguments, "-input=false", "-no-color"], cwd=work, capture_output=True, text=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr

    run("init", "-lockfile=readonly")
    variables = ["-var=endpoint=" + endpoint]
    run("apply", "-auto-approve", *variables)
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    outputs = json.loads(subprocess.check_output([terraform, "output", "-json"], cwd=work))
    arn = outputs["table_arn"]["value"]
    key = {"pk": {"S": "configuration"}, "sk": {"N": "1.0"}}
    assert ddb.get_item(TableName=arn, Key=key)["Item"]["value"] == {"S": "development"}
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    variables += ["-var=value=staging", "-var=billing_mode=PROVISIONED"]
    run("apply", "-auto-approve", *variables)
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    assert ddb.get_item(TableName=arn, Key=key)["Item"]["value"] == {"S": "staging"}
    assert ddb.describe_table(TableName=arn)["Table"]["ProvisionedThroughput"]["WriteCapacityUnits"] == 8
    assert {tag["Key"]: tag["Value"] for tag in ddb.list_tags_of_resource(ResourceArn=arn)["Tags"]} == {"Environment": "local", "Team": "staging"}
    run("destroy", "-auto-approve", *variables)
    assert ddb.list_tables()["TableNames"] == []
