import json
import os
import shutil
import sqlite3
import subprocess
from pathlib import Path

import boto3
import requests
import pytest


@pytest.mark.parametrize("version", ["6.70.0", "6.74.0"])
def test_standard_s3_module_apply_import_update_restart_and_destroy(emulator, tmp_path, version):
    binary = os.environ.get("AWS_MOCK_S3_STS_BINARY")
    process, endpoint, database = emulator(executable=binary)
    terraform = str(Path(".tools/terraform").resolve())
    work = tmp_path / "terraform"
    shutil.copytree("tests/terraform/s3-module", work, ignore=shutil.ignore_patterns(".terraform", "terraform.tfstate*"))
    if version != "6.70.0":
        main = work / "main.tf"
        main.write_text(main.read_text().replace("= 6.70.0", "= " + version))
        shutil.copyfile(Path("tests/terraform/provider-compatibility") / (version + ".lock.hcl"), work / ".terraform.lock.hcl")
    variables = ["-var=endpoint=" + endpoint]
    s3 = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")

    def run(*arguments, variables=variables):
        result = subprocess.run([terraform, arguments[0], "-input=false", "-no-color", *variables, *arguments[1:]], cwd=work, text=True, capture_output=True, timeout=240)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    def outputs():
        return {key: value["value"] for key, value in json.loads(subprocess.check_output([terraform, "output", "-json"], cwd=work)).items()}

    def check(bucket, environment, content, days):
        obj = s3.get_object(Bucket=bucket, Key="config/app.txt")
        assert obj["Body"].read().decode() == content
        assert obj["Metadata"] == {"environment": environment}
        assert obj["ServerSideEncryption"] == "AES256"
        assert s3.get_bucket_versioning(Bucket=bucket)["Status"] == "Enabled"
        assert s3.get_bucket_ownership_controls(Bucket=bucket)["OwnershipControls"]["Rules"] == [{"ObjectOwnership": "BucketOwnerEnforced"}]
        assert all(s3.get_public_access_block(Bucket=bucket)["PublicAccessBlockConfiguration"].values())
        tags = {tag["Key"]: tag["Value"] for tag in s3.get_bucket_tagging(Bucket=bucket)["TagSet"]}
        assert tags == {"ManagedBy": "Terraform", "Environment": environment}
        rules = s3.get_bucket_lifecycle_configuration(Bucket=bucket)["Rules"]
        assert rules[0]["Expiration"]["Days"] == days
        assert rules[0]["NoncurrentVersionExpiration"]["NoncurrentDays"] == days
        preflight = requests.options(endpoint + "/" + bucket + "/config/app.txt", headers={"Origin": "http://localhost:3000", "Access-Control-Request-Method": "PUT", "Access-Control-Request-Headers": "content-type"}, timeout=5)
        assert preflight.status_code == 200
        assert preflight.headers["Access-Control-Allow-Origin"] == "http://localhost:3000"
        return obj["VersionId"]

    run("init", "-lockfile=readonly", variables=[])
    run("apply", "-auto-approve")
    first = outputs()
    bucket = first["bucket"]
    assert check(bucket, "development", "configuration-v1", 30) == first["version"]
    assert "No changes" in run("plan", "-detailed-exitcode")
    resource = "module.bucket.aws_s3_bucket.this[0]"
    subprocess.run([terraform, "state", "rm", resource], cwd=work, capture_output=True, check=True)
    run("import", resource, bucket)
    # force_destroy belongs to Terraform state and must be reconciled after import.
    run("apply", "-auto-approve")
    assert "No changes" in run("plan", "-detailed-exitcode")
    variables += ["-var=environment=staging", "-var=content=configuration-v2", "-var=retention_days=60"]
    run("apply", "-auto-approve")
    updated = outputs()
    assert updated["bucket"] == bucket and updated["version"] != first["version"]
    assert check(bucket, "staging", "configuration-v2", 60) == updated["version"]
    assert s3.get_object(Bucket=bucket, Key="config/app.txt", VersionId=first["version"])["Body"].read() == b"configuration-v1"
    process.kill()
    process.wait(timeout=15)
    emulator(executable=binary)
    assert check(bucket, "staging", "configuration-v2", 60) == updated["version"]
    assert "No changes" in run("plan", "-detailed-exitcode")
    if binary:
        assert set(requests.get(endpoint + "/health", timeout=5).json()["services"]) == {"s3", "sts"}
        with sqlite3.connect(database) as db:
            tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert not {"queues", "ec2_resources", "msk_clusters", "lambda_functions"} & tables
    run("destroy", "-auto-approve")
    assert not s3.list_buckets()["Buckets"]
