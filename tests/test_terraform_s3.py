import datetime
import json
import shutil
import subprocess
from pathlib import Path

import boto3
import pytest


def test_terraform_s3_backend_locking_and_crash_recovery(emulator, tmp_path):
    terraform = shutil.which("terraform") or str(Path(".tools/terraform").resolve())
    if not Path(terraform).is_file():
        pytest.skip("Terraform is required for the S3 backend test")
    process, endpoint, _ = emulator()
    s3 = boto3.client("s3", endpoint_url=endpoint, aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1")
    bucket = "terraform-backend-test"
    key = "local/terraform.tfstate"
    s3.create_bucket(Bucket=bucket)
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})
    work = tmp_path / "terraform"
    work.mkdir()
    shutil.copyfile("tests/terraform/s3-backend/main.tf", work / "main.tf")
    backend = dict(bucket=bucket, key=key, region="us-east-1", access_key="test", secret_key="test", use_path_style=True, use_lockfile=True, skip_credentials_validation=True, skip_metadata_api_check=True, skip_requesting_account_id=True, endpoints={"s3": endpoint})
    (work / "local.tfbackend.json").write_text(json.dumps(backend))

    def run(*arguments, expected=0):
        result = subprocess.run([terraform, *arguments, "-input=false", "-no-color"], cwd=work, capture_output=True, text=True, timeout=45)
        assert result.returncode == expected, result.stdout + result.stderr
        return result.stdout + result.stderr

    run("init", "-backend-config=local.tfbackend.json")
    run("apply", "-auto-approve")
    state = json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())
    assert state["resources"][0]["type"] == "terraform_data"
    assert state["resources"][0]["instances"][0]["attributes"]["input"]["value"] == "Terraform state persisted in local S3"
    lock = {"ID": "d62a537c-0312-47f1-89ec-e16a45e4de20", "Operation": "OperationTypeApply", "Info": "Local compatibility test", "Who": "test@local", "Version": "1.15.8", "Created": datetime.datetime.now(datetime.timezone.utc).isoformat(), "Path": f"{bucket}/{key}"}
    s3.put_object(Bucket=bucket, Key=key + ".tflock", Body=json.dumps(lock).encode(), IfNoneMatch="*")
    try:
        conflict = run("plan", expected=1)
        assert "Error acquiring the state lock" in conflict
        assert lock["ID"] in conflict
    finally:
        s3.delete_object(Bucket=bucket, Key=key + ".tflock")
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert "No changes" in run("plan", "-detailed-exitcode")
    run("destroy", "-auto-approve")
    versions = s3.list_object_versions(Bucket=bucket)
    objects = [{"Key": item["Key"], "VersionId": item["VersionId"]} for item in versions.get("Versions", []) + versions.get("DeleteMarkers", [])]
    s3.delete_objects(Bucket=bucket, Delete={"Objects": objects})
    s3.delete_bucket(Bucket=bucket)
