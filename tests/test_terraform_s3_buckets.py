import datetime
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest

from test_s3_bucket_listing import client


@pytest.mark.parametrize("version", ["6.70.0", "6.74.0"])
def test_bucket_discovery_filters_limits_import_restart_and_destroy(emulator, tmp_path, name, version):
    binary = os.environ.get("AWS_MOCK_S3_BINARY")
    process, endpoint, _ = emulator(executable=binary)
    west = client(endpoint, region="us-west-2")
    west_name = "catalog-" + name + "-west"
    west.create_bucket(Bucket=west_name, CreateBucketConfiguration={"LocationConstraint": "us-west-2"})
    terraform = str(Path(".tools/terraform").resolve())
    work = tmp_path / "terraform"
    shutil.copytree("tests/terraform/s3-buckets", work,
                    ignore=shutil.ignore_patterns(".terraform", "terraform.tfstate*"))
    if version != "6.70.0":
        main = work / "main.tf"
        main.write_text(main.read_text().replace("= 6.70.0", "= " + version))
        shutil.copyfile(Path("tests/terraform/provider-compatibility") / (version + ".lock.hcl"), work / ".terraform.lock.hcl")
    variables = ["-var=endpoint=" + endpoint, "-var=name=" + name]

    def run(*args, configured=True):
        result = subprocess.run([terraform, args[0], "-input=false", "-no-color", *args[1:],
                                 *(variables if configured else [])], cwd=work, text=True,
                                capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    def check(maximum):
        out = {k: v["value"] for k, v in json.loads(subprocess.check_output([terraform, "output", "-json"], cwd=work)).items()}
        assert [item["name"] for item in out["east"]] == [f"catalog-{name}-{suffix}" for suffix in ["a", "b", "c"]]
        assert out["limited"] == out["east"][:maximum]
        assert all(item["bucket_region"] == "us-east-1" for item in out["east"])
        assert [item["name"] for item in out["west"]] == [west_name]
        assert out["west"][0]["bucket_region"] == "us-west-2"
        for item in out["east"] + out["west"]:
            assert item["bucket_arn"] is None
            assert datetime.datetime.fromisoformat(item["creation_date"]).tzinfo is not None
        return out

    run("init", "-lockfile=readonly", configured=False)
    run("apply", "-auto-approve")
    check(1)
    assert "No changes" in run("plan", "-detailed-exitcode")
    variables += ["-var=maximum=2"]
    run("apply", "-auto-approve")
    expected = check(2)
    address = 'aws_s3_bucket.selected["a"]'
    subprocess.run([terraform, "state", "rm", address], cwd=work, check=True, capture_output=True)
    result = subprocess.run([terraform, "import", "-input=false", "-no-color", *variables,
                             address, f"catalog-{name}-a"], cwd=work, text=True, capture_output=True, timeout=180)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "No changes" in run("plan", "-detailed-exitcode")
    process.kill()
    process.wait(timeout=15)
    emulator(executable=binary)
    assert "No changes" in run("plan", "-detailed-exitcode")
    assert check(2) == expected
    run("destroy", "-auto-approve")
    assert [item["Name"] for item in west.list_buckets()["Buckets"]] == [west_name]
    west.delete_bucket(Bucket=west_name)
    assert not west.list_buckets()["Buckets"]
