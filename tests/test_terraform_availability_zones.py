import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest

from test_ec2_acls import client


@pytest.mark.parametrize("version", ["5.100.0", "6.70.0", "6.74.0"])
def test_zone_data_sources_select_subnet_placement_import_update_restart_and_destroy(emulator, tmp_path, version):
    binary = os.environ.get("AWS_MOCK_EC2_BINARY")
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint, account="test")
    terraform = str(Path(".tools/terraform").resolve())
    work = tmp_path / "terraform"
    shutil.copytree("tests/terraform/availability-zones", work,
                    ignore=shutil.ignore_patterns(".terraform", "terraform.tfstate*"))
    if version != "6.70.0":
        main = work / "main.tf"
        main.write_text(main.read_text().replace("= 6.70.0", "= " + version))
        shutil.copyfile(Path("tests/terraform/provider-compatibility") / (version + ".lock.hcl"), work / ".terraform.lock.hcl")
    variables = ["-var=endpoint=" + endpoint]

    def run(*args, configured=True):
        result = subprocess.run([terraform, args[0], "-input=false", "-no-color", *args[1:],
                                 *(variables if configured else [])], cwd=work, text=True,
                                capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    def check(zone):
        out = {k: v["value"] for k, v in json.loads(subprocess.check_output([terraform, "output", "-json"], cwd=work)).items()}
        assert out["names"] == ["us-east-1b", "us-east-1c"]
        assert len(out["zone_ids"]) == 2 and out["zone_id"] in out["zone_ids"]
        assert out["zone"] == zone
        subnet = api.describe_subnets(SubnetIds=[out["subnet"]])["Subnets"][0]
        assert subnet["AvailabilityZone"] == zone and subnet["AvailabilityZoneId"] == out["zone_id"]
        return out

    run("init", "-lockfile=readonly", configured=False)
    run("apply", "-auto-approve")
    first = check("us-east-1b")
    assert "No changes" in run("plan", "-detailed-exitcode")
    subprocess.run([terraform, "state", "rm", "aws_subnet.app"], cwd=work, check=True, capture_output=True)
    result = subprocess.run([terraform, "import", "-input=false", "-no-color", *variables,
                             "aws_subnet.app", first["subnet"]], cwd=work, text=True, capture_output=True, timeout=180)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "No changes" in run("plan", "-detailed-exitcode")
    variables += ["-var=zone=us-east-1c"]
    run("apply", "-auto-approve")
    after = check("us-east-1c")
    assert after["subnet"] != first["subnet"] and after["vpc"] == first["vpc"]
    assert "No changes" in run("plan", "-detailed-exitcode")
    process.kill()
    process.wait(timeout=15)
    emulator(executable=binary)
    assert "No changes" in run("plan", "-detailed-exitcode")
    assert check("us-east-1c") == after
    run("destroy", "-auto-approve")
    assert not api.describe_subnets(Filters=[{'Name':'default-for-az','Values':['false']}])["Subnets"] and not api.describe_vpcs(Filters=[{'Name':'is-default','Values':['false']}])["Vpcs"]
