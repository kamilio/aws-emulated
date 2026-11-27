import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest


@pytest.mark.parametrize("version", ["5.100.0", "6.70.0", "6.74.0"])
def test_region_data_sources_filters_partitions_updates_and_restart(emulator, tmp_path, version):
    binary = os.environ.get("AWS_MOCK_EC2_BINARY")
    process, endpoint, _ = emulator(executable=binary)
    terraform = str(Path(".tools/terraform").resolve())
    work = tmp_path / "terraform"
    shutil.copytree("tests/terraform/regions", work,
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

    def check(regions):
        out = {k: v["value"] for k, v in json.loads(subprocess.check_output([terraform, "output", "-json"], cwd=work)).items()}
        assert out == {"selected": regions, "all_enabled": True, "endpoint": ["eu-west-1"],
                       "china": ["cn-north-1", "cn-northwest-1"], "govcloud": ["us-gov-east-1", "us-gov-west-1"]}

    run("init", "-lockfile=readonly", configured=False)
    run("apply", "-auto-approve")
    check(["us-east-1", "us-east-2"])
    assert "No changes" in run("plan", "-detailed-exitcode")
    variables += ["-var=pattern=eu-west-*"]
    run("apply", "-auto-approve")
    check(["eu-west-1", "eu-west-2", "eu-west-3"])
    assert "No changes" in run("plan", "-detailed-exitcode")
    process.kill()
    process.wait(timeout=15)
    emulator(executable=binary)
    assert "No changes" in run("plan", "-detailed-exitcode")
    check(["eu-west-1", "eu-west-2", "eu-west-3"])
    run("destroy", "-auto-approve")
