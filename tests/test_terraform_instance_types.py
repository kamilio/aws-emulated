import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest


@pytest.mark.parametrize("version", ["5.100.0", "6.70.0", "6.74.0"])
def test_instance_type_data_sources_filters_updates_and_restart(emulator, tmp_path, version):
    binary = os.environ.get("AWS_MOCK_EC2_BINARY")
    process, endpoint, _ = emulator(executable=binary)
    terraform = str(Path(".tools/terraform").resolve())
    work = tmp_path / "terraform"
    shutil.copytree("tests/terraform/instance-types", work,
                    ignore=shutil.ignore_patterns(".terraform", "terraform.tfstate*"))
    if version != "6.70.0":
        main = work / "main.tf"
        main.write_text(main.read_text().replace("= 6.70.0", "= " + version))
        shutil.copyfile(Path("tests/terraform/provider-compatibility") / (version + ".lock.hcl"), work / ".terraform.lock.hcl")
    if version == "5.100.0":
        # This provider exposes the selected type, but not its location, on the singular data source.
        main = work / "main.tf"
        main.write_text(main.read_text().replace('output "preferred_zone" { value = data.aws_ec2_instance_type_offering.preferred.location }\n', ''))
    variables = ["-var=endpoint=" + endpoint]

    def run(*args, configured=True):
        result = subprocess.run([terraform, args[0], "-input=false", "-no-color", *args[1:],
                                 *(variables if configured else [])], cwd=work, text=True,
                                capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    def check(kind, memory, cpus=2):
        out = {k: v["value"] for k, v in json.loads(subprocess.check_output([terraform, "output", "-json"], cwd=work)).items()}
        if version != "5.100.0":
            assert out.pop("preferred_zone") == "us-east-1b"
        assert out == {"types": [kind], "arm": [], "memory": memory, "cpus": cpus, "ebs_encryption": "unsupported", "placement": [],
                       "offering_types": [kind, kind], "offering_zones": ["us-east-1b", "us-east-1c"],
                       "preferred_type": kind}

    run("init", "-lockfile=readonly", configured=False)
    run("apply", "-auto-approve")
    check("t3.small", 2048)
    assert "No changes" in run("plan", "-detailed-exitcode")
    variables += ["-var=memory=4096"]
    run("apply", "-auto-approve")
    check("t3.medium", 4096)
    assert "No changes" in run("plan", "-detailed-exitcode")
    process.kill()
    process.wait(timeout=15)
    emulator(executable=binary)
    assert "No changes" in run("plan", "-detailed-exitcode")
    check("t3.medium", 4096)
    variables += ['-var=family=c6i.*', '-var=memory=8192']
    run("apply", "-auto-approve")
    check("c6i.xlarge", 8192, 4)
    assert "No changes" in run("plan", "-detailed-exitcode")
    run("destroy", "-auto-approve")
