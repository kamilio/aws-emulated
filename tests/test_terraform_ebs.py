import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_instances import AMI, ec2_client, vm_tools, wait_application
from test_ebs_volumes import disk_io, image_info


def test_terraform_ebs_import_growth_restart_destroy(emulator, vm_tools, tmp_path):
    terraform = shutil.which("terraform") or str(Path(".tools/terraform").resolve())
    if not Path(terraform).is_file():
        pytest.skip("Terraform is required")
    _, qemu_img, _ = vm_tools
    binary = os.environ.get("AWS_MOCK_EC2_BINARY")
    process, endpoint, database = emulator("--qemu-img", qemu_img, executable=binary)
    api = ec2_client(endpoint)
    work = tmp_path / "terraform"
    shutil.copytree("tests/terraform/ebs", work, ignore=shutil.ignore_patterns(".terraform", "terraform.tfstate*"))
    variables = ["-var=endpoint=" + endpoint]

    def run(*args, variable=True):
        result = subprocess.run([terraform, *args, "-input=false", "-no-color", *(variables if variable else [])], cwd=work, text=True, capture_output=True, timeout=240)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr

    run("init", "-lockfile=readonly", variable=False)
    run("apply", "-auto-approve")
    outputs = json.loads(subprocess.check_output([terraform, "output", "-json"], cwd=work))
    volume = outputs["volume_id"]["value"]
    assert outputs["size"]["value"] == 1
    disk = database.with_suffix(".ec2") / volume / "volume.qcow2"
    disk_io(qemu_img, disk, "write -P 0x6a 4096 4096")
    assert "No changes" in run("plan", "-detailed-exitcode")
    subprocess.run([terraform, "state", "rm", "aws_ebs_volume.data"], cwd=work, check=True, capture_output=True)
    result = subprocess.run([terraform, "import", "-input=false", "-no-color", *variables, "aws_ebs_volume.data", volume], cwd=work, text=True, capture_output=True, timeout=120)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "No changes" in run("plan", "-detailed-exitcode")
    variables += ["-var=size=10", "-var=iops=5000", "-var=throughput=300", "-var=label=updated"]
    run("apply", "-auto-approve")
    changed = api.describe_volumes(VolumeIds=[volume])["Volumes"][0]
    assert changed["Size"] == 10 and changed["Iops"] == 5000 and changed["Throughput"] == 300
    assert {v["Key"]: v["Value"] for v in changed["Tags"]} == {"Name": "updated", "Environment": "local"}
    assert image_info(qemu_img, disk)["virtual-size"] == 10 * 1024**3
    disk_io(qemu_img, disk, "read -P 0x6a 4096 4096")
    assert "No changes" in run("plan", "-detailed-exitcode")
    process.kill()
    process.wait(timeout=10)
    emulator(executable=binary)
    assert "No changes" in run("plan", "-detailed-exitcode")
    disk_io(qemu_img, disk, "read -P 0x6a 4096 4096")
    run("destroy", "-auto-approve")
    assert not api.describe_volumes()["Volumes"]
    assert not disk.parent.exists()


def test_terraform_running_root_volume_growth_keeps_guest(emulator, vm_tools, tmp_path):
    terraform = shutil.which("terraform") or str(Path(".tools/terraform").resolve())
    if not Path(terraform).is_file():
        pytest.skip("Terraform is required")
    qemu, qemu_img, image = vm_tools
    binary = os.environ.get("AWS_MOCK_EC2_BINARY")
    process, endpoint, database = emulator("--qemu", qemu, "--qemu-img", qemu_img, "--ec2-image", f"{AMI}={image}", executable=binary)
    api = ec2_client(endpoint)
    work = tmp_path / "terraform"
    shutil.copytree("tests/terraform/instance", work, ignore=shutil.ignore_patterns(".terraform", "terraform.tfstate*"))
    variables = ["-var=endpoint=" + endpoint]

    def run(*args, variable=True):
        result = subprocess.run([terraform, *args, "-input=false", "-no-color", *(variables if variable else [])], cwd=work, text=True, capture_output=True, timeout=240)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr

    def outputs():
        return {k: v["value"] for k, v in json.loads(subprocess.check_output([terraform, "output", "-json"], cwd=work)).items()}

    run("init", "-lockfile=readonly", variable=False)
    run("apply", "-auto-approve")
    first = outputs()
    application = wait_application(first["public_ip"], api, first["instance_id"])
    assert "No changes" in run("plan", "-detailed-exitcode")
    variables += ["-var=root_size=9"]
    run("apply", "-auto-approve")
    assert outputs() == first
    assert api.describe_volumes(VolumeIds=[first["volume_id"]])["Volumes"][0]["Size"] == 9
    assert wait_application(first["public_ip"], api, first["instance_id"]) == application
    assert "No changes" in run("plan", "-detailed-exitcode")
    variables += ["-var=instance_type=t2.small"]
    run("apply", "-auto-approve")
    assert outputs() == first
    changed = api.describe_instances(InstanceIds=[first["instance_id"]])["Reservations"][0]["Instances"][0]
    assert changed["InstanceType"] == "t2.small" and changed["CpuOptions"] == {"CoreCount": 1, "ThreadsPerCore": 1}
    assert wait_application(first["public_ip"], api, first["instance_id"]) == application
    assert "No changes" in run("plan", "-detailed-exitcode")
    process.kill()
    process.wait(timeout=10)
    emulator(executable=binary)
    assert wait_application(first["public_ip"], api, first["instance_id"]) == application
    assert "No changes" in run("plan", "-detailed-exitcode")
    run("destroy", "-auto-approve")
    assert not api.describe_volumes()["Volumes"]
    assert not list(database.with_suffix(".ec2").iterdir())
