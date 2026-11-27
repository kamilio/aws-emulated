import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest

from test_msk_configuration_pagination import client


@pytest.mark.parametrize("version", ["5.100.0", "6.70.0", "6.74.0"])
def test_configuration_data_source_reads_later_pages_through_updates_import_restart_and_destroy(emulator, tmp_path, name, version):
    binary = os.environ.get("AWS_MOCK_MSK_BINARY")
    process, endpoint, _ = emulator(executable=binary)
    api = client(endpoint)
    # The selected configuration sorts beyond the default 100-item first page.
    fillers = [api.create_configuration(Name=f"catalog-{index:03}", ServerProperties=b"num.partitions=1")["Arn"]
               for index in range(100)]
    terraform = str(Path(".tools/terraform").resolve())
    work = tmp_path / "terraform"
    shutil.copytree("tests/terraform/msk-configuration", work,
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

    def output():
        return json.loads(subprocess.check_output([terraform, "output", "-json", "configuration"], cwd=work))

    run("init", "-lockfile=readonly", configured=False)
    run("apply", "-auto-approve")
    first = output()
    arn = first["arn"]
    assert first == {"arn": arn, "latest_revision": 1, "server_properties": "num.partitions=3\n"}
    page = api.list_configurations()
    assert len(page["Configurations"]) == 100
    assert arn not in [item["Arn"] for item in page["Configurations"]]
    assert api.list_configurations(NextToken=page["NextToken"])["Configurations"][0]["Arn"] == arn
    assert "No changes" in run("plan", "-detailed-exitcode")
    variables += ["-var=partitions=7"]
    run("apply", "-auto-approve")
    assert output() == {"arn": arn, "latest_revision": 2, "server_properties": "num.partitions=7\n"}
    subprocess.run([terraform, "state", "rm", "aws_msk_configuration.selected"], cwd=work, check=True, capture_output=True)
    result = subprocess.run([terraform, "import", "-input=false", "-no-color", *variables,
                             "aws_msk_configuration.selected", arn], cwd=work, text=True, capture_output=True, timeout=180)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "No changes" in run("plan", "-detailed-exitcode")
    process.kill()
    process.wait(timeout=15)
    emulator(executable=binary)
    assert "No changes" in run("plan", "-detailed-exitcode")
    assert api.describe_configuration_revision(Arn=arn, Revision=1)["ServerProperties"] == b"num.partitions=3\n"
    run("destroy", "-auto-approve")
    remaining = [item["Arn"] for page in api.get_paginator("list_configurations").paginate()
                 for item in page["Configurations"]]
    assert set(remaining) == set(fillers)
    for filler in fillers:
        api.delete_configuration(Arn=filler)
    assert api.list_configurations()["Configurations"] == []
