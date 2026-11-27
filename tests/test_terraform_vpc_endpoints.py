import json
import os
import shutil
import subprocess
from pathlib import Path

from test_ec2_acls import client


def test_standard_gateway_endpoint_module_lifecycle(emulator, tmp_path):
    process, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    ec2 = client(endpoint, account="test")
    terraform = str(Path(".tools/terraform").resolve())
    work = tmp_path / "terraform"
    shutil.copytree("tests/terraform/vpc-endpoints", work,
                    ignore=shutil.ignore_patterns(".terraform", "terraform.tfstate*"))
    variables = ["-var=endpoint=" + endpoint]

    def run(*args, variables=variables):
        result = subprocess.run(
            [terraform, args[0], "-input=false", "-no-color", *variables, *args[1:]],
            cwd=work, text=True, capture_output=True, timeout=240,
            env=dict(os.environ, AWS_ENDPOINT_URL=endpoint),
        )
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    def outputs():
        return {k: v["value"] for k, v in json.loads(
            subprocess.check_output([terraform, "output", "-json"], cwd=work)).items()}

    run("init", "-lockfile=readonly", variables=[])
    run("apply", "-auto-approve")
    first = outputs()
    assert set(first["endpoints"]) == {"s3", "dynamodb"}
    assert "No changes" in run("plan", "-detailed-exitcode")
    for key, endpoint_info in first["endpoints"].items():
        resource = 'module.endpoints.aws_vpc_endpoint.this["' + key + '"]'
        subprocess.run([terraform, "state", "rm", resource], cwd=work, check=True, capture_output=True)
        run("import", resource, endpoint_info["id"])
    assert "No changes" in run("plan", "-detailed-exitcode")
    variables += ["-var=environment=staging", "-var=extra_route=true"]
    run("apply", "-auto-approve")
    after = outputs()
    assert after["endpoints"]["s3"]["id"] == first["endpoints"]["s3"]["id"]
    assert set(after["endpoints"]["s3"]["route_table_ids"]) == set(after["route_tables"])
    process.kill()
    process.wait(timeout=15)
    emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    assert "No changes" in run("plan", "-detailed-exitcode")
    run("destroy", "-auto-approve")
    assert not ec2.describe_vpc_endpoints()["VpcEndpoints"]
    assert not ec2.describe_vpcs(Filters=[{'Name':'is-default','Values':['false']}])["Vpcs"]
