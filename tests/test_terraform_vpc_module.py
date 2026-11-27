import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_ec2_defaults import cleanup

from test_ec2_acls import client


@pytest.mark.parametrize("manage_default,dhcp", [(False,False),(True,False),(False,True)], ids=["custom_only", "with_default", "with_dhcp"])
def test_standard_vpc_module_apply_import_update_restart_and_destroy(emulator, tmp_path, manage_default, dhcp):
    process, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    ec2 = client(endpoint, account="test")
    ambient = ec2.describe_vpcs()["Vpcs"][0]["VpcId"]
    terraform = str(Path(".tools/terraform").resolve())
    work = tmp_path / "terraform"
    shutil.copytree("tests/terraform/vpc-module", work,
                    ignore=shutil.ignore_patterns(".terraform", "terraform.tfstate*"))
    if manage_default:
        main = work / "main.tf"
        main.write_text(main.read_text().replace('module "vpc" {', 'module "vpc" {\n  manage_default_vpc = true\n  default_vpc_enable_dns_hostnames = true'))
    if dhcp:
        main = work / "main.tf"
        main.write_text(main.read_text().replace('module "vpc" {', 'module "vpc" {\n  enable_dhcp_options = true\n  dhcp_options_domain_name = "${var.environment}.internal"\n  dhcp_options_domain_name_servers = ["AmazonProvidedDNS"]'))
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
    assert len(first["nat_gateways"]) == len(first["nat_addresses"]) == 1
    if manage_default:
        default = ec2.describe_vpcs(Filters=[{"Name": "is-default", "Values": ["true"]}])["Vpcs"][0]["VpcId"]
        assert default != first["vpc"]
        assert len(ec2.describe_subnets(Filters=[{"Name": "vpc-id", "Values": [default]}])["Subnets"]) == 6
        assert ec2.describe_vpc_attribute(VpcId=default, Attribute="enableDnsHostnames")["EnableDnsHostnames"]["Value"]
    if dhcp:
        dhcp_id=ec2.describe_vpcs(VpcIds=[first["vpc"]])["Vpcs"][0]["DhcpOptionsId"]
        assert ec2.describe_dhcp_options(DhcpOptionsIds=[dhcp_id])["DhcpOptions"][0]["DhcpConfigurations"]
    assert "No changes" in run("plan", "-detailed-exitcode")
    for resource, identifier in [
        ("module.vpc.aws_nat_gateway.this[0]", first["nat_gateways"][0]),
        ("module.vpc.aws_eip.nat[0]", first["nat_allocations"][0]),
        ("module.vpc.aws_default_network_acl.this[0]", first["default_acl"]),
        *([("module.vpc.aws_default_vpc.this[0]", default)] if manage_default else []),
        *([("module.vpc.aws_vpc_dhcp_options.this[0]",dhcp_id), ("module.vpc.aws_vpc_dhcp_options_association.this[0]",first["vpc"])] if dhcp else []),
    ]:
        subprocess.run([terraform, "state", "rm", resource], cwd=work, check=True, capture_output=True)
        run("import", resource, identifier)
    assert "No changes" in run("plan", "-detailed-exitcode")
    variables += ["-var=environment=staging", "-var=single_nat=false"]
    run("apply", "-auto-approve")
    after = outputs()
    if dhcp:
        replacement=ec2.describe_vpcs(VpcIds=[first["vpc"]])["Vpcs"][0]["DhcpOptionsId"]
        assert replacement!=dhcp_id
        assert len(ec2.describe_dhcp_options()["DhcpOptions"])==2
    assert len(after["nat_gateways"]) == 2
    assert after["nat_gateways"][0] == first["nat_gateways"][0]
    process.kill()
    process.wait(timeout=15)
    emulator(executable=os.environ.get("AWS_MOCK_EC2_BINARY"))
    assert "No changes" in run("plan", "-detailed-exitcode")
    run("destroy", "-auto-approve")
    assert ec2.describe_vpcs()["Vpcs"][0]["VpcId"] == ambient
    cleanup(ec2, ambient)
    assert not ec2.describe_vpcs()["Vpcs"]
    assert not ec2.describe_addresses()["Addresses"]
    assert not ec2.describe_network_interfaces()["NetworkInterfaces"]
    assert not ec2.describe_network_acls()["NetworkAcls"]
    assert all(g["State"] == "deleted" for g in ec2.describe_nat_gateways()["NatGateways"])
