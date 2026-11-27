import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from botocore.exceptions import ClientError

from test_msk_lifecycle import create_cluster, wait_active


@pytest.mark.parametrize("version", ["5.100.0", "6.70.0", "6.74.0"])
def test_cluster_policy_terraform_import_update_restart_external_delete_and_destroy(emulator, tmp_path, version):
    binary = os.environ.get("AWS_MOCK_MSK_BINARY")
    process, endpoint, _ = emulator(executable=binary)
    api, arn = create_cluster(endpoint)
    wait_active(api, arn)
    terraform = str(Path(".tools/terraform").resolve())
    work = tmp_path / "terraform"
    shutil.copytree("tests/terraform/msk-policy", work,
                    ignore=shutil.ignore_patterns(".terraform", "terraform.tfstate*"))
    if version != "6.70.0":
        main = work / "main.tf"
        main.write_text(main.read_text().replace("= 6.70.0", "= " + version))
        shutil.copyfile(Path("tests/terraform/provider-compatibility") / (version + ".lock.hcl"), work / ".terraform.lock.hcl")
    variables = ["-var=endpoint=" + endpoint, "-var=cluster_arn=" + arn]

    def run(*args, configured=True):
        result = subprocess.run([terraform, args[0], "-input=false", "-no-color", *args[1:],
                                 *(variables if configured else [])], cwd=work, text=True,
                                capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    def check(sid):
        out = {k: v["value"] for k, v in json.loads(subprocess.check_output([terraform, "output", "-json"], cwd=work)).items()}
        response = api.get_cluster_policy(ClusterArn=arn)
        assert out["version"] == response["CurrentVersion"] and out["policy"] == json.loads(response["Policy"])
        assert out["policy"]["Statement"][0]["Sid"] == sid
        return out["version"]

    run("init", "-lockfile=readonly", configured=False)
    run("apply", "-auto-approve")
    first = check("Development")
    assert "No changes" in run("plan", "-detailed-exitcode")
    subprocess.run([terraform, "state", "rm", "aws_msk_cluster_policy.app"], cwd=work, check=True, capture_output=True)
    result = subprocess.run([terraform, "import", "-input=false", "-no-color", *variables,
                             "aws_msk_cluster_policy.app", arn], cwd=work, text=True, capture_output=True, timeout=180)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "No changes" in run("plan", "-detailed-exitcode")
    assert check("Development") == first
    variables += ["-var=sid=Staging"]
    run("apply", "-auto-approve")
    # The SDK-based provider refreshes current_version in resource state, but may
    # leave a root output at its planned old value until the following apply.
    current = api.get_cluster_policy(ClusterArn=arn)["CurrentVersion"]
    root_version = json.loads(subprocess.check_output([terraform, "output", "-json", "version"], cwd=work))
    if root_version != current:
        assert root_version == first
        run("plan", "-out=version.tfplan")
        plan = json.loads(subprocess.check_output([terraform, "show", "-json", "version.tfplan"], cwd=work))
        assert all(change["change"]["actions"] == ["no-op"] for change in plan.get("resource_changes", []))
        assert plan["output_changes"]["version"]["after"] == current
        run("apply", "-auto-approve", "version.tfplan", configured=False)
    second = check("Staging")
    assert second != first
    assert "No changes" in run("plan", "-detailed-exitcode")
    process.kill()
    process.wait(timeout=15)
    emulator(executable=binary)
    wait_active(api, arn)
    assert "No changes" in run("plan", "-detailed-exitcode")
    assert check("Staging") == second
    api.delete_cluster_policy(ClusterArn=arn)
    run("apply", "-auto-approve")
    assert check("Staging") not in [first, second]
    assert "No changes" in run("plan", "-detailed-exitcode")
    run("destroy", "-auto-approve")
    with pytest.raises(ClientError) as error:
        api.get_cluster_policy(ClusterArn=arn)
    assert error.value.response["Error"]["Code"] == "NotFoundException"
    assert api.describe_cluster(ClusterArn=arn)["ClusterInfo"]["State"] == "ACTIVE"
    api.delete_cluster(ClusterArn=arn)


def test_published_module_policy_import_update_restart_disable_and_native_kafka(emulator, tmp_path):
    from test_msk_configuration_updates import broker_state
    from test_msk_tls import active, kafka_roundtrip, settings
    from test_msk_lifecycle import client

    binary = os.environ.get("AWS_MOCK_MSK_BINARY")
    process, endpoint, state = emulator(executable=binary)
    api = client("kafka", endpoint)
    terraform = str(Path(".tools/terraform").resolve())
    work = tmp_path / "terraform"
    shutil.copytree("tests/terraform/msk-module", work,
                    ignore=shutil.ignore_patterns(".terraform", "terraform.tfstate*"))
    main = work / "main.tf"
    main.write_text(main.read_text().replace("= 6.70.0", "= 6.74.0"))
    lock = work / ".terraform.lock.hcl"
    original = lock.read_text()
    lock.write_text(Path("tests/terraform/provider-compatibility/6.74.0.lock.hcl").read_text() + "\n" +
                    original[original.index('provider "registry.terraform.io/hashicorp/random"'):])
    variables = ["-var=endpoint=" + endpoint, "-var=enable_policy=true"]

    def run(*args, configured=True):
        result = subprocess.run([terraform, args[0], "-input=false", "-no-color", *args[1:],
                                 *(variables if configured else [])], cwd=work, text=True,
                                capture_output=True, timeout=240)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    run("init", "-lockfile=readonly", configured=False)
    run("apply", "-auto-approve")
    arn = json.loads(subprocess.check_output([terraform, "output", "-json", "cluster_arn"], cwd=work))
    endpoints, info = active(api, arn)
    saved = api.get_cluster_policy(ClusterArn=arn)
    assert json.loads(saved["Policy"])["Statement"][0]["Sid"] == "Development"
    config = settings(endpoints["BootstrapBrokerStringTls"], state.with_suffix(".msk") / "ca.crt")
    kafka_roundtrip(config, "module-policy", b"real Kafka with module policy metadata")
    pids = broker_state(state)[1]
    variables += ["-var=policy_sid=Staging"]
    run("apply", "-auto-approve")
    changed = api.get_cluster_policy(ClusterArn=arn)
    assert json.loads(changed["Policy"])["Statement"][0]["Sid"] == "Staging"
    assert changed["CurrentVersion"] != saved["CurrentVersion"]
    assert api.describe_cluster(ClusterArn=arn)["ClusterInfo"]["CurrentVersion"] == info["CurrentVersion"]
    assert broker_state(state)[1] == pids
    assert "No changes" in run("plan", "-detailed-exitcode")
    address = "module.cluster.aws_msk_cluster_policy.this[0]"
    subprocess.run([terraform, "state", "rm", address], cwd=work, check=True, capture_output=True)
    result = subprocess.run([terraform, "import", "-input=false", "-no-color", *variables,
                             address, arn], cwd=work, text=True, capture_output=True, timeout=180)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "No changes" in run("plan", "-detailed-exitcode")
    process.kill()
    process.wait(timeout=15)
    emulator(executable=binary)
    assert active(api, arn)[0]["BootstrapBrokerStringTls"] == endpoints["BootstrapBrokerStringTls"]
    assert api.get_cluster_policy(ClusterArn=arn)["CurrentVersion"] == changed["CurrentVersion"]
    kafka_roundtrip(config, "module-policy-restarted", b"policy and broker state survived")
    assert "No changes" in run("plan", "-detailed-exitcode")
    variables[1] = "-var=enable_policy=false"
    run("apply", "-auto-approve")
    with pytest.raises(ClientError) as error:
        api.get_cluster_policy(ClusterArn=arn)
    assert error.value.response["Error"]["Code"] == "NotFoundException"
    assert api.get_bootstrap_brokers(ClusterArn=arn)["BootstrapBrokerStringTls"] == endpoints["BootstrapBrokerStringTls"]
    assert "No changes" in run("plan", "-detailed-exitcode")
    run("destroy", "-auto-approve")
    assert not api.list_clusters()["ClusterInfoList"]
    assert not client("ec2", endpoint).describe_subnets(Filters=[{'Name':'default-for-az','Values':['false']}])["Subnets"]
