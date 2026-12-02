import json
import shutil
import subprocess
from pathlib import Path

import boto3
import pytest
from test_discovered_logs import services


@pytest.mark.parametrize('version,independent', [('6.70.0',False), ('5.100.0',True), ('6.74.0',True)])
def test_terraform_assumed_role_provider_lifecycle(emulator, services, tmp_path, version, independent):
    terraform = shutil.which("terraform") or str(Path(".tools/terraform").resolve())
    if not Path(terraform).is_file():
        pytest.skip("Terraform is required for this test")
    processes = {}
    if independent:
        for name in ['iam', 'sts', 'sqs']: processes[name] = services(name)[0]
        endpoints = services.endpoints
    else:
        process, endpoint, _ = emulator()
        endpoints = {name: endpoint for name in ['iam', 'sts', 'sqs']}
    session = boto3.Session(aws_access_key_id="111222333444", aws_secret_access_key="test", region_name="us-east-1")
    sqs = session.client("sqs", endpoint_url=endpoints["sqs"])
    iam = session.client("iam", endpoint_url=endpoints["iam"])
    work = tmp_path / "terraform"
    shutil.copytree("tests/terraform/sts", work, ignore=shutil.ignore_patterns(".terraform", "terraform.tfstate*"))

    if version != '6.70.0':
        for directory in [work, work / 'bootstrap']:
            path = directory / 'main.tf'
            path.write_text(path.read_text().replace('= 6.70.0', '= ' + version))
            shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl'), directory / '.terraform.lock.hcl')

    def run(*arguments, directory=work):
        result = subprocess.run([terraform, arguments[0], "-input=false", "-no-color", *arguments[1:]], cwd=directory, capture_output=True, text=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr

    variables = ["-var=service_endpoints=" + json.dumps(endpoints)]
    bootstrap = work / "bootstrap"
    run("init", "-lockfile=readonly", directory=bootstrap)
    run("apply", "-auto-approve", *variables, directory=bootstrap)
    run("init", "-lockfile=readonly")
    run("apply", "-auto-approve", *variables)
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    outputs = json.loads(subprocess.check_output([terraform, "output", "-json"], cwd=work))
    assert outputs["account"]["value"] == "111222333444"
    assert outputs["caller_arn"]["value"] == "arn:aws:sts::111222333444:assumed-role/rust-terraform-assumed-role/terraform-application"
    queue = outputs["queue_url"]["value"]
    assert sqs.list_queues()["QueueUrls"] == [queue]
    sqs.send_message(QueueUrl=queue, MessageBody='Terraform assumed-role queue')
    assert sqs.receive_message(QueueUrl=queue)['Messages'][0]['Body'] == 'Terraform assumed-role queue'
    subprocess.run([terraform, 'state', 'rm', 'aws_sqs_queue.app'], cwd=work, check=True, capture_output=True, timeout=30)
    run('import', *variables, 'aws_sqs_queue.app', 'https://sqs.us-east-1.amazonaws.com/111222333444/rust-terraform-role-queue')
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    if independent:
        for name, process in processes.items():
            process.kill(); process.wait(timeout=10); services(name)
    else:
        process.kill()
        process.wait(timeout=10)
        emulator()
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    variables.append("-var=retention=7200")
    run("apply", "-auto-approve", *variables)
    assert "No changes" in run("plan", "-detailed-exitcode", *variables)
    assert sqs.get_queue_attributes(QueueUrl=queue, AttributeNames=["MessageRetentionPeriod"])["Attributes"]["MessageRetentionPeriod"] == "7200"
    run("destroy", "-auto-approve", *variables)
    assert not sqs.list_queues().get("QueueUrls", [])
    run("destroy", "-auto-approve", "-var=service_endpoints=" + json.dumps(endpoints), directory=bootstrap)
    assert not iam.list_roles()["Roles"]
