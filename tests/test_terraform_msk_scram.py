import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_msk_tls import active, kafka_roundtrip
from test_msk_lifecycle import client
from test_msk_scram import authenticated, wait_access


def test_terraform_scram_association_rotation_import_restart_and_destroy(emulator, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    process, endpoint, state = emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    api = client('kafka', endpoint)
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/msk-scram', work)
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    run('init', '-lockfile=readonly')
    variables = ['-var=endpoint=' + endpoint]
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    outputs = {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    arn = outputs['cluster_arn']
    endpoints = active(api, arn)[0]
    assert set(endpoints['BootstrapBrokerStringSaslScram'].split(',')) == set(outputs['bootstrap_brokers_sasl_scram'].split(','))
    assert api.list_scram_secrets(ClusterArn=arn)['SecretArnList'] == [outputs['secret_arn']]
    config = authenticated(endpoints, state, username='terraform-user', password='terraform-scram-password')
    kafka_roundtrip(config, 'terraform-scram', b'Terraform-managed authenticated Kafka')
    subprocess.run([terraform, 'state', 'rm', 'aws_msk_scram_secret_association.app'], cwd=work, check=True, capture_output=True, timeout=30)
    result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, 'aws_msk_scram_secret_association.app', arn], cwd=work, capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stdout + result.stderr
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables += ['-var=password=rotated-terraform-password', '-var=username=renamed-terraform-user']
    run('apply', '-auto-approve', *variables)
    rotated = authenticated(endpoints, state, username='renamed-terraform-user', password='rotated-terraform-password')
    wait_access(rotated)
    wait_access(config, False)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    process.kill(); process.wait(timeout=15); emulator(executable=os.environ.get("AWS_MOCK_MSK_BINARY"))
    assert active(api, arn)[0]['BootstrapBrokerStringSaslScram'] == endpoints['BootstrapBrokerStringSaslScram']
    wait_access(rotated)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    run('destroy', '-auto-approve', *variables)
    assert api.list_clusters()['ClusterInfoList'] == []
    assert client('secretsmanager', endpoint).list_secrets(IncludePlannedDeletion=True)['SecretList'] == []
