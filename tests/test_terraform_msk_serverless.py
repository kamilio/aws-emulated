import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_msk_iam import oauth_config
from test_msk_lifecycle import client
from test_msk_serverless import active, traffic


def test_terraform_serverless_multi_vpc_import_tags_restart_and_destroy(emulator, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    binary = os.environ.get('AWS_MOCK_MSK_BINARY')
    process, endpoint, state = emulator(executable=binary)
    api = client('kafka', endpoint)
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/msk-serverless', work)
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
    info, endpoints = active(api, arn)
    assert info['ClusterType'] == 'SERVERLESS'
    assert arn.endswith(outputs['cluster_uuid'])
    assert outputs['bootstrap_brokers_sasl_iam'] == endpoints['BootstrapBrokerStringSaslIam']
    assert outputs['discovered_bootstrap'] == outputs['bootstrap_brokers_sasl_iam']
    assert len(info['Serverless']['VpcConfigs']) == 2
    config = oauth_config(endpoints, state)
    traffic(config, 'terraform-serverless')
    subprocess.run([terraform, 'state', 'rm', 'aws_msk_serverless_cluster.app'], cwd=work, check=True, capture_output=True, timeout=30)
    result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, 'aws_msk_serverless_cluster.app', arn], cwd=work, capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stdout + result.stderr
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables += ['-var=environment=staging']
    run('apply', '-auto-approve', *variables)
    assert api.list_tags_for_resource(ResourceArn=arn)['Tags'] == {'ManagedBy': 'Terraform', 'Environment': 'staging'}
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    assert active(api, arn)[1]['BootstrapBrokerStringSaslIam'] == endpoints['BootstrapBrokerStringSaslIam']
    traffic(config, 'terraform-serverless', create_topic=False)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    run('destroy', '-auto-approve', *variables)
    assert api.list_clusters_v2()['ClusterInfoList'] == []
    assert client('ec2', endpoint).describe_subnets(Filters=[{'Name':'default-for-az','Values':['false']}])['Subnets'] == []
