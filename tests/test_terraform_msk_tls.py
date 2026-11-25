import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_msk_tls import settings, kafka_roundtrip, active
from test_msk_lifecycle import client
from test_msk_configuration_updates import send


def test_terraform_default_tls_cluster_tags_restart_and_destroy(emulator, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    process, endpoint, state = emulator()
    api = client('kafka', endpoint)
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/msk-tls', work)
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    run('init', '-lockfile=readonly')
    variables = ['-var=endpoint=' + endpoint]
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    outputs = {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    bootstrap = api.get_bootstrap_brokers(ClusterArn=outputs['cluster_arn'])['BootstrapBrokerStringTls']
    # The provider sorts the comma-separated endpoints when writing state.
    assert set(bootstrap.split(',')) == set(outputs['bootstrap_brokers_tls'].split(','))
    config = settings(outputs['bootstrap_brokers_tls'], state.with_suffix('.msk') / 'ca.crt')
    kafka_roundtrip(config, 'terraform-tls', b'Terraform-managed encrypted Kafka')
    process.kill(); process.wait(timeout=15); emulator()
    assert active(api, outputs['cluster_arn'])[0]['BootstrapBrokerStringTls'] == bootstrap
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables += ['-var=environment=staging']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    assert api.list_tags_for_resource(ResourceArn=outputs['cluster_arn'])['Tags'] == {'ManagedBy': 'Terraform', 'Environment': 'staging'}
    version = api.describe_cluster(ClusterArn=outputs['cluster_arn'])['ClusterInfo']['CurrentVersion']
    variables += ['-var=auto_create_topics=false']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    info = api.describe_cluster(ClusterArn=outputs['cluster_arn'])['ClusterInfo']
    assert info['CurrentVersion'] != version
    assert info['CurrentBrokerSoftwareInfo']['ConfigurationRevision'] == 2
    operations = api.list_cluster_operations(ClusterArn=outputs['cluster_arn'])['ClusterOperationInfoList']
    assert len(operations) == 1
    assert operations[0]['OperationState'] == 'UPDATE_COMPLETE'
    send(config, 'terraform-tls', b'after-configuration-update')
    send(config, 'terraform-auto-create-disabled', success=False)
    run('destroy', '-auto-approve', *variables)
    assert api.list_clusters()['ClusterInfoList'] == []
    assert client('ec2', endpoint).describe_subnets()['Subnets'] == []
