import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_msk_tls import settings, kafka_roundtrip, active
from test_msk_lifecycle import client
from test_msk_configuration_updates import send, broker_state
from test_msk_scaling import create_topic
from confluent_kafka.admin import AdminClient


@pytest.mark.parametrize(('authentication', 'provider_version'), [('tls', '5.100.0'), ('tls', '6.70.0'), ('iam', '5.100.0'), ('iam', '6.70.0'), ('module', '6.70.0'), ('tls', '6.74.0'), ('iam', '6.74.0')])
def test_terraform_default_tls_cluster_tags_restart_and_destroy(emulator, tmp_path, authentication, provider_version):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    binary = os.environ.get('AWS_MOCK_MSK_BINARY')
    process, endpoint, state = emulator(executable=binary)
    api = client('kafka', endpoint)
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/msk-' + authentication, work)
    if provider_version != '6.70.0':
        main = work/'main.tf'
        main.write_text(main.read_text().replace('= 6.70.0', '= '+provider_version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility')/(provider_version+'.lock.hcl'), work/'.terraform.lock.hcl')
    output = 'bootstrap_brokers_sasl_iam' if authentication == 'iam' else 'bootstrap_brokers_tls'
    field = 'BootstrapBrokerStringSaslIam' if authentication == 'iam' else 'BootstrapBrokerStringTls'
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    run('init', '-lockfile=readonly')
    variables = ['-var=endpoint=' + endpoint]
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    outputs = {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    bootstrap = api.get_bootstrap_brokers(ClusterArn=outputs['cluster_arn'])[field]
    # The provider sorts the comma-separated endpoints when writing state.
    assert set(bootstrap.split(',')) == set(outputs[output].split(','))
    if authentication == 'iam':
        from test_msk_iam import oauth_config
        config = oauth_config({field: outputs[output]}, state)
    else:
        config = settings(outputs[output], state.with_suffix('.msk') / 'ca.crt')
    kafka_roundtrip(config, 'terraform-tls', b'Terraform-managed encrypted Kafka')
    process.kill(); process.wait(timeout=15); process, _, _ = emulator(executable=binary)
    assert active(api, outputs['cluster_arn'])[0][field] == bootstrap
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables += ['-var=environment=staging']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    assert api.list_tags_for_resource(ResourceArn=outputs['cluster_arn'])['Tags'] == {'ManagedBy': 'Terraform', 'Environment': 'staging'}
    version = api.describe_cluster(ClusterArn=outputs['cluster_arn'])['ClusterInfo']['CurrentVersion']
    before_brokers,before_pids = broker_state(state)
    variables += ['-var=auto_create_topics=false','-var=broker_count=4']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    info = api.describe_cluster(ClusterArn=outputs['cluster_arn'])['ClusterInfo']
    assert info['CurrentVersion'] != version
    assert info['CurrentBrokerSoftwareInfo']['ConfigurationRevision'] == 2
    operations = api.list_cluster_operations(ClusterArn=outputs['cluster_arn'])['ClusterOperationInfoList']
    assert len(operations) == 2
    assert {op['OperationType'] for op in operations} == {'UPDATE_CLUSTER_CONFIGURATION','UPDATE_BROKER_COUNT'}
    assert all(op['OperationState'] == 'UPDATE_COMPLETE' for op in operations)
    assert info['NumberOfBrokerNodes'] == 4
    assert broker_state(state)[0][:2] == before_brokers
    assert set(before_pids) <= set(broker_state(state)[1])
    scaled = api.get_bootstrap_brokers(ClusterArn=outputs['cluster_arn'])[field]
    assert scaled == bootstrap
    assert len(api.list_nodes(ClusterArn=outputs['cluster_arn'])['NodeInfoList']) == 4
    current_outputs = json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work))
    assert current_outputs['cluster_arn']['value'] == outputs['cluster_arn']
    assert set(current_outputs[output]['value'].split(',')) == set(scaled.split(','))
    admin = AdminClient(config)
    create_topic(admin, 'terraform-four-replicas', 4)
    metadata = admin.list_topics('terraform-four-replicas',timeout=15)
    assert all(set(p.replicas) == {0,1,2,3} for p in metadata.topics['terraform-four-replicas'].partitions.values())
    del admin
    send(config, 'terraform-tls', b'after-configuration-update')
    send(config, 'terraform-auto-create-disabled', success=False)
    address = 'module.cluster.aws_msk_cluster.this[0]' if authentication == 'module' else 'aws_msk_cluster.app'
    subprocess.run([terraform,'state','rm',address],cwd=work,check=True,capture_output=True)
    imported = subprocess.run([terraform,'import','-input=false','-no-color',*variables,address,outputs['cluster_arn']],cwd=work,text=True,capture_output=True,timeout=120)
    assert imported.returncode == 0, imported.stdout+imported.stderr
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    process.kill();process.wait(timeout=15);emulator(executable=binary)
    restored = active(api,outputs['cluster_arn'])
    assert restored[0][field] == scaled
    assert restored[1]['NumberOfBrokerNodes'] == 4
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    run('destroy', '-auto-approve', *variables)
    assert api.list_clusters()['ClusterInfoList'] == []
    assert client('ec2', endpoint).describe_subnets(Filters=[{'Name':'default-for-az','Values':['false']}])['Subnets'] == []
