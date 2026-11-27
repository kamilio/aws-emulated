import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from botocore.exceptions import ClientError

from test_msk_configuration_updates import broker_state, complete, send
from test_msk_lifecycle import client
from test_msk_tls import active, kafka_roundtrip, settings


@pytest.mark.parametrize('version', ['5.100.0', '6.70.0', '6.74.0'])
def test_terraform_msk_storage_expands_without_replacing_brokers(emulator, tmp_path, version):
    binary = os.environ.get('AWS_MOCK_MSK_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client('kafka', endpoint)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/msk-tls', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if version != '6.70.0':
        main = work / 'main.tf'
        main.write_text(main.read_text().replace('= 6.70.0', '= ' + version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl'), work / '.terraform.lock.hcl')
    variables = ['-var=endpoint=' + endpoint]

    def run(*args, configured=True):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *args[1:],
                                 *(variables if configured else [])], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    run('init', '-lockfile=readonly', configured=False)
    run('apply', '-auto-approve')
    outputs = {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    arn = outputs['cluster_arn']
    config = settings(outputs['bootstrap_brokers_tls'], database.with_suffix('.msk') / 'ca.crt')
    kafka_roundtrip(config, 'terraform-storage', b'original volume data')
    before = broker_state(database)
    first = api.describe_cluster(ClusterArn=arn)['ClusterInfo']
    assert first['BrokerNodeGroupInfo']['StorageInfo']['EbsStorageInfo']['VolumeSize'] == 10
    variables += ['-var=volume_size=20', '-var=environment=staging']
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    grown = api.describe_cluster(ClusterArn=arn)['ClusterInfo']
    assert grown['CurrentVersion'] != first['CurrentVersion']
    assert grown['BrokerNodeGroupInfo']['StorageInfo']['EbsStorageInfo']['VolumeSize'] == 20
    assert broker_state(database) == before
    send(config, 'terraform-storage', b'after Terraform expansion')
    operations = api.list_cluster_operations(ClusterArn=arn)['ClusterOperationInfoList']
    assert len(operations) == 1 and operations[0]['OperationType'] == 'UPDATE_BROKER_STORAGE'
    assert complete(api, operations[0]['OperationArn'])['TargetClusterInfo']['BrokerEBSVolumeInfo'][0]['VolumeSizeGB'] == 20
    subprocess.run([terraform, 'state', 'rm', 'aws_msk_cluster.app'], cwd=work, check=True, capture_output=True)
    result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, 'aws_msk_cluster.app', arn],
                            cwd=work, text=True, capture_output=True, timeout=180)
    assert result.returncode == 0, result.stdout + result.stderr
    assert 'No changes' in run('plan', '-detailed-exitcode')
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    active(api, arn)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    send(config, 'terraform-storage', b'after restart')
    with pytest.raises(ClientError):
        api.update_broker_storage(ClusterArn=arn, CurrentVersion=grown['CurrentVersion'],
                                 TargetBrokerEBSVolumeInfo=[{'KafkaBrokerNodeId': 'All', 'VolumeSizeGB': 10}])
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert api.list_clusters()['ClusterInfoList'] == []
    assert client('ec2', endpoint).describe_subnets(Filters=[{'Name':'default-for-az','Values':['false']}])['Subnets'] == []
