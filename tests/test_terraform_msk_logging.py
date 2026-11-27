import json
import os
from pathlib import Path
import shutil
import subprocess

from test_rds import client
from test_msk_tls import active, kafka_roundtrip, settings
from test_msk_configuration_updates import broker_state
from test_msk_logging import files, wait_message


def test_published_module_broker_logs_import_update_restart_disable_destroy(emulator, tmp_path):
    binary = os.environ.get('AWS_MOCK_MSK_BINARY')
    process, endpoint, state = emulator(executable=binary)
    api = client(endpoint, 'kafka'); logs = client(endpoint, 'logs')
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/msk-module', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    variables = ['-var=endpoint=' + endpoint, '-var=enable_logging=true']
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, text=True, capture_output=True, timeout=240)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    def outputs():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly')
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    first = outputs(); arn = first['cluster_arn']
    endpoints, info = active(api, arn)
    group = info['LoggingInfo']['BrokerLogs']['CloudWatchLogs']['LogGroup']
    assert group == '/aws/msk/kafka-development'
    native = next(line for line in files(state, arn)[0].read_text(errors='replace').splitlines() if line and 'redpanda' in line.lower())
    wait_message(logs, group, native, count=None)
    assert logs.describe_log_groups(logGroupNamePrefix=group)['logGroups'][0]['retentionInDays'] == 7
    config = settings(endpoints['BootstrapBrokerStringTls'], state.with_suffix('.msk') / 'ca.crt')
    kafka_roundtrip(config, 'module-logged', b'Terraform Kafka broker logs')
    pids = broker_state(state)[1]
    variables += ['-var=environment=staging', '-var=broker_count=4']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    assert outputs()['cluster_arn'] == arn and set(pids) <= set(broker_state(state)[1])
    info = api.describe_cluster(ClusterArn=arn)['ClusterInfo']
    assert info['LoggingInfo']['BrokerLogs']['CloudWatchLogs']['LogGroup'] == '/aws/msk/kafka-staging'
    assert info['NumberOfBrokerNodes'] == 4
    for index, path in enumerate(files(state, arn, count=4)):
        message = f'broker {index} after Terraform growth'
        with path.open('ab') as output: output.write((message + '\n').encode())
        delivered = wait_message(logs, '/aws/msk/kafka-staging', message)
        assert delivered[0]['logStreamName'].endswith(f'/broker-{index}')
    with files(state, arn)[0].open('ab') as output: output.write(b'terraform changed destination\n')
    wait_message(logs, '/aws/msk/kafka-staging', 'terraform changed destination')
    assert not logs.describe_log_groups(logGroupNamePrefix=group)['logGroups']
    address = 'module.cluster.aws_msk_cluster.this[0]'
    subprocess.run([terraform, 'state', 'rm', address], cwd=work, check=True, capture_output=True)
    result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, address, arn], cwd=work, text=True, capture_output=True, timeout=180)
    assert result.returncode == 0, result.stdout + result.stderr
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    process.kill(); process.wait(timeout=15); emulator(executable=binary); active(api, arn)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables[1] = '-var=enable_logging=false'
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    assert not api.describe_cluster(ClusterArn=arn)['ClusterInfo']['LoggingInfo']['BrokerLogs']['CloudWatchLogs']['Enabled']
    assert not logs.describe_log_groups()['logGroups']
    assert outputs()['cluster_arn'] == arn
    run('destroy', '-auto-approve', *variables)
    assert api.list_clusters()['ClusterInfoList'] == []
    assert client(endpoint, 'ec2').describe_subnets(Filters=[{'Name':'default-for-az','Values':['false']}])['Subnets'] == []
