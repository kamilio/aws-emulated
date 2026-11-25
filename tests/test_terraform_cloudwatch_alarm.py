import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_cloudwatch_metrics import client
from test_cloudwatch_alarms import recent, state
from test_sns import client as service, messages


def test_terraform_metric_alarm_evaluation_sns_update_import_restart_and_destroy(emulator, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    process, endpoint, _ = emulator()
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/cloudwatch-alarm', work)
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, text=True, capture_output=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    run('init', '-lockfile=readonly')
    variables = ['-var=endpoint=' + endpoint]
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    outputs = {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    api.put_metric_data(Namespace='TerraformLocal', MetricData=[{'MetricName': 'Requests', 'Value': 10, 'Timestamp': recent()}])
    state(api, 'ALARM', 'application-requests')
    received = messages(sqs, outputs['queue_url'], wait=5)
    assert len(received) == 1
    payload = json.loads(json.loads(received[0]['Body'])['Message'])
    assert payload['AlarmArn'] == outputs['alarm_arn']
    assert payload['NewStateValue'] == 'ALARM'
    subprocess.run([terraform, 'state', 'rm', 'aws_cloudwatch_metric_alarm.requests'], cwd=work, check=True, capture_output=True, timeout=30)
    result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, 'aws_cloudwatch_metric_alarm.requests', 'application-requests'], cwd=work, capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stdout + result.stderr
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables += ['-var=threshold=20', '-var=environment=staging']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    state(api, 'OK', 'application-requests')
    received = messages(sqs, outputs['queue_url'], wait=5)
    assert len(received) == 1
    assert json.loads(json.loads(received[0]['Body'])['Message'])['NewStateValue'] == 'OK'
    assert {t['Key']: t['Value'] for t in api.list_tags_for_resource(ResourceARN=outputs['alarm_arn'])['Tags']} == {'ManagedBy': 'Terraform', 'Environment': 'staging'}
    process.kill(); process.wait(timeout=10); emulator()
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    assert messages(sqs, outputs['queue_url'], wait=1) == []
    run('destroy', '-auto-approve', *variables)
    assert api.describe_alarms()['MetricAlarms'] == []
    assert sqs.list_queues().get('QueueUrls', []) == []
