import json
import shutil
import subprocess
from pathlib import Path

import pytest
from test_sns import client, messages
from test_s3_notifications import records


def test_terraform_notifications_import_update_restart_and_destroy(emulator, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    process, endpoint, _ = emulator(); s3, sqs = client(endpoint, 's3'), client(endpoint, 'sqs')
    work = tmp_path / 'terraform'; shutil.copytree('tests/terraform/s3-notifications', work)
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, text=True, capture_output=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    run('init', '-lockfile=readonly'); variables = ['-var=endpoint=' + endpoint]
    run('apply', '-auto-approve', *variables)
    output = {key: value['value'] for key, value in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    for url in [output['queue'], output['fanout']]: messages(sqs, url)
    for destination in ['queue', 'topic', 'bridge']:
        s3.put_object(Bucket=output['bucket'], Key=f'development/{destination}/one.json', Body=b'one')
    for url in [output['queue'], output['fanout']]: assert records(sqs, url)[0]['eventName'] == 'ObjectCreated:Put'
    assert json.loads(messages(sqs, output['bridge'])[0]['Body'])['detail']['reason'] == 'PutObject'
    assert s3.get_bucket_notification_configuration(Bucket=output['bucket'])['EventBridgeConfiguration'] == {}
    subprocess.run([terraform, 'state', 'rm', 'aws_s3_bucket_notification.events'], cwd=work, capture_output=True, check=True, timeout=30)
    imported = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, 'aws_s3_bucket_notification.events', output['bucket']], cwd=work, capture_output=True, text=True, timeout=120)
    assert imported.returncode == 0, imported.stdout + imported.stderr
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables += ['-var=environment=staging']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    for url in [output['queue'], output['fanout']]: messages(sqs, url)
    process.kill(); process.wait(timeout=10); emulator()
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    s3.put_object(Bucket=output['bucket'], Key='staging/queue/two.json', Body=b'two')
    assert records(sqs, output['queue'])[0]['s3']['configurationId'] == 'direct'
    s3.put_object(Bucket=output['bucket'], Key='staging/bridge/two.json', Body=b'two')
    assert json.loads(messages(sqs, output['bridge'])[0]['Body'])['detail']['object']['key'] == 'staging/bridge/two.json'
    s3.put_object(Bucket=output['bucket'], Key='development/queue/old.json', Body=b'old')
    assert messages(sqs, output['queue'], wait=1) == []
    run('destroy', '-auto-approve', *variables)
    assert s3.list_buckets()['Buckets'] == []
