import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from test_sns import client, messages
from test_sns_signatures import verify


@pytest.mark.parametrize('version', ['5.100.0', '6.70.0', '6.74.0'])
def test_terraform_sns_signature_updates_import_restart_and_delivery(emulator, tmp_path, version):
    binary = os.environ.get('AWS_MOCK_SNS_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    sns, sqs = client(endpoint, 'sns'), client(endpoint, 'sqs')
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/sns', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if version != '6.70.0':
        main = work / 'main.tf'
        main.write_text(main.read_text().replace('= 6.70.0', '= ' + version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl'), work / '.terraform.lock.hcl')
    variables = ['-var=endpoint=' + endpoint, '-var=raw_delivery=false']

    def run(*args, configured=True):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *args[1:], *(variables if configured else [])],
                                cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    run('init', '-lockfile=readonly', configured=False)
    run('apply', '-auto-approve')
    outputs = {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    topic, url = outputs['topic_arn'], outputs['queue_url']

    def deliver(expected):
        published = sns.publish(TopicArn=topic, Message='Terraform signed delivery',
            MessageAttributes={'environment': {'DataType': 'String', 'StringValue': 'development'}})
        envelope = json.loads(messages(sqs, url)[0]['Body'])
        assert envelope['MessageId'] == published['MessageId'] and envelope['SignatureVersion'] == expected
        return verify(envelope)

    first = deliver('1')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=signature_version=2']
    run('apply', '-auto-approve')
    assert first == deliver('2')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    subprocess.run([terraform, 'state', 'rm', 'aws_sns_topic.events'], cwd=work, check=True, capture_output=True)
    result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, 'aws_sns_topic.events', topic],
                            cwd=work, text=True, capture_output=True, timeout=180)
    assert result.returncode == 0, result.stdout + result.stderr
    assert 'No changes' in run('plan', '-detailed-exitcode')
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert first == deliver('2')
    run('destroy', '-auto-approve')
    assert sns.list_topics()['Topics'] == [] and sns.list_subscriptions()['Subscriptions'] == []
