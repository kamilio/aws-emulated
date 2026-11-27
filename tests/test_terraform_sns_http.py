import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from test_sns import client
from test_sns_http import drained, receive, wait, webhook
from test_sns_signatures import verify


@pytest.mark.parametrize('version', ['5.100.0', '6.70.0', '6.74.0'])
def test_terraform_http_confirmation_delivery_import_updates_and_restart(emulator, webhook, tmp_path, version):
    binary = os.environ.get('AWS_MOCK_SNS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint, 'sns')
    target, inbox, state = webhook(auto_confirm=True)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/sns-http', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if version != '6.70.0':
        main = work / 'main.tf'
        main.write_text(main.read_text().replace('= 6.70.0', '= ' + version))
        shutil.copyfile(Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl'), work / '.terraform.lock.hcl')
    variables = ['-var=endpoint=' + endpoint, '-var=webhook=' + target]
    def run(*args, configured=True):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *args[1:], *(variables if configured else [])],
            cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout
    run('init', '-lockfile=readonly', configured=False)
    run('apply', '-auto-approve')
    receive(inbox, 'SubscriptionConfirmation')
    outputs = {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    topic, subscription = outputs['topic'], outputs['subscription']
    def deliver(kind, raw):
        api.publish(TopicArn=topic, Message='{"kind":"filtered"}')
        body = json.dumps({'kind': kind, 'message': 'Terraform webhook'})
        published = api.publish(TopicArn=topic, Message=body)['MessageId']
        headers, received = receive(inbox, 'Notification')
        assert headers['x-amz-sns-message-id'] == published
        assert headers['x-amz-sns-subscription-arn'] == subscription
        if raw:
            assert received.decode() == body and headers['x-amz-sns-rawdelivery'] == 'true'
        else:
            envelope = json.loads(received)
            assert envelope['Message'] == body and envelope['SignatureVersion'] == '2'
            verify(envelope)
    deliver('created', False)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    subprocess.run([terraform, 'state', 'rm', 'aws_sns_topic_subscription.events'], cwd=work, check=True, capture_output=True)
    result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables,
        'aws_sns_topic_subscription.events', subscription], cwd=work, capture_output=True, text=True, timeout=180)
    assert result.returncode == 0, result.stdout + result.stderr
    # These two fields are provider-side settings and are absent from an SNS import.
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=raw=true', '-var=kind=updated']
    run('apply', '-auto-approve'); deliver('updated', True)
    wait(lambda: drained(database))
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    deliver('updated', True)
    variables += ['-var=custom_policy=false']
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    effective = json.loads(api.get_subscription_attributes(SubscriptionArn=subscription)['Attributes']['EffectiveDeliveryPolicy'])
    assert effective['healthyRetryPolicy']['numRetries'] == 3
    assert effective['requestPolicy']['headerContentType'] == 'text/plain; charset=UTF-8'
    deliver('updated', True)
    assert state['errors'] == []
    run('destroy', '-auto-approve')
    assert api.list_topics()['Topics'] == [] and api.list_subscriptions()['Subscriptions'] == []
