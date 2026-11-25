import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from test_lambda_runtime import deployment
from test_sns import client, messages

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires official Lambda runtime and Docker')


def test_terraform_sns_lambda_subscription_alias_updates_and_restart(emulator, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file():
        pytest.skip('Terraform is required')
    process, endpoint, _ = emulator()
    sns, sqs, functions = [client(endpoint, service) for service in ('sns', 'sqs', 'lambda')]
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/sns-lambda', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    (work / 'function.zip').write_bytes(deployment('import os\ndef handler(event, context):\n return {"event":event,"environment":os.environ["ENVIRONMENT"],"version":context.function_version}\n'))
    variables = ['-var=endpoint=' + endpoint]

    def run(*args, variable=True):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color', *(variables if variable else [])], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr

    run('init', '-lockfile=readonly', variable=False)
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    outputs = json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work))
    topic, subscription, function, url = [outputs[key]['value'] for key in ('topic', 'subscription', 'function', 'results')]
    subprocess.run([terraform, 'state', 'rm', 'aws_sns_topic_subscription.subscriber'], cwd=work, check=True, capture_output=True)
    imported = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, 'aws_sns_topic_subscription.subscriber', subscription], cwd=work, text=True, capture_output=True, timeout=120)
    assert imported.returncode == 0, imported.stdout + imported.stderr
    # AWS provider import omits these local-only defaults (its own tests ignore them).
    # Applying restores confirmation_timeout_in_minutes and endpoint_auto_confirms.
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')

    def deliver(environment):
        body = json.dumps({'environment': environment, 'order': 42})
        published = sns.publish(TopicArn=topic, Message=body)
        result = json.loads(messages(sqs, url, wait=10)[0]['Body'])
        assert result['responsePayload']['environment'] == environment
        record = result['requestPayload']['Records'][0]
        assert record['EventSubscriptionArn'] == subscription
        assert record['Sns']['MessageId'] == published['MessageId']
        assert json.loads(record['Sns']['Message']) == json.loads(body)
        return result['responsePayload']['version']

    first = deliver('development')
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert deliver('development') == first
    variables.append('-var=environment=staging')
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert deliver('staging') != first
    sns.publish(TopicArn=topic, Message='{"environment":"development"}')
    assert messages(sqs, url, wait=1) == []
    assert sns.get_subscription_attributes(SubscriptionArn=subscription)['Attributes']['Endpoint'] == functions.get_alias(FunctionName=function, Name='live')['AliasArn']
    run('destroy', '-auto-approve')
    assert sns.list_topics()['Topics'] == []
    assert sns.list_subscriptions()['Subscriptions'] == []
    assert functions.list_functions()['Functions'] == []
    assert sqs.list_queues().get('QueueUrls', []) == []
