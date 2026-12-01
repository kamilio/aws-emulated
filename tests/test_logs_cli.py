"""Exercise default workload log capture with the real AWS CLI."""
import datetime
import json
import os
import shutil
import subprocess
import time

import pytest

from test_lambda_native import native, native_create
from test_lambda_runtime import invoke
from test_logs import client as logs_client
from test_msk_logging import create, events, files, logging, update, wait_message
from test_msk_tls import active


def cli(endpoint, *arguments):
    executable = shutil.which('aws')
    if not executable:
        pytest.skip('AWS CLI is required')
    env = {**os.environ, 'AWS_ACCESS_KEY_ID': 'test', 'AWS_SECRET_ACCESS_KEY': 'test',
           'AWS_DEFAULT_REGION': 'us-east-1', 'AWS_PAGER': '', 'AWS_CLI_AUTO_PROMPT': 'off'}
    env.pop('AWS_SESSION_TOKEN', None)
    result = subprocess.run([executable, '--endpoint-url', endpoint, '--output', 'json',
                             *arguments], env=env, capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout


def test_default_native_lambda_logs_cli_tail_and_cloudwatch_metrics(native, emulator, name):
    process, api, _ = native
    endpoint = api.meta.endpoint_url
    group = '/aws/lambda/' + name
    native_create(api, name, '''import sys
def handler(event, context):
 print('application-stdout', flush=True)
 print('ERROR application-stderr', file=sys.stderr, flush=True)
 return 'ok'
''')
    assert invoke(api, name)[1] == 'ok'
    listed = json.loads(cli(endpoint, 'logs', 'describe-log-groups', '--log-group-name-prefix', group))
    assert [value['logGroupName'] for value in listed['logGroups']] == [group]
    stream = json.loads(cli(endpoint, 'logs', 'describe-log-streams', '--log-group-name', group))['logStreams'][0]['logStreamName']
    stored = json.loads(cli(endpoint, 'logs', 'get-log-events', '--log-group-name', group,
                            '--log-stream-name', stream, '--start-from-head'))['events']
    text = '\n'.join(value['message'] for value in stored)
    assert 'application-stdout' in text and 'ERROR application-stderr' in text and 'REPORT RequestId:' in text
    tail = cli(endpoint, 'logs', 'tail', group, '--since', '1h', '--format', 'short')
    assert 'application-stdout' in tail and 'ERROR application-stderr' in tail
    before = json.loads(cli(endpoint, 'logs', 'filter-log-events', '--log-group-name', group,
                            '--filter-pattern', 'ERROR'))['events']
    assert len(before) == 1
    cli(endpoint, 'logs', 'put-metric-filter', '--log-group-name', group, '--filter-name', 'errors',
        '--filter-pattern', 'ERROR', '--metric-transformations', json.dumps([
            {'metricNamespace': name, 'metricName': 'Errors', 'metricValue': '1'}]))
    assert invoke(api, name)[1] == 'ok'
    now = datetime.datetime.now(datetime.timezone.utc)
    points = json.loads(cli(endpoint, 'cloudwatch', 'get-metric-statistics', '--namespace', name,
        '--metric-name', 'Errors', '--start-time', (now-datetime.timedelta(minutes=5)).isoformat(),
        '--end-time', (now+datetime.timedelta(minutes=1)).isoformat(), '--period', '60',
        '--statistics', 'Sum'))['Datapoints']
    assert sum(point['Sum'] for point in points) == 1
    process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_NATIVE_LAMBDA_BINARY'))
    after = json.loads(cli(endpoint, 'logs', 'filter-log-events', '--log-group-name', group,
                           '--filter-pattern', 'ERROR'))['events']
    assert len(after) == 2 and before[0]['eventId'] in {value['eventId'] for value in after}
    api.delete_function(FunctionName=name)
    assert 'application-stdout' in cli(endpoint, 'logs', 'tail', group, '--since', '1h')


def test_default_kafka_logs_cli_restart_and_explicit_disable(emulator):
    binary = os.environ.get('AWS_MOCK_MSK_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api, arn = create(endpoint)
    _, info = active(api, arn)
    assert 'LoggingInfo' not in info
    logs = logs_client(endpoint)
    group = '/aws/msk/logged'
    path = files(database, arn)[0]
    native_line = next(line for line in path.read_text(errors='replace').splitlines()
                       if line and 'redpanda' in line.lower())
    deadline = time.monotonic() + 15
    while not logs.describe_log_groups(logGroupNamePrefix=group)['logGroups']:
        assert time.monotonic() < deadline, 'Default broker log group was not created'
        time.sleep(.1)
    wait_message(logs, group, native_line, count=None)
    assert 'redpanda' in cli(endpoint, 'logs', 'tail', group, '--since', '1h').lower()
    with path.open('ab') as output: output.write(b'default-durable-marker\n')
    first = wait_message(logs, group, 'default-durable-marker')
    process.kill(); process.wait(timeout=15)
    emulator(executable=binary); active(api, arn)
    assert wait_message(logs, group, 'default-durable-marker') == first
    assert logs_client(endpoint, account='111122223333').describe_log_groups()['logGroups'] == []
    assert logs_client(endpoint, region='us-west-2').describe_log_groups()['logGroups'] == []
    update(api, arn, LoggingInfo=logging(enabled=False))
    with path.open('ab') as output: output.write(b'explicitly-disabled-marker\n')
    time.sleep(1.5)
    assert not any(value['message'] == 'explicitly-disabled-marker' for value in events(logs, group))
    api.delete_cluster(ClusterArn=arn)
    assert wait_message(logs, group, 'default-durable-marker') == first
