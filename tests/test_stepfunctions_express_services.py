import json
import os
import sqlite3
import time

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ReadTimeoutError

from test_stepfunctions import client, machine, start, finished
from test_stepfunctions_express import sync, stored
from test_sns import client as service, queue, messages


def test_sync_client_disconnect_does_not_duplicate_queue_effect(emulator):
    _, endpoint, database = emulator()
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'express-output')
    states = {'Wait': {'Type': 'Wait', 'Seconds': 1, 'Next': 'Send'},
        'Send': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage', 'Parameters': {'QueueUrl': url, 'MessageBody': 'once'}, 'End': True}}
    arn = machine(api, states, type='EXPRESS')['stateMachineArn']
    short = boto3.client('stepfunctions', endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='test', aws_secret_access_key='test',
        config=Config(read_timeout=.2, retries={'max_attempts': 0}, inject_host_prefix=False))
    with pytest.raises(ReadTimeoutError): sync(short, arn, name='disconnect')
    received = messages(sqs, url, wait=5)
    assert len(received) == 1 and received[0]['Body'] == 'once'
    with sqlite3.connect(database) as db:
        rows = db.execute("SELECT arn FROM stepfunctions_executions WHERE name='disconnect'").fetchall()
    assert len(rows) == 1 and stored(database, rows[0][0])['status'] == 'SUCCEEDED'
    assert messages(sqs, url, wait=1) == []


def test_async_service_effect_and_checkpoint_rollback_then_module_restart(emulator):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    process, endpoint, database = emulator()
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'express-atomic')
    arn = machine(api, {'Send': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage', 'Parameters': {'QueueUrl': url, 'MessageBody': 'once'}, 'End': True}}, type='EXPRESS')['stateMachineArn']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_express_checkpoint BEFORE UPDATE ON stepfunctions_executions BEGIN SELECT RAISE(ABORT,'injected checkpoint failure'); END")
    execution = start(api, arn)
    time.sleep(.3)
    assert messages(sqs, url, wait=1) == []
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_express_checkpoint')
    process, _, _ = emulator(executable=binary)
    time.sleep(.3)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT status FROM stepfunctions_executions WHERE arn=?', (execution,)).fetchone()[0] == 'RUNNING'
    process.kill(); process.wait(timeout=10); emulator()
    assert stored(database, execution)['status'] == 'SUCCEEDED'
    received = messages(sqs, url, wait=5)
    assert len(received) == 1 and received[0]['Body'] == 'once'
    assert messages(sqs, url, wait=1) == []


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires official Lambda runtime and Docker')
def test_sync_real_lambda_direct_optimized_sdk_retry_and_error(emulator, name):
    from test_lambda_runtime import client as functions, create
    _, endpoint, database = emulator()
    api, fn = client(endpoint), functions(endpoint)
    source = 'counter=0\ndef handler(event,context):\n global counter\n counter+=1\n if event.get("fail") or event.get("retry") and counter==1: raise ValueError("try again")\n return {"value":event,"attempt":counter}\n'
    function = create(fn, name, source, Publish=True)['FunctionArn']
    alias = fn.create_alias(FunctionName=name, Name='live', FunctionVersion='1')['AliasArn']
    for index, resource in enumerate([alias, 'arn:aws:states:::lambda:invoke', 'arn:aws:states:::aws-sdk:lambda:invoke']):
        state = {'Type': 'Task', 'Resource': resource, 'End': True, 'Retry': [{'ErrorEquals': ['ValueError'], 'IntervalSeconds': 1, 'MaxAttempts': 1}]}
        if index: state['Parameters'] = {'FunctionName': alias, 'Payload.$': '$'}
        arn = machine(api, {'Invoke': state}, name='invoke-' + str(index), type='EXPRESS')['stateMachineArn']
        result = sync(api, arn, {'retry': index == 0})
        assert result['status'] == 'SUCCEEDED'
        output = json.loads(result['output'])
        if index: output = output['Payload']
        assert output['value'] == {'retry': index == 0}
        if index == 0: assert output['attempt'] == 2
    failed = sync(api, arn, {'fail': True})
    assert failed['status'] == 'FAILED' and failed['error'] == 'ValueError'
    assert failed['ResponseMetadata']['HTTPStatusCode'] == 200 and 'output' not in failed
    parent = machine(api, {'Run': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sfn:startSyncExecution',
        'Parameters': {'StateMachineArn': arn, 'Input': {'nested': True}}, 'End': True}}, name='sdk-parent')['stateMachineArn']
    result = json.loads(finished(api, start(api, parent), timeout=30)['output'])
    assert result['Status'] == 'SUCCEEDED'
    assert json.loads(result['Output'])['Payload']['value'] == {'nested': True}
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT count(*) FROM stepfunctions_history h JOIN stepfunctions_executions e ON e.arn=h.execution WHERE json_extract(e.snapshot,'$.type')='EXPRESS'").fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM stepfunctions_tasks').fetchone()[0] == 0
    fn.delete_function(FunctionName=name)
