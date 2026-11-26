import json
import os
import sqlite3
import time

import pytest

from test_lambda_runtime import client as functions, create
from test_stepfunctions import client, machine, start, finished, history
from test_stepfunctions_nested import nested, children
from test_stepfunctions_branches_lambda import task
from test_sns import client as service, queue, messages

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires Docker and the official Lambda runtime')


def test_nested_child_lambda_response_survives_restart_without_lambda(emulator, name):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    process, endpoint, database = emulator()
    api, fn, sqs = client(endpoint), functions(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'nested-invocations')
    source = '''import boto3
def handler(event,context):
 sqs=boto3.client('sqs')
 url=sqs.get_queue_url(QueueName='nested-invocations')['QueueUrl']
 sqs.send_message(QueueUrl=url,MessageBody=str(event['value']))
 return {'value':event['value']*2}
'''
    function = create(fn, name, source)['FunctionArn']
    fn.update_function_configuration(FunctionName=function, Timeout=20)
    child = machine(api, {'Invoke': task(function)}, name='child')['stateMachineArn']
    parent = machine(api, {'Run': dict(nested(child), OutputPath='$.Output')}, name='parent')['stateMachineArn']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_child_completion BEFORE UPDATE ON stepfunctions_executions WHEN NEW.status='SUCCEEDED' BEGIN SELECT RAISE(ABORT,'child completion rejected'); END")
    execution = start(api, parent, {'value': 9})
    log = database.parent / 'server.log'; deadline = time.monotonic() + 60
    while time.monotonic() < deadline and 'child completion rejected' not in log.read_text(): time.sleep(.1)
    assert 'child completion rejected' in log.read_text(), log.read_text()
    assert [message['Body'] for message in messages(sqs, url, wait=5)] == ['9']
    with sqlite3.connect(database) as db:
        rows = db.execute('SELECT child,outcome FROM stepfunctions_tasks').fetchall()
    assert len(rows) == 2
    assert sum(child is not None for child, _ in rows) == 1
    assert sum(outcome is not None for _, outcome in rows) == 1
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_child_completion')
    process, _, _ = emulator(executable=binary)
    assert json.loads(finished(api, execution, timeout=15)['output']) == {'value': 18}
    assert len(children(api, child)) == 1
    assert [event['type'] for event in history(api, execution)].count('TaskSubmitted') == 1
    with sqlite3.connect(database) as db: assert db.execute('SELECT COUNT(*) FROM stepfunctions_tasks').fetchone()[0] == 0
    process.kill(); process.wait(timeout=15); emulator()
    assert messages(sqs, url, wait=1) == []
    fn.delete_function(FunctionName=function)
