import json
import os
import sqlite3
import time

import pytest

from test_lambda_runtime import client as functions, create, invoke
from test_stepfunctions import client, machine, start, finished, history, wait_for_history
from test_stepfunctions_branches import workflow
from test_sns import client as service, queue, messages

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires Docker and the official Lambda runtime')


def task(function, **options):
    return dict(Type='Task', Resource='arn:aws:states:::lambda:invoke', Parameters={'FunctionName': function, 'Payload.$': '$'}, OutputPath='$.Payload', End=True, **options)


def test_nested_lambda_results_checkpoint_restart_without_lambda_module(emulator, name):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    process, endpoint, database = emulator()
    api, fn, sqs = client(endpoint), functions(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'branch-invocations')
    source = '''import boto3
def handler(event,context):
 sqs=boto3.client('sqs')
 url=sqs.get_queue_url(QueueName='branch-invocations')['QueueUrl']
 sqs.send_message(QueueUrl=url,MessageBody=str(event['value']))
 return {'value':event['value']*2}
'''
    first = create(fn, name + '-first', source)['FunctionArn']
    second = create(fn, name + '-second', source)['FunctionArn']
    for function in [first, second]: fn.update_function_configuration(FunctionName=function, Timeout=20)
    mapped = workflow({'Each': {'Type': 'Map', 'ItemsPath': '$.items', 'MaxConcurrency': 2,
        'ItemSelector': {'value.$': '$$.Map.Item.Value'}, 'ItemProcessor': workflow({'Invoke': task(first)}), 'End': True}})
    other = workflow({'Invoke': dict(task(second), Parameters={'FunctionName': second, 'Payload': {'value': 9}})})
    arn = machine(api, {'Together': {'Type': 'Parallel', 'Branches': [mapped, other], 'End': True}})['stateMachineArn']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_complete BEFORE UPDATE ON stepfunctions_executions WHEN NEW.status='SUCCEEDED' BEGIN SELECT RAISE(ABORT,'branch completion rejected'); END")
    execution = start(api, arn, {'items': [1, 2, 3]})
    log = database.parent / 'server.log'
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline and 'branch completion rejected' not in log.read_text(): time.sleep(.1)
    assert 'branch completion rejected' in log.read_text(), log.read_text()
    assert sorted(message['Body'] for message in messages(sqs, url, count=4, wait=5)) == ['1', '2', '3', '9']
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_complete')
    process, _, _ = emulator(executable=binary)
    assert json.loads(finished(api, execution, timeout=15)['output']) == [[{'value': 2}, {'value': 4}, {'value': 6}], {'value': 18}]
    with sqlite3.connect(database) as db: assert db.execute('SELECT COUNT(*) FROM stepfunctions_tasks').fetchone()[0] == 0
    process.kill(); process.wait(timeout=15); emulator()
    assert messages(sqs, url, wait=1) == []
    for function in [first, second]: fn.delete_function(FunctionName=function)


def test_caught_parallel_failure_cancels_only_its_pending_lambda_tasks(emulator, name):
    _, endpoint, database = emulator()
    api, fn = client(endpoint), functions(endpoint)
    slow = create(fn, name + '-slow', 'import time\ndef handler(event,context):\n time.sleep(event.get("sleep",0))\n return {"late":True}\n')['FunctionArn']
    other = create(fn, name + '-other', 'import time\ndef handler(event,context):\n time.sleep(event.get("sleep",0))\n return {"survived":True}\n')['FunctionArn']
    for function in [slow, other]:
        fn.update_function_configuration(FunctionName=function, Timeout=10)
        invoke(fn, function)
    slow_branch = workflow({'Slow': dict(task(slow), Parameters={'FunctionName': slow, 'Payload': {'sleep': 3}})})
    fail_branch = workflow({'Pause': {'Type': 'Wait', 'Seconds': 1, 'Next': 'Fail'}, 'Fail': {'Type': 'Fail', 'Error': 'CancelInner'}})
    caught = workflow({'Inner': {'Type': 'Parallel', 'Branches': [slow_branch, fail_branch],
        'Catch': [{'ErrorEquals': ['CancelInner'], 'Next': 'Handled'}], 'End': True},
        'Handled': {'Type': 'Pass', 'Result': 'caught', 'End': True}})
    surviving = workflow({'Other': dict(task(other), Parameters={'FunctionName': other, 'Payload': {'sleep': 2}})})
    arn = machine(api, {'Outer': {'Type': 'Parallel', 'Branches': [caught, surviving], 'End': True}})['stateMachineArn']
    execution = start(api, arn)
    assert json.loads(finished(api, execution, timeout=10)['output']) == ['caught', {'survived': True}]
    time.sleep(2)
    assert len([event for event in history(api, execution) if event['type'] == 'TaskSucceeded']) == 1
    with sqlite3.connect(database) as db: assert db.execute('SELECT COUNT(*) FROM stepfunctions_tasks').fetchone()[0] == 0
    for function in [slow, other]: fn.delete_function(FunctionName=function)
