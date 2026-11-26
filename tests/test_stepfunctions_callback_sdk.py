import json
import os
import sqlite3
import time

import pytest

from test_stepfunctions import client, machine, start, finished, history, wait_for_history
from test_stepfunctions_nested import nested, children


def reply(action='sendTaskSuccess', **parameters):
    return {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sfn:' + action,
            'Parameters': {'TaskToken.$': '$.token', **parameters}, 'End': True}


def parent(api, child, name='parent', **options):
    state = dict(nested(child, '.waitForTaskToken', **options), Parameters={
        'StateMachineArn': child, 'Input': {'token.$': '$$.Task.Token', 'value.$': '$'}})
    return machine(api, {'Run': state}, name=name)['stateMachineArn']


def test_sdk_child_heartbeat_and_success_complete_callback_parent(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    heartbeat = reply('sendTaskHeartbeat')
    heartbeat.pop('End'); heartbeat.update(Next='Pause', ResultPath=None)
    child = machine(api, {'Heartbeat': heartbeat, 'Pause': {'Type': 'Wait', 'Seconds': 1, 'Next': 'Reply'},
        'Reply': reply(**{'Output.$': 'States.JsonToString($.value)'})}, name='worker')['stateMachineArn']
    arn = parent(api, child, HeartbeatSeconds=2, TimeoutSeconds=5)
    execution = start(api, arn, {'answer': 42})
    assert json.loads(finished(api, execution)['output']) == {'answer': 42}
    worker = children(api, child)[0]['executionArn']
    assert json.loads(finished(api, worker)['output']) == {}
    scheduled = [e['taskScheduledEventDetails'] for e in history(api, worker) if e['type'] == 'TaskScheduled']
    assert [e['resource'] for e in scheduled] == ['sendTaskHeartbeat', 'sendTaskSuccess']
    assert all(e['resourceType'] == 'aws-sdk:sfn' for e in scheduled)


def test_sdk_callback_output_encoding_and_error_names(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    for index, (parameters, expected) in enumerate([({}, {}), ({'Output': None}, {}), ({'Output': {'value': 1}}, {'value': 1}),
                                                   ({'Output': 'false'}, False), ({'Output': '"text"'}, 'text'), ({'Output': '[1,2]'}, [1, 2])]):
        child = machine(api, {'Reply': reply(**parameters)}, name='worker-' + str(index))['stateMachineArn']
        arn = parent(api, child, name='parent-' + str(index))
        assert json.loads(finished(api, start(api, arn))['output']) == expected
    for operation in ['sendTaskSuccess', 'sendTaskFailure', 'sendTaskHeartbeat']:
        state = reply(operation)
        state['Parameters'] = {'TaskToken': 'unknown'}
        child = machine(api, {'Reply': state}, name=operation)['stateMachineArn']
        assert finished(api, start(api, child), 'FAILED')['error'] == 'Sfn.InvalidTokenException'
    child = machine(api, {'Reply': reply(Output='not-json')}, name='invalid-output')['stateMachineArn']
    arn = parent(api, child, name='invalid-parent')
    execution = start(api, arn)
    wait_for_history(api, execution, 'TaskSubmitted')
    worker = children(api, child)[0]['executionArn']
    assert finished(api, worker, 'FAILED')['error'] == 'Sfn.InvalidOutputException'
    assert api.describe_execution(executionArn=execution)['status'] == 'RUNNING'
    token = json.loads(api.describe_execution(executionArn=worker)['input'])['token']
    api.send_task_success(taskToken=token, output='true')
    assert json.loads(finished(api, execution)['output']) is True


def test_sdk_child_failure_and_closed_token_errors(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    child = machine(api, {'Reply': reply('sendTaskFailure', Error='WorkerFailure', Cause='worker explanation')}, name='worker')['stateMachineArn']
    arn = parent(api, child)
    result = finished(api, start(api, arn), 'FAILED')
    assert result['error'] == 'WorkerFailure' and result['cause'] == 'worker explanation'
    worker = children(api, child)[0]['executionArn']
    assert json.loads(finished(api, worker)['output']) == {}
    token = json.loads(api.describe_execution(executionArn=worker)['input'])['token']
    for operation in ['sendTaskSuccess', 'sendTaskFailure', 'sendTaskHeartbeat']:
        state = reply(operation)
        state['Parameters'] = {'TaskToken': token}
        worker = machine(api, {'Reply': state}, name=operation)['stateMachineArn']
        assert finished(api, start(api, worker), 'FAILED')['error'] == 'Sfn.TaskTimedOutException'


def test_sdk_callback_scope_errors_do_not_consume_reply(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    child = machine(api, {'Pause': {'Type': 'Wait', 'Seconds': 60, 'End': True}}, name='worker')['stateMachineArn']
    arn = parent(api, child)
    execution = start(api, arn)
    wait_for_history(api, execution, 'TaskSubmitted')
    worker = children(api, child)[0]['executionArn']
    token = json.loads(api.describe_execution(executionArn=worker)['input'])['token']
    for account, region, expected in [('123456789012', 'us-east-1', 'AccessDeniedException'), ('000000000000', 'us-west-2', 'InvalidTokenException')]:
        other = client(endpoint, account=account, region=region)
        state = reply(TaskToken=token, Output='true'); state['Parameters'].pop('TaskToken.$')
        worker = other.create_state_machine(name='foreign-worker', roleArn=f'arn:aws:iam::{account}:role/worker',
            definition=json.dumps({'StartAt': 'Reply', 'States': {'Reply': state}}))['stateMachineArn']
        assert finished(other, start(other, worker), 'FAILED')['error'] == 'Sfn.' + expected
    api.send_task_success(taskToken=token, output='"owner"')
    assert json.loads(finished(api, execution)['output']) == 'owner'


def test_sdk_callback_reply_rolls_back_if_child_checkpoint_fails(emulator):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint)
    child = machine(api, {'Reply': reply(**{'Output.$': 'States.JsonToString($.value)'})}, name='worker')['stateMachineArn']
    arn = parent(api, child)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_sdk_callback_checkpoint BEFORE UPDATE ON stepfunctions_executions WHEN NEW.machine='" + child + "' BEGIN SELECT RAISE(ABORT,'sdk callback checkpoint rejected'); END")
    execution = start(api, arn, {'saved': True})
    wait_for_history(api, execution, 'TaskSubmitted')
    log = database.parent / 'server.log'; deadline = time.monotonic() + 5
    while time.monotonic() < deadline and 'sdk callback checkpoint rejected' not in log.read_text(): time.sleep(.05)
    assert 'sdk callback checkpoint rejected' in log.read_text()
    assert api.describe_execution(executionArn=execution)['status'] == 'RUNNING'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT outcome FROM stepfunctions_tasks WHERE execution=?', (execution,)).fetchone() == (None,)
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_sdk_callback_checkpoint')
    emulator(executable=binary)
    assert json.loads(finished(api, execution)['output']) == {'saved': True}
    worker = children(api, child)[0]['executionArn']
    assert json.loads(finished(api, worker)['output']) == {}
    assert [e['type'] for e in history(api, worker)].count('TaskSucceeded') == 1
