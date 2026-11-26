import datetime
import json
import os
import sqlite3
import time

import pytest

from test_stepfunctions import client, machine, start, finished, history, wait_for_history, ROLE
from test_stepfunctions_branches import workflow


def nested(child, mode='.sync:2', **options):
    return dict(Type='Task', Resource='arn:aws:states:::states:startExecution' + mode,
                Parameters={'StateMachineArn': child, 'Input.$': '$'}, End=True, **options)


def children(api, child):
    return api.list_executions(stateMachineArn=child)['executions']


def test_nested_start_and_sync_response_shapes_history_and_input_types(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    child = machine(api, name='child')['stateMachineArn']
    for mode in ['', '.sync', '.sync:2']:
        parent = machine(api, {'Run': nested(child, mode)}, name='parent-' + (mode.replace('.', '').replace(':', '') or 'async'))['stateMachineArn']
        execution = start(api, parent, {'message': 'hello'})
        response = json.loads(finished(api, execution)['output'])
        child_execution = response['ExecutionArn']
        assert isinstance(response['StartDate'], int) and response['StartDate'] > 1700000000000
        assert json.loads(finished(api, child_execution)['output']) == {'message': 'hello'}
        if not mode:
            assert set(response) == {'ExecutionArn', 'StartDate'}
        else:
            expected = {'message': 'hello'} if mode == '.sync:2' else '{"message":"hello"}'
            assert response['Input'] == response['Output'] == expected
            assert response['Status'] == 'SUCCEEDED' and response['StateMachineArn'] == child
            assert response['InputDetails'] == response['OutputDetails'] == {'Included': True}
            assert isinstance(response['StopDate'], int) and response['StopDate'] >= response['StartDate']
            assert response['RedriveStatus'] == 'NOT_REDRIVABLE'
            event = next(event for event in history(api, execution) if event['type'] == 'TaskSubmitted')
            assert json.loads(event['taskSubmittedEventDetails']['output'])['ExecutionArn'] == child_execution
    for index, value in enumerate([None, False, 8, 'plain', '{"looks":"json"}', [1, 2]]):
        state = dict(nested(child), Parameters={'StateMachineArn': child, 'Input': value})
        parent = machine(api, {'Run': state}, name='input-' + str(index))['stateMachineArn']
        result = json.loads(finished(api, start(api, parent))['output'])
        assert result['Input'] == result['Output'] == value
    state = dict(nested(child), Parameters={'StateMachineArn': child, 'Input.$': 'States.JsonToString($.value)'})
    parent = machine(api, {'Run': state}, name='json-text')['stateMachineArn']
    assert json.loads(finished(api, start(api, parent, {'value': {'decoded': True}}))['output'])['Output'] == {'decoded': True}
    sdk = dict(nested(child, ''), Resource='arn:aws:states:::aws-sdk:sfn:startExecution', Parameters={'StateMachineArn': child, 'Input': '{"sdk":true}'})
    parent = machine(api, {'Run': sdk}, name='sdk')['stateMachineArn']
    result = json.loads(finished(api, start(api, parent))['output'])
    assert isinstance(result['StartDate'], str)
    datetime.datetime.fromisoformat(result['StartDate'])
    assert json.loads(finished(api, result['ExecutionArn'])['output']) == {'sdk': True}


def test_nested_versions_restart_idempotence_and_shared_child_completion(emulator):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint)
    created = machine(api, {'Pause': {'Type': 'Wait', 'Seconds': 2, 'Next': 'Done'}, 'Done': {'Type': 'Pass', 'Result': 'version-one', 'End': True}}, name='child', publish=True)
    child, version = created['stateMachineArn'], created['stateMachineVersionArn']
    alias = api.create_state_machine_alias(name='live', routingConfiguration=[{'stateMachineVersionArn': version, 'weight': 100}])['stateMachineAliasArn']
    state = dict(nested(alias), Parameters={'StateMachineArn': alias, 'Name': 'shared', 'Input': {}})
    parent = machine(api, {'Run': state}, name='parent')['stateMachineArn']
    first = start(api, parent, name='first'); second = start(api, parent, name='second')
    wait_for_history(api, first, 'TaskSubmitted'); wait_for_history(api, second, 'TaskSubmitted')
    assert len(children(api, child)) == 1
    updated = api.update_state_machine(stateMachineArn=child, definition=json.dumps(workflow({'Done': {'Type': 'Pass', 'Result': 'new', 'End': True}})), publish=True)['stateMachineVersionArn']
    api.update_state_machine_alias(stateMachineAliasArn=alias, routingConfiguration=[{'stateMachineVersionArn': updated, 'weight': 100}])
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    for execution in [first, second]:
        result = json.loads(finished(api, execution)['output'])
        assert result['Output'] == 'version-one'
        assert result['StateMachineVersionArn'] == version and result['StateMachineAliasArn'] == alias
    duplicate = start(api, parent, name='duplicate')
    assert finished(api, duplicate, 'FAILED')['error'] == 'StepFunctions.ExecutionAlreadyExistsException'
    with sqlite3.connect(database) as db: assert db.execute('SELECT COUNT(*) FROM stepfunctions_tasks').fetchone()[0] == 0


def test_nested_failures_catch_and_sdk_error_names(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    child = machine(api, {'Fail': {'Type': 'Fail', 'Error': 'ChildFault', 'Cause': 'child explanation'}}, name='child')['stateMachineArn']
    state = nested(child, Catch=[{'ErrorEquals': ['States.TaskFailed'], 'ResultPath': '$.failure', 'Next': 'Caught'}])
    parent = machine(api, {'Run': state, 'Caught': {'Type': 'Succeed'}}, name='parent')['stateMachineArn']
    result = json.loads(finished(api, start(api, parent, {'original': True}))['output'])
    assert result['original'] and result['failure']['Error'] == 'States.TaskFailed'
    cause = json.loads(result['failure']['Cause'])
    assert cause['Error'] == 'ChildFault' and cause['Cause'] == 'child explanation' and cause['Status'] == 'FAILED'
    assert 'Output' not in cause and cause['StateMachineArn'] == child
    for sdk, prefix in [(False, 'StepFunctions'), (True, 'Sfn')]:
        resource = 'arn:aws:states:::' + ('aws-sdk:sfn:startExecution' if sdk else 'states:startExecution')
        state = dict(nested(child, ''), Resource=resource, Parameters={'StateMachineArn': child + '-missing'})
        parent = machine(api, {'Run': state}, name='missing-' + prefix)['stateMachineArn']
        assert finished(api, start(api, parent), 'FAILED')['error'] == prefix + '.StateMachineDoesNotExistException'
    state = dict(nested(child), Parameters={'StateMachineArn': child, 'Name': 42})
    parent = machine(api, {'Run': state}, name='invalid-name')['stateMachineArn']
    assert finished(api, start(api, parent), 'FAILED')['error'] == 'States.Runtime'


@pytest.mark.parametrize('mode', ['task', 'parent', 'stop', 'sibling'])
def test_nested_cancellation_aborts_child_subtree_and_ignores_stale_tick_rows(emulator, mode):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    leaf = machine(api, {'Pause': {'Type': 'Wait', 'Seconds': 60, 'End': True}}, name='leaf')['stateMachineArn']
    child = machine(api, {'Run': nested(leaf)}, name='child')['stateMachineArn']
    state = nested(child, **({'TimeoutSeconds': 1} if mode == 'task' else {}))
    definition = workflow({'Run': state})
    if mode == 'parent': definition['TimeoutSeconds'] = 1
    if mode == 'sibling':
        definition = workflow({'Together': {'Type': 'Parallel', 'Branches': [workflow({'Run': state}), workflow({
            'Pause': {'Type': 'Wait', 'Seconds': 1, 'Next': 'Fail'}, 'Fail': {'Type': 'Fail', 'Error': 'Sibling'}})], 'End': True}})
    parent = api.create_state_machine(name='parent', definition=json.dumps(definition), roleArn=ROLE)['stateMachineArn']
    execution = start(api, parent)
    wait_for_history(api, execution, 'TaskSubmitted')
    child_execution = children(api, child)[0]['executionArn']
    wait_for_history(api, child_execution, 'TaskSubmitted')
    leaf_execution = children(api, leaf)[0]['executionArn']
    if mode == 'stop': api.stop_execution(executionArn=execution)
    expected = {'task': 'FAILED', 'parent': 'TIMED_OUT', 'stop': 'ABORTED', 'sibling': 'FAILED'}[mode]
    finished(api, execution, expected, timeout=5)
    for descendant in [child_execution, leaf_execution]:
        aborted = finished(api, descendant, 'ABORTED')
        assert 'error' not in aborted and 'which was managing this resource was aborted' in aborted['cause']
    time.sleep(.3)
    assert api.describe_execution(executionArn=leaf_execution)['status'] == 'ABORTED'
    with sqlite3.connect(database) as db: assert db.execute('SELECT COUNT(*) FROM stepfunctions_tasks').fetchone()[0] == 0


def test_async_children_continue_after_parent_stop_and_child_timeout_fails_sync_task(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    child = machine(api, {'Pause': {'Type': 'Wait', 'Seconds': 1, 'End': True}}, name='child')['stateMachineArn']
    state = nested(child, '')
    state.pop('End'); state['Next'] = 'Pause'
    parent = machine(api, {'Run': state, 'Pause': {'Type': 'Wait', 'Seconds': 60, 'End': True}}, name='parent')['stateMachineArn']
    execution = start(api, parent)
    wait_for_history(api, execution, 'TaskSucceeded')
    child_execution = children(api, child)[0]['executionArn']
    api.stop_execution(executionArn=execution)
    finished(api, child_execution)
    timed = api.create_state_machine(name='timeout-child', definition=json.dumps(dict(workflow({'Pause': {'Type': 'Wait', 'Seconds': 60, 'End': True}}), TimeoutSeconds=1)), roleArn=ROLE)['stateMachineArn']
    parent = machine(api, {'Run': nested(timed)}, name='timeout-parent')['stateMachineArn']
    result = finished(api, start(api, parent), 'FAILED')
    assert result['error'] == 'States.TaskFailed' and json.loads(result['cause'])['Status'] == 'TIMED_OUT'


def test_nested_start_checkpoint_atomicity_and_cyclic_wait_rejection(emulator):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint)
    child = machine(api, name='child')['stateMachineArn']
    parent = machine(api, {'Run': nested(child)}, name='parent')['stateMachineArn']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_nested_checkpoint BEFORE UPDATE ON stepfunctions_executions BEGIN SELECT RAISE(ABORT,'nested checkpoint rejected'); END")
    execution = start(api, parent)
    log = database.parent / 'server.log'; deadline = time.monotonic() + 5
    while time.monotonic() < deadline and 'nested checkpoint rejected' not in log.read_text(): time.sleep(.05)
    assert 'nested checkpoint rejected' in log.read_text()
    assert children(api, child) == []
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_nested_checkpoint')
    emulator(executable=binary)
    finished(api, execution)
    assert len(children(api, child)) == 1
    self_parent = machine(api, name='self')['stateMachineArn']
    state = dict(nested(self_parent), Parameters={'StateMachineArn': self_parent, 'Name.$': '$$.Execution.Name', 'Input': {}})
    api.update_state_machine(stateMachineArn=self_parent, definition=json.dumps(workflow({'Run': state})))
    execution = start(api, self_parent, name='same')
    result = finished(api, execution, 'FAILED')
    assert result['error'] == 'States.TaskFailed' and 'cyclic wait' in result['cause']
    with sqlite3.connect(database) as db: assert db.execute('SELECT COUNT(*) FROM stepfunctions_tasks').fetchone()[0] == 0


def test_nested_old_task_schema_migration_preserves_running_execution(emulator):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint)
    child = machine(api, name='child')['stateMachineArn']
    parent = machine(api, {'Pause': {'Type': 'Wait', 'Seconds': 1, 'Next': 'Run'}, 'Run': nested(child)}, name='parent')['stateMachineArn']
    execution = start(api, parent, {'migrated': True})
    wait_for_history(api, execution, 'WaitStateEntered')
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('DROP INDEX stepfunctions_tasks_child')
        db.execute('ALTER TABLE stepfunctions_tasks DROP COLUMN child')
    emulator(executable=binary)
    assert json.loads(finished(api, execution)['output'])['Output'] == {'migrated': True}
    with sqlite3.connect(database) as db:
        assert 'child' in [row[1] for row in db.execute('PRAGMA table_info(stepfunctions_tasks)')]
        assert db.execute('SELECT COUNT(*) FROM stepfunctions_tasks').fetchone()[0] == 0


def test_nested_map_parallel_wakeups_preserve_order_across_restart(emulator):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint)
    child = machine(api, {'Pause': {'Type': 'Wait', 'SecondsPath': '$.delay', 'Next': 'Done'},
        'Done': {'Type': 'Pass', 'OutputPath': '$.value', 'End': True}}, name='child')['stateMachineArn']
    mapping = workflow({'Each': {'Type': 'Map', 'ItemsPath': '$.items', 'MaxConcurrency': 2,
        'ItemProcessor': workflow({'Run': dict(nested(child), OutputPath='$.Output')}), 'End': True}})
    parent = machine(api, {'Together': {'Type': 'Parallel', 'Branches': [mapping, workflow({
        'Pause': {'Type': 'Wait', 'Seconds': 1, 'Next': 'Done'},
        'Done': {'Type': 'Pass', 'Result': 'other branch', 'End': True}})], 'End': True}}, name='parent')['stateMachineArn']
    execution = start(api, parent, {'items': [{'delay': 2, 'value': 'slow'}, {'delay': 1, 'value': 'fast'}, {'delay': 0, 'value': 'last'}]})
    wait_for_history(api, execution, 'TaskSubmitted')
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert json.loads(finished(api, execution, timeout=8)['output']) == [['slow', 'fast', 'last'], 'other branch']
    assert len(children(api, child)) == 3
    with sqlite3.connect(database) as db: assert db.execute('SELECT COUNT(*) FROM stepfunctions_tasks').fetchone()[0] == 0


def test_nested_task_write_failure_rolls_back_child_and_retry_uses_new_names(emulator):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint)
    child = machine(api, {'Fail': {'Type': 'Fail', 'Error': 'ChildFault'}}, name='child')['stateMachineArn']
    parent = machine(api, {'Run': nested(child, Retry=[{'ErrorEquals': ['States.TaskFailed'], 'MaxAttempts': 1, 'IntervalSeconds': 1}])}, name='parent')['stateMachineArn']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_nested_task BEFORE INSERT ON stepfunctions_tasks BEGIN SELECT RAISE(ABORT,'nested task rejected'); END")
    execution = start(api, parent)
    log = database.parent / 'server.log'; deadline = time.monotonic() + 5
    while time.monotonic() < deadline and 'nested task rejected' not in log.read_text(): time.sleep(.05)
    assert 'nested task rejected' in log.read_text()
    assert children(api, child) == []
    assert [event['type'] for event in history(api, execution)] == ['ExecutionStarted']
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_nested_task')
    emulator(executable=binary)
    assert finished(api, execution, 'FAILED')['error'] == 'States.TaskFailed'
    executions = children(api, child)
    assert len(executions) == 2 and len({item['name'] for item in executions}) == 2
    assert all(item['status'] == 'FAILED' for item in executions)


def test_nested_scope_rejection_and_shared_child_cancellation(emulator):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    child = machine(api, {'Pause': {'Type': 'Wait', 'Seconds': 60, 'End': True}}, name='child')['stateMachineArn']
    for index, target in enumerate([child.replace('us-east-1', 'us-west-2'), child.replace('000000000000', '123456789012')]):
        parent = machine(api, {'Run': nested(target)}, name='scope-' + str(index))['stateMachineArn']
        result = finished(api, start(api, parent), 'FAILED')
        assert result['error'] == 'StepFunctions.InvalidArnException'
    assert children(api, child) == []
    state = dict(nested(child), Parameters={'StateMachineArn': child, 'Name': 'shared', 'Input': {}})
    parent = machine(api, {'Run': state}, name='parent')['stateMachineArn']
    first, second = start(api, parent, name='first'), start(api, parent, name='second')
    wait_for_history(api, first, 'TaskSubmitted'); wait_for_history(api, second, 'TaskSubmitted')
    api.stop_execution(executionArn=first)
    finished(api, first, 'ABORTED')
    result = finished(api, second, 'FAILED')
    assert result['error'] == 'States.TaskFailed' and json.loads(result['cause'])['Status'] == 'ABORTED'
    assert len(children(api, child)) == 1
    with sqlite3.connect(database) as db: assert db.execute('SELECT COUNT(*) FROM stepfunctions_tasks').fetchone()[0] == 0
