import datetime
import json
import os
import sqlite3
import time

from test_stepfunctions import client, machine, start, finished, history, ROLE
from test_stepfunctions_express import sync, stored


def task(child, **options):
    return dict(Type='Task', Resource='arn:aws:states:::aws-sdk:sfn:startSyncExecution',
        Parameters={'StateMachineArn': child, 'Input.$': '$'}, End=True, **options)


def launch(emulator):
    process, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    return process, client(endpoint), database


def children(database, child):
    with sqlite3.connect(database) as db:
        return [row[0] for row in db.execute('SELECT arn FROM stepfunctions_executions WHERE machine=? ORDER BY created,arn', (child,))]


def test_sdk_sync_child_envelope_strings_timestamps_and_failure_status(emulator):
    _, api, _ = launch(emulator)
    created = machine(api, name='child', type='EXPRESS', publish=True)
    child, version = created['stateMachineArn'], created['stateMachineVersionArn']
    alias = api.create_state_machine_alias(name='live', routingConfiguration=[{'stateMachineVersionArn': version, 'weight': 100}])['stateMachineAliasArn']
    for index, selected in enumerate([child, version, alias]):
        parent = machine(api, {'Run': task(selected)}, name='parent-' + str(index))['stateMachineArn']
        execution = start(api, parent, {'value': index})
        result = json.loads(finished(api, execution)['output'])
        assert result['Status'] == 'SUCCEEDED' and result['StateMachineArn'] == selected
        assert json.loads(result['Input']) == json.loads(result['Output']) == {'value': index}
        assert result['InputDetails'] == result['OutputDetails'] == {'Included': True}
        assert datetime.datetime.fromisoformat(result['StopDate']) >= datetime.datetime.fromisoformat(result['StartDate'])
        assert 'StateMachineVersionArn' not in result and 'StateMachineAliasArn' not in result
        kinds = [event['type'] for event in history(api, execution)]
        assert kinds == ['ExecutionStarted', 'TaskStateEntered', 'TaskScheduled', 'TaskStarted', 'TaskSucceeded', 'TaskStateExited', 'ExecutionSucceeded']
    failed_child = machine(api, {'Fail': {'Type': 'Fail', 'Error': 'Declined', 'Cause': 'the request was declined'}}, name='failed', type='EXPRESS')['stateMachineArn']
    parent = machine(api, {'Run': task(failed_child)}, name='failure-parent')['stateMachineArn']
    execution = start(api, parent)
    result = json.loads(finished(api, execution)['output'])
    assert result['Status'] == 'FAILED' and result['Error'] == 'Declined' and result['Cause'] == 'the request was declined'
    assert 'Output' not in result and result['OutputDetails'] == {'Included': True}
    assert not any(event['type'] == 'TaskFailed' for event in history(api, execution))


def test_sdk_sync_input_metadata_and_request_errors(emulator):
    _, api, database = launch(emulator)
    child = machine(api, name='child', type='EXPRESS')['stateMachineArn']
    for index, (value, expected) in enumerate([(None, {}), ({'obj': True}, {'obj': True}), ('null', None), ('false', False), ('"hello"', 'hello'), ('[1,2]', [1,2])]):
        state = task(child); state['Parameters'] = {'StateMachineArn': child, 'Input': value}
        parent = machine(api, {'Run': state}, name='input-' + str(index))['stateMachineArn']
        assert json.loads(json.loads(finished(api, start(api, parent))['output'])['Output']) == expected
    state = task(child); state['Parameters'].update(IncludedData='METADATA_ONLY', TraceHeader='Root=local')
    parent = machine(api, {'Run': state}, name='metadata')['stateMachineArn']
    result = json.loads(finished(api, start(api, parent, {'secret': True}))['output'])
    assert not {'Input', 'Output', 'InputDetails', 'OutputDetails', 'Error', 'Cause'} & result.keys()
    assert result['TraceHeader'] == 'Root=local'
    standard = machine(api, name='standard')['stateMachineArn']
    for index, (parameters, error) in enumerate([
        ({}, 'InvalidArnException'),
        ({'StateMachineArn': standard}, 'StateMachineTypeNotSupportedException'),
        ({'StateMachineArn': child, 'Input': '{'}, 'InvalidExecutionInputException'),
        ({'StateMachineArn': child, 'IncludedData': 'bad'}, 'ValidationException'),
        ({'StateMachineArn': child.replace('us-east-1', 'us-west-2')}, 'InvalidArnException'),
    ]):
        state = task(child); state['Parameters'] = parameters
        parent = machine(api, {'Run': state}, name='bad-' + str(index))['stateMachineArn']
        assert finished(api, start(api, parent), 'FAILED')['error'] == 'Sfn.' + error
    assert children(database, standard) == []


def test_sdk_sync_repeated_names_pinned_alias_and_restart(emulator):
    process, api, database = launch(emulator)
    created = machine(api, {'Wait': {'Type': 'Wait', 'Seconds': 2, 'Next': 'Done'}, 'Done': {'Type': 'Pass', 'Result': 'original', 'End': True}}, name='child', type='EXPRESS', publish=True)
    child, version = created['stateMachineArn'], created['stateMachineVersionArn']
    alias = api.create_state_machine_alias(name='live', routingConfiguration=[{'stateMachineVersionArn': version, 'weight': 100}])['stateMachineAliasArn']
    state = task(alias); state['Parameters']['Name'] = 'repeated'
    parent = machine(api, {'Run': state})['stateMachineArn']
    executions = [start(api, parent) for _ in range(2)]
    deadline = time.monotonic()+5
    while len(children(database, child)) < 2 and time.monotonic() < deadline: time.sleep(.05)
    assert len(children(database, child)) == 2
    newer = api.update_state_machine(stateMachineArn=child, definition=json.dumps({'StartAt': 'Done', 'States': {'Done': {'Type': 'Pass', 'Result': 'new', 'End': True}}}), publish=True)['stateMachineVersionArn']
    api.update_state_machine_alias(stateMachineAliasArn=alias, routingConfiguration=[{'stateMachineVersionArn': newer, 'weight': 100}])
    process.kill(); process.wait(timeout=10); emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    for execution in executions:
        result = json.loads(finished(api, execution)['output'])
        assert result['StateMachineArn'] == alias and json.loads(result['Output']) == 'original'
    result = json.loads(finished(api, start(api, parent))['output'])
    assert json.loads(result['Output']) == 'new'
    assert len(children(database, child)) == 3


def test_sdk_sync_child_timeout_is_a_result_and_parent_cancellation_leaves_child_running(emulator):
    _, api, database = launch(emulator)
    definition = {'StartAt': 'Wait', 'TimeoutSeconds': 1, 'States': {'Wait': {'Type': 'Wait', 'Seconds': 10, 'End': True}}}
    child = api.create_state_machine(name='timeout', type='EXPRESS', roleArn=ROLE, definition=json.dumps(definition))['stateMachineArn']
    parent = machine(api, {'Run': task(child)})['stateMachineArn']
    result = json.loads(finished(api, start(api, parent))['output'])
    assert result['Status'] == 'TIMED_OUT' and result['Error'] == 'States.Timeout'
    slow = machine(api, {'Wait': {'Type': 'Wait', 'Seconds': 2, 'End': True}}, name='slow', type='EXPRESS')['stateMachineArn']
    for index, stop in enumerate([False, True]):
        state = task(slow, TimeoutSeconds=1 if not stop else 10)
        parent = machine(api, {'Run': state}, name='cancel-' + str(index))['stateMachineArn']
        execution = start(api, parent)
        deadline = time.monotonic()+5
        while len(children(database, slow)) <= index and time.monotonic() < deadline: time.sleep(.05)
        child_execution = children(database, slow)[index]
        if stop:
            api.stop_execution(executionArn=execution)
            finished(api, execution, 'ABORTED')
        else:
            assert finished(api, execution, 'FAILED')['error'] == 'States.Timeout'
        assert stored(database, child_execution)['status'] == 'SUCCEEDED'


def test_sdk_sync_works_inside_express_map_and_atomic_restart(emulator):
    process, api, database = launch(emulator)
    child = machine(api, name='child', type='EXPRESS')['stateMachineArn']
    parent = machine(api, {'Each': {'Type': 'Map', 'End': True, 'ItemProcessor': {'StartAt': 'Run', 'States': {'Run': task(child)}}}}, type='EXPRESS')['stateMachineArn']
    result = sync(api, parent, [1,2,3])
    assert [json.loads(value['Output']) for value in json.loads(result['output'])] == [1,2,3]
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_parent_checkpoint BEFORE UPDATE ON stepfunctions_executions WHEN NEW.machine='" + parent + "' BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    execution = start(api, parent, [4])
    time.sleep(.3)
    assert len(children(database, child)) == 3
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_parent_checkpoint')
    emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    result = stored(database, execution)
    assert result['status'] == 'SUCCEEDED'
    assert json.loads(json.loads(result['output'])[0]['Output']) == 4
    assert len(children(database, child)) == 4


def test_standard_ancestor_cancellation_keeps_express_descendants(emulator):
    from test_stepfunctions_nested import nested
    _, api, database = launch(emulator)
    child = machine(api, {'Wait': {'Type': 'Wait', 'Seconds': 2, 'End': True}}, name='leaf', type='EXPRESS')['stateMachineArn']
    middle = machine(api, {'Run': task(child)}, name='express')['stateMachineArn']
    parent = machine(api, {'Run': nested(middle)}, name='parent')['stateMachineArn']
    execution = start(api, parent)
    deadline = time.monotonic()+5
    while not children(database, child) and time.monotonic()<deadline: time.sleep(.05)
    express_execution = children(database, child)[0]
    middle_execution = children(database, middle)[0]
    api.stop_execution(executionArn=execution)
    finished(api, execution, 'ABORTED'); finished(api, middle_execution, 'ABORTED')
    assert stored(database, express_execution)['status'] == 'SUCCEEDED'


def test_sdk_sync_parallel_waits_overlap_and_do_not_cancel_siblings_on_child_failure(emulator):
    _, api, _ = launch(emulator)
    slow = machine(api, {'Wait': {'Type': 'Wait', 'Seconds': 1, 'End': True}}, name='slow', type='EXPRESS')['stateMachineArn']
    fail = machine(api, {'Fail': {'Type': 'Fail', 'Error': 'Rejected'}}, name='fail', type='EXPRESS')['stateMachineArn']
    branches = [{'StartAt': 'Run', 'States': {'Run': task(child)}} for child in [slow, fail, slow]]
    parent = machine(api, {'Together': {'Type': 'Parallel', 'Branches': branches, 'End': True}})['stateMachineArn']
    before = time.monotonic()
    result = json.loads(finished(api, start(api, parent, {'value': 1}))['output'])
    assert time.monotonic()-before < 2
    assert [item['Status'] for item in result] == ['SUCCEEDED', 'FAILED', 'SUCCEEDED']
    assert result[1]['Error'] == 'Rejected'
    assert json.loads(result[0]['Output']) == json.loads(result[2]['Output']) == {'value': 1}
