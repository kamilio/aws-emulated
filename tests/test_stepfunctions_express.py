import concurrent.futures
import json
import os
import sqlite3
import time
import uuid

import pytest
from botocore.exceptions import ClientError

from test_stepfunctions import client, machine, start, finished, history, ROLE


def launch(emulator):
    process, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    return process, client(endpoint), database


def sync(api, arn, value=None, **kwargs):
    return api.start_sync_execution(stateMachineArn=arn, input=json.dumps(value), **kwargs)


def stored(database, arn, timeout=10):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with sqlite3.connect(database) as db:
            raw = db.execute('SELECT document FROM stepfunctions_executions WHERE arn=?', (arn,)).fetchone()
        if raw:
            result = json.loads(raw[0])
            if result['status'] != 'RUNNING': return result
        time.sleep(.05)
    raise AssertionError(raw)


def test_sync_results_failure_metadata_names_and_standard_type(emulator):
    _, api, database = launch(emulator)
    arn = machine(api, type='EXPRESS')['stateMachineArn']
    results = [sync(api, arn, value, name='reused') for value in [None, False, 7, 'hello', [1, 2], {'x': 3}]]
    assert len({result['executionArn'] for result in results}) == 6
    for value, result in zip([None, False, 7, 'hello', [1, 2], {'x': 3}], results):
        assert result['status'] == 'SUCCEEDED' and result['ResponseMetadata']['HTTPStatusCode'] == 200
        assert result['stateMachineArn'] == arn and result['name'] == 'reused'
        assert json.loads(result['input']) == value == json.loads(result['output'])
        assert result['inputDetails'] == result['outputDetails'] == {'included': True}
        assert result['stopDate'] >= result['startDate']
        assert result['executionArn'].startswith('arn:aws:states:us-east-1:000000000000:express:workflow:reused:')
        uuid.UUID(result['executionArn'].rsplit(':', 1)[1])
    failed = machine(api, {'Fail': {'Type': 'Fail', 'Error': 'PaymentDeclined', 'Cause': 'local test'}}, name='failure', type='EXPRESS')['stateMachineArn']
    result = sync(api, failed, {})
    assert result['status'] == 'FAILED' and result['ResponseMetadata']['HTTPStatusCode'] == 200
    assert result['error'] == 'PaymentDeclined' and result['cause'] == 'local test'
    assert 'output' not in result and result['outputDetails']['included']
    for target in [arn, failed]:
        result = sync(api, target, {'secret': 'value'}, includedData='METADATA_ONLY', traceHeader='Root=local')
        assert not {'input', 'output', 'inputDetails', 'outputDetails', 'error', 'cause'} & result.keys()
        assert result['traceHeader'] == 'Root=local'
    with pytest.raises(ClientError, match='ValidationException'): sync(api, arn, includedData='WRONG')
    with pytest.raises(ClientError, match='InvalidExecutionInput'): api.start_sync_execution(stateMachineArn=arn, input='{')
    standard = machine(api, name='standard')['stateMachineArn']
    with pytest.raises(ClientError, match='StateMachineTypeNotSupported'): sync(api, standard)
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM stepfunctions_history').fetchone()[0] == 0


def test_async_names_scope_versions_aliases_and_unavailable_reads(emulator):
    process, api, database = launch(emulator)
    created = machine(api, {'Done': {'Type': 'Pass', 'Result': {'revision': 1}, 'End': True}}, type='EXPRESS', publish=True)
    arn, version = created['stateMachineArn'], created['stateMachineVersionArn']
    alias = api.create_state_machine_alias(name='live', routingConfiguration=[{'stateMachineVersionArn': version, 'weight': 100}])['stateMachineAliasArn']
    for target in [arn, version, alias]:
        result = sync(api, target)
        assert result['stateMachineArn'] == target and json.loads(result['output']) == {'revision': 1}
    executions = [start(api, alias, value, name='duplicate') for value in [1, 1, 2]]
    assert len(set(executions)) == 3
    for execution in executions:
        result = stored(database, execution)
        assert result['status'] == 'SUCCEEDED' and json.loads(result['output']) == {'revision': 1}
        for method in [api.describe_execution, api.describe_state_machine_for_execution]:
            with pytest.raises(ClientError, match='ExecutionDoesNotExist'): method(executionArn=execution)
        for method in [api.get_execution_history, api.stop_execution]:
            with pytest.raises(ClientError, match='InvalidArn'): method(executionArn=execution)
    for target in [arn, version, alias]:
        with pytest.raises(ClientError, match='StateMachineTypeNotSupported'): api.list_executions(stateMachineArn=target)
    endpoint = api.meta.endpoint_url
    for other, error in [(client(endpoint, region='us-west-2'), 'InvalidArn'), (client(endpoint, account='123456789012'), 'AccessDeniedException')]:
        with pytest.raises(ClientError, match=error): sync(other, arn)
        with pytest.raises(ClientError, match=error): other.describe_execution(executionArn=executions[0])
    process.kill(); process.wait(timeout=10); emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    assert start(api, arn, name='duplicate') not in executions
    assert sync(api, alias)['stateMachineArn'] == alias


def test_sync_parallel_map_wait_and_concurrency(emulator):
    _, api, _ = launch(emulator)
    states = {'Each': {'Type': 'Map', 'End': True, 'ItemProcessor': {'StartAt': 'Both', 'States': {
        'Both': {'Type': 'Parallel', 'End': True, 'Branches': [
            {'StartAt': 'Wait', 'States': {'Wait': {'Type': 'Wait', 'Seconds': 1, 'Next': 'Result'}, 'Result': {'Type': 'Pass', 'Parameters': {'value.$': '$', 'execution.$': '$$.Execution.Name'}, 'End': True}}},
            {'StartAt': 'Done', 'States': {'Done': {'Type': 'Pass', 'Result': True, 'End': True}}},
        ]}}}}}
    arn = machine(api, states, type='EXPRESS')['stateMachineArn']
    before = time.monotonic()
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(lambda value: sync(api, arn, [value], name='same'), range(4)))
    assert 1 <= time.monotonic() - before < 5
    for value, result in enumerate(results):
        assert json.loads(result['output']) == [[{'value': value, 'execution': 'same'}, True]]
    assert len({result['executionArn'] for result in results}) == 4


def test_execution_timeouts_and_five_minute_cap(emulator):
    _, api, database = launch(emulator)
    definition = {'StartAt': 'Wait', 'TimeoutSeconds': 1, 'States': {'Wait': {'Type': 'Wait', 'Seconds': 10, 'End': True}}}
    arn = api.create_state_machine(name='short', type='EXPRESS', definition=json.dumps(definition), roleArn=ROLE)['stateMachineArn']
    before = time.monotonic(); result = sync(api, arn)
    assert result['status'] == 'TIMED_OUT' and result['error'] == 'States.Timeout'
    assert 1 <= time.monotonic() - before < 4 and result['ResponseMetadata']['HTTPStatusCode'] == 200
    for timeout in [None, 1000]:
        definition.pop('TimeoutSeconds', None)
        if timeout is not None: definition['TimeoutSeconds'] = timeout
        definition['States']['Wait']['Seconds'] = 1000
        arn = api.create_state_machine(name='cap-' + str(timeout), type='EXPRESS', definition=json.dumps(definition), roleArn=ROLE)['stateMachineArn']
        execution = start(api, arn)
        # Move the execution close to its five-minute limit without changing the task wait.
        with sqlite3.connect(database) as db:
            db.execute("UPDATE stepfunctions_executions SET document=json_set(document,'$.startDate',?2),created=?2,available=0 WHERE arn=?1", (execution, time.time()-299))
        result = stored(database, execution, timeout=4)
        assert result['status'] == 'TIMED_OUT' and result['error'] == 'States.Timeout'


def test_unsupported_express_patterns_fail_when_reached_without_work(emulator):
    _, api, database = launch(emulator)
    child = machine(api, name='child')['stateMachineArn']
    activity = api.create_activity(name='worker')['activityArn']
    for index, resource in enumerate([activity, 'arn:aws:states:::states:startExecution.sync', 'arn:aws:states:::states:startExecution.sync:2']):
        states = {'Choose': {'Type': 'Choice', 'Choices': [{'Variable': '$.skip', 'BooleanEquals': True, 'Next': 'Done'}], 'Default': 'Task'},
            'Task': {'Type': 'Task', 'Resource': resource, 'Parameters': {'StateMachineArn': child}, 'Catch': [{'ErrorEquals': ['States.ALL'], 'Next': 'Done'}], 'End': True},
            'Done': {'Type': 'Pass', 'Result': 'skipped', 'End': True}}
        arn = machine(api, states, name='unsupported-' + str(index), type='EXPRESS')['stateMachineArn']
        assert json.loads(sync(api, arn, {'skip': True})['output']) == 'skipped'
        result = sync(api, arn, {'skip': False})
        assert result['status'] == 'FAILED' and result['error'] == 'States.Runtime'
    assert api.list_executions(stateMachineArn=child)['executions'] == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM stepfunctions_tasks').fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM stepfunctions_callbacks').fetchone()[0] == 0


@pytest.mark.parametrize("remote", [None, 0, 1])
def test_migration_keeps_standard_history_nested_tasks_and_callback_tokens(emulator, remote):
    process, api, database = launch(emulator)
    activity = api.create_activity(name='worker')['activityArn']
    child = machine(api, {'Work': {'Type': 'Task', 'Resource': activity, 'End': True}}, name='child')['stateMachineArn']
    parent = machine(api, {'Child': {'Type': 'Task', 'Resource': 'arn:aws:states:::states:startExecution.sync:2', 'Parameters': {'StateMachineArn': child, 'Name': 'child'}, 'End': True}})['stateMachineArn']
    execution = start(api, parent, name='parent')
    job = api.get_activity_task(activityArn=activity)
    events = history(api, execution)
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        # Exercise both the original schema and later persisted delivery bindings.
        if remote is None: db.execute("ALTER TABLE stepfunctions_executions DROP COLUMN event_remote")
        else: db.execute("UPDATE stepfunctions_executions SET event_remote=?", (remote,))
        # Restore the previous name-unique schema, retaining all dependent rows.
        sql = db.execute("SELECT sql FROM sqlite_master WHERE name='stepfunctions_executions'").fetchone()[0]
        sql = sql[:sql.rfind(')')] + ',UNIQUE(account,region,machine,name))'
        sql = sql.replace('stepfunctions_executions', 'legacy_executions', 1)
        db.execute(sql)
        db.execute('INSERT INTO legacy_executions SELECT * FROM stepfunctions_executions')
        db.execute('DROP TABLE stepfunctions_executions')
        db.execute('ALTER TABLE legacy_executions RENAME TO stepfunctions_executions')
        assert db.execute('PRAGMA foreign_key_check').fetchall() == []
        counts = [db.execute('SELECT count(*) FROM ' + table).fetchone()[0] for table in ['stepfunctions_executions', 'stepfunctions_tasks', 'stepfunctions_callbacks', 'stepfunctions_history']]
    emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    assert history(api, execution) == events
    assert start(api, parent, name='parent') == execution
    with sqlite3.connect(database) as db:
        assert db.execute('PRAGMA foreign_key_check').fetchall() == []
        assert [db.execute('SELECT count(*) FROM ' + table).fetchone()[0] for table in ['stepfunctions_executions', 'stepfunctions_tasks', 'stepfunctions_callbacks', 'stepfunctions_history']] == counts
        assert db.execute("SELECT DISTINCT event_remote FROM stepfunctions_executions").fetchall() == [(0 if remote is None else remote,)]
    api.send_task_success(taskToken=job['taskToken'], output='42')
    assert json.loads(finished(api, execution)['output'])['Output'] == 42
    with pytest.raises(ClientError, match='ExecutionAlreadyExists'): start(api, parent, name='parent')
    express = machine(api, name='express', type='EXPRESS')['stateMachineArn']
    assert sync(api, express, name='reused')['executionArn'] != sync(api, express, name='reused')['executionArn']


def test_express_retries_and_catches_sdk_errors(emulator):
    _, api, _ = launch(emulator)
    states = {'Reply': {'Type': 'Task', 'Resource': 'arn:aws:states:::aws-sdk:sfn:sendTaskSuccess',
        'Parameters': {'TaskToken': 'unknown', 'Output': 'true'},
        'Retry': [{'ErrorEquals': ['Sfn.InvalidTokenException'], 'IntervalSeconds': 1, 'MaxAttempts': 1}],
        'Catch': [{'ErrorEquals': ['States.TaskFailed'], 'ResultPath': '$.error', 'Next': 'Caught'}], 'End': True},
        'Caught': {'Type': 'Pass', 'End': True}}
    arn = machine(api, states, type='EXPRESS')['stateMachineArn']
    before = time.monotonic(); result = sync(api, arn, {'original': True})
    assert 1 <= time.monotonic()-before < 5
    result = json.loads(result['output'])
    assert result['original'] and result['error']['Error'] == 'Sfn.InvalidTokenException'


def test_async_wait_snapshot_survives_update_delete_and_restart(emulator):
    process, api, database = launch(emulator)
    states = {'Wait': {'Type': 'Wait', 'Seconds': 2, 'Next': 'Original'}, 'Original': {'Type': 'Pass', 'Result': 'original', 'End': True}}
    arn = machine(api, states, type='EXPRESS')['stateMachineArn']
    execution = start(api, arn, name='saved')
    api.update_state_machine(stateMachineArn=arn, definition=json.dumps({'StartAt': 'Changed', 'States': {'Changed': {'Type': 'Pass', 'Result': 'changed', 'End': True}}}))
    changed = sync(api, arn, name='saved')
    assert changed['executionArn'] != execution and json.loads(changed['output']) == 'changed'
    api.delete_state_machine(stateMachineArn=arn)
    process.kill(); process.wait(timeout=10); emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    result = stored(database, execution)
    assert result['status'] == 'SUCCEEDED' and json.loads(result['output']) == 'original'
    with pytest.raises(ClientError, match='ExecutionDoesNotExist'): api.describe_execution(executionArn=execution)
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM stepfunctions_history').fetchone()[0] == 0


def test_async_nested_express_worker_completes_standard_callback(emulator):
    from test_stepfunctions_callback_sdk import reply, parent
    _, api, database = launch(emulator)
    worker = machine(api, {'Reply': reply(**{'Output.$': '$.value'})}, name='worker', type='EXPRESS')['stateMachineArn']
    arn = parent(api, worker)
    assert json.loads(finished(api, start(api, arn, {'answer': 42}))['output']) == {'answer': 42}
    with sqlite3.connect(database) as db:
        children = db.execute("SELECT arn FROM stepfunctions_executions WHERE machine=?", (worker,)).fetchall()
    assert len(children) == 1 and stored(database, children[0][0])['status'] == 'SUCCEEDED'
    for index, pattern in enumerate(['.sync', '.sync:2']):
        parent_arn = machine(api, {'Run': {'Type': 'Task', 'Resource': 'arn:aws:states:::states:startExecution' + pattern,
            'Parameters': {'StateMachineArn': worker}, 'End': True}}, name='sync-parent-' + str(index))['stateMachineArn']
        assert finished(api, start(api, parent_arn), 'FAILED')['error'] == 'StepFunctions.NotImplementedException'
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT count(*) FROM stepfunctions_executions WHERE machine=?", (worker,)).fetchone()[0] == 1


def test_express_callback_validation_reaches_nested_graphs_and_preserves_updates(emulator):
    _, api, _ = launch(emulator)
    created = machine(api, name='express', type='EXPRESS', publish=True)
    arn = created['stateMachineArn']
    original = api.describe_state_machine(stateMachineArn=arn)
    for index, resource in enumerate(['arn:aws:states:::states:startExecution.waitForTaskToken', 'arn:aws:states:::sqs:sendMessage.waitForTaskToken', 'arn:aws:states:::lambda:invoke.waitForTaskToken']):
        graph = {'StartAt': 'Work', 'States': {'Work': {'Type': 'Task', 'Resource': resource, 'End': True}}}
        for level in range(3):
            if level == 1: graph = {'StartAt': 'Map', 'States': {'Map': {'Type': 'Map', 'ItemProcessor': graph, 'End': True}}}
            if level == 2: graph = {'StartAt': 'Parallel', 'States': {'Parallel': {'Type': 'Parallel', 'Branches': [graph], 'End': True}}}
            raw = json.dumps(graph)
            result = api.validate_state_machine_definition(definition=raw, type='EXPRESS')
            assert result['result'] == 'FAIL' and 'waitForTaskToken' in result['diagnostics'][0]['message']
            assert api.validate_state_machine_definition(definition=raw, type='STANDARD')['result'] == 'OK'
            with pytest.raises(ClientError, match='InvalidDefinition'):
                api.create_state_machine(name=f'bad-{index}-{level}', type='EXPRESS', definition=raw, roleArn=ROLE)
            with pytest.raises(ClientError, match='InvalidDefinition'):
                api.update_state_machine(stateMachineArn=arn, definition=raw, publish=True)
            actual = api.describe_state_machine(stateMachineArn=arn)
            assert all(actual[key] == value for key, value in original.items() if key != 'ResponseMetadata')
    assert len(api.list_state_machines()['stateMachines']) == 1
    assert len(api.list_state_machine_versions(stateMachineArn=arn)['stateMachineVersions']) == 1
    for value in [None, 3, 'wrong']:
        with pytest.raises(ClientError, match='ValidationException'): machine(api, name='invalid-type', type=value)
        with pytest.raises(ClientError, match='ValidationException'): api.validate_state_machine_definition(definition=original['definition'], type=value)


def test_express_large_map_is_not_limited_by_standard_history_count(emulator):
    _, api, database = launch(emulator)
    arn = machine(api, {'Each': {'Type': 'Map', 'End': True, 'ItemProcessor': {
        'StartAt': 'Copy', 'States': {'Copy': {'Type': 'Pass', 'End': True}}}}}, type='EXPRESS')['stateMachineArn']
    # Each Standard iteration records more than three events: this exceeds its 25,000-event cap.
    values = list(range(7000))
    result = sync(api, arn, values)
    assert result['status'] == 'SUCCEEDED' and json.loads(result['output']) == values
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM stepfunctions_history').fetchone()[0] == 0


def test_recreating_machine_with_different_type_does_not_expose_express_records(emulator):
    _, api, database = launch(emulator)
    arn = machine(api, type='EXPRESS')['stateMachineArn']
    express = start(api, arn, name='repeated')
    assert stored(database, express)['status'] == 'SUCCEEDED'
    api.delete_state_machine(stateMachineArn=arn)
    assert machine(api)['stateMachineArn'] == arn
    assert api.list_executions(stateMachineArn=arn)['executions'] == []
    standard = start(api, arn, name='repeated')
    finished(api, standard)
    assert [value['executionArn'] for value in api.list_executions(stateMachineArn=arn)['executions']] == [standard]
    api.delete_state_machine(stateMachineArn=arn)
    assert machine(api, type='EXPRESS')['stateMachineArn'] == arn
    assert sync(api, arn, name='repeated')['executionArn'] != express
    assert api.describe_execution(executionArn=standard)['status'] == 'SUCCEEDED'
