import json
import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError

from test_stepfunctions import client, machine, start, finished, history, wait_for_history, ROLE
from test_sns import client as service, queue, messages


def workflow(states):
    return {'StartAt': next(iter(states)), 'States': states}


def waiting(seconds, result):
    return workflow({'Pause': {'Type': 'Wait', 'Seconds': seconds, 'Next': 'Result'},
                     'Result': {'Type': 'Pass', 'Result': result, 'End': True}})


def send(url, body):
    return {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage',
            'Parameters': {'QueueUrl': url, 'MessageBody': body}, 'End': True}


def test_parallel_branches_overlap_isolate_inputs_and_preserve_output_order(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    branches = [waiting(2, 'slow-first'), waiting(1, 'fast-second'), workflow({'Copy': {
        'Type': 'Pass', 'Parameters': {'from.$': '$.value', 'execution.$': '$$.Execution.Name', 'state.$': '$$.State.Name'}, 'End': True}})]
    state = {'Type': 'Parallel', 'InputPath': '$.payload', 'Parameters': {'value.$': '$.value'}, 'Branches': branches,
        'ResultSelector': {'values.$': '$[*]'}, 'ResultPath': '$.result', 'End': True}
    arn = machine(api, {'Together': state})['stateMachineArn']
    before = time.monotonic()
    execution = start(api, arn, {'payload': {'value': 9}, 'original': True}, name='parallel')
    result = json.loads(finished(api, execution)['output'])
    assert time.monotonic() - before < 2.9
    assert result == {'payload': {'value': 9}, 'original': True, 'result': {'values': ['slow-first', 'fast-second', {'from': 9, 'execution': 'parallel', 'state': 'Copy'}]}}
    events = history(api, execution)
    assert [event['type'] for event in events].count('ExecutionSucceeded') == 1
    assert [event['type'] for event in events].count('ParallelStateStarted') == 1
    assert [event['type'] for event in events].count('ParallelStateSucceeded') == 1
    names = [event['stateEnteredEventDetails']['name'] for event in events if event['type'].endswith('StateEntered')]
    assert names.count('Pause') == 2 and names.count('Result') == 2


@pytest.mark.parametrize('legacy', [False, True])
def test_inline_map_context_concurrency_and_empty_inputs(emulator, legacy):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    processor = workflow({'Pause': {'Type': 'Wait', 'Seconds': 1, 'Next': 'Return'}, 'Return': {
        'Type': 'Pass', 'Parameters': {'index.$': '$.index', 'value.$': '$.value', 'parent.$': '$.parent',
                                     'name.$': '$$.Execution.Name', 'sum.$': 'States.MathAdd($.value, 1)'}, 'End': True}})
    if not legacy: processor['ProcessorConfig'] = {'Mode': 'INLINE'}
    state = {'Type': 'Map', 'ItemsPath': '$.items', 'MaxConcurrencyPath': '$.concurrency', 'ResultPath': '$.results', 'OutputPath': '$.results',
        'Iterator' if legacy else 'ItemProcessor': processor,
        'Parameters' if legacy else 'ItemSelector': {'index.$': '$$.Map.Item.Index', 'value.$': '$$.Map.Item.Value', 'parent.$': '$.parent'}, 'End': True}
    arn = machine(api, {'Each': state})['stateMachineArn']
    before = time.monotonic()
    execution = start(api, arn, {'items': [4, 3, 2, 1], 'concurrency': 2, 'parent': 'source'}, name='map')
    result = json.loads(finished(api, execution)['output'])
    assert 1.9 < time.monotonic() - before < 3.2
    assert result == [dict(index=i, value=v, parent='source', name='map', sum=v+1) for i, v in enumerate([4, 3, 2, 1])]
    events = history(api, execution)
    active, highest = 0, 0
    for event in events:
        if event['type'] == 'MapIterationStarted':
            active += 1; highest = max(highest, active)
            assert event['mapIterationStartedEventDetails']['name'] == 'Each'
        elif event['type'] == 'MapIterationSucceeded': active -= 1
    assert highest == 2 and active == 0
    assert next(event['mapStateStartedEventDetails']['length'] for event in events if event['type'] == 'MapStateStarted') == 4
    assert json.loads(finished(api, start(api, arn, {'items': [], 'concurrency': 0, 'parent': 'empty'}))['output']) == []
    for values in [{'items': 1, 'concurrency': 1}, {'items': [1], 'concurrency': -1}, {'items': [1], 'concurrency': 41}]:
        assert finished(api, start(api, arn, values), 'FAILED')['error'] == 'States.Runtime'


def test_nested_branches_restart_snapshot_and_completed_effects(emulator):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'branch-restart')
    immediate = workflow({'Send': dict(send(url, 'once'), ResultPath=None)})
    mapping = workflow({'Each': {'Type': 'Map', 'ItemsPath': '$.items', 'MaxConcurrency': 2, 'ItemProcessor': workflow({
        'Pause': {'Type': 'Wait', 'Seconds': 2, 'Next': 'Double'},
        'Double': {'Type': 'Pass', 'Parameters': {'value.$': 'States.MathAdd($, $)'}, 'End': True}}), 'End': True}})
    arn = machine(api, {'Together': {'Type': 'Parallel', 'Branches': [immediate, mapping], 'End': True}})['stateMachineArn']
    execution = start(api, arn, {'items': [1, 2, 3]})
    wait_for_history(api, execution, 'TaskSucceeded')
    assert messages(sqs, url, wait=1)[0]['Body'] == 'once'
    api.update_state_machine(stateMachineArn=arn, definition=json.dumps(workflow({'Changed': {'Type': 'Fail', 'Error': 'Changed'}})))
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    result = json.loads(finished(api, execution, timeout=8)['output'])
    assert result == [{'items': [1, 2, 3]}, [{'value': 2}, {'value': 4}, {'value': 6}]]
    assert messages(sqs, url, wait=1) == []
    assert len([e for e in history(api, execution) if e['type'] == 'TaskScheduled']) == 1
    with sqlite3.connect(database) as db: assert db.execute('SELECT COUNT(*) FROM stepfunctions_tasks').fetchone()[0] == 0


def test_parallel_retry_repeats_branches_and_catch_preserves_outer_branch(emulator):
    process, endpoint, _ = emulator()
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    output, _ = queue(sqs, 'retry-output')
    missing = endpoint + '/000000000000/missing-branch'
    state = {'Type': 'Parallel', 'Branches': [workflow({'Send': send(output, 'attempt')}), workflow({'Send': send(missing, 'recovered')})],
             'Retry': [{'ErrorEquals': ['States.ALL'], 'IntervalSeconds': 2, 'MaxAttempts': 1}], 'End': True}
    arn = machine(api, {'Together': state})['stateMachineArn']
    execution = start(api, arn)
    wait_for_history(api, execution, 'ParallelStateFailed')
    assert messages(sqs, output, wait=1)[0]['Body'] == 'attempt'
    process.kill(); process.wait(timeout=10); emulator()
    url, _ = queue(sqs, 'missing-branch')
    finished(api, execution)
    assert messages(sqs, output, wait=1)[0]['Body'] == 'attempt'
    assert messages(sqs, url, wait=1)[0]['Body'] == 'recovered'
    assert len([e for e in history(api, execution) if e['type'] == 'ParallelStateStarted']) == 2
    inner = workflow({'Each': {'Type': 'Map', 'ItemProcessor': workflow({'Fail': {'Type': 'Fail', 'Error': 'ChildFailure'}}),
        'Catch': [{'ErrorEquals': ['ChildFailure'], 'ResultPath': '$.error', 'Next': 'Handled'}], 'ItemsPath': '$.items', 'End': True},
        'Handled': {'Type': 'Pass', 'OutputPath': '$.error.Error', 'End': True}})
    other = workflow({'Pause': {'Type': 'Wait', 'Seconds': 1, 'Next': 'Send'}, 'Send': dict(send(output, 'outer-survives'), ResultPath=None)})
    arn = machine(api, {'Together': {'Type': 'Parallel', 'Branches': [inner, other], 'End': True}}, name='catch')['stateMachineArn']
    execution = start(api, arn, {'items': [1, 2, 3]})
    assert json.loads(finished(api, execution)['output']) == ['ChildFailure', {'items': [1, 2, 3]}]
    assert messages(sqs, output, wait=1)[0]['Body'] == 'outer-survives'
    events = history(api, execution)
    assert len([e for e in events if e['type'] == 'MapIterationFailed']) == 1
    assert len([e for e in events if e['type'] == 'MapIterationAborted']) == 2


def test_map_abort_timeout_runtime_errors_and_result_limits(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    state = {'Type': 'Map', 'ItemProcessor': waiting(60, 'never'), 'MaxConcurrency': 2, 'End': True}
    arn = machine(api, {'Each': state})['stateMachineArn']
    execution = start(api, arn, [1, 2, 3, 4])
    wait_for_history(api, execution, 'WaitStateEntered')
    api.stop_execution(executionArn=execution, error='Stopped')
    finished(api, execution, 'ABORTED')
    events = history(api, execution)
    assert len([e for e in events if e['type'] == 'MapIterationAborted']) == 2
    assert len([e for e in events if e['type'] == 'MapStateAborted']) == 1
    definition = dict(workflow({'Each': state}), TimeoutSeconds=1)
    timed = api.create_state_machine(name='timed', definition=json.dumps(definition), roleArn=ROLE)['stateMachineArn']
    execution = start(api, timed, [1, 2, 3])
    assert finished(api, execution, 'TIMED_OUT', timeout=3)['error'] == 'States.Timeout'
    assert len([e for e in history(api, execution) if e['type'] == 'MapIterationAborted']) == 2
    bad = {'Type': 'Parallel', 'Branches': [workflow({'Missing': {'Type': 'Pass', 'InputPath': '$.missing', 'End': True}})],
           'Catch': [{'ErrorEquals': ['States.ALL'], 'Next': 'Caught'}], 'End': True}
    arn = machine(api, {'Bad': bad, 'Caught': {'Type': 'Succeed'}}, name='bad')['stateMachineArn']
    assert finished(api, start(api, arn), 'FAILED')['error'] == 'States.Runtime'
    large = {'Type': 'Parallel', 'Branches': [workflow({'Large': {'Type': 'Pass', 'Result': 'x' * 140000, 'End': True}})] * 2, 'End': True}
    arn = machine(api, {'Large': large}, name='large')['stateMachineArn']
    assert finished(api, start(api, arn), 'FAILED')['error'] == 'States.DataLimitExceeded'


def test_branch_validation_is_scoped_and_atomic(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY'))
    api = client(endpoint)
    valid = workflow({'Done': {'Type': 'Succeed'}})
    bad = [
        {'Type': 'Parallel', 'Branches': [], 'End': True},
        {'Type': 'Parallel', 'Branches': [workflow({'Child': {'Type': 'Pass', 'Next': 'Outside'}})], 'Next': 'Outside'},
        {'Type': 'Map', 'End': True},
        {'Type': 'Map', 'Iterator': valid, 'ItemProcessor': valid, 'End': True},
        {'Type': 'Map', 'ItemProcessor': valid, 'Parameters': {}, 'ItemSelector': {}, 'End': True},
        {'Type': 'Map', 'Iterator': valid, 'MaxConcurrency': 41, 'End': True},
        {'Type': 'Map', 'Iterator': valid, 'MaxConcurrency': 1, 'MaxConcurrencyPath': '$.limit', 'End': True},
    ]
    for state in bad:
        definition = workflow({'Bad': state, **({'Outside': {'Type': 'Succeed'}} if 'Next' in state else {})})
        assert api.validate_state_machine_definition(definition=json.dumps(definition))['result'] == 'FAIL'
        with pytest.raises(ClientError, match='InvalidDefinition'):
            api.create_state_machine(name='invalid', definition=json.dumps(definition), roleArn=ROLE)
    assert api.list_state_machines()['stateMachines'] == []


def test_branch_task_effects_roll_back_with_checkpoint(emulator):
    process, endpoint, database = emulator()
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, _ = queue(sqs, 'atomic-branches')
    arn = machine(api, {'Together': {'Type': 'Parallel', 'Branches': [workflow({'Send': send(url, 'one')}), workflow({'Send': send(url, 'two')})], 'End': True}})['stateMachineArn']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_branch_checkpoint BEFORE UPDATE ON stepfunctions_executions BEGIN SELECT RAISE(ABORT,'branch checkpoint rejected'); END")
    execution = start(api, arn)
    deadline = time.monotonic() + 5
    log = database.parent / 'server.log'
    while time.monotonic() < deadline and 'branch checkpoint rejected' not in log.read_text(): time.sleep(.05)
    assert 'branch checkpoint rejected' in log.read_text()
    assert messages(sqs, url, wait=1) == []
    assert [e['type'] for e in history(api, execution)] == ['ExecutionStarted']
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_branch_checkpoint')
    emulator()
    finished(api, execution)
    assert sorted(message['Body'] for message in messages(sqs, url, count=2, wait=1)) == ['one', 'two']
    assert messages(sqs, url, wait=1) == []


def test_nested_branch_history_stops_at_the_execution_limit(emulator):
    binary = os.environ.get('AWS_MOCK_STEPFUNCTIONS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint)
    arn = machine(api, {'Pause': {'Type': 'Wait', 'Seconds': 60, 'Next': 'Each'},
        'Each': {'Type': 'Map', 'ItemProcessor': workflow({'Done': {'Type': 'Succeed'}}), 'End': True}})['stateMachineArn']
    execution = start(api, arn, list(range(40)))
    wait_for_history(api, execution, 'WaitStateEntered')
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        last = db.execute('SELECT MAX(id) FROM stepfunctions_history WHERE execution=?', (execution,)).fetchone()[0]
        db.executemany('INSERT INTO stepfunctions_history(execution,id,document) VALUES(?,?,?)', [
            (execution, i, json.dumps({'id': i, 'previousEventId': i-1, 'type': 'PassStateExited', 'timestamp': 1})) for i in range(last+1, 24991)])
        db.execute("UPDATE stepfunctions_executions SET available=0,runtime=json_set(runtime,'$.waitUntil',0) WHERE arn=?", (execution,))
    emulator(executable=binary)
    result = finished(api, execution, 'FAILED')
    assert result['error'] == 'States.HistoryLimitExceeded'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM stepfunctions_history WHERE execution=?', (execution,)).fetchone()[0] == 25000
        event = json.loads(db.execute('SELECT document FROM stepfunctions_history WHERE execution=? ORDER BY id DESC LIMIT 1', (execution,)).fetchone()[0])
        assert event['type'] == 'ExecutionFailed'


@pytest.mark.parametrize('nested', [False, True])
def test_redrive_resumes_failed_map_item_and_preserves_completed_effects(emulator, nested):
    process, endpoint, _ = emulator()
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    audit, _ = queue(sqs, 'audit')
    ready, _ = queue(sqs, 'ready')
    missing = ready.rsplit('/', 1)[0] + '/missing'
    items = [{'id': 'first', 'queue': ready}, {'id': 'second', 'queue': missing},
             {'id': 'third', 'queue': ready}]
    processor = workflow({
        'Audit': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage',
                  'Parameters': {'QueueUrl': audit, 'MessageBody.$': '$.id'},
                  'ResultPath': None, 'Next': 'Deliver'},
        'Deliver': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage',
                    'Parameters': {'QueueUrl.$': '$.queue', 'MessageBody.$': '$.id'},
                    'ResultPath': None, 'End': True}})
    state = {'Type': 'Map', 'ItemProcessor': processor, 'MaxConcurrency': 1, 'End': True}
    if nested:
        sibling = workflow({'Notify': dict(send(audit, 'sibling'), ResultPath=None)})
        state = {'Type': 'Parallel', 'Branches': [sibling, workflow({'Batch': state})], 'End': True}
    arn = machine(api, {'Work': state})['stateMachineArn']
    execution = start(api, arn, items)
    assert finished(api, execution, status='FAILED')['redriveStatus'] == 'REDRIVABLE'
    api.redrive_execution(executionArn=execution)
    assert finished(api, execution, status='FAILED')['redriveCount'] == 1
    process.kill()
    process.wait(timeout=10)
    emulator()
    queue(sqs, 'missing')
    api.redrive_execution(executionArn=execution)
    result = finished(api, execution)
    assert result['redriveCount'] == 2
    assert json.loads(result['output']) == ([items, items] if nested else items)
    expected = ['first', 'second', 'third'] + (['sibling'] if nested else [])
    assert sorted(m['Body'] for m in messages(sqs, audit, count=10, wait=1)) == sorted(expected)
    assert sorted(m['Body'] for m in messages(sqs, ready, count=10, wait=1)) == ['first', 'third']
    assert [m['Body'] for m in messages(sqs, missing, count=10, wait=1)] == ['second']
    events = history(api, execution)
    assert [e['mapIterationStartedEventDetails']['index'] for e in events
            if e['type'] == 'MapIterationStarted'] == [0, 1, 1, 1, 2]


def test_redrive_parallel_data_limit_replays_every_branch(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    branches = [workflow({name: {'Type': 'Pass', 'Result': 'x' * 140000, 'End': True}})
                for name in ('First', 'Second')]
    arn = machine(api, {'Together': {'Type': 'Parallel', 'Branches': branches, 'End': True}})['stateMachineArn']
    execution = start(api, arn)
    assert finished(api, execution, status='FAILED')['error'] == 'States.DataLimitExceeded'
    api.redrive_execution(executionArn=execution)
    assert finished(api, execution, status='FAILED')['error'] == 'States.DataLimitExceeded'
    assert sum(e['type'] == 'PassStateExited' for e in history(api, execution)) == 4


def test_redrive_stopped_parallel_keeps_null_result_and_restarts_wait(emulator):
    _, endpoint, _ = emulator()
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    audit, _ = queue(sqs, 'completed')
    complete = workflow({'Notify': dict(send(audit, 'done'), ResultPath=None)})
    arn = machine(api, {'Batch': {'Type': 'Parallel', 'Branches': [complete, waiting(2, 'later')],
                                  'End': True}})['stateMachineArn']
    execution = api.start_execution(stateMachineArn=arn, input='null')['executionArn']
    wait_for_history(api, execution, 'TaskSucceeded')
    api.stop_execution(executionArn=execution)
    assert finished(api, execution, 'ABORTED')['redriveStatus'] == 'REDRIVABLE'
    api.redrive_execution(executionArn=execution)
    assert json.loads(finished(api, execution)['output']) == [None, 'later']
    assert [m['Body'] for m in messages(sqs, audit, count=10, wait=1)] == ['done']
    assert sum(e['type'] == 'WaitStateEntered' for e in history(api, execution)) == 2


def test_nested_legacy_iterator_validation_and_execution(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    inner = {'StartAt': 'Copy', 'States': {'Copy': {'Type': 'Pass', 'End': True}}}
    outer = {'StartAt': 'Row', 'States': {'Row': {'Type': 'Map', 'Iterator': inner, 'End': True}}}
    states = {'Rows': {'Type': 'Map', 'ItemProcessor': outer, 'End': True}}
    def validate():
        definition = json.dumps({'StartAt': 'Rows', 'States': states})
        return api.validate_state_machine_definition(definition=definition, type='STANDARD')['result']

    assert validate() == 'OK'
    arn = machine(api, states)['stateMachineArn']
    inner['ProcessorConfig'] = {'Mode': 'INLINE'}
    assert validate() == 'FAIL'
    values = [[1, 2], [], [3]]
    assert json.loads(finished(api, start(api, arn, values))['output']) == values
