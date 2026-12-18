import json
import os
import time

import pytest

from test_sns import client as service, messages, queue
from test_stepfunctions import client, finished, history, machine, start
from test_stepfunctions_map_express import express_processor
from test_stepfunctions_map_runs import wait_run


@pytest.mark.parametrize('status', ['ABORTED', 'TIMED_OUT'])
def test_express_children_drain_after_parent_termination_across_restart(emulator, status):
    process, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    child = express_processor({'Pause': {'Type': 'Wait', 'SecondsPath': '$.delay', 'End': True}})
    states = {'Map': dict(Type='Map', ItemProcessor=child, MaxConcurrency=1, End=True)}
    arn = machine(api, states, type='STANDARD')['stateMachineArn']
    if status == 'TIMED_OUT':
        api.update_state_machine(stateMachineArn=arn, definition=json.dumps({
            'StartAt': 'Map', 'TimeoutSeconds': 1, 'States': states}))
    execution = start(api, arn, [{'delay': 6}, {'delay': 0}])
    run = wait_run(api, execution, lambda r: r['executionCounts']['running'] == 1)['mapRunArn']
    first, = api.list_executions(mapRunArn=run)['executions']
    if status == 'ABORTED':
        api.stop_execution(executionArn=execution)
    parent = finished(api, execution, status)

    for restart in [True, False]:
        draining = api.describe_map_run(mapRunArn=run)
        assert draining['status'] == 'RUNNING'
        listed, = api.list_map_runs(executionArn=execution)['mapRuns']
        assert 'stopDate' not in listed
        assert 'stopDate' not in draining
        assert draining['executionCounts']['running'] == 1
        assert draining['itemCounts']['pending'] == 1
        only, = api.list_executions(mapRunArn=run)['executions']
        assert only['executionArn'] == first['executionArn']
        assert only['status'] == 'RUNNING'
        if restart:
            process.kill()
            process.wait(timeout=15)
            emulator(executable=os.environ.get('AWS_MOCK_BINARY'))

    completed = finished(api, first['executionArn'])
    assert completed['startDate'] == first['startDate']
    assert completed['stopDate'] >= parent['stopDate']
    assert json.loads(completed['output']) == {'delay': 6}
    drained = wait_run(api, execution, lambda r: r['status'] == 'ABORTED')
    assert drained['mapRunArn'] == run
    assert drained['stopDate'] >= completed['stopDate']
    assert drained['executionCounts']['running'] == 0
    assert drained['executionCounts']['succeeded'] == 1
    assert drained['itemCounts']['pending'] == 1
    assert [row['executionArn'] for row in api.list_executions(mapRunArn=run)['executions']] == [first['executionArn']]
    assert api.describe_execution(executionArn=execution)['status'] == status
    listed, = api.list_map_runs(executionArn=execution)['mapRuns']
    assert listed['stopDate'] == drained['stopDate']
    events = [e['type'] for e in history(api, execution)]
    assert events.count('MapRunAborted') == 1
    assert events[-1] == ('ExecutionAborted' if status == 'ABORTED' else 'ExecutionTimedOut')


def test_immediate_parent_redrive_waits_for_express_child_without_replaying_it(emulator):
    process, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    audit, _ = queue(sqs, 'drain-audit')
    child = express_processor({
        'Audit': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage',
                  'Parameters': {'QueueUrl': audit, 'MessageBody.$': '$.id'},
                  'ResultPath': None, 'Next': 'Pause'},
        'Pause': {'Type': 'Wait', 'SecondsPath': '$.delay', 'End': True},
    })
    arn = machine(api, {'Map': dict(Type='Map', ItemProcessor=child, MaxConcurrency=1, End=True)},
                  type='STANDARD')['stateMachineArn']
    items = [{'id': 'in-flight', 'delay': 6}, {'id': 'pending', 'delay': 0}]
    execution = start(api, arn, items)
    run = wait_run(api, execution, lambda r: r['executionCounts']['running'] == 1)['mapRunArn']
    first, = api.list_executions(mapRunArn=run)['executions']
    assert [message['Body'] for message in messages(sqs, audit)] == ['in-flight']
    api.stop_execution(executionArn=execution)
    parent = finished(api, execution, 'ABORTED')
    api.redrive_execution(executionArn=execution)

    for restart in [True, False]:
        time.sleep(.15)
        assert api.describe_execution(executionArn=execution)['status'] == 'RUNNING'
        draining = api.describe_map_run(mapRunArn=run)
        assert draining['status'] == 'RUNNING' and 'stopDate' not in draining
        assert draining['redriveCount'] == 0
        assert draining['executionCounts']['running'] == 1
        assert draining['itemCounts']['pending'] == 1
        only, = api.list_executions(mapRunArn=run)['executions']
        assert only['executionArn'] == first['executionArn']
        assert only['status'] == 'RUNNING'
        assert only['startDate'] == first['startDate']
        if restart:
            process.kill()
            process.wait(timeout=15)
            emulator(executable=os.environ.get('AWS_MOCK_BINARY'))

    assert json.loads(finished(api, execution, timeout=20)['output']) == items
    completed = api.describe_execution(executionArn=first['executionArn'])
    assert completed['status'] == 'SUCCEEDED'
    assert completed['startDate'] == first['startDate']
    assert completed['stopDate'] >= parent['stopDate']
    assert 'redriveDate' not in completed
    assert json.loads(completed['output']) == items[0]
    children = api.list_executions(mapRunArn=run)['executions']
    assert len(children) == len({row['executionArn'] for row in children}) == 2
    second, = [row for row in children if row['executionArn'] != first['executionArn']]
    assert second['startDate'] >= completed['stopDate']
    assert [message['Body'] for message in messages(sqs, audit, count=10, wait=1)] == ['pending']
    final = api.describe_map_run(mapRunArn=run)
    assert final['status'] == 'SUCCEEDED' and final['redriveCount'] == 1
    assert final['executionCounts']['succeeded'] == 2
    assert final['itemCounts']['pending'] == final['executionCounts']['pendingRedrive'] == 0
    assert [row['mapRunArn'] for row in api.list_map_runs(executionArn=execution)['mapRuns']] == [run]


def test_cancelled_export_resumes_when_s3_feature_returns(emulator):
    import sqlite3
    from test_stepfunctions_result_writer import setup, writer, manifest, records

    standalone = os.environ.get('AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY')
    if not standalone:
        pytest.skip('Set AWS_MOCK_STEPFUNCTIONS_ONLY_BINARY to the workflow-only build')
    process, _, database, api, s3 = setup(emulator)
    child = express_processor({'Pause': {'Type': 'Wait', 'Seconds': 3, 'End': True}})
    arn = machine(api, {'Map': dict(Type='Map', ItemProcessor=child, MaxConcurrency=1,
                                    ResultWriter=writer(), End=True)})['stateMachineArn']
    execution = start(api, arn, ['started', 'pending'])
    run = wait_run(api, execution, lambda r: r['executionCounts']['running'] == 1)
    api.stop_execution(executionArn=execution)
    process.kill()
    process.wait(timeout=15)
    process, _, _ = emulator(executable=standalone)
    active = wait_run(api, execution, lambda r: r['executionCounts']['succeeded'] == 1)
    assert active['status'] == 'RUNNING' and 'stopDate' not in active
    with sqlite3.connect(database) as db:
        db.execute('UPDATE stepfunctions_map_exports SET available=0')
        db.commit()
        deadline = time.monotonic() + 5
        while True:
            attempts, available = db.execute('SELECT attempts,available FROM stepfunctions_map_exports').fetchone()
            assert attempts == 0
            if available > 0:
                break
            assert time.monotonic() < deadline
            time.sleep(.05)
    process.terminate()
    process.wait(timeout=15)
    emulator()
    closed = wait_run(api, execution, lambda r: r['status'] == 'ABORTED')
    assert closed['itemCounts']['resultsWritten'] == 2
    exported = manifest(s3, run)
    assert [json.loads(row['Output']) for row in records(s3, exported)] == ['started']
    assert [json.loads(row['Input']) for row in records(s3, exported, 'PENDING')] == ['pending']
