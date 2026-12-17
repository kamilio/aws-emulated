import json
import os
import time
import pytest
from botocore.exceptions import ClientError
from test_stepfunctions import client, machine, start, finished, history
from test_stepfunctions_map_runs import processor, wait_run
from test_sns import client as service, queue, messages


def test_parent_redrive_preserves_completed_child_and_task_effects_across_restart(emulator):
    process, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    audit, _ = queue(sqs, 'audit')
    ready, _ = queue(sqs, 'ready')
    missing = ready.rsplit('/', 1)[0] + '/recoverable'
    child = {'Audit': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage', 'Parameters': {'QueueUrl': audit, 'MessageBody.$': '$.id'}, 'ResultPath': None, 'Next': 'Deliver'},
             'Deliver': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage', 'Parameters': {'QueueUrl.$': '$.queue', 'MessageBody.$': '$.id'}, 'ResultPath': None, 'Next': 'Pause'},
             'Pause': {'Type': 'Wait', 'Seconds': 1, 'End': True}}
    arn = machine(api, {'Map': {'Type': 'Map', 'ItemProcessor': processor(child), 'MaxConcurrency': 1, 'End': True}})['stateMachineArn']
    items = [{'id': 'first', 'queue': ready}, {'id': 'second', 'queue': missing}, {'id': 'third', 'queue': ready}]
    execution = start(api, arn, items)
    failed = finished(api, execution, status='FAILED')
    assert failed['error'] == 'States.ExceedToleratedFailureThreshold' and failed['redriveStatus'] == 'REDRIVABLE'
    run = wait_run(api, execution)
    before = api.list_executions(mapRunArn=run['mapRunArn'])['executions']
    assert sorted(c['status'] for c in before) == ['FAILED', 'SUCCEEDED']
    succeeded = next(c for c in before if c['status'] == 'SUCCEEDED')
    failed_child = next(c for c in before if c['status'] == 'FAILED')
    assert api.describe_execution(executionArn=failed_child['executionArn'])['redriveStatus'] == 'REDRIVABLE_BY_MAP_RUN'
    with pytest.raises(ClientError): api.redrive_execution(executionArn=failed_child['executionArn'])
    queue(sqs, 'recoverable')
    first = api.redrive_execution(executionArn=execution, clientToken='retry-map')
    assert api.redrive_execution(executionArn=execution, clientToken='retry-map')['redriveDate'] == first['redriveDate']
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        resumed = api.describe_execution(executionArn=failed_child['executionArn'])
        if resumed['status'] == 'RUNNING' and resumed['redriveCount'] == 1: break
        time.sleep(.02)
    else: raise AssertionError(resumed)
    process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    assert json.loads(finished(api, execution)['output']) == items
    restored = api.describe_map_run(mapRunArn=run['mapRunArn'])
    assert restored['redriveCount'] == 1 and restored['status'] == 'SUCCEEDED'
    assert restored['executionCounts']['succeeded'] == 3 and restored['executionCounts']['pendingRedrive'] == 0
    assert len(api.list_map_runs(executionArn=execution)['mapRuns']) == 1
    args = dict(mapRunArn=run['mapRunArn'], statusFilter='SUCCEEDED')
    redriven = api.list_executions(**args, redriveFilter='REDRIVEN')['executions']
    assert [row['executionArn'] for row in redriven] == [failed_child['executionArn']]
    assert redriven[0]['redriveCount'] == 1 and redriven[0]['redriveDate'] == resumed['redriveDate']
    page = api.list_executions(**args, redriveFilter='NOT_REDRIVEN', maxResults=1)
    with pytest.raises(ClientError, match='InvalidToken'):
        api.list_executions(**args, redriveFilter='REDRIVEN', nextToken=page['nextToken'])
    with pytest.raises(ClientError, match='ValidationException'):
        api.list_executions(**args, redriveFilter='bogus')
    rest = api.list_executions(**args, redriveFilter='NOT_REDRIVEN', nextToken=page['nextToken'])
    untouched = page['executions'] + rest['executions']
    assert len({row['executionArn'] for row in untouched}) == 2
    assert all(row['redriveCount'] == 0 and 'redriveDate' not in row for row in untouched)
    assert api.describe_execution(executionArn=succeeded['executionArn'])['redriveCount'] == 0
    assert sorted(m['Body'] for m in messages(sqs, audit, count=10, wait=1)) == ['first', 'second', 'third']
    assert sorted(m['Body'] for m in messages(sqs, ready, count=10, wait=1)) == ['first', 'third']
    assert [m['Body'] for m in messages(sqs, missing, count=10, wait=1)] == ['second']
    assert sum(e['type'] == 'MapRunRedriven' for e in history(api, execution)) == 1
    assert sum(e['type'] == 'ExecutionRedriven' for e in history(api, failed_child['executionArn'])) == 1


def test_map_output_limit_starts_new_run_only_after_explicit_redrive(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    arn = machine(api, {'Map': {'Type': 'Map', 'ItemProcessor': processor({'Large': {'Type': 'Pass', 'Result': 'x' * 140000, 'End': True}}), 'End': True}})['stateMachineArn']
    execution = start(api, arn, [1, 2])
    assert finished(api, execution, status='FAILED')['redriveStatus'] == 'REDRIVABLE'
    original = wait_run(api, execution)
    children = api.list_executions(mapRunArn=original['mapRunArn'])['executions']
    assert len(children) == 2 and all(c['status'] == 'SUCCEEDED' for c in children)
    time.sleep(.15)
    assert len(api.list_map_runs(executionArn=execution)['mapRuns']) == 1
    assert api.describe_execution(executionArn=execution)['redriveCount'] == 0
    api.redrive_execution(executionArn=execution)
    assert finished(api, execution, status='FAILED')['error'] == 'States.DataLimitExceeded'
    runs = api.list_map_runs(executionArn=execution)['mapRuns']
    assert len(runs) == 2
    new = next(r for r in runs if r['mapRunArn'] != original['mapRunArn'])
    new_children = api.list_executions(mapRunArn=new['mapRunArn'])['executions']
    assert len(new_children) == 2 and all(c['status'] == 'SUCCEEDED' for c in new_children)
    assert not ({c['executionArn'] for c in children} & {c['executionArn'] for c in new_children})
    assert all(api.describe_execution(executionArn=c['executionArn'])['redriveCount'] == 0 for c in children + new_children)
    assert api.describe_map_run(mapRunArn=original['mapRunArn'])['redriveCount'] == 0
    assert api.describe_map_run(mapRunArn=new['mapRunArn'])['redriveCount'] == 0


def test_parent_timeout_redrive_resets_deadline_and_reuses_child_execution(emulator):
    from datetime import datetime, timezone
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    wake = time.time() + 2.5
    child = processor({'Wait': {'Type': 'Wait', 'Timestamp': datetime.fromtimestamp(wake, timezone.utc).isoformat(), 'End': True}})
    arn = machine(api, {'Map': {'Type': 'Map', 'ItemProcessor': child, 'MaxConcurrency': 1, 'End': True}})['stateMachineArn']
    definition = {'StartAt': 'Map', 'TimeoutSeconds': 1, 'States': {'Map': {'Type': 'Map', 'ItemProcessor': child, 'MaxConcurrency': 1, 'End': True}}}
    api.update_state_machine(stateMachineArn=arn, definition=json.dumps(definition))
    execution = start(api, arn, [1])
    finished(api, execution, status='TIMED_OUT')
    run = wait_run(api, execution)
    assert run['executionCounts']['aborted'] == 1
    child_arn = api.list_executions(mapRunArn=run['mapRunArn'])['executions'][0]['executionArn']
    time.sleep(max(0, wake - time.time() + .1))
    api.redrive_execution(executionArn=execution)
    assert json.loads(finished(api, execution)['output']) == [1]
    child = api.describe_execution(executionArn=child_arn)
    assert child['status'] == 'SUCCEEDED' and child['redriveCount'] == 1


def test_aborted_children_and_queued_redrive_can_be_stopped_again(emulator):
    from datetime import datetime, timezone
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    wake = time.time() + 4
    child = processor({'Wait': {'Type': 'Wait', 'Timestamp': datetime.fromtimestamp(wake, timezone.utc).isoformat(), 'End': True}})
    arn = machine(api, {'Map': {'Type': 'Map', 'ItemProcessor': child, 'MaxConcurrency': 2, 'End': True}})['stateMachineArn']
    execution = start(api, arn, [1, 2])
    run = wait_run(api, execution, lambda r: r['executionCounts']['running'] == 2)
    api.update_map_run(mapRunArn=run['mapRunArn'], maxConcurrency=1)
    api.stop_execution(executionArn=execution)
    api.redrive_execution(executionArn=execution)
    queued = wait_run(api, execution, lambda r: r['executionCounts']['running'] == 1 and r['executionCounts']['pendingRedrive'] == 1)
    assert len(api.list_executions(mapRunArn=run['mapRunArn'], statusFilter='PENDING_REDRIVE')['executions']) == 1
    api.stop_execution(executionArn=execution)
    assert all(c['status'] == 'ABORTED' for c in api.list_executions(mapRunArn=run['mapRunArn'])['executions'])
    time.sleep(max(0, wake - time.time() + .1))
    api.redrive_execution(executionArn=execution)
    assert json.loads(finished(api, execution)['output']) == [1, 2]
    assert api.describe_map_run(mapRunArn=run['mapRunArn'])['redriveCount'] == 2
