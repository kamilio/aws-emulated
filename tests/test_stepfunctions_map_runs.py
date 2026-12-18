import json
import os
import time
import pytest
from botocore.exceptions import ClientError
from test_stepfunctions import client, machine, start, finished, history


def processor(states=None):
    states = states or {'Done': {'Type': 'Pass', 'End': True}}
    return {'ProcessorConfig': {'Mode': 'DISTRIBUTED', 'ExecutionType': 'STANDARD'}, 'StartAt': next(iter(states)), 'States': states}


def workflow(api, child=None, **settings):
    return machine(api, {'Map': dict(Type='Map', ItemProcessor=processor(child), End=True, **settings)})['stateMachineArn']


def wait_run(api, execution, predicate=lambda r: True):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        runs = api.list_map_runs(executionArn=execution, maxResults=0)['mapRuns']
        if runs:
            run = api.describe_map_run(mapRunArn=runs[0]['mapRunArn'])
            if predicate(run): return run
        time.sleep(.03)
    raise AssertionError('Map run did not reach expected state')


def test_distributed_children_have_real_executions_history_order_and_scope(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    arn = workflow(api, MaxConcurrency=2, Label='batch', ItemSelector={'value.$': '$$.Map.Item.Value', 'index.$': '$$.Map.Item.Index'})
    execution = start(api, arn, [3, 1, 2])
    result = finished(api, execution)
    assert json.loads(result['output']) == [{'value': 3, 'index': 0}, {'value': 1, 'index': 1}, {'value': 2, 'index': 2}]
    run = wait_run(api, execution)
    assert run['status'] == 'SUCCEEDED' and run['executionArn'] == execution
    assert run['itemCounts']['succeeded'] == 3 and run['executionCounts']['succeeded'] == 3
    assert run['itemCounts']['timedOut'] == 0 and run['executionCounts']['resultsWritten'] == 0
    children = [row for page in api.get_paginator('list_executions').paginate(mapRunArn=run['mapRunArn'], PaginationConfig={'PageSize': 1}) for row in page['executions']]
    assert len(children) == 3 and len({c['executionArn'] for c in children}) == 3
    for child in children:
        detail = api.describe_execution(executionArn=child['executionArn'])
        assert detail['mapRunArn'] == run['mapRunArn']
        assert history(api, child['executionArn'])[0]['type'] == 'ExecutionStarted'
    assert len(api.list_executions(stateMachineArn=arn)['executions']) == 1
    assert any(e['type'] == 'MapRunStarted' for e in history(api, execution))
    for other in [client(endpoint, account='111111111111'), client(endpoint, region='eu-west-1')]:
        with pytest.raises(ClientError): other.describe_map_run(mapRunArn=run['mapRunArn'])
    with pytest.raises(ClientError): api.update_map_run(mapRunArn=run['mapRunArn'], maxConcurrency=1)


def test_concurrency_update_restart_and_parent_abort_stop_children(emulator):
    process, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    arn = workflow(api, {'Wait': {'Type': 'Wait', 'Seconds': 30, 'End': True}}, MaxConcurrency=1)
    execution = start(api, arn, list(range(5)))
    run = wait_run(api, execution, lambda r: r['executionCounts']['running'] == 1)
    api.update_map_run(mapRunArn=run['mapRunArn'], maxConcurrency=2, toleratedFailureCount=1)
    wait_run(api, execution, lambda r: r['executionCounts']['running'] == 2)
    process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    restored = api.describe_map_run(mapRunArn=run['mapRunArn'])
    assert restored['maxConcurrency'] == 2 and restored['toleratedFailureCount'] == 1
    assert len(api.list_executions(mapRunArn=run['mapRunArn'])['executions']) == 2
    api.stop_execution(executionArn=execution)
    assert api.describe_map_run(mapRunArn=run['mapRunArn'])['status'] == 'ABORTED'
    assert all(c['status'] == 'ABORTED' for c in api.list_executions(mapRunArn=run['mapRunArn'])['executions'])


def test_failure_percentage_and_threshold_catch(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    child = {'Choice': {'Type': 'Choice', 'Choices': [{'Variable': '$', 'NumericEquals': 0, 'Next': 'Fail'}], 'Default': 'Pass'}, 'Fail': {'Type': 'Fail', 'Error': 'BadItem'}, 'Pass': {'Type': 'Pass', 'End': True}}
    arn = workflow(api, child, MaxConcurrency=1, ToleratedFailurePercentage=50)
    execution = start(api, arn, [0, 1])
    assert json.loads(finished(api, execution)['output']) == [1]
    run = wait_run(api, execution)
    assert run['itemCounts']['failed'] == 1 and run['itemCounts']['succeeded'] == 1
    api.update_state_machine(stateMachineArn=arn, definition=json.dumps({'StartAt': 'Map', 'States': {'Map': {'Type': 'Map', 'ItemProcessor': processor(child), 'MaxConcurrency': 1, 'Catch': [{'ErrorEquals': ['States.ExceedToleratedFailureThreshold'], 'Next': 'Handled'}], 'End': True}, 'Handled': {'Type': 'Pass', 'End': True}}}))
    second = start(api, arn, [0, 1])
    assert json.loads(finished(api, second)['output'])['Error'] == 'States.ExceedToleratedFailureThreshold'
    failed = wait_run(api, second)
    assert failed['status'] == 'FAILED' and failed['itemCounts']['failed'] == 1
    assert failed['itemCounts']['pending'] == 1


def test_invalid_distributed_options_are_explicit(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    for fields in [dict(MaxConcurrency=10001), dict(ToleratedFailurePercentage=101), dict(ToleratedFailureCount=-1), dict(ItemReader={'Resource': 'arn:aws:states:::s3:getObject'}), dict(ResultWriter={'Resource': 'arn:aws:states:::s3:putObject'})]:
        with pytest.raises(ClientError): workflow(api, **fields)
    with pytest.raises(ClientError):
        machine(api, {'Map': {'Type': 'Map', 'ItemProcessor': {**processor(), 'ProcessorConfig': {'Mode': 'DISTRIBUTED', 'ExecutionType': 'UNKNOWN'}}, 'End': True}})


def test_output_limit_and_selector_error_terminate_runs_without_orphans(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    arn = workflow(api, {'Large': {'Type': 'Pass', 'Result': 'x' * 140000, 'End': True}}, MaxConcurrency=2)
    execution = start(api, arn, [1, 2])
    assert finished(api, execution, status='FAILED')['error'] == 'States.DataLimitExceeded'
    run = wait_run(api, execution)
    assert run['status'] == 'FAILED' and run['executionCounts']['running'] == 0
    assert api.list_executions(mapRunArn=run['mapRunArn'], statusFilter='RUNNING')['executions'] == []
    state = {'Type': 'Map', 'ItemProcessor': processor({'Wait': {'Type': 'Wait', 'Seconds': 30, 'End': True}}), 'ItemSelector': {'value.$': '$$.Map.Item.Value.value'}, 'MaxConcurrency': 2, 'End': True}
    api.update_state_machine(stateMachineArn=arn, definition=json.dumps({'StartAt': 'Map', 'States': {'Map': state}}))
    execution = start(api, arn, [{'value': 1}, {}])
    assert finished(api, execution, status='FAILED')['error'] == 'States.Runtime'
    run = wait_run(api, execution)
    assert run['status'] == 'FAILED'
    assert api.list_executions(mapRunArn=run['mapRunArn'], statusFilter='RUNNING')['executions'] == []


def test_map_run_pagination_and_successful_restart(emulator):
    process, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    first = {'Type': 'Map', 'ItemProcessor': processor({'Wait': {'Type': 'Wait', 'Seconds': 1, 'End': True}}), 'MaxConcurrency': 1, 'Next': 'Second'}
    second = {'Type': 'Map', 'ItemProcessor': processor(), 'End': True}
    arn = machine(api, {'First': first, 'Second': second})['stateMachineArn']
    execution = start(api, arn, [1, 2])
    run = wait_run(api, execution, lambda r: r['executionCounts']['running'] == 1)
    process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    assert json.loads(finished(api, execution)['output']) == [1, 2]
    page = api.list_map_runs(executionArn=execution, maxResults=1)
    assert len(page['mapRuns']) == 1 and page['nextToken']
    next_page = api.list_map_runs(executionArn=execution, maxResults=1, nextToken=page['nextToken'])
    assert len(next_page['mapRuns']) == 1 and 'nextToken' not in next_page
    assert next_page['mapRuns'][0]['mapRunArn'] != page['mapRuns'][0]['mapRunArn']
    assert len(api.list_executions(mapRunArn=run['mapRunArn'])['executions']) == 2
