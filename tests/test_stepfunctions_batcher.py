import json
import os
import pytest
import requests
from botocore.exceptions import ClientError
from test_stepfunctions import client, machine, start, finished
from test_stepfunctions_map_runs import processor, wait_run
from test_sns import client as service, queue, messages


def create(api, batcher, child=None, **fields):
    state = dict(Type='Map', ItemProcessor=processor(child), ItemBatcher=batcher, End=True, **fields)
    return machine(api, {'Map': state})['stateMachineArn']


def test_item_selector_precedes_batching_and_batch_input_paths_resolve(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    arn = create(api, {'MaxItemsPerBatchPath': '$.limit', 'BatchInput': {'job.$': '$.job'}}, ItemsPath='$.items', ItemSelector={'value.$': '$$.Map.Item.Value', 'index.$': '$$.Map.Item.Index'}, MaxConcurrency=2)
    execution = start(api, arn, {'limit': 2, 'job': 'fixture', 'items': [5, 4, 3, 2, 1]})
    output = json.loads(finished(api, execution)['output'])
    assert output == [{'BatchInput': {'job': 'fixture'}, 'Items': [{'value': v, 'index': i} for i, v in enumerate([5, 4, 3, 2, 1])][offset:offset + 2]} for offset in [0, 2, 4]]
    run = wait_run(api, execution)
    assert run['itemCounts']['succeeded'] == run['itemCounts']['total'] == 5
    assert run['executionCounts']['succeeded'] == run['executionCounts']['total'] == 3
    children = api.list_executions(mapRunArn=run['mapRunArn'])['executions']
    assert sorted(c['itemCount'] for c in children) == [1, 2, 2]
    assert all(json.loads(api.describe_execution(executionArn=c['executionArn'])['input']) in output for c in children)
    raw = requests.post(endpoint, json={'executionArn': children[0]['executionArn']}, headers={'X-Amz-Target': 'AWSStepFunctions.DescribeExecution'}, timeout=5)
    raw.raise_for_status()
    assert 'itemCount' not in raw.json()


def test_utf8_byte_limit_counts_full_child_envelope_and_combines_with_item_limit(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    arn = create(api, {'MaxInputBytesPerBatchPath': '$.bytes', 'MaxItemsPerBatch': 2}, ItemsPath='$.items')
    execution = start(api, arn, {'bytes': 20, 'items': ['λ', 'λ', 'x']})
    output = json.loads(finished(api, execution)['output'])
    assert output == [{'Items': ['λ']}, {'Items': ['λ', 'x']}]
    assert all(len(json.dumps(batch, ensure_ascii=False, separators=(',', ':')).encode()) <= 20 for batch in output)
    invalid = start(api, arn, {'bytes': 1, 'items': ['x']})
    assert finished(api, invalid, status='FAILED')['error'] == 'States.DataLimitExceeded'
    assert wait_run(api, invalid)['executionCounts']['total'] == 0
    invalid = start(api, arn, {'bytes': 0, 'items': ['x']})
    assert finished(api, invalid, status='FAILED')['error'] == 'States.Runtime'


def test_failed_batch_counts_all_items_against_failure_threshold(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    child = {'Choice': {'Type': 'Choice', 'Choices': [{'Variable': '$.Items[0]', 'NumericEquals': 0, 'Next': 'Fail'}], 'Default': 'Pass'}, 'Fail': {'Type': 'Fail', 'Error': 'BadBatch'}, 'Pass': {'Type': 'Pass', 'End': True}}
    arn = create(api, {'MaxItemsPerBatch': 2}, child, MaxConcurrency=1, ToleratedFailureCount=1)
    execution = start(api, arn, [0, 1, 2, 3])
    assert finished(api, execution, status='FAILED')['error'] == 'States.ExceedToleratedFailureThreshold'
    run = wait_run(api, execution)
    assert run['itemCounts']['failed'] == 2 and run['itemCounts']['pending'] == 2
    assert run['executionCounts']['failed'] == run['executionCounts']['total'] == 1


def test_batch_redrive_keeps_completed_batches_and_completed_task_effects(emulator):
    process, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    audit, _ = queue(sqs, 'audit')
    ready, _ = queue(sqs, 'ready')
    missing = ready.rsplit('/', 1)[0] + '/recoverable'
    child = {'Audit': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage', 'Parameters': {'QueueUrl': audit, 'MessageBody.$': 'States.JsonToString($.Items)'}, 'ResultPath': None, 'Next': 'Deliver'}, 'Deliver': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage', 'Parameters': {'QueueUrl.$': '$.Items[0].queue', 'MessageBody.$': 'States.JsonToString($.Items)'}, 'ResultPath': None, 'End': True}}
    arn = create(api, {'MaxItemsPerBatch': 2}, child, MaxConcurrency=1)
    items = [{'id': i, 'queue': ready if i < 2 else missing} for i in range(4)]
    execution = start(api, arn, items)
    finished(api, execution, status='FAILED')
    run = wait_run(api, execution)
    succeeded = next(c for c in api.list_executions(mapRunArn=run['mapRunArn'])['executions'] if c['status'] == 'SUCCEEDED')
    queue(sqs, 'recoverable')
    api.redrive_execution(executionArn=execution)
    process.kill(); process.wait(timeout=15); emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    assert json.loads(finished(api, execution)['output']) == [{'Items': items[:2]}, {'Items': items[2:]}]
    assert api.describe_execution(executionArn=succeeded['executionArn'])['redriveCount'] == 0
    assert len(messages(sqs, audit, count=10, wait=1)) == 2
    assert len(messages(sqs, ready, count=10, wait=1)) == len(messages(sqs, missing, count=10, wait=1)) == 1
    restored = api.describe_map_run(mapRunArn=run['mapRunArn'])
    assert restored['itemCounts']['succeeded'] == 4 and restored['executionCounts']['succeeded'] == 2


def test_oversized_batch_input_and_invalid_definitions(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    for batcher in [{}, {'BatchInput': {}}, {'MaxItemsPerBatch': 0}, {'MaxInputBytesPerBatch': 262145}, {'MaxItemsPerBatch': 2, 'MaxItemsPerBatchPath': '$.n'}, {'MaxInputBytesPerBatch': 10, 'MaxInputBytesPerBatchPath': '$.n'}]:
        with pytest.raises(ClientError): create(api, batcher)
    arn = create(api, {'MaxItemsPerBatch': 2, 'BatchInput': {'data': 'x' * 140000}}, ItemSelector={'data': 'x' * 130000})
    execution = start(api, arn, [1])
    assert finished(api, execution, status='FAILED')['error'] == 'States.DataLimitExceeded'
    run = wait_run(api, execution)
    assert run['status'] == 'FAILED' and run['executionCounts']['total'] == 0


def test_byte_boundary_selected_item_is_persisted_once_across_restart(emulator):
    import sqlite3
    process, endpoint, state = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    arn = create(api, {'MaxInputBytesPerBatch': 90}, {'Wait': {'Type': 'Wait', 'Seconds': 1, 'End': True}}, ItemSelector={'id.$': 'States.UUID()', 'index.$': '$$.Map.Item.Index'}, MaxConcurrency=1)
    execution = start(api, arn, [0, 1])
    run = wait_run(api, execution, lambda r: r['executionCounts']['running'] == 1)
    with sqlite3.connect(state) as db:
        saved = json.loads(db.execute('SELECT runtime FROM stepfunctions_map_runs WHERE arn=?', (run['mapRunArn'],)).fetchone()[0])['batchNext']
    assert saved['index'] == 1
    process.kill(); process.wait(timeout=15); emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    output = json.loads(finished(api, execution)['output'])
    assert len(output) == 2 and output[1]['Items'] == [saved]


def test_large_item_array_is_batched_without_one_execution_per_item(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    arn = create(api, {'MaxItemsPerBatch': 500})
    execution = start(api, arn, list(range(5000)))
    output = json.loads(finished(api, execution)['output'])
    assert len(output) == 10 and [item for batch in output for item in batch['Items']] == list(range(5000))
    run = wait_run(api, execution)
    assert run['itemCounts']['succeeded'] == 5000 and run['executionCounts']['succeeded'] == 10
