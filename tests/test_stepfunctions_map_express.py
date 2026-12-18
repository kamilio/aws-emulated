import json
import os

import pytest
from botocore.exceptions import ClientError

from test_stepfunctions import ROLE, client, finished, history, machine, start
from test_stepfunctions_map_runs import processor, wait_run


def express_processor(states=None):
    child = processor(states)
    child['ProcessorConfig']['ExecutionType'] = 'EXPRESS'
    return child


def test_express_map_orders_outputs_and_exposes_children_by_map_run(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    child = express_processor({
        'Wait': {'Type': 'Wait', 'SecondsPath': '$.delay', 'Next': 'Done'},
        'Done': {'Type': 'Pass', 'Parameters': {'value.$': '$.value', 'index.$': '$.index'}, 'End': True},
    })
    arn = machine(api, {'Map': {'Type': 'Map', 'ItemProcessor': child, 'MaxConcurrency': 3,
        'ItemSelector': {'value.$': '$$.Map.Item.Value.value', 'delay.$': '$$.Map.Item.Value.delay', 'index.$': '$$.Map.Item.Index'},
        'Label': 'express', 'End': True}})['stateMachineArn']
    values = [{'value': 'slow', 'delay': 1}, {'value': 'fast', 'delay': 0}, {'value': 'last', 'delay': 0}]
    execution = start(api, arn, values)
    expected = [{'value': value['value'], 'index': index} for index, value in enumerate(values)]
    assert json.loads(finished(api, execution)['output']) == expected
    run = wait_run(api, execution)
    assert run['status'] == 'SUCCEEDED'
    assert run['itemCounts']['succeeded'] == run['itemCounts']['total'] == 3
    assert run['executionCounts']['succeeded'] == run['executionCounts']['total'] == 3
    children = [child for page in api.get_paginator('list_executions').paginate(
        mapRunArn=run['mapRunArn'], PaginationConfig={'PageSize': 1}) for child in page['executions']]
    assert len(children) == len({child['executionArn'] for child in children}) == 3
    outputs = []
    for child in children:
        assert child['status'] == 'SUCCEEDED'
        assert ':express:' in child['executionArn']
        detail = api.describe_execution(executionArn=child['executionArn'])
        assert detail['mapRunArn'] == run['mapRunArn']
        assert detail['status'] == 'SUCCEEDED'
        assert detail['stopDate'] >= detail['startDate']
        value = json.loads(detail['input'])
        output = json.loads(detail['output'])
        assert output == {'value': value['value'], 'index': value['index']}
        outputs.append(output)
        for method in [api.get_execution_history, api.stop_execution]:
            with pytest.raises(ClientError, match='InvalidArn'):
                method(executionArn=child['executionArn'])
    assert sorted(outputs, key=lambda value: value['index']) == expected
    assert [row['executionArn'] for row in api.list_executions(stateMachineArn=arn)['executions']] == [execution]
    assert api.list_executions(mapRunArn=run['mapRunArn'], statusFilter='RUNNING')['executions'] == []
    assert any(event['type'] == 'MapRunStarted' for event in history(api, execution))


def test_express_map_batching_counts_items_and_child_executions(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    arn = machine(api, {'Map': {'Type': 'Map', 'ItemProcessor': express_processor(), 'End': True,
        'ItemsPath': '$.items', 'MaxConcurrency': 2,
        'ItemSelector': {'value.$': '$$.Map.Item.Value', 'index.$': '$$.Map.Item.Index'},
        'ItemBatcher': {'MaxItemsPerBatchPath': '$.limit', 'BatchInput': {'job.$': '$.job'}}}})['stateMachineArn']
    values = [5, 4, 3, 2, 1]
    execution = start(api, arn, {'items': values, 'limit': 2, 'job': 'express-batches'})
    selected = [{'value': value, 'index': index} for index, value in enumerate(values)]
    expected = [{'BatchInput': {'job': 'express-batches'}, 'Items': selected[offset:offset + 2]} for offset in [0, 2, 4]]
    assert json.loads(finished(api, execution)['output']) == expected
    run = wait_run(api, execution)
    assert run['itemCounts']['succeeded'] == run['itemCounts']['total'] == 5
    assert run['executionCounts']['succeeded'] == run['executionCounts']['total'] == 3
    children = api.list_executions(mapRunArn=run['mapRunArn'])['executions']
    assert sorted(child['itemCount'] for child in children) == [1, 2, 2]
    outputs = []
    for child in children:
        assert ':express:' in child['executionArn']
        detail = api.describe_execution(executionArn=child['executionArn'])
        assert detail['mapRunArn'] == run['mapRunArn']
        output = json.loads(detail['output'])
        assert json.loads(detail['input']) == output
        assert len(output['Items']) == child['itemCount']
        outputs.append(output)
    assert sorted(outputs, key=lambda value: value['Items'][0]['index']) == expected


@pytest.mark.parametrize('resource', [
    'arn:aws:states:::ecs:runTask.sync',
    'arn:aws:states:::sqs:sendMessage.waitForTaskToken',
    'arn:aws:states:::lambda:invoke.waitForTaskToken',
])
def test_express_map_rejects_unsupported_child_patterns_and_preserves_updates(emulator, resource):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    arn = machine(api, publish=True)['stateMachineArn']
    original = api.describe_state_machine(stateMachineArn=arn)
    graph = {'StartAt': 'Task', 'States': {'Task': {'Type': 'Task', 'Resource': resource, 'End': True}}}
    for level in range(3):
        if level == 1:
            graph = {'StartAt': 'Inner', 'States': {'Inner': {'Type': 'Map', 'ItemProcessor': graph, 'End': True}}}
        if level == 2:
            graph = {'StartAt': 'Both', 'States': {'Both': {'Type': 'Parallel', 'Branches': [graph], 'End': True}}}
        child = dict(graph, ProcessorConfig={'Mode': 'DISTRIBUTED', 'ExecutionType': 'EXPRESS'})
        definition = json.dumps({'StartAt': 'Map', 'States': {'Map': {'Type': 'Map', 'ItemProcessor': child, 'End': True}}})
        validation = api.validate_state_machine_definition(definition=definition, type='STANDARD')
        assert validation['result'] == 'FAIL'
        assert any(diagnostic['severity'] == 'ERROR' for diagnostic in validation['diagnostics'])
        with pytest.raises(ClientError, match='InvalidDefinition'):
            api.create_state_machine(name=f'invalid-{level}', definition=definition, roleArn=ROLE)
        with pytest.raises(ClientError, match='InvalidDefinition'):
            api.update_state_machine(stateMachineArn=arn, definition=definition, publish=True)
        actual = api.describe_state_machine(stateMachineArn=arn)
        assert all(actual[key] == value for key, value in original.items() if key != 'ResponseMetadata')
    assert len(api.list_state_machines()['stateMachines']) == 1
    assert len(api.list_state_machine_versions(stateMachineArn=arn)['stateMachineVersions']) == 1


def test_express_parent_cannot_contain_distributed_map(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    for execution_type in ['STANDARD', 'EXPRESS']:
        child = processor()
        child['ProcessorConfig']['ExecutionType'] = execution_type
        states = {'Map': {'Type': 'Map', 'ItemProcessor': child, 'End': True}}
        definition = json.dumps({'StartAt': 'Map', 'States': states})
        assert api.validate_state_machine_definition(definition=definition, type='EXPRESS')['result'] == 'FAIL'
        with pytest.raises(ClientError, match='InvalidDefinition'):
            machine(api, states, type='EXPRESS')


@pytest.mark.parametrize('resource', [
    'arn:aws:states:::states:startExecution.sync',
    'arn:aws:states:::states:startExecution.sync:2',
    'arn:aws:states:us-east-1:000000000000:activity:worker',
])
def test_express_child_rejects_unsupported_tasks_when_reached(emulator, resource):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    child = express_processor({'Task': {'Type': 'Task', 'Resource': resource, 'End': True}})
    arn = machine(api, {'Map': dict(Type='Map', ItemProcessor=child, End=True)})['stateMachineArn']
    execution = start(api, arn, [1])
    assert finished(api, execution, 'FAILED')['error'] == 'States.ExceedToleratedFailureThreshold'
    run = wait_run(api, execution)
    row, = api.list_executions(mapRunArn=run['mapRunArn'])['executions']
    assert api.describe_execution(executionArn=row['executionArn'])['error'] == 'States.Runtime'


def test_express_redrive_restarts_only_failed_child_with_same_arn(emulator):
    from test_sns import client as service, queue, messages

    _, endpoint, _ = emulator()
    api, sqs = client(endpoint), service(endpoint, 'sqs')
    audit, _ = queue(sqs, 'audit')
    ready, _ = queue(sqs, 'ready')
    missing = ready.rsplit('/', 1)[0] + '/repair'
    child = express_processor({
        'Audit': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage',
                  'Parameters': {'QueueUrl': audit, 'MessageBody.$': '$.id'}, 'ResultPath': None, 'Next': 'Send'},
        'Send': {'Type': 'Task', 'Resource': 'arn:aws:states:::sqs:sendMessage',
                 'Parameters': {'QueueUrl.$': '$.queue', 'MessageBody.$': '$.id'}, 'ResultPath': None, 'End': True},
    })
    arn = machine(api, {'Map': dict(Type='Map', ItemProcessor=child, MaxConcurrency=1, End=True)})['stateMachineArn']
    items = [{'id': 'first', 'queue': ready}, {'id': 'retry', 'queue': missing}]
    execution = start(api, arn, items)
    assert finished(api, execution, 'FAILED')['redriveStatus'] == 'REDRIVABLE'
    run = wait_run(api, execution)['mapRunArn']
    failed, = api.list_executions(mapRunArn=run, statusFilter='FAILED')['executions']
    child_arn = failed['executionArn']
    assert api.describe_execution(executionArn=child_arn)['redriveStatus'] == 'REDRIVABLE_BY_MAP_RUN'
    with pytest.raises(ClientError):
        api.redrive_execution(executionArn=child_arn)
    queue(sqs, 'repair')
    api.redrive_execution(executionArn=execution)
    assert json.loads(finished(api, execution)['output']) == items
    assert sorted(m['Body'] for m in messages(sqs, audit, 3)) == ['first', 'retry', 'retry']
    detail = api.describe_execution(executionArn=child_arn)
    assert detail['status'] == 'SUCCEEDED' and 'error' not in detail and 'redriveDate' not in detail
    assert api.describe_map_run(mapRunArn=run)['redriveCount'] == 1
    assert len(api.list_executions(mapRunArn=run)['executions']) == 2


def test_express_child_finishes_after_stop_before_parent_redrive(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    child = express_processor({'Pause': {'Type': 'Wait', 'SecondsPath': '$.delay', 'End': True}})
    arn = machine(api, {'Map': dict(Type='Map', ItemProcessor=child, MaxConcurrency=1, End=True)})['stateMachineArn']
    items = [{'delay': 3}, {'delay': 0}]
    execution = start(api, arn, items)
    run = wait_run(api, execution, lambda r: r['executionCounts']['running'] == 1)['mapRunArn']
    first, = api.list_executions(mapRunArn=run)['executions']
    api.stop_execution(executionArn=execution)
    assert api.describe_execution(executionArn=first['executionArn'])['status'] == 'RUNNING'
    api.redrive_execution(executionArn=execution)
    process.kill()
    process.wait(timeout=15)
    emulator()
    assert json.loads(finished(api, execution, timeout=20)['output']) == items
    assert api.describe_map_run(mapRunArn=run)['executionCounts']['succeeded'] == 2
    assert api.describe_execution(executionArn=first['executionArn'])['startDate'] == first['startDate']


def test_express_result_export_waits_for_active_children_on_redrive(emulator):
    from test_stepfunctions_result_writer import setup, writer, manifest, records

    _, _, _, api, s3 = setup(emulator)
    child = express_processor({'Pause': {'Type': 'Wait', 'SecondsPath': '$.delay', 'End': True}})
    arn = machine(api, {'Map': dict(Type='Map', ItemProcessor=child, MaxConcurrency=1,
                                    ResultWriter=writer(), End=True)})['stateMachineArn']
    items = [{'delay': 2}, {'delay': 0}]
    execution = start(api, arn, items)
    run = wait_run(api, execution, lambda r: r['executionCounts']['running'] == 1)
    api.stop_execution(executionArn=execution)
    api.redrive_execution(executionArn=execution)
    assert json.loads(finished(api, execution, timeout=20)['output'])['MapRunArn'] == run['mapRunArn']
    result = manifest(s3, run)
    assert [json.loads(row['Output']) for row in records(s3, result)] == items
    assert not result['ResultFiles']['FAILED'] and not result['ResultFiles']['PENDING']
