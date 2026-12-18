import json

import pytest
from botocore.exceptions import ClientError

from test_stepfunctions import client
from test_stepfunctions_map_runs import processor
from test_stepfunctions_test_state import call


def test_inline_map_inspects_selected_items_and_uses_mock_for_result(emulator):
    _, endpoint, _ = emulator()
    state = {
        'Type': 'Map', 'InputPath': '$.job', 'ItemsPath': '$.orders',
        'ItemSelector': {'id.$': '$$.Map.Item.Value.id', 'index.$': '$$.Map.Item.Index'},
        'MaxConcurrencyPath': '$.workers',
        'ItemProcessor': {
            'ProcessorConfig': {'Mode': 'INLINE'}, 'StartAt': 'NeverRun',
            'States': {'NeverRun': {'Type': 'Fail', 'Error': 'ChildWasExecuted'}},
        },
        'ResultSelector': {'first.$': '$[0]'}, 'ResultPath': '$.processed',
        'OutputPath': '$.processed', 'End': True,
    }
    value = {'job': {'orders': [{'id': 'a'}, {'id': 'b'}], 'workers': 2}}
    response = call(client(endpoint), state, value, inspectionLevel='DEBUG',
                    mock={'result': '[{"receipt":"mocked"}]', 'fieldValidationMode': 'NONE'})
    assert response['status'] == 'SUCCEEDED'
    assert json.loads(response['output']) == {'first': {'receipt': 'mocked'}}
    inspection = response['inspectionData']
    assert json.loads(inspection['afterInputPath']) == value['job']
    assert json.loads(inspection['afterItemsPath']) == value['job']['orders']
    assert json.loads(inspection['afterItemSelector']) == [{'id': 'a', 'index': 0}, {'id': 'b', 'index': 1}]
    assert inspection['maxConcurrency'] == 2
    assert json.loads(inspection['result']) == [{'receipt': 'mocked'}]
    assert json.loads(inspection['afterResultPath']) == {**value, 'processed': {'first': {'receipt': 'mocked'}}}


def test_distributed_map_inspects_json_pointer_selection_and_batches(emulator):
    _, endpoint, _ = emulator()
    state = {
        'Type': 'Map',
        'ItemReader': {
            'Resource': 'arn:aws:states:::s3:getObject',
            'Parameters': {'Bucket': 'orders-never-read', 'Key': 'orders.json'},
            'ReaderConfig': {'InputType': 'JSON', 'ItemsPointer': '/payload/orders'},
        },
        'ItemSelector': {'id.$': '$$.Map.Item.Value.id', 'index.$': '$$.Map.Item.Index'},
        'ItemBatcher': {'MaxItemsPerBatchPath': '$.batchSize', 'BatchInput': {'job.$': '$.job'}},
        'MaxConcurrency': 3, 'ToleratedFailureCountPath': '$.allowedFailures',
        'ItemProcessor': processor({'NeverRun': {'Type': 'Fail', 'Error': 'ChildWasExecuted'}}),
        'End': True,
    }
    orders = [{'id': 'a'}, {'id': 'b'}, {'id': 'c'}]
    selected = [{'id': order['id'], 'index': index} for index, order in enumerate(orders)]
    response = call(client(endpoint), state, {'batchSize': 2, 'job': 'daily', 'allowedFailures': 1},
                    inspectionLevel='DEBUG', mock={'result': '["mocked"]', 'fieldValidationMode': 'NONE'},
                    stateConfiguration={'mapItemReaderData': json.dumps({'payload': {'orders': orders}})})
    assert response['status'] == 'SUCCEEDED'
    assert json.loads(response['output']) == ['mocked']
    inspection = response['inspectionData']
    assert json.loads(inspection['afterItemsPointer']) == orders
    assert json.loads(inspection['afterItemSelector']) == selected
    assert json.loads(inspection['afterItemBatcher']) == [
        {'BatchInput': {'job': 'daily'}, 'Items': selected[:2]},
        {'BatchInput': {'job': 'daily'}, 'Items': selected[2:]},
    ]
    assert inspection['maxConcurrency'] == 3
    assert inspection['toleratedFailureCount'] == 1


def test_distributed_map_parses_raw_csv_before_item_selector(emulator):
    _, endpoint, _ = emulator()
    state = {
        'Type': 'Map',
        'ItemReader': {
            'Resource': 'arn:aws:states:::s3:getObject',
            'Parameters': {'Bucket': 'orders-never-read', 'Key': 'orders.csv'},
            'ReaderConfig': {'InputType': 'CSV', 'CSVHeaderLocation': 'FIRST_ROW'},
        },
        'ItemSelector': {'name.$': '$$.Map.Item.Value.name', 'quantity.$': '$$.Map.Item.Value.quantity'},
        'ItemProcessor': processor(), 'MaxConcurrency': 1, 'End': True,
    }
    response = call(client(endpoint), state, inspectionLevel='TRACE',
                    mock={'result': '[]', 'fieldValidationMode': 'NONE'},
                    stateConfiguration={'mapItemReaderData': 'name,quantity\r\n"Widget, blue",2\r\n"Widget ""red""",3\r\n'})
    assert response['status'] == 'SUCCEEDED'
    assert json.loads(response['output']) == []
    assert json.loads(response['inspectionData']['afterItemSelector']) == [
        {'name': 'Widget, blue', 'quantity': '2'}, {'name': 'Widget "red"', 'quantity': '3'},
    ]
    assert response['inspectionData']['maxConcurrency'] == 1


@pytest.mark.parametrize('threshold,inspection_field,limit', [
    ('ToleratedFailureCount', 'toleratedFailureCount', 1),
    ('ToleratedFailureCountPath', 'toleratedFailureCount', 1),
    ('ToleratedFailurePercentage', 'toleratedFailurePercentage', 25),
    ('ToleratedFailurePercentagePath', 'toleratedFailurePercentage', 25),
])
def test_map_failure_threshold_boundary_retries_then_catches(emulator, threshold, inspection_field, limit):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    error = 'States.ExceedToleratedFailureThreshold'
    state = {
        'Type': 'Map', 'ItemsPath': '$.orders', 'ItemProcessor': processor(),
        threshold: '$.limit' if threshold.endswith('Path') else limit,
        'Retry': [{'ErrorEquals': [error], 'MaxAttempts': 1, 'IntervalSeconds': 3}],
        'Catch': [{'ErrorEquals': [error], 'ResultPath': '$.failure', 'Next': 'Alert'}],
        'End': True,
    }
    value = {'orders': ['a', 'b', 'c', 'd'], 'limit': limit}
    mock = {'result': '["mocked"]', 'fieldValidationMode': 'NONE'}
    boundary = call(api, state, value, mock=mock, inspectionLevel='DEBUG',
                    stateConfiguration={'mapIterationFailureCount': 1})
    assert boundary['status'] == 'SUCCEEDED'
    assert json.loads(boundary['output']) == ['mocked']
    assert boundary['inspectionData'][inspection_field] == limit
    retried = call(api, state, value, mock=mock, inspectionLevel='DEBUG',
                   stateConfiguration={'mapIterationFailureCount': 2})
    assert retried['status'] == 'RETRIABLE'
    assert retried['error'] == error
    assert retried['inspectionData']['errorDetails']['retryIndex'] == 0
    assert retried['inspectionData']['errorDetails']['retryBackoffIntervalSeconds'] == 3
    caught = call(api, state, value, mock=mock, inspectionLevel='DEBUG',
                  stateConfiguration={'mapIterationFailureCount': 2, 'retrierRetryCount': 1})
    assert caught['status'] == 'CAUGHT_ERROR' and caught['nextState'] == 'Alert'
    output = json.loads(caught['output'])
    assert output['orders'] == value['orders'] and output['limit'] == limit
    assert output['failure']['Error'] == error
    assert caught['inspectionData']['errorDetails']['catchIndex'] == 0


def test_map_zero_tolerance_failure_without_handler(emulator):
    _, endpoint, _ = emulator()
    state = {'Type': 'Map', 'ItemProcessor': processor(), 'ToleratedFailureCount': 0, 'End': True}
    response = call(client(endpoint), state, ['a', 'b'],
                    mock={'result': '[]', 'fieldValidationMode': 'NONE'},
                    stateConfiguration={'mapIterationFailureCount': 1})
    assert response['status'] == 'FAILED'
    assert response['error'] == 'States.ExceedToleratedFailureThreshold'


def test_parallel_default_validation_and_child_failure(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    branch = {'StartAt': 'Child', 'States': {'Child': {'Type': 'Fail'}}}
    state = {'Type': 'Parallel', 'Branches': [branch], 'End': True,
             'Catch': [{'ErrorEquals': ['ChildFailed'], 'Next': 'Alert'}]}
    assert json.loads(call(api, state, mock={'result': '[42]'})['output']) == [42]
    error = {'errorOutput': {'error': 'ChildFailed', 'cause': 'test'}}
    for mock, config in [({'result': '[]'}, {}), (error, {}), (error, {'errorCausedByState': 'Missing'})]:
        with pytest.raises(ClientError, match='ValidationException'):
            call(api, state, mock=mock, stateConfiguration=config)
    response = call(api, state, mock=error, stateConfiguration={'errorCausedByState': 'Child'})
    assert response['status'] == 'CAUGHT_ERROR' and response['nextState'] == 'Alert'


def test_map_jsonl_limit_and_invalid_failure_count(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    state = {'Type': 'Map', 'ItemProcessor': processor(), 'End': True,
             'ItemReader': {'Resource': 'arn:aws:states:::s3:getObject',
                            'Parameters': {'Bucket': 'mock', 'Key': 'rows'},
                            'ReaderConfig': {'InputType': 'JSONL', 'MaxItemsPath': '$.limit'}}}
    config = {'mapItemReaderData': '{"id":1}\n{"id":2}\n'}
    result = call(api, state, {'limit': 1}, mock={'result': '[]'},
                  inspectionLevel='DEBUG', stateConfiguration=config)
    assert json.loads(result['inspectionData']['afterItemSelector']) == [{'id': 1}]
    with pytest.raises(ClientError, match='ValidationException'):
        call(api, state, {'limit': 1}, mock={'result': '[]'},
             stateConfiguration={**config, 'mapIterationFailureCount': 2})


def test_jsonata_map_inspects_object_without_items_path(emulator):
    _, endpoint, _ = emulator()
    state = {'Type': 'Map', 'QueryLanguage': 'JSONata', 'Items': '{% $states.input.rows %}',
             'MaxConcurrency': '{% $states.input.limit %}',
             'ItemSelector': {'key': '{% $states.context.Map.Item.Key %}',
                              'value': '{% $states.context.Map.Item.Value %}'},
             'ItemProcessor': {'StartAt': 'Done', 'States': {'Done': {'Type': 'Succeed'}}},
             'End': True}
    result = call(client(endpoint), state, {'rows': {'a': 7}, 'limit': 2},
                  inspectionLevel='DEBUG', mock={'result': '[]'})
    inspection = result['inspectionData']
    assert 'afterItemsPath' not in inspection
    assert inspection['maxConcurrency'] == 2
    assert json.loads(inspection['afterItemSelector']) == [{'key': 'a', 'value': 7}]
