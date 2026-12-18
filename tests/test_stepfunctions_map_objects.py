import json
import os

import pytest

from test_stepfunctions import client, machine, start, finished
from test_stepfunctions_map_runs import processor, wait_run


def create(api, mode, **fields):
    child = processor()
    if mode == 'INLINE':
        child['ProcessorConfig'] = {'Mode': 'INLINE'}
    return machine(api, {'Map': dict(Type='Map', ItemProcessor=child, End=True, **fields)})['stateMachineArn']


@pytest.mark.parametrize('mode', ['INLINE', 'DISTRIBUTED'])
def test_nested_items_path_iterates_object_pairs(emulator, mode):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    arn = create(api, mode, ItemsPath='$.payload.items')
    items = {'zebra': {'nested': [1, 2]}, 'alpha': None, 'space key': 7}
    execution = start(api, arn, {'payload': {'items': items}, 'ignored': [99]})
    output = json.loads(finished(api, execution)['output'])
    assert len(output) == len(items)
    assert all(isinstance(item, dict) and len(item) == 1 for item in output)
    assert {key: value for item in output for key, value in item.items()} == items
    if mode == 'DISTRIBUTED':
        run = wait_run(api, execution)
        assert run['itemCounts']['total'] == run['itemCounts']['succeeded'] == len(items)
        assert run['executionCounts']['succeeded'] == len(items)


@pytest.mark.parametrize('mode', ['INLINE', 'DISTRIBUTED'])
def test_object_item_selector_exposes_key_value_index_and_source(emulator, mode):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    arn = create(api, mode, ItemsPath='$.items', ItemSelector={
        'key.$': '$$.Map.Item.Key', 'value.$': '$$.Map.Item.Value',
        'index.$': '$$.Map.Item.Index', 'source.$': '$$.Map.Item.Source',
    })
    items = {'zebra': {'n': 3}, 'alpha': [4, 5], '': False}
    output = json.loads(finished(api, start(api, arn, {'items': items}))['output'])
    assert len(output) == len(items)
    assert {item['key']: item['value'] for item in output} == items
    assert [item['index'] for item in output] == list(range(len(items)))
    assert all(item['source'] == 'STATE_DATA' for item in output)


@pytest.mark.parametrize('items', [{'zebra': {'n': 3}, 'alpha': None}, {}])
def test_jsonata_inline_items_expression_accepts_object(emulator, items):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    arn = create(api, 'INLINE', QueryLanguage='JSONata', Items='{% $states.input.payload.items %}', ItemSelector={
        'key': '{% $states.context.Map.Item.Key %}',
        'value': '{% $states.context.Map.Item.Value %}',
        'index': '{% $states.context.Map.Item.Index %}',
        'source': '{% $states.context.Map.Item.Source %}',
    })
    output = json.loads(finished(api, start(api, arn, {'payload': {'items': items}}))['output'])
    assert len(output) == len(items)
    assert {item['key']: item['value'] for item in output} == items
    assert [item['index'] for item in output] == list(range(len(items)))
    assert all(item['source'] == 'STATE_DATA' for item in output)


@pytest.mark.parametrize('mode', ['INLINE', 'DISTRIBUTED'])
def test_empty_object_has_no_iterations(emulator, mode):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    arn = create(api, mode, ItemsPath='$.items')
    execution = start(api, arn, {'items': {}})
    assert json.loads(finished(api, execution)['output']) == []
    if mode == 'DISTRIBUTED':
        run = wait_run(api, execution)
        assert run['itemCounts']['total'] == run['executionCounts']['total'] == 0


@pytest.mark.parametrize('mode', ['INLINE', 'DISTRIBUTED'])
@pytest.mark.parametrize('items', [None, True, 7, 'text'])
def test_items_path_rejects_scalar(emulator, mode, items):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    arn = create(api, mode, ItemsPath='$.items')
    execution = start(api, arn, {'items': items})
    assert finished(api, execution, status='FAILED')['error'] == 'States.Runtime'


def test_distributed_object_selector_precedes_batching(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    arn = create(api, 'DISTRIBUTED', ItemsPath='$.items', ItemBatcher={'MaxItemsPerBatch': 2}, ItemSelector={
        'key.$': '$$.Map.Item.Key', 'value.$': '$$.Map.Item.Value',
        'index.$': '$$.Map.Item.Index', 'source.$': '$$.Map.Item.Source',
    })
    items = {'zebra': 1, 'alpha': {'n': 2}, 'middle': [3]}
    execution = start(api, arn, {'items': items})
    batches = json.loads(finished(api, execution)['output'])
    assert [len(batch['Items']) for batch in batches] == [2, 1]
    output = [item for batch in batches for item in batch['Items']]
    assert {item['key']: item['value'] for item in output} == items
    assert [item['index'] for item in output] == [0, 1, 2]
    assert all(item['source'] == 'STATE_DATA' for item in output)
    run = wait_run(api, execution)
    assert run['itemCounts']['total'] == run['itemCounts']['succeeded'] == 3
    assert run['executionCounts']['total'] == run['executionCounts']['succeeded'] == 2


@pytest.mark.parametrize('mode', ['INLINE', 'DISTRIBUTED'])
def test_array_items_still_expose_state_data_source(emulator, mode):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api = client(endpoint)
    arn = create(api, mode, ItemsPath='$.items', ItemSelector={
        'value.$': '$$.Map.Item.Value', 'index.$': '$$.Map.Item.Index',
        'source.$': '$$.Map.Item.Source',
    })
    items = [3, {'n': 1}, None]
    output = json.loads(finished(api, start(api, arn, {'items': items}))['output'])
    assert output == [{'value': value, 'index': index, 'source': 'STATE_DATA'} for index, value in enumerate(items)]


@pytest.mark.parametrize('mode', ['INLINE', 'DISTRIBUTED'])
def test_pending_object_keys_survive_restart(emulator, mode):
    from test_stepfunctions import wait_for_history

    process, endpoint, _ = emulator()
    api = client(endpoint)
    child = processor({'Pause': {'Type': 'Wait', 'Seconds': 1, 'End': True}})
    if mode == 'INLINE':
        child['ProcessorConfig'] = {'Mode': 'INLINE'}
    arn = machine(api, {'Map': dict(Type='Map', ItemProcessor=child, End=True, MaxConcurrency=1,
        ItemSelector={'k.$': '$$.Map.Item.Key', 'v.$': '$$.Map.Item.Value'})})['stateMachineArn']
    items = {'first': 1, 'second': 2, 'third': 3}
    execution = start(api, arn, items)
    if mode == 'INLINE':
        wait_for_history(api, execution, 'WaitStateEntered')
    else:
        wait_run(api, execution, lambda r: r['executionCounts']['running'] == 1)
    process.kill()
    process.wait(timeout=10)
    emulator()
    rows = json.loads(finished(api, execution, timeout=20)['output'])
    assert len(rows) == 3 and {r['k']: r['v'] for r in rows} == items
