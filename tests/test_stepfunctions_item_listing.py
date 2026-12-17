"""Native S3 listing datasets and flattened object records."""
import json
import os
import uuid

import pytest
from botocore.exceptions import ClientError

from test_stepfunctions import client, machine, start, finished
from test_stepfunctions_item_reader import setup
from test_stepfunctions_map_runs import processor, wait_run
from test_sns import client as service


def create(api, config=None, params=None, **fields):
    reader = {'Resource': 'arn:aws:states:::s3:listObjectsV2',
              'Parameters': params or {'Bucket': 'reader-data', 'Prefix': 'data/'}}
    if config is not None:
        reader['ReaderConfig'] = config
    state = dict(Type='Map', ItemProcessor=processor(), ItemReader=reader, End=True)
    state.update(fields)
    return machine(api, {'Map': state}, name='listing-' + uuid.uuid4().hex)['stateMachineArn']


def test_metadata_listing_prefix_dynamic_limit_and_current_versions(emulator):
    api, s3 = setup(emulator)
    s3.put_bucket_versioning(Bucket='reader-data', VersioningConfiguration={'Status': 'Enabled'})
    for key in ['other/ignored', 'data/b', 'data/a', 'data/deleted']:
        s3.put_object(Bucket='reader-data', Key=key, Body='not parsed')
    s3.put_object(Bucket='reader-data', Key='data/a', Body='current')
    s3.delete_object(Bucket='reader-data', Key='data/deleted')
    arn = create(api, ItemSelector={'item.$': '$$.Map.Item.Value', 'source.$': '$$.Map.Item.Source', 'index.$': '$$.Map.Item.Index'})
    output = json.loads(finished(api, start(api, arn))['output'])
    assert [row['item']['Key'] for row in output] == ['data/a', 'data/b']
    assert [row['index'] for row in output] == [0, 1]
    assert all(row['source'] == 'S3://reader-data' for row in output)
    assert output[0]['item']['Size'] == 7
    assert isinstance(output[0]['item']['LastModified'], int)
    assert output[0]['item']['Etag'].startswith('"')
    arn = create(api, {'MaxItemsPath': '$.limit'}, {'Bucket': 'reader-data', 'Prefix.$': '$.prefix'})
    output = json.loads(finished(api, start(api, arn, {'limit': 1, 'prefix': 'data/'}))['output'])
    assert [row['Key'] for row in output] == ['data/a']
    assert json.loads(finished(api, start(api, arn, {'limit': 2, 'prefix': 'absent/'}))['output']) == []


@pytest.mark.parametrize('kind,body,expected', [
    ('JSON', '[1,2]', [1, 2]),
    ('JSONL', '{"n":1}\n{"n":2}\n', [{'n': 1}, {'n': 2}]),
    ('CSV', 'n\n1\n2\n', [{'n': '1'}, {'n': '2'}]),
])
def test_flatten_global_max_items_and_per_item_source(emulator, kind, body, expected):
    api, s3 = setup(emulator)
    for key in ['data/a', 'data/b']:
        s3.put_object(Bucket='reader-data', Key=key, Body=body)
    s3.put_object(Bucket='reader-data', Key='data/c', Body='invalid later object')
    arn = create(api, {'Transformation': 'LOAD_AND_FLATTEN', 'InputType': kind, 'MaxItems': 3},
                 ItemSelector={'value.$': '$$.Map.Item.Value', 'source.$': '$$.Map.Item.Source', 'index.$': '$$.Map.Item.Index'},
                 ItemBatcher={'MaxItemsPerBatch': 2})
    batches = json.loads(finished(api, start(api, arn))['output'])
    assert batches == [
        {'Items': [{'value': value, 'source': 'S3://reader-data/data/a', 'index': index} for index, value in enumerate(expected)]},
        {'Items': [{'value': expected[0], 'source': 'S3://reader-data/data/b', 'index': 2}]},
    ]


def test_flatten_snapshot_and_sources_survive_restart(emulator):
    process, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api, s3 = client(endpoint), service(endpoint, 's3')
    s3.create_bucket(Bucket='reader-data')
    s3.put_object(Bucket='reader-data', Key='data/0', Body='[]')
    s3.put_object(Bucket='reader-data', Key='data/a', Body='[1,2,3]')
    s3.put_object(Bucket='reader-data', Key='data/b', Body='[4,5,6]')
    arn = create(api, {'Transformation': 'LOAD_AND_FLATTEN', 'InputType': 'JSON'},
                 ItemProcessor=processor({'Pause': {'Type': 'Wait', 'Seconds': 1, 'End': True}}),
                 ItemSelector={'value.$': '$$.Map.Item.Value', 'source.$': '$$.Map.Item.Source'},
                 ItemBatcher={'MaxItemsPerBatch': 2}, MaxConcurrency=1)
    execution = start(api, arn)
    run = wait_run(api, execution, lambda r: r['executionCounts']['succeeded'] == 1 and r['executionCounts']['running'] == 1)
    for key in ['data/a', 'data/b']:
        s3.delete_object(Bucket='reader-data', Key=key)
    s3.put_object(Bucket='reader-data', Key='data/c', Body='[999]')
    process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    batches = json.loads(finished(api, execution)['output'])
    assert [item for batch in batches for item in batch['Items']] == [
        {'value': n, 'source': 'S3://reader-data/data/' + ('a' if n <= 3 else 'b')} for n in range(1, 7)]
    assert api.describe_map_run(mapRunArn=run['mapRunArn'])['itemCounts']['succeeded'] == 6


def test_flatten_bad_source_can_be_repaired_and_redriven(emulator):
    api, s3 = setup(emulator)
    s3.put_object(Bucket='reader-data', Key='data/a', Body='[1]')
    s3.put_object(Bucket='reader-data', Key='data/b', Body='broken')
    arn = create(api, {'Transformation': 'LOAD_AND_FLATTEN', 'InputType': 'JSON'})
    execution = start(api, arn)
    failure = finished(api, execution, status='FAILED')
    assert failure['error'] == 'States.ItemReaderFailed'
    assert api.list_map_runs(executionArn=execution)['mapRuns'] == []
    s3.put_object(Bucket='reader-data', Key='data/b', Body='[2]')
    api.redrive_execution(executionArn=execution)
    assert json.loads(finished(api, execution)['output']) == [1, 2]


def test_flatten_aggregate_limit_across_objects(emulator):
    api, s3 = setup(emulator)
    body = json.dumps(['x' * (6 * 1024 * 1024)])
    for key in ['data/a', 'data/b', 'data/c']:
        s3.put_object(Bucket='reader-data', Key=key, Body=body)
    arn = create(api, {'Transformation': 'LOAD_AND_FLATTEN', 'InputType': 'JSON'}, ItemSelector={'small': True})
    execution = start(api, arn)
    assert 'dataset exceeds 16 MiB' in finished(api, execution, status='FAILED')['cause']
    assert api.list_map_runs(executionArn=execution)['mapRuns'] == []


def test_list_reader_validation_and_missing_bucket(emulator):
    api, _ = setup(emulator)
    for config, params in [
        ({'Transformation': 'LOAD_AND_FLATTEN'}, None),
        ({'Transformation': 'unknown'}, None),
        ({'Transformation': 7}, None),
        ({'InputType': None}, None),
        ({'InputType': ''}, None),
        (None, {'Bucket': 'reader-data', 'Key': 'not-a-list-parameter'}),
        ({'MaxItems': 0}, None),
    ]:
        with pytest.raises(ClientError):
            create(api, config, params)
    arn = create(api, params={'Bucket': 'missing-bucket'})
    assert 'NoSuchBucket' in finished(api, start(api, arn), status='FAILED')['cause']


@pytest.mark.parametrize('compressed', [False, True])
def test_empty_flatten_sources_still_count_toward_expansion_limit(emulator, compressed):
    api, s3 = setup(emulator)
    import gzip
    body = b' ' * (6 * 1024 * 1024)
    if compressed: body = gzip.compress(body)
    for key in ['data/a', 'data/b', 'data/c']:
        s3.put_object(Bucket='reader-data', Key=key, Body=body)
    arn = create(api, {'Transformation': 'LOAD_AND_FLATTEN', 'InputType': 'JSONL'})
    execution = start(api, arn)
    assert 'expanded dataset exceeds 16 MiB' in finished(api, execution, status='FAILED')['cause']
    assert api.list_map_runs(executionArn=execution)['mapRuns'] == []
