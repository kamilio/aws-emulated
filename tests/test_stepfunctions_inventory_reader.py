"""AWS-shaped Inventory manifest and gzip CSV fixtures, independent of generation."""
import csv
import gzip
import hashlib
import io
import json
import os
import uuid

import pytest
from botocore.exceptions import ClientError

from test_stepfunctions import client, machine, start, finished
from test_stepfunctions_item_reader import setup
from test_stepfunctions_map_runs import processor, wait_run
from test_sns import client as service


SCHEMA = 'Bucket, Key, VersionId, IsLatest, DeleteMarker, Size, LastModifiedDate, ETag, StorageClass'
ROWS = [
    ['source-bucket', 'path%2Fa%20b.txt', 'v1', 'true', 'false', '12', '2026-12-17T00:00:00.000Z', 'abc', 'STANDARD'],
    ['source-bucket', 'path%2Fa%20b.txt', 'v0', 'false', 'false', '3', '2026-12-16T00:00:00.000Z', 'old', 'STANDARD'],
    ['source-bucket', 'deleted', 'v2', 'true', 'true', '', '', '', ''],
]


def part(rows):
    text = io.StringIO(newline='')
    csv.writer(text, quoting=csv.QUOTE_ALL).writerows(rows)
    return gzip.compress(text.getvalue().encode())


def fixture(s3, groups=None, **changes):
    files = []
    for index, rows in enumerate(groups if groups is not None else [ROWS[:2], ROWS[2:]]):
        key = f'source-bucket/inventory/data/part-{index}.csv.gz'
        body = part(rows)
        s3.put_object(Bucket='reader-data', Key=key, Body=body)
        files.append({'key': key, 'size': len(body), 'MD5checksum': hashlib.md5(body).hexdigest()})
    manifest = dict(sourceBucket='source-bucket', destinationBucket='arn:aws:s3:::reader-data',
                    version='2016-11-30', creationTimestamp='1797465600000', fileFormat='CSV',
                    fileSchema=SCHEMA, files=files)
    manifest.update(changes)
    version = s3.put_object(Bucket='reader-data', Key='manifest.json', Body=json.dumps(manifest))
    return manifest, version.get('VersionId')


def create(api, config=None, params=None, **fields):
    state = dict(Type='Map', ItemProcessor=processor(), End=True,
                 ItemReader={'Resource': 'arn:aws:states:::s3:getObject',
                             'Parameters': params or {'Bucket': 'reader-data', 'Key': 'manifest.json'},
                             'ReaderConfig': config or {'InputType': 'MANIFEST'}})
    state.update(fields)
    return machine(api, {'Map': state}, name='inventory-' + uuid.uuid4().hex)['stateMachineArn']


def expected(rows=ROWS):
    return [dict(zip(SCHEMA.split(', '), row)) for row in rows]


@pytest.mark.parametrize('config', [{'InputType': 'MANIFEST'}, {'ManifestType': 'S3_INVENTORY'}])
def test_inventory_shapes_headerless_gzip_string_values_and_source(emulator, config):
    api, s3 = setup(emulator)
    manifest, _ = fixture(s3)
    arn = create(api, config, ItemSelector={'item.$': '$$.Map.Item.Value', 'source.$': '$$.Map.Item.Source', 'index.$': '$$.Map.Item.Index'},
                 ItemBatcher={'MaxItemsPerBatch': 2})
    batches = json.loads(finished(api, start(api, arn))['output'])
    rows = [row for batch in batches for row in batch['Items']]
    assert [row['item'] for row in rows] == expected()
    assert [row['index'] for row in rows] == [0, 1, 2]
    assert [row['source'] for row in rows] == ['S3://reader-data/' + manifest['files'][i]['key'] for i in [0, 0, 1]]


def test_inventory_global_max_items_and_versioned_manifest(emulator):
    api, s3 = setup(emulator)
    s3.put_bucket_versioning(Bucket='reader-data', VersioningConfiguration={'Status': 'Enabled'})
    manifest, version = fixture(s3)
    s3.put_object(Bucket='reader-data', Key='manifest.json', Body='invalid current version')
    s3.delete_object(Bucket='reader-data', Key=manifest['files'][1]['key'])
    arn = create(api, {'ManifestType': 'S3_INVENTORY', 'MaxItemsPath': '$.limit'},
                 {'Bucket': 'reader-data', 'Key': 'manifest.json', 'VersionId.$': '$.version'})
    assert json.loads(finished(api, start(api, arn, {'version': version, 'limit': 2}))['output']) == expected(ROWS[:2])
    execution = start(api, arn, {'version': version, 'limit': 3})
    assert 'NoSuchKey' in finished(api, execution, status='FAILED')['cause']
    assert api.list_map_runs(executionArn=execution)['mapRuns'] == []
    s3.put_object(Bucket='reader-data', Key=manifest['files'][1]['key'], Body=part(ROWS[2:]))
    api.redrive_execution(executionArn=execution)
    assert json.loads(finished(api, execution)['output']) == expected()


def test_inventory_snapshot_survives_restart_and_deleted_parts(emulator):
    process, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api, s3 = client(endpoint), service(endpoint, 's3')
    s3.create_bucket(Bucket='reader-data')
    manifest, _ = fixture(s3)
    arn = create(api, ItemProcessor=processor({'Pause': {'Type': 'Wait', 'Seconds': 1, 'End': True}}), MaxConcurrency=1,
                 ItemSelector={'item.$': '$$.Map.Item.Value', 'source.$': '$$.Map.Item.Source'})
    execution = start(api, arn)
    run = wait_run(api, execution, lambda r: r['executionCounts']['succeeded'] == 1 and r['executionCounts']['running'] == 1)
    for key in ['manifest.json'] + [part['key'] for part in manifest['files']]:
        s3.delete_object(Bucket='reader-data', Key=key)
    process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    rows = json.loads(finished(api, execution)['output'])
    assert [row['item'] for row in rows] == expected()
    assert rows[2]['source'].endswith('part-1.csv.gz')
    assert api.describe_map_run(mapRunArn=run['mapRunArn'])['itemCounts']['succeeded'] == 3


@pytest.mark.parametrize('changes,reason', [
    ({'fileFormat': 'Parquet'}, 'requires CSV'),
    ({'fileSchema': 'Bucket, Key, Key'}, 'Duplicate CSV header'),
    ({'fileSchema': ''}, 'nonempty strings'),
    ({'fileSchema': 'x' * 10241}, '10 KiB'),
    ({'files': {}}, 'files array'),
    ({'files': [{}]}, 'requires a key'),
    ({'files': [{}] * 100001}, '100000 files'),
    ({'destinationBucket': 'arn:aws:s3:::different'}, 'destinationBucket'),
])
def test_invalid_inventory_fails_before_child_admission(emulator, changes, reason):
    api, s3 = setup(emulator)
    fixture(s3, **changes)
    execution = start(api, create(api))
    failure = finished(api, execution, status='FAILED')
    assert failure['error'] == 'States.ItemReaderFailed' and reason in failure['cause']
    assert api.list_map_runs(executionArn=execution)['mapRuns'] == []


def test_inventory_empty_parts_and_cumulative_expansion_bound(emulator):
    api, s3 = setup(emulator)
    fixture(s3, groups=[[], []])
    arn = create(api)
    assert json.loads(finished(api, start(api, arn))['output']) == []
    fixture(s3, groups=[])
    assert json.loads(finished(api, start(api, arn))['output']) == []
    manifest, _ = fixture(s3, groups=[[], [], []])
    for file in manifest['files']:
        s3.put_object(Bucket='reader-data', Key=file['key'], Body=gzip.compress(b'\n' * (6 * 1024 * 1024)))
    execution = start(api, arn)
    assert 'expanded dataset exceeds 16 MiB' in finished(api, execution, status='FAILED')['cause']
    assert api.list_map_runs(executionArn=execution)['mapRuns'] == []


def test_inventory_definition_validation(emulator):
    api, _ = setup(emulator)
    for config in [
        {'InputType': 'CSV', 'ManifestType': 'S3_INVENTORY'},
        {'InputType': 'MANIFEST', 'ManifestType': 'S3_INVENTORY'},
        {'ManifestType': 'ATHENA_DATA'},
        {'ManifestType': 'S3_INVENTORY', 'CSVHeaders': ['x']},
        {'InputType': 'MANIFEST', 'ItemsPointer': '/files'},
    ]:
        with pytest.raises(ClientError):
            create(api, config)


def test_scheduled_inventory_manifest_consumed_after_restart(emulator):
    import time
    process, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    api, s3 = client(endpoint), service(endpoint, 's3')
    s3.create_bucket(Bucket='source-bucket')
    s3.create_bucket(Bucket='reader-data')
    s3.put_object(Bucket='source-bucket', Key='dataset/a.csv', Body=b'one')
    s3.put_object(Bucket='source-bucket', Key='dataset/b.csv', Body=b'four')
    s3.put_object(Bucket='source-bucket', Key='ignored.csv', Body=b'ignored')
    s3.put_bucket_inventory_configuration(Bucket='source-bucket', Id='daily', InventoryConfiguration={
        'Id': 'daily', 'IsEnabled': True, 'IncludedObjectVersions': 'Current',
        'Filter': {'Prefix': 'dataset/'}, 'Schedule': {'Frequency': 'Daily'},
        'OptionalFields': ['Size', 'LastModifiedDate', 'StorageClass'],
        'Destination': {'S3BucketDestination': {'Bucket': 'arn:aws:s3:::reader-data', 'Format': 'CSV', 'Prefix': 'reports'}},
    })
    process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_BINARY'))
    deadline = time.monotonic() + 15
    while True:
        keys = [obj['Key'] for obj in s3.list_objects_v2(Bucket='reader-data', Prefix='reports/').get('Contents', [])]
        manifests = [key for key in keys if key.endswith('/manifest.json')]
        if manifests: break
        assert time.monotonic() < deadline, keys
        time.sleep(.05)
    assert len(manifests) == 1
    manifest = json.loads(s3.get_object(Bucket='reader-data', Key=manifests[0])['Body'].read())
    arn = create(api, {'ManifestType': 'S3_INVENTORY'}, {'Bucket': 'reader-data', 'Key': manifests[0]},
                 ItemSelector={'bucket.$': '$$.Map.Item.Value.Bucket', 'key.$': '$$.Map.Item.Value.Key',
                               'size.$': '$$.Map.Item.Value.Size', 'source.$': '$$.Map.Item.Source'})
    rows = json.loads(finished(api, start(api, arn))['output'])
    assert [(row['bucket'], row['key'], row['size']) for row in rows] == [
        ('source-bucket', 'dataset%2Fa.csv', '3'), ('source-bucket', 'dataset%2Fb.csv', '4')]
    assert {row['source'] for row in rows} == {'S3://reader-data/' + file['key'] for file in manifest['files']}
