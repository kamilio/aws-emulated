"""Athena CSV manifests feed Distributed Map through loopback S3."""
import csv
import gzip
import io
import json

import pytest

from test_stepfunctions import finished, start
from test_stepfunctions_inventory_reader import create
from test_stepfunctions_item_reader import setup


def manifest(s3, locations):
    text = io.StringIO(newline='')
    csv.writer(text).writerows([[f's3://{bucket}/{key}'] for bucket, key in locations])
    s3.put_object(Bucket='reader-data', Key='manifest.json', Body=text.getvalue())


@pytest.mark.parametrize('compressed', [False, True])
def test_athena_jsonl_manifest_order_sources_and_global_limit(emulator, compressed):
    api, s3 = setup(emulator)
    s3.create_bucket(Bucket='athena-results')
    suffix = '.jsonl.gz' if compressed else '.jsonl'
    locations = [('athena-results', 'results/z,first' + suffix),
                 ('reader-data', 'results/a second' + suffix),
                 ('athena-results', 'missing' + suffix)]
    groups = [[{'id': 1}, {'id': 2}], [{'id': 3}, {'id': 4}]]
    for (bucket, key), rows in zip(locations, groups):
        body = ''.join(json.dumps(row) + '\n' for row in rows).encode()
        s3.put_object(Bucket=bucket, Key=key, Body=gzip.compress(body) if compressed else body)
    manifest(s3, locations)
    arn = create(api, {'ManifestType': 'ATHENA_DATA', 'InputType': 'JSONL',
                       'MaxItemsPath': '$.limit'},
                 ItemSelector={'value.$': '$$.Map.Item.Value', 'source.$': '$$.Map.Item.Source',
                               'index.$': '$$.Map.Item.Index'})
    output = json.loads(finished(api, start(api, arn, {'limit': 3}))['output'])
    assert output == [
        {'value': {'id': index + 1}, 'index': index,
         'source': 'S3://%s/%s' % locations[0 if index < 2 else 1]}
        for index in range(3)
    ]


@pytest.mark.parametrize('compressed', [False, True])
def test_athena_headerless_csv_given_headers(emulator, compressed):
    api, s3 = setup(emulator)
    locations = [('reader-data', 'part,one.csv' + ('.gz' if compressed else '')),
                 ('reader-data', 'part-two.csv' + ('.gz' if compressed else ''))]
    rows = [['first', 'a,b'], ['second', 'two\nlines']]
    for (bucket, key), row in zip(locations, rows):
        text = io.StringIO(newline='')
        csv.writer(text).writerow(row)
        body = text.getvalue().encode()
        s3.put_object(Bucket=bucket, Key=key, Body=gzip.compress(body) if compressed else body)
    manifest(s3, locations)
    arn = create(api, {'ManifestType': 'ATHENA_DATA', 'InputType': 'CSV',
                       'CSVHeaderLocation': 'GIVEN', 'CSVHeaders': ['name', 'value']})
    assert json.loads(finished(api, start(api, arn))['output']) == [
        {'name': name, 'value': value} for name, value in rows]


def test_athena_parquet_preserves_types_and_sources(emulator, tmp_path):
    duckdb = pytest.importorskip('duckdb', reason='Install duckdb to generate Parquet objects')
    path = tmp_path / 'data.parquet'
    with duckdb.connect() as connection:
        connection.sql("SELECT 7 AS id, true AS enabled, NULL::VARCHAR AS optional").write_parquet(
            str(path), compression='snappy')
    body = path.read_bytes()
    api, s3 = setup(emulator)
    s3.create_bucket(Bucket='athena-results')
    locations = [('athena-results', 'one.parquet'), ('reader-data', 'two.parquet')]
    for bucket, key in locations:
        s3.put_object(Bucket=bucket, Key=key, Body=body)
    manifest(s3, locations)
    arn = create(api, {'ManifestType': 'ATHENA_DATA', 'InputType': 'PARQUET'},
                 ItemSelector={'value.$': '$$.Map.Item.Value', 'source.$': '$$.Map.Item.Source'})
    output = json.loads(finished(api, start(api, arn))['output'])
    assert output == [{'value': {'id': 7, 'enabled': True, 'optional': None},
                       'source': f'S3://{bucket}/{key}'} for bucket, key in locations]
    assert all(type(row['value']['id']) is int and type(row['value']['enabled']) is bool
               for row in output)


def test_athena_missing_part_repair_and_redrive(emulator):
    api, s3 = setup(emulator)
    locations = [('reader-data', 'first.jsonl'), ('reader-data', 'missing.jsonl')]
    s3.put_object(Bucket='reader-data', Key='first.jsonl', Body='{"id":1}\n')
    manifest(s3, locations)
    arn = create(api, {'ManifestType': 'ATHENA_DATA', 'InputType': 'JSONL'})
    execution = start(api, arn)
    failure = finished(api, execution, status='FAILED')
    assert failure['error'] == 'States.ItemReaderFailed'
    assert 'NoSuchKey' in failure['cause']
    assert failure['redriveStatus'] == 'REDRIVABLE'
    assert api.list_map_runs(executionArn=execution)['mapRuns'] == []
    s3.put_object(Bucket='reader-data', Key='missing.jsonl', Body='{"id":2}\n')
    api.redrive_execution(executionArn=execution)
    assert json.loads(finished(api, execution)['output']) == [{'id': 1}, {'id': 2}]


@pytest.mark.parametrize('body', [
    's3://reader-data/first.jsonl,s3://reader-data/second.jsonl\n',
    'reader-data/first.jsonl\n',
    's3:///first.jsonl\n',
    's3://reader-data/\n',
    '"s3://reader-data/first.jsonl\n',
    '{"files": ["s3://reader-data/first.jsonl"]}\n',
])
def test_athena_malformed_manifest_fails_before_child_admission(emulator, body):
    api, s3 = setup(emulator)
    s3.put_object(Bucket='reader-data', Key='first.jsonl', Body='{"id":1}\n')
    s3.put_object(Bucket='reader-data', Key='second.jsonl', Body='{"id":2}\n')
    s3.put_object(Bucket='reader-data', Key='manifest.json', Body=body)
    execution = start(api, create(api, {'ManifestType': 'ATHENA_DATA', 'InputType': 'JSONL'}))
    assert finished(api, execution, status='FAILED')['error'] == 'States.ItemReaderFailed'
    assert api.list_map_runs(executionArn=execution)['mapRuns'] == []


def test_athena_reader_definition_requires_unload_format_and_get_object(emulator):
    from botocore.exceptions import ClientError
    from test_stepfunctions_item_listing import create as listing

    api, _ = setup(emulator)
    for kind in ['JSON', 'MANIFEST', 'XML']:
        with pytest.raises(ClientError) as error:
            create(api, {'ManifestType': 'ATHENA_DATA', 'InputType': kind})
        assert error.value.response['Error']['Code'] == 'InvalidDefinition'
    with pytest.raises(ClientError) as error:
        listing(api, {'ManifestType': 'ATHENA_DATA', 'InputType': 'JSONL',
                      'Transformation': 'LOAD_AND_FLATTEN'})
    assert error.value.response['Error']['Code'] == 'InvalidDefinition'
