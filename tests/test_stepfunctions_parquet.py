"""Distributed Map reads native Parquet records from loopback S3."""
import json

import pytest
from botocore.exceptions import ClientError

from test_stepfunctions import finished, start
from test_stepfunctions_item_listing import create as listing
from test_stepfunctions_item_reader import create, setup


@pytest.fixture(params=['uncompressed', 'gzip', 'zstd', 'snappy'])
def parquet(request, tmp_path):
    duckdb = pytest.importorskip('duckdb', reason='Install duckdb to generate Parquet objects')
    path = tmp_path / 'input.parquet'
    rows = [
        {'label': 'héllo', 'enabled': True, 'number': -7, 'big': 1099511627776,
         'fraction': 1.25, 'amount': -2.5, 'optional': None},
        {'label': '', 'enabled': False, 'number': 0, 'big': -1099511627776,
         'fraction': 0.0, 'amount': 3.125, 'optional': 'present'},
        {'label': 'last', 'enabled': None, 'number': None, 'big': None,
         'fraction': None, 'amount': None, 'optional': None},
    ]
    with duckdb.connect() as connection:
        connection.execute('CREATE TABLE records (label VARCHAR, enabled BOOLEAN, number INTEGER, '
                           'big BIGINT, fraction FLOAT, amount DOUBLE, optional VARCHAR)')
        connection.executemany('INSERT INTO records VALUES (?, ?, ?, ?, ?, ?, ?)',
                               [list(row.values()) for row in rows])
        connection.table('records').write_parquet(str(path), compression=request.param)
        assert connection.execute('SELECT DISTINCT compression FROM parquet_metadata(?)',
                                  [str(path)]).fetchall() == [(request.param.upper(),)]
    body = path.read_bytes()
    assert body[:4] == body[-4:] == b'PAR1'
    return body, rows


def test_get_object_preserves_primitive_types_and_source(emulator, parquet):
    api, s3 = setup(emulator)
    body, rows = parquet
    s3.put_object(Bucket='reader-data', Key='input', Body=body)
    arn = create(api, 'PARQUET', ItemSelector={
        'value.$': '$$.Map.Item.Value', 'index.$': '$$.Map.Item.Index',
        'source.$': '$$.Map.Item.Source'})
    output = json.loads(finished(api, start(api, arn))['output'])
    assert output == [{'value': row, 'index': index, 'source': 'S3://reader-data/input'}
                      for index, row in enumerate(rows)]
    for item, expected in zip(output, rows):
        assert {key: type(value) for key, value in item['value'].items()} == {
            key: type(value) for key, value in expected.items()}


@pytest.mark.parametrize('config,value', [({'MaxItems': 2}, {}), ({'MaxItemsPath': '$.limit'}, {'limit': 2})])
def test_get_object_max_items(emulator, parquet, config, value):
    api, s3 = setup(emulator)
    body, rows = parquet
    s3.put_object(Bucket='reader-data', Key='input', Body=body)
    arn = create(api, 'PARQUET', config)
    assert json.loads(finished(api, start(api, arn, value))['output']) == rows[:2]


def test_load_and_flatten_global_limit_and_sources(emulator, parquet):
    api, s3 = setup(emulator)
    body, rows = parquet
    for key in ['data/a.parquet', 'data/b.parquet']:
        s3.put_object(Bucket='reader-data', Key=key, Body=body)
    s3.put_object(Bucket='reader-data', Key='data/c.parquet', Body=b'invalid later object')
    arn = listing(api, {'InputType': 'PARQUET', 'Transformation': 'LOAD_AND_FLATTEN', 'MaxItems': 4},
                  ItemSelector={'value.$': '$$.Map.Item.Value', 'source.$': '$$.Map.Item.Source',
                                'index.$': '$$.Map.Item.Index'})
    output = json.loads(finished(api, start(api, arn))['output'])
    assert output == [
        *[{'value': row, 'source': 'S3://reader-data/data/a.parquet', 'index': index}
          for index, row in enumerate(rows)],
        {'value': rows[0], 'source': 'S3://reader-data/data/b.parquet', 'index': 3},
    ]


@pytest.mark.parametrize('params', [{'VersionId': 'version'}, {'VersionId.$': '$.version'}])
def test_parquet_rejects_version_id(emulator, params):
    api, _ = setup(emulator)
    with pytest.raises(ClientError, match='VersionId'):
        create(api, 'PARQUET', params={'Bucket': 'reader-data', 'Key': 'input', **params})


@pytest.mark.parametrize('flatten', [False, True])
@pytest.mark.parametrize('body', [b'not parquet', b'PAR1', b'PAR1\xff\xff\xff\xffPAR1'])
def test_malformed_parquet_fails_before_child_admission(emulator, flatten, body):
    api, s3 = setup(emulator)
    s3.put_object(Bucket='reader-data', Key='data/input', Body=body)
    if flatten:
        arn = listing(api, {'InputType': 'PARQUET', 'Transformation': 'LOAD_AND_FLATTEN'})
    else:
        arn = create(api, 'PARQUET', params={'Bucket': 'reader-data', 'Key': 'data/input'})
    execution = start(api, arn)
    assert finished(api, execution, status='FAILED')['error'] == 'States.ItemReaderFailed'
    assert api.list_map_runs(executionArn=execution)['mapRuns'] == []


def test_nested_structs_and_lists(emulator, tmp_path):
    duckdb = pytest.importorskip('duckdb', reason='Install duckdb to generate Parquet objects')
    path = tmp_path / 'nested.parquet'
    with duckdb.connect() as connection:
        connection.sql("""
            SELECT {'name': 'first', 'active': true} AS details, [1, NULL, 3] AS numbers
            UNION ALL SELECT {'name': NULL, 'active': false}, []
            UNION ALL SELECT NULL, NULL
        """).write_parquet(str(path), compression='snappy')
    api, s3 = setup(emulator)
    s3.put_object(Bucket='reader-data', Key='input', Body=path.read_bytes())
    arn = create(api, 'PARQUET')
    assert json.loads(finished(api, start(api, arn))['output']) == [
        {'details': {'name': 'first', 'active': True}, 'numbers': [1, None, 3]},
        {'details': {'name': None, 'active': False}, 'numbers': []},
        {'details': None, 'numbers': None},
    ]


def test_cloudfront_viewer_logs_through_select_and_distributed_map(emulator):
    from test_cloudfront import client, config
    from test_cloudfront_failover import backend, request
    from test_firehose import objects
    from test_sns import client as service
    from test_stepfunctions import client as states

    _, endpoint, _ = emulator()
    api, logs = client(endpoint), service(endpoint, 'logs')
    s3, workflow = service(endpoint, 's3'), states(endpoint)
    bucket = 'viewer-parquet'
    s3.create_bucket(Bucket=bucket)
    with backend('origin') as (port, _, _, _):
        distribution = api.create_distribution(DistributionConfig=config(port=port))['Distribution']
        logs.put_delivery_source(name='viewer', resourceArn=distribution['ARN'], logType='ACCESS_LOGS')
        target = logs.put_delivery_destination(name='events', outputFormat='parquet',
            deliveryDestinationConfiguration={'destinationResourceArn': f'arn:aws:s3:::{bucket}/logs'})['deliveryDestination']
        logs.create_delivery(deliverySourceName='viewer', deliveryDestinationArn=target['arn'],
                             recordFields=['cs-method', 'cs-uri-stem', 'x-edge-request-id'])
        status, headers, _ = request(endpoint, distribution['Id'], '/report')
        assert status == 200
        item, = objects(s3, bucket)
    expected = {'cs-method': 'GET', 'cs-uri-stem': '/report', 'x-edge-request-id': headers['x-amz-cf-id']}
    response = s3.select_object_content(Bucket=bucket, Key=item['Key'],
        ExpressionType='SQL', Expression='SELECT * FROM S3Object',
        InputSerialization={'Parquet': {}}, OutputSerialization={'JSON': {}})
    records = b''.join(e['Records']['Payload'] for e in response['Payload'] if 'Records' in e)
    assert json.loads(records) == expected
    arn = listing(workflow, {'InputType': 'PARQUET', 'Transformation': 'LOAD_AND_FLATTEN'},
                  {'Bucket': bucket, 'Prefix': 'logs/'})
    assert json.loads(finished(workflow, start(workflow, arn))['output']) == [expected]
