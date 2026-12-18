"""Viewer traffic reaches standard v2 S3 and Firehose deliveries without legacy logging."""
import gzip
import json

import pytest

from test_cloudfront import client, config
from test_cloudfront_failover import backend, request
from test_firehose import create, objects
from test_sns import client as aws


@pytest.mark.parametrize('output_format,hive', [('w3c', False), ('json', False), ('w3c', True)])
def test_selected_fields_and_s3_suffix_from_viewer_request(emulator, output_format, hive):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    logs = aws(endpoint, 'logs')
    s3 = aws(endpoint, 's3')
    s3.create_bucket(Bucket='v2-access-logs')
    fields = ['date', 'time', 'cs-method', 'cs-uri-stem', 'sc-status', 'x-edge-request-id']
    with backend('origin') as (port, _, _, _):
        distribution = api.create_distribution(DistributionConfig=config(port=port))['Distribution']
        assert not distribution['DistributionConfig'].get('Logging', {}).get('Enabled', False)
        logs.put_delivery_source(name='viewer', resourceArn=distribution['ARN'], logType='ACCESS_LOGS')
        destination = logs.put_delivery_destination(
            name='objects', outputFormat=output_format,
            deliveryDestinationConfiguration={'destinationResourceArn': 'arn:aws:s3:::v2-access-logs/custom'},
        )['deliveryDestination']
        logs.create_delivery(
            deliverySourceName='viewer', deliveryDestinationArn=destination['arn'],
            recordFields=fields, fieldDelimiter='|',
            s3DeliveryConfiguration={
                'suffixPath': '{accountid}/{DistributionId}/{yyyy}/{MM}/{dd}/{HH}/',
                'enableHiveCompatiblePath': hive,
            },
        )
        status, headers, body = request(endpoint, distribution['Id'], '/selected?query=value')
        assert status == 200 and body == b'origin/selected?query=value'
        item, = objects(s3, 'v2-access-logs')
        obj = s3.get_object(Bucket='v2-access-logs', Key=item['Key'])
        data = gzip.decompress(obj['Body'].read()).decode()
        assert item['Key'].endswith('.gz')
        if output_format == 'w3c':
            version, names, values = data.splitlines()
            assert version == '#Version: 1.0'
            assert names == '#Fields: ' + ' '.join(fields)
            assert len(values.split('|')) == len(fields)
            row = dict(zip(fields, values.split('|')))
        else:
            row = json.loads(data)
            assert set(row) == set(fields)
        assert row['cs-method'] == 'GET' and row['cs-uri-stem'] == '/selected'
        assert row['sc-status'] == '200' and row['x-edge-request-id'] == headers['x-amz-cf-id']
        year, month, day = row['date'].split('-')
        hour = row['time'].split(':')[0]
        parts = ['000000000000', distribution['Id'], year, month, day, hour]
        if hive:
            parts = [f'{key}={value}' for key, value in zip(
                ['accountid', 'distributionid', 'year', 'month', 'day', 'hour'], parts)]
        assert item['Key'].startswith('custom/' + '/'.join(parts) + '/')


def test_json_viewer_record_reaches_firehose_s3_destination(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    logs = aws(endpoint, 'logs')
    s3 = aws(endpoint, 's3')
    firehose = aws(endpoint, 'firehose')
    s3.create_bucket(Bucket='v2-firehose-logs')
    stream = create(firehose, 'v2-firehose-logs', Prefix='viewer/')
    with backend('origin') as (port, _, _, _):
        distribution = api.create_distribution(DistributionConfig=config(port=port))['Distribution']
        assert not distribution['DistributionConfig'].get('Logging', {}).get('Enabled', False)
        logs.put_delivery_source(name='viewer', resourceArn=distribution['ARN'], logType='ACCESS_LOGS')
        destination = logs.put_delivery_destination(
            name='stream', outputFormat='json',
            deliveryDestinationConfiguration={'destinationResourceArn': stream['DeliveryStreamARN']},
        )['deliveryDestination']
        fields = ['cs-method', 'cs-uri-stem', 'sc-status', 'x-edge-request-id']
        logs.create_delivery(deliverySourceName='viewer', deliveryDestinationArn=destination['arn'],
                             recordFields=fields)
        status, headers, _ = request(endpoint, distribution['Id'], '/firehose')
        assert status == 200
        item, = objects(s3, 'v2-firehose-logs')
        assert item['Key'].startswith('viewer/')
        data = s3.get_object(Bucket='v2-firehose-logs', Key=item['Key'])['Body'].read()
        assert data.endswith(b'\n')
        assert json.loads(data) == {
            'cs-method': 'GET', 'cs-uri-stem': '/firehose', 'sc-status': '200',
            'x-edge-request-id': headers['x-amz-cf-id'],
        }


@pytest.mark.parametrize('selected,hive', [(True, False), (True, True), (False, False)])
def test_parquet_viewer_record_reaches_s3(emulator, tmp_path, selected, hive):
    duckdb = pytest.importorskip('duckdb', reason='Install duckdb to verify Parquet objects')
    _, endpoint, _ = emulator()
    api = client(endpoint)
    logs = aws(endpoint, 'logs')
    s3 = aws(endpoint, 's3')
    s3.create_bucket(Bucket='v2-parquet-logs')
    fields = ['date', 'time', 'cs-method', 'cs-uri-stem', 'sc-status', 'x-edge-request-id']
    with backend('origin') as (port, _, _, _):
        distribution = api.create_distribution(DistributionConfig=config(port=port))['Distribution']
        assert not distribution['DistributionConfig'].get('Logging', {}).get('Enabled', False)
        logs.put_delivery_source(name='viewer', resourceArn=distribution['ARN'], logType='ACCESS_LOGS')
        destination = logs.put_delivery_destination(
            name='columnar', outputFormat='parquet',
            deliveryDestinationConfiguration={'destinationResourceArn': 'arn:aws:s3:::v2-parquet-logs/custom'},
        )['deliveryDestination']
        logs.create_delivery(
            deliverySourceName='viewer', deliveryDestinationArn=destination['arn'],
            s3DeliveryConfiguration={
                'suffixPath': '{accountid}/{DistributionId}/{yyyy}/{MM}/{dd}/{HH}/',
                'enableHiveCompatiblePath': hive,
            },
            **({'recordFields': fields} if selected else {}),
        )
        status, headers, body = request(endpoint, distribution['Id'], '/parquet?query=value')
        assert status == 200 and body == b'origin/parquet?query=value'
        item, = objects(s3, 'v2-parquet-logs')
        data = s3.get_object(Bucket='v2-parquet-logs', Key=item['Key'])['Body'].read()
        assert item['Key'].endswith('.parquet')
        assert not data.startswith(b'\x1f\x8b')
        assert data[:4] == b'PAR1' and data[-4:] == b'PAR1'
        path = tmp_path / 'viewer.parquet'
        path.write_bytes(data)
        with duckdb.connect() as connection:
            result = connection.execute('SELECT * FROM read_parquet(?)', [str(path)])
            names = [column[0] for column in result.description]
            values, = result.fetchall()
        if selected:
            assert names == fields
        else:
            assert len(names) == 35
            assert set(fields + ['cs(Host)', 'cache-behavior-path-pattern']) <= set(names)
        row = dict(zip(names, map(str, values)))
        assert row['cs-method'] == 'GET' and row['cs-uri-stem'] == '/parquet'
        assert row['sc-status'] == '200' and row['x-edge-request-id'] == headers['x-amz-cf-id']
        if not selected:
            assert row['cs-uri-query'] == 'query=value'
            assert row['cache-behavior-path-pattern'] == '*'
            assert row['cs(Host)'] == distribution['DomainName']
        year, month, day = row['date'].split('-')
        hour = row['time'].split(':')[0]
        parts = ['000000000000', distribution['Id'], year, month, day, hour]
        if hive:
            parts = [f'{key}={value}' for key, value in zip(
                ['accountid', 'distributionid', 'year', 'month', 'day', 'hour'], parts)]
        assert item['Key'].startswith('custom/' + '/'.join(parts) + '/')


def test_parquet_batch_preserves_order_and_splits_schema_and_utc_hour(emulator, tmp_path):
    import sqlite3
    from test_cloudfront_standard_logs import pending, until
    duckdb = pytest.importorskip('duckdb', reason='Install duckdb to verify Parquet objects')
    process, endpoint, database = emulator()
    api = client(endpoint)
    logs = aws(endpoint, 'logs')
    s3 = aws(endpoint, 's3')
    s3.create_bucket(Bucket='batch-logs')
    with backend('origin') as (port, _, _, _), sqlite3.connect(database) as db:
        distribution = api.create_distribution(DistributionConfig=config(port=port))['Distribution']
        logs.put_delivery_source(name='viewer', resourceArn=distribution['ARN'], logType='ACCESS_LOGS')
        target = logs.put_delivery_destination(name='batch', outputFormat='parquet',
            deliveryDestinationConfiguration={'destinationResourceArn': 'arn:aws:s3:::batch-logs'})
        delivery = logs.create_delivery(deliverySourceName='viewer', deliveryDestinationArn=target['deliveryDestination']['arn'],
            recordFields=['cs-uri-stem', 'timestamp(ms)'], s3DeliveryConfiguration={'suffixPath': '{HH}/'})['delivery']
        # Hold a complete drain page and place the last request in a second UTC hour.
        db.execute("""CREATE TRIGGER hold_rows AFTER INSERT ON cloudfront_log_deliveries
                      BEGIN UPDATE cloudfront_log_deliveries SET due=4102444800 WHERE id=NEW.id; END""")
        for path in ['/first', '/second', '/new-schema', '/next-hour']:
            if path == '/new-schema':
                logs.update_delivery_configuration(id=delivery['id'], recordFields=['cs-uri-stem', 'cs-method'])
            assert request(endpoint, distribution['Id'], path)[0] == 200
        until(lambda: db.execute('SELECT COUNT(*) FROM cloudfront_log_deliveries WHERE ready=1').fetchone()[0] == 4)
        process.terminate()
        process.wait(timeout=15)
        db.execute("DROP TRIGGER hold_rows")
        db.execute("""UPDATE cloudfront_log_deliveries SET due=0,
            input=json_set(input,'$.Timestamp', CASE WHEN id=(SELECT max(id) FROM cloudfront_log_deliveries)
            THEN 1735693200000 ELSE 1735689600000 + id END)""")
        db.commit()
        emulator()
        until(lambda: pending(database) == 0)
        items = s3.list_objects_v2(Bucket='batch-logs')['Contents']
        assert len(items) == 3
        rows = {}
        with duckdb.connect() as connection:
            for item in items:
                response = s3.get_object(Bucket='batch-logs', Key=item['Key'])
                assert 'ContentEncoding' not in response
                path = tmp_path / 'batch.parquet'
                path.write_bytes(response['Body'].read())
                assert connection.execute('SELECT DISTINCT compression FROM parquet_metadata(?)', [str(path)]).fetchall() == [('SNAPPY',)]
                result = connection.execute('SELECT * FROM read_parquet(?)', [str(path)])
                rows[item['Key'].split('/')[0], result.description[1][0]] = result.fetchall()
        assert rows == {
            ('00', 'timestamp(ms)'): [('/first', '1735689600001'), ('/second', '1735689600002')],
            ('00', 'cs-method'): [('/new-schema', 'GET')],
            ('01', 'cs-method'): [('/next-hour', 'GET')],
        }
