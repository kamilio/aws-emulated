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


def test_parquet_is_explicitly_unsupported_instead_of_queueing_unwritable_rows(emulator):
    from botocore.exceptions import ClientError
    _, endpoint, _ = emulator()
    logs = aws(endpoint, 'logs')
    logs.put_delivery_source(name='viewer', resourceArn='arn:aws:cloudfront::000000000000:distribution/E1234',
                             logType='ACCESS_LOGS')
    target = logs.put_delivery_destination(name='columnar', outputFormat='parquet',
        deliveryDestinationConfiguration={'destinationResourceArn': 'arn:aws:s3:::v2-access-logs'})
    with pytest.raises(ClientError) as error:
        logs.create_delivery(deliverySourceName='viewer',
                             deliveryDestinationArn=target['deliveryDestination']['arn'])
    assert error.value.response['Error']['Code'] == 'NotImplemented'
    assert not logs.describe_deliveries()['deliveries']
