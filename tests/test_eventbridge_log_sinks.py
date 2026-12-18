"""EventBridge bus trace logs reach native S3 and Firehose destinations."""
import gzip
import json
from datetime import datetime, timezone

import pytest

from test_eventbridge import client, event
from test_firehose import create, objects
from test_sns import client as aws


def delivery(api, logs, destination_arn, **configuration):
    bus = api.create_event_bus(Name='logged-bus', LogConfig={'Level': 'TRACE', 'IncludeDetail': 'FULL'})
    logs.put_delivery_source(name='bus-trace', resourceArn=bus['EventBusArn'], logType='TRACE_LOGS')
    target = logs.put_delivery_destination(
        name='bus-destination', outputFormat='json',
        deliveryDestinationConfiguration={'destinationResourceArn': destination_arn},
    )['deliveryDestination']
    logs.create_delivery(deliverySourceName='bus-trace', deliveryDestinationArn=target['arn'], **configuration)
    return bus['EventBusArn']


@pytest.mark.parametrize('custom,hive', [(False, False), (True, False), (True, True)])
def test_trace_records_reach_gzip_s3_with_suffix(emulator, custom, hive):
    _, endpoint, _ = emulator()
    api, logs, s3 = client(endpoint), aws(endpoint, 'logs'), aws(endpoint, 's3')
    bucket = 'eventbridge-trace-logs'
    s3.create_bucket(Bucket=bucket)
    configuration = {'s3DeliveryConfiguration': {
        'suffixPath': '{accountid}/{yyyy}/{MM}/{dd}/{HH}',
        'enableHiveCompatiblePath': hive,
    }} if custom else {}
    bus = delivery(api, logs, 'arn:aws:s3:::' + bucket + ('/custom' if custom else ''), **configuration)
    event_id = event(api, bus='logged-bus')
    for item in objects(s3, bucket):
        response = s3.get_object(Bucket=bucket, Key=item['Key'])
        data = gzip.decompress(response['Body'].read())
        assert data.endswith(b'\n')
        row = json.loads(data)
        assert row['event_id'] == event_id
        assert row['resource_arn'] == bus
        assert row['event_bus_name'] == 'logged-bus'
        stamp = datetime.fromtimestamp(row['message_timestamp_ms'] / 1000, timezone.utc)
        parts = [stamp.strftime(pattern) for pattern in ['%Y', '%m', '%d', '%H']]
        if custom:
            parts.insert(0, '000000000000')
            if hive:
                parts = [f'{key}={value}' for key, value in zip(['accountid', 'year', 'month', 'day', 'hour'], parts)]
        prefix = 'custom' if custom else 'AWSLogs/000000000000/events/us-east-1'
        assert item['Key'].startswith(prefix + '/' + '/'.join(parts) + '/')
        assert item['Key'].endswith('.gz')
        assert response['ContentEncoding'] == 'gzip'


def test_trace_records_reach_firehose_s3(emulator):
    _, endpoint, _ = emulator()
    api, logs = client(endpoint), aws(endpoint, 'logs')
    s3, firehose = aws(endpoint, 's3'), aws(endpoint, 'firehose')
    bucket = 'eventbridge-firehose-logs'
    s3.create_bucket(Bucket=bucket)
    stream = create(firehose, bucket, Prefix='trace/')
    bus = delivery(api, logs, stream['DeliveryStreamARN'])
    event_id = event(api, bus='logged-bus')
    records = []
    for item in objects(s3, bucket):
        assert item['Key'].startswith('trace/')
        data = s3.get_object(Bucket=bucket, Key=item['Key'])['Body'].read()
        assert data.endswith(b'\n')
        records.extend(json.loads(line) for line in data.splitlines())
    assert records
    assert all(row['event_id'] == event_id for row in records)
    assert all(row['resource_arn'] == bus and row['event_bus_name'] == 'logged-bus' for row in records)
