"""EventBridge bus trace logs reach native S3 and Firehose destinations."""
import gzip
import json
from datetime import datetime, timezone

import pytest

from test_eventbridge import client, event
from test_eventbridge_bus_logs import NO_MATCH_TRACE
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


def test_s3_delivery_updates_and_recreation_change_actual_records(emulator):
    _, endpoint, _ = emulator()
    api, logs, s3 = client(endpoint), aws(endpoint, 'logs'), aws(endpoint, 's3')
    bucket = 'eventbridge-delivery-lifecycle'
    s3.create_bucket(Bucket=bucket)
    bus = delivery(api, logs, 'arn:aws:s3:::' + bucket + '/trace',
                   s3DeliveryConfiguration={'suffixPath': 'before/{eventbusname}'})
    binding = logs.describe_deliveries(deliverySourceNames=['bus-trace'])['deliveries'][0]
    before = event(api, bus='logged-bus')
    initial = objects(s3, bucket, count=len(NO_MATCH_TRACE))
    assert len(initial) == len(NO_MATCH_TRACE)

    fields = ['event_id', 'message_type']
    logs.update_delivery_configuration(
        id=binding['id'], recordFields=fields,
        s3DeliveryConfiguration={'suffixPath': 'after/{eventbusname}',
                                 'enableHiveCompatiblePath': True})
    # Updating one member must retain the suffix and selected fields.
    logs.update_delivery_configuration(
        id=binding['id'], s3DeliveryConfiguration={'enableHiveCompatiblePath': False})
    updated = logs.get_delivery(id=binding['id'])['delivery']
    assert updated['recordFields'] == fields
    assert updated['s3DeliveryConfiguration'] == {
        'suffixPath': 'after/{eventbusname}', 'enableHiveCompatiblePath': False}
    after = event(api, bus='logged-bus')
    assert len(objects(s3, bucket, count=2 * len(NO_MATCH_TRACE))) == 2 * len(NO_MATCH_TRACE)

    logs.delete_delivery(id=binding['id'])
    assert logs.describe_deliveries(deliverySourceNames=['bus-trace'])['deliveries'] == []
    disconnected = event(api, bus='logged-bus')
    recreated = logs.create_delivery(
        deliverySourceName='bus-trace', deliveryDestinationArn=binding['deliveryDestinationArn'],
        s3DeliveryConfiguration={'suffixPath': 'recreated/{eventbusname}',
                                 'enableHiveCompatiblePath': True})['delivery']
    assert recreated['id'] != binding['id']
    resumed = event(api, bus='logged-bus')

    rows = {before: [], after: [], resumed: []}
    prefixes = {before: 'trace/before/logged-bus/', after: 'trace/after/logged-bus/',
                resumed: 'trace/recreated/eventbusname=logged-bus/'}
    items = objects(s3, bucket, count=3 * len(NO_MATCH_TRACE))
    assert len(items) == 3 * len(NO_MATCH_TRACE)
    for item in items:
        response = s3.get_object(Bucket=bucket, Key=item['Key'])
        assert response['ContentEncoding'] == 'gzip'
        row = json.loads(gzip.decompress(response['Body'].read()))
        assert row['event_id'] != disconnected
        assert item['Key'].startswith(prefixes[row['event_id']])
        if row['event_id'] == after:
            assert set(row) == set(fields)
        else:
            assert row['resource_arn'] == bus
            assert row['event_bus_name'] == 'logged-bus'
        rows[row['event_id']].append(row)
    for records in rows.values():
        assert len(records) == len(NO_MATCH_TRACE)
        assert {row['message_type'] for row in records} == NO_MATCH_TRACE


@pytest.mark.parametrize('sink', ['s3', 'firehose'])
def test_cross_account_trace_to_destination_bucket(emulator, sink):
    _, endpoint, _ = emulator()
    api = client(endpoint, '111122223333')
    source = aws(endpoint, 'logs', '111122223333')
    owner = aws(endpoint, 'logs')
    s3 = aws(endpoint, 's3')
    bucket = 'central-logs'
    s3.create_bucket(Bucket=bucket)
    target = 'arn:aws:s3:::' + bucket
    if sink == 'firehose':
        target = create(aws(endpoint, 'firehose'), bucket)['DeliveryStreamARN']
    bus = api.create_event_bus(Name='orders', LogConfig={'Level': 'TRACE'})['EventBusArn']
    source.put_delivery_source(name='orders', resourceArn=bus, logType='TRACE_LOGS')
    arn = owner.put_delivery_destination(
        name='central', outputFormat='json',
        deliveryDestinationConfiguration={'destinationResourceArn': target}
    )['deliveryDestination']['arn']
    owner.put_delivery_destination_policy(
        deliveryDestinationName='central',
        deliveryDestinationPolicy=json.dumps({'Version': '2012-10-17', 'Statement': [{
            'Effect': 'Allow', 'Principal': {'AWS': '111122223333'},
            'Action': 'logs:CreateDelivery', 'Resource': arn,
        }]}))
    source.create_delivery(deliverySourceName='orders', deliveryDestinationArn=arn)
    eid = event(api, bus='orders')
    rows = []
    for obj in objects(s3, bucket, 4 if sink == 's3' else 1):
        data = s3.get_object(Bucket=bucket, Key=obj['Key'])['Body'].read()
        if sink == 's3':
            assert obj['Key'].startswith('AWSLogs/111122223333/events/')
            data = gzip.decompress(data)
        rows.extend(json.loads(line) for line in data.splitlines())
    assert {row['message_type'] for row in rows} == NO_MATCH_TRACE
    assert all(row['event_id'] == eid and row['resource_arn'] == bus for row in rows)
