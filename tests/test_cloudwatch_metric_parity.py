"""CloudWatch metric contracts documented by the botocore CloudWatch model."""
import datetime as dt

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError


def client(endpoint):
    return boto3.client(
        'cloudwatch', endpoint_url=endpoint, region_name='us-east-1',
        aws_access_key_id='test', aws_secret_access_key='test',
        config=Config(retries={'max_attempts': 0}),
    )


@pytest.mark.parametrize('field,value', [
    ('Name', '   '), ('Value', '   '),
    ('Name', 'région'), ('Value', '東京'),
    ('Name', ':InstanceId'), ('Value', 'instance\n'),
])
def test_invalid_metric_dimensions_reject_entire_publication(emulator, field, value):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    dimension = {'Name': 'InstanceId', 'Value': 'i-synthetic'}
    dimension[field] = value
    with pytest.raises(ClientError) as error:
        api.put_metric_data(Namespace='Cleanup', MetricData=[
            {'MetricName': 'ValidFirst', 'Value': 1},
            {'MetricName': 'CPU', 'Value': 2, 'Dimensions': [dimension]},
        ])
    assert error.value.response['Error']['Code'] == 'InvalidParameterValue'
    assert api.list_metrics(Namespace='Cleanup')['Metrics'] == []


def test_namespace_requires_ascii(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    with pytest.raises(ClientError) as error:
        api.put_metric_data(Namespace='Métrics', MetricData=[{'MetricName': 'CPU', 'Value': 1}])
    assert error.value.response['Error']['Code'] == 'InvalidParameterValue'
    assert api.list_metrics()['Metrics'] == []


def test_old_high_resolution_metrics_require_minute_periods(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    start = dt.datetime.now(dt.timezone.utc).replace(second=0, microsecond=0) - dt.timedelta(hours=4)
    api.put_metric_data(Namespace='Cleanup', MetricData=[
        {'MetricName': 'CPU', 'Timestamp': start + dt.timedelta(seconds=2),
         'Value': 12, 'StorageResolution': 1},
        {'MetricName': 'CPU', 'Timestamp': start + dt.timedelta(seconds=12),
         'Values': [20, 30], 'Counts': [2, 3], 'StorageResolution': 1},
    ])
    args = dict(Namespace='Cleanup', MetricName='CPU', StartTime=start,
                EndTime=start + dt.timedelta(minutes=1), Statistics=['Sum', 'SampleCount'])
    for period in (1, 5, 10, 20, 30):
        assert api.get_metric_statistics(**args, Period=period)['Datapoints'] == []
    assert api.get_metric_statistics(**args, Period=60)['Datapoints'] == [
        {'Timestamp': start, 'Unit': 'None', 'Sum': 142.0, 'SampleCount': 6.0},
    ]


def test_cleanup_catalog_filters_are_subsets_but_statistics_require_all_dimensions(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    start = dt.datetime.now(dt.timezone.utc).replace(second=0, microsecond=0) - dt.timedelta(minutes=5)
    instance = {'Name': 'InstanceId', 'Value': 'i-synthetic'}
    dimensions = [instance, {'Name': 'Environment', 'Value': ' development '}]
    api.put_metric_data(Namespace='Cleanup', MetricData=[
        {'MetricName': 'CPU', 'Timestamp': start, 'Dimensions': dimensions, 'Value': 7},
        {'MetricName': 'CPU', 'Timestamp': start, 'Dimensions': [instance], 'Value': 3},
    ])
    metrics = api.list_metrics(Namespace='Cleanup', Dimensions=[{'Name': 'InstanceId'}])['Metrics']
    assert len(metrics) == 2
    assert len(api.list_metrics(Namespace='Cleanup', Dimensions=dimensions)['Metrics']) == 1
    assert api.list_metrics(Namespace='Cleanup', Dimensions=[
        {'Name': 'Environment', 'Value': 'development'}])['Metrics'] == []
    for metric in metrics:
        points = api.get_metric_statistics(**metric, StartTime=start,
            EndTime=start + dt.timedelta(minutes=1), Period=60, Statistics=['Sum'])['Datapoints']
        assert points[0]['Sum'] == (7 if len(metric['Dimensions']) == 2 else 3)
    assert api.get_metric_statistics(Namespace='Cleanup', MetricName='CPU',
        StartTime=start, EndTime=start + dt.timedelta(minutes=1), Period=60,
        Statistics=['Sum'])['Datapoints'] == []


@pytest.mark.parametrize('days,too_short,minimum', [(16, 60, 300), (64, 300, 3600)])
def test_retained_metric_buckets(emulator, days, too_short, minimum):
    import sqlite3

    _, endpoint, database = emulator()
    api = client(endpoint)
    api.put_metric_data(Namespace='Cleanup', MetricData=[{'MetricName': 'Expired', 'Value': 42}])
    start = dt.datetime.now(dt.timezone.utc).replace(minute=0, second=0, microsecond=0) - dt.timedelta(days=days)
    # The ingestion window ends at 14 days. Age an accepted sample to exercise retention.
    with sqlite3.connect(database) as db:
        db.execute('UPDATE cloudwatch_samples SET timestamp=?', (start.timestamp() + 2,))
    args = dict(Namespace='Cleanup', MetricName='Expired', StartTime=start,
                EndTime=start + dt.timedelta(hours=1), Statistics=['Sum'])
    assert api.get_metric_statistics(**args, Period=too_short)['Datapoints'] == []
    assert api.get_metric_statistics(**args, Period=minimum)['Datapoints'] == [
        {'Timestamp': start, 'Unit': 'None', 'Sum': 42.0}]
