import datetime
import gzip
import json

from test_kinesis_queues_channels import channel, eventually, stream
from test_sns import client


UNITS = {
    'DataFreshness': 'Seconds',
    'BytesIn': 'Bytes',
    'BytesProcessed': 'Bytes',
    'BytesOut': 'Bytes',
    'RecordCount': 'Count',
    'SuccessfulRecordCount': 'Count',
    'FailedRecordCount': 'Count',
    'DeliverySuccess': 'Count',
    'DLQDeliverySuccess': 'Count',
}


def dimensions(api, arn):
    description = api.describe_channel(ChannelARN=arn)['ChannelDescription']
    return [
        {'Name': 'ChannelName', 'Value': description['ChannelName']},
        {'Name': 'ChannelId', 'Value': description['ChannelId']},
        {'Name': 'StreamName', 'Value': 'events'},
    ]


def statistics(cloud, dims, name):
    now = datetime.datetime.now(datetime.timezone.utc)
    rows = cloud.get_metric_statistics(
        Namespace='AWS/Kinesis', MetricName=f'DeliveryToS3.{name}', Dimensions=dims,
        StartTime=now-datetime.timedelta(minutes=5), EndTime=now+datetime.timedelta(minutes=1),
        Period=60, Statistics=['Sum', 'Maximum', 'SampleCount'], Unit=UNITS[name],
    )['Datapoints']
    return {
        'Sum': sum(row['Sum'] for row in rows),
        'Maximum': max((row['Maximum'] for row in rows), default=0),
        'SampleCount': sum(row['SampleCount'] for row in rows),
    }


def test_channel_metrics_mixed_records_and_compressed_output(emulator):
    _, endpoint, _ = emulator()
    api, s3, cloud = [client(endpoint, service) for service in ['kinesis', 's3', 'cloudwatch']]
    source = stream(api)
    s3.create_bucket(Bucket='archive-records')
    arn = channel(api, source, compression='GZIP')
    dims = dimensions(api, arn)
    valid = b'{"value": "original whitespace counts toward input bytes"}'
    invalid = b'invalid JSON'
    api.put_records(StreamARN=source, Records=[
        {'PartitionKey': 'p', 'Data': valid},
        {'PartitionKey': 'p', 'Data': invalid},
    ])
    objects = eventually(
        lambda: s3.list_objects_v2(Bucket='archive-records').get('Contents', []),
        lambda values: len(values) == 2,
    )
    archive = next(obj for obj in objects if not obj['Key'].startswith('errors/'))
    body = s3.get_object(Bucket='archive-records', Key=archive['Key'])['Body'].read()
    assert json.loads(gzip.decompress(body)) == json.loads(valid)
    assert archive['Size'] == len(body)
    expected = {
        'BytesIn': len(valid) + len(invalid),
        'BytesProcessed': len(valid) + len(invalid),
        'BytesOut': len(body),
        'RecordCount': 2,
        'SuccessfulRecordCount': 1,
        'FailedRecordCount': 1,
        'DeliverySuccess': 1,
        'DLQDeliverySuccess': 1,
    }
    for name, value in expected.items():
        eventually(lambda: statistics(cloud, dims, name), lambda result: result['Sum'] == value)
    eventually(lambda: statistics(cloud, dims, 'DataFreshness'), lambda result: result['SampleCount'] > 0)
    metrics = cloud.list_metrics(
        Namespace='AWS/Kinesis', Dimensions=[{'Name': 'ChannelName', 'Value': 'archive'}],
    )['Metrics']
    assert {metric['MetricName'] for metric in metrics} == {f'DeliveryToS3.{name}' for name in UNITS}
    for metric in metrics:
        assert sorted(metric['Dimensions'], key=lambda dim: dim['Name']) == sorted(dims, key=lambda dim: dim['Name'])

    cloud.put_metric_alarm(
        AlarmName='archive-failed-records', Namespace='AWS/Kinesis',
        MetricName='DeliveryToS3.FailedRecordCount', Dimensions=dims,
        Statistic='Sum', Period=60, EvaluationPeriods=5,
        ComparisonOperator='GreaterThanThreshold', Threshold=0,
    )
    alarm = cloud.describe_alarms(AlarmNames=['archive-failed-records'])['MetricAlarms'][0]
    assert alarm['MetricName'] == 'DeliveryToS3.FailedRecordCount'
    assert sorted(alarm['Dimensions'], key=lambda dim: dim['Name']) == sorted(dims, key=lambda dim: dim['Name'])


def test_channel_failed_destination_metrics_and_retry(emulator):
    _, endpoint, _ = emulator()
    api, s3, cloud = [client(endpoint, service) for service in ['kinesis', 's3', 'cloudwatch']]
    source = stream(api)
    arn = channel(api, source)
    dims = dimensions(api, arn)
    payload = b'{"retry":true}'
    api.put_record(StreamARN=source, PartitionKey='p', Data=payload)
    eventually(lambda: statistics(cloud, dims, 'FailedRecordCount'), lambda result: result['Sum'] >= 2)
    freshness = eventually(lambda: statistics(cloud, dims, 'DataFreshness'), lambda result: result['Maximum'] > 0)
    assert freshness['SampleCount'] > 0
    for name in ['BytesIn', 'BytesProcessed']:
        assert statistics(cloud, dims, name)['Sum'] >= len(payload)
    assert statistics(cloud, dims, 'RecordCount')['Sum'] >= 1
    for name in ['BytesOut', 'SuccessfulRecordCount', 'DeliverySuccess', 'DLQDeliverySuccess']:
        assert statistics(cloud, dims, name)['Sum'] == 0

    s3.create_bucket(Bucket='archive-records')
    objects = eventually(lambda: s3.list_objects_v2(Bucket='archive-records').get('Contents', []), bool)
    assert len(objects) == 1
    body = s3.get_object(Bucket='archive-records', Key=objects[0]['Key'])['Body'].read()
    assert json.loads(body) == json.loads(payload)
    for name, value in [('BytesOut', len(body)), ('SuccessfulRecordCount', 1), ('DeliverySuccess', 1)]:
        eventually(lambda: statistics(cloud, dims, name), lambda result: result['Sum'] == value)
    assert statistics(cloud, dims, 'DLQDeliverySuccess')['Sum'] == 0
    assert statistics(cloud, dims, 'FailedRecordCount')['Sum'] >= 2


def test_failed_archive_alarms_through_sns_and_sqs(emulator):
    from test_sns import messages, queue

    _, endpoint, _ = emulator()
    api, cloud, sns, sqs = [client(endpoint, service) for service in ('kinesis', 'cloudwatch', 'sns', 'sqs')]
    source = stream(api)
    arn = channel(api, source, bucket='unavailable-archive')
    dims = dimensions(api, arn)
    topic = sns.create_topic(Name='delivery-alerts')['TopicArn']
    url, inbox = queue(sqs, 'delivery-alerts')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=inbox)
    cloud.put_metric_alarm(
        AlarmName='failed-delivery', Namespace='AWS/Kinesis', MetricName='DeliveryToS3.FailedRecordCount',
        Dimensions=dims, Statistic='Sum', Period=60, EvaluationPeriods=1, Threshold=0,
        ComparisonOperator='GreaterThanThreshold', AlarmActions=[topic],
    )
    api.put_record(StreamARN=source, PartitionKey='cleanup', Data=b'{"deleted":2}')
    # Wait for a real CloudWatch period to close without changing the service clock.
    alarm = eventually(lambda: cloud.describe_alarms(AlarmNames=['failed-delivery'])['MetricAlarms'][0],
                       lambda item: item['StateValue'] == 'ALARM', timeout=75)
    notification = messages(sqs, url, wait=5)
    assert len(notification) == 1
    message = json.loads(json.loads(notification[0]['Body'])['Message'])
    assert message['AlarmArn'] == alarm['AlarmArn']
    assert message['NewStateValue'] == 'ALARM'
    assert message['Trigger']['MetricName'] == 'DeliveryToS3.FailedRecordCount'
