import datetime as dt
import json
import time

import pytest
from botocore.exceptions import ClientError

from test_cloudwatch_metrics import client as cloudwatch_client
from test_lambda_async import sqs_client
from test_lambda_native import native, native_create
from test_lambda_sqs import arn, wait_empty


def points(cloudwatch, uuid, metric):
    now = dt.datetime.now(dt.timezone.utc)
    return cloudwatch.get_metric_statistics(
        Namespace='AWS/Lambda', MetricName=metric,
        Dimensions=[{'Name': 'EventSourceMappingUUID', 'Value': uuid}],
        StartTime=now - dt.timedelta(minutes=5), EndTime=now + dt.timedelta(minutes=1),
        Period=60, Statistics=['Sum', 'Minimum', 'Maximum', 'SampleCount'], Unit='Count')['Datapoints']


def test_native_sqs_metrics_config_crud(native, name):
    _, api, _ = native
    sqs = sqs_client(api.meta.endpoint_url)
    queue = sqs.create_queue(QueueName=name)['QueueUrl']
    native_create(api, name, 'def handler(event, context):\n return {}\n')
    options = dict(FunctionName=name, EventSourceArn=arn(sqs, queue), Enabled=False)
    with pytest.raises(ClientError) as error:
        api.create_event_source_mapping(**options, MetricsConfig={'Metrics': ['Unsupported']})
    assert error.value.response['Error']['Code'] == 'InvalidParameterValueException'
    assert api.list_event_source_mappings(FunctionName=name)['EventSourceMappings'] == []
    config = {'Metrics': ['EventCount']}
    mapping = api.create_event_source_mapping(**options, MetricsConfig=config)
    uuid = mapping['UUID']
    assert mapping['MetricsConfig'] == config
    assert api.get_event_source_mapping(UUID=uuid)['MetricsConfig'] == config
    listed, = api.list_event_source_mappings(FunctionName=name)['EventSourceMappings']
    assert listed['UUID'] == uuid and listed['MetricsConfig'] == config
    with pytest.raises(ClientError) as error:
        api.update_event_source_mapping(UUID=uuid, MetricsConfig={'Metrics': ['Unsupported']})
    assert error.value.response['Error']['Code'] == 'InvalidParameterValueException'
    assert api.get_event_source_mapping(UUID=uuid)['MetricsConfig'] == config
    empty = {'Metrics': []}
    assert api.update_event_source_mapping(UUID=uuid, MetricsConfig=empty)['MetricsConfig'] == empty
    assert api.get_event_source_mapping(UUID=uuid)['MetricsConfig'] == empty
    assert api.update_event_source_mapping(UUID=uuid, MetricsConfig=config)['MetricsConfig'] == config
    assert api.delete_event_source_mapping(UUID=uuid)['MetricsConfig'] == config
    assert api.list_event_source_mappings(FunctionName=name)['EventSourceMappings'] == []
    api.delete_function(FunctionName=name)
    sqs.delete_queue(QueueUrl=queue)


def test_native_sqs_metrics_filtered_partial_batch_retry(native, name):
    _, api, _ = native
    sqs = sqs_client(api.meta.endpoint_url)
    cloudwatch = cloudwatch_client(api.meta.endpoint_url)
    queue = sqs.create_queue(QueueName=name, Attributes={'VisibilityTimeout': '3'})['QueueUrl']
    native_create(api, name, '''import json
def handler(event, context):
 return {"batchItemFailures": [
  {"itemIdentifier": record["messageId"]} for record in event["Records"]
  if json.loads(record["body"])["retry"] and record["attributes"]["ApproximateReceiveCount"] == "1"
 ]}
''')
    mapping = api.create_event_source_mapping(
        FunctionName=name, EventSourceArn=arn(sqs, queue), Enabled=False, BatchSize=3,
        MetricsConfig={'Metrics': ['EventCount']}, FunctionResponseTypes=['ReportBatchItemFailures'],
        FilterCriteria={'Filters': [{'Pattern': json.dumps({'body': {'keep': [True]}})}]})
    uuid = mapping['UUID']
    for body in [{'keep': False, 'retry': False}, {'keep': True, 'retry': False}, {'keep': True, 'retry': True}]:
        sqs.send_message(QueueUrl=queue, MessageBody=json.dumps(body))
    api.update_event_source_mapping(UUID=uuid, Enabled=True)
    wait_empty(sqs, queue)
    expected = {'PolledEventCount': 4, 'FilteredOutEventCount': 1,
                'InvokedEventCount': 3, 'FailedInvokeEventCount': 1, 'DeletedEventCount': 3}
    deadline = time.monotonic() + 15
    while True:
        totals = {metric: sum(point['Sum'] for point in points(cloudwatch, uuid, metric))
                  for metric in expected}
        if totals == expected:
            break
        assert time.monotonic() < deadline, totals
        time.sleep(.05)
    metrics = cloudwatch.list_metrics(Namespace='AWS/Lambda',
        Dimensions=[{'Name': 'EventSourceMappingUUID', 'Value': uuid}])['Metrics']
    assert set(expected) <= {metric['MetricName'] for metric in metrics}
    assert all(metric['Dimensions'] == [{'Name': 'EventSourceMappingUUID', 'Value': uuid}]
               for metric in metrics)
    api.delete_event_source_mapping(UUID=uuid)
    api.delete_function(FunctionName=name)
    sqs.delete_queue(QueueUrl=queue)


def test_native_sqs_empty_polls_and_metrics_disable(native, name):
    _, api, _ = native
    sqs = sqs_client(api.meta.endpoint_url)
    cloudwatch = cloudwatch_client(api.meta.endpoint_url)
    queue = sqs.create_queue(QueueName=name)['QueueUrl']
    native_create(api, name, 'def handler(event, context):\n return {}\n')
    mapping = api.create_event_source_mapping(FunctionName=name, EventSourceArn=arn(sqs, queue),
        MetricsConfig={'Metrics': ['EventCount']})
    uuid = mapping['UUID']
    deadline = time.monotonic() + 15
    while True:
        samples = points(cloudwatch, uuid, 'PolledEventCount')
        if samples:
            break
        assert time.monotonic() < deadline, 'Empty polls emitted no metric'
        time.sleep(.05)
    assert sum(point['Sum'] for point in samples) == 0
    assert sum(point['SampleCount'] for point in samples) > 0
    assert all(point['Minimum'] == 0 for point in samples)
    api.update_event_source_mapping(UUID=uuid, MetricsConfig={'Metrics': []})
    sqs.send_message(QueueUrl=queue, MessageBody='metrics disabled')
    wait_empty(sqs, queue)
    assert sum(point['Sum'] for point in points(cloudwatch, uuid, 'PolledEventCount')) == 0
    assert points(cloudwatch, uuid, 'InvokedEventCount') == []
    api.delete_event_source_mapping(UUID=uuid)
    api.delete_function(FunctionName=name)
    sqs.delete_queue(QueueUrl=queue)
