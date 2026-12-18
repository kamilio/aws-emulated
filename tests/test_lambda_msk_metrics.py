import json
import time

import pytest
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from test_cloudwatch_metrics import client as cloudwatch_client
from test_lambda_msk import settled
from test_lambda_native import native, native_create
from test_lambda_sqs_metrics import points
from test_msk_lifecycle import create_cluster, wait_active


CONFIG = {'Metrics': ['KafkaMetrics', 'ErrorCount', 'EventCount']}


def test_native_msk_metrics_config_crud(native, name):
    _, api, _ = native
    kafka, source = create_cluster(api.meta.endpoint_url)
    wait_active(kafka, source)
    native_create(api, name, 'def handler(event, context):\n return {}\n')
    options = dict(FunctionName=name, EventSourceArn=source, Topics=[name], Enabled=False)
    with pytest.raises(ClientError) as error:
        api.create_event_source_mapping(**options, MetricsConfig={'Metrics': ['Unsupported']})
    assert error.value.response['Error']['Code'] == 'InvalidParameterValueException'
    assert api.list_event_source_mappings(FunctionName=name)['EventSourceMappings'] == []
    mapping = api.create_event_source_mapping(**options, MetricsConfig=CONFIG)
    uuid = mapping['UUID']
    assert mapping['MetricsConfig'] == CONFIG
    assert api.get_event_source_mapping(UUID=uuid)['MetricsConfig'] == CONFIG
    listed, = api.list_event_source_mappings(FunctionName=name)['EventSourceMappings']
    assert listed['UUID'] == uuid and listed['MetricsConfig'] == CONFIG
    with pytest.raises(ClientError) as error:
        api.update_event_source_mapping(UUID=uuid, MetricsConfig={'Metrics': ['Unsupported']})
    assert error.value.response['Error']['Code'] == 'InvalidParameterValueException'
    assert api.get_event_source_mapping(UUID=uuid)['MetricsConfig'] == CONFIG
    empty = {'Metrics': []}
    assert api.update_event_source_mapping(UUID=uuid, MetricsConfig=empty)['MetricsConfig'] == empty
    assert api.get_event_source_mapping(UUID=uuid)['MetricsConfig'] == empty
    assert api.update_event_source_mapping(UUID=uuid, MetricsConfig=CONFIG)['MetricsConfig'] == CONFIG
    assert api.delete_event_source_mapping(UUID=uuid)['MetricsConfig'] == CONFIG
    assert api.list_event_source_mappings(FunctionName=name)['EventSourceMappings'] == []
    api.delete_function(FunctionName=name)
    kafka.delete_cluster(ClusterArn=source)


def test_native_msk_metrics_filtered_batch_retry_and_disable(native, name):
    _, api, database = native
    kafka, source = create_cluster(api.meta.endpoint_url)
    brokers = wait_active(kafka, source)
    admin = AdminClient({'bootstrap.servers': brokers})
    admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)])[name].result(15)
    native_create(api, name, '''attempts = 0
def handler(event, context):
 global attempts
 attempts += 1
 if attempts == 1:
  raise ValueError('retry this batch once')
 return {}
''')
    producer = Producer({'bootstrap.servers': brokers})
    for keep in [True, False, True]:
        producer.produce(name, partition=0, value=json.dumps({'keep': keep}).encode())
    assert producer.flush(10) == 0
    mapping = api.create_event_source_mapping(
        FunctionName=name, EventSourceArn=source, Topics=[name], StartingPosition='TRIM_HORIZON',
        BatchSize=3, MaximumBatchingWindowInSeconds=0, MetricsConfig=CONFIG,
        AmazonManagedKafkaEventSourceConfig={'ConsumerGroupId': name},
        FilterCriteria={'Filters': [{'Pattern': json.dumps({'value': {'keep': [True]}})}]})
    uuid = mapping['UUID']
    settled(database, uuid, {0: 3})
    consumer = Consumer({'bootstrap.servers': brokers, 'group.id': name, 'enable.auto.commit': False})
    try:
        assert consumer.committed([TopicPartition(name, 0)], timeout=10)[0].offset == 3
    finally:
        consumer.close()
    cloudwatch = cloudwatch_client(api.meta.endpoint_url)
    # Retries count selected records again; commits count the offset delta, including the filtered record.
    expected = {'PolledEventCount': 3, 'FilteredOutEventCount': 1,
                'InvokedEventCount': 4, 'FailedInvokeEventCount': 2,
                'CommittedEventCount': 3, 'InvokeErrorCount': 1}
    deadline = time.monotonic() + 15
    while True:
        totals = {metric: sum(point['Sum'] for point in points(cloudwatch, uuid, metric))
                  for metric in expected}
        lag = {metric: points(cloudwatch, uuid, metric) for metric in ['MaxOffsetLag', 'SumOffsetLag']}
        if totals == expected and all(samples and min(p['Minimum'] for p in samples) == 0
                                      for samples in lag.values()):
            break
        assert time.monotonic() < deadline, (totals, lag)
        time.sleep(.05)
    assert all(sum(p['Sum'] for p in samples) > 0 for samples in lag.values())
    metrics = cloudwatch.list_metrics(Namespace='AWS/Lambda',
        Dimensions=[{'Name': 'EventSourceMappingUUID', 'Value': uuid}])['Metrics']
    assert set(expected) | set(lag) <= {metric['MetricName'] for metric in metrics}
    assert all(metric['Dimensions'] == [{'Name': 'EventSourceMappingUUID', 'Value': uuid}]
               for metric in metrics)

    api.update_event_source_mapping(UUID=uuid, Enabled=False, MetricsConfig={'Metrics': []})
    before = {metric: points(cloudwatch, uuid, metric) for metric in [*expected, *lag]}
    producer.produce(name, partition=0, value=b'{"keep":true}')
    assert producer.flush(10) == 0
    api.update_event_source_mapping(UUID=uuid, Enabled=True)
    settled(database, uuid, {0: 4})
    assert {metric: points(cloudwatch, uuid, metric) for metric in before} == before
    api.delete_event_source_mapping(UUID=uuid)
    api.delete_function(FunctionName=name)
    kafka.delete_cluster(ClusterArn=source)
