import base64
import datetime
import json
import time

import pytest

from test_cloudwatch_metrics import client as cloudwatch_client
from test_discovered_logs import until
from test_lambda_msk import settled
from test_lambda_msk_retries import SOURCE, retry_source
from test_lambda_native import native, native_create
from test_lambda_sqs import receive
from test_lambda_sqs_metrics import points
from test_sns import client as service, queue


@pytest.mark.parametrize('kind', ['sqs', 'sns', 's3'])
@pytest.mark.parametrize('mode', ['exhaust', 'expired', 'partial'])
def test_native_msk_failure_destinations(retry_source, name, kind, mode):
    api, database, source, producer, audit = retry_source
    endpoint = api.meta.endpoint_url
    sqs = service(endpoint, 'sqs')
    sns = service(endpoint, 'sns')
    s3 = service(endpoint, 's3')
    topic = None
    dead = None
    bucket = name + '-failure'
    if kind == 's3':
        s3.create_bucket(Bucket=bucket)
        destination = 'arn:aws:s3:::' + bucket
    else:
        dead, destination = queue(sqs, name + '-failure')
        if kind == 'sns':
            topic = sns.create_topic(Name=name + '-failure')['TopicArn']
            sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=destination,
                          Attributes={'RawMessageDelivery': 'true'})
            destination = topic
    try:
        function = native_create(api, name, SOURCE, Environment={'Variables': {
            'AUDIT': str(audit), 'MODE': 'success' if mode == 'expired' else mode}})
        for offset in range(4):
            producer.produce(name, partition=0, value=str(offset).encode(),
                             timestamp=int((time.time() - (120 if mode == 'expired' else 0)) * 1000))
        assert producer.flush(10) == 0
        options = {'MaximumRecordAgeInSeconds': 60} if mode == 'expired' else {}
        mapping = api.create_event_source_mapping(
            FunctionName=name, EventSourceArn=source, Topics=[name],
            StartingPosition='TRIM_HORIZON', BatchSize=4, MaximumBatchingWindowInSeconds=0,
            ProvisionedPollerConfig={'MinimumPollers': 1, 'MaximumPollers': 1},
            MaximumRetryAttempts=1 if mode == 'exhaust' else 0,
            FunctionResponseTypes=['ReportBatchItemFailures'],
            DestinationConfig={'OnFailure': {'Destination': destination}},
            MetricsConfig={'Metrics': ['EventCount']}, **options)
        uuid = mapping['UUID']
        settled(database, uuid, {0: 4})
        if kind == 's3':
            objects = until(lambda: s3.list_objects_v2(Bucket=bucket).get('Contents'))
            assert len(objects) == 1
            record = json.loads(s3.get_object(Bucket=bucket, Key=objects[0]['Key'])['Body'].read())
        else:
            record = receive(sqs, dead)
            assert sqs.receive_message(QueueUrl=dead).get('Messages', []) == []
        offsets = [1, 3] if mode == 'partial' else [0, 1, 2, 3]
        context = record['requestContext']
        assert context['functionArn'] == function['FunctionArn']
        assert context['requestId']
        assert context['condition'] == (
            'MaximumRecordAgeExceeded' if mode == 'expired' else 'RetryAttemptsExhausted')
        assert context['approximateInvokeCount'] == {'exhaust': 2, 'expired': 0, 'partial': 1}[mode]
        assert record['version'] == '1.0'
        datetime.datetime.fromisoformat(record['timestamp'])
        info = record['KafkaBatchInfo']
        assert info['eventSourceArn'] == source
        assert info['bootstrapServers']
        assert info['payloadSize'] > 0
        assert info['batchSize'] == len(offsets)
        assert set(info['recordsInfo']) == {name + '-0'}
        partition = info['recordsInfo'][name + '-0']
        assert partition['firstRecordOffset'] == str(offsets[0])
        assert partition['lastRecordOffset'] == str(offsets[-1])
        assert datetime.datetime.fromisoformat(partition['firstRecordTimestamp']) <= datetime.datetime.fromisoformat(partition['lastRecordTimestamp'])
        if mode == 'expired':
            assert record.get('responseContext') is None
            assert not audit.exists()
        else:
            assert record['responseContext']['statusCode'] == 200
            assert record['responseContext']['executedVersion'] == '$LATEST'
            assert record['responseContext'].get('functionError') == ('Unhandled' if mode == 'exhaust' else None)
            expected = [[0, 1, 2, 3]] * (2 if mode == 'exhaust' else 1)
            assert [json.loads(line) for line in audit.read_text().splitlines()] == expected
        assert not {'requestPayload', 'responsePayload'} & record.keys()
        if kind == 's3':
            assert isinstance(record['payload'], str)
            payload = json.loads(record['payload'])
            assert payload['eventSourceArn'] == source
            records = payload['records'][name + '-0']
            assert [item['offset'] for item in records] == offsets
            assert [base64.b64decode(item['value']) for item in records] == [str(offset).encode() for offset in offsets]
        else:
            assert 'payload' not in record
        cloudwatch = cloudwatch_client(endpoint)
        expected_metrics = {
            'PolledEventCount': 4,
            'InvokedEventCount': {'exhaust': 8, 'expired': 0, 'partial': 4}[mode],
            'FailedInvokeEventCount': {'exhaust': 8, 'expired': 0, 'partial': 2}[mode],
            'OnFailureDestinationDeliveredEventCount': len(offsets),
            'DestinationDeliveryFailures': 0,
            'DroppedEventCount': 0,
            'CommittedEventCount': 4,
        }
        until(lambda: {metric: sum(point['Sum'] for point in points(cloudwatch, uuid, metric))
                       for metric in expected_metrics} == expected_metrics)
        producer.produce(name, partition=0, value=b'fresh after failure')
        assert producer.flush(10) == 0
        settled(database, uuid, {0: 5})
        assert json.loads(audit.read_text().splitlines()[-1]) == [4]
    finally:
        if kind == 's3':
            for obj in s3.list_objects_v2(Bucket=bucket).get('Contents', []):
                s3.delete_object(Bucket=bucket, Key=obj['Key'])
            s3.delete_bucket(Bucket=bucket)
        if topic:
            sns.delete_topic(TopicArn=topic)
        if dead:
            sqs.delete_queue(QueueUrl=dead)


def test_deleted_destination_caps_default_retries_and_reports_loss(retry_source, name):
    api, database, source, producer, audit = retry_source
    endpoint = api.meta.endpoint_url
    sqs = service(endpoint, 'sqs')
    dead, destination = queue(sqs, name + '-deleted')
    native_create(api, name, SOURCE, Environment={'Variables': {
        'AUDIT': str(audit), 'MODE': 'exhaust'}})
    mapping = api.create_event_source_mapping(
        FunctionName=name, EventSourceArn=source, Topics=[name],
        StartingPosition='TRIM_HORIZON', Enabled=False, BatchSize=1,
        MetricsConfig={'Metrics': ['EventCount', 'ErrorCount']})
    uuid = mapping['UUID']
    api.update_event_source_mapping(
        UUID=uuid, DestinationConfig={'OnFailure': {'Destination': destination}})
    sqs.delete_queue(QueueUrl=dead)
    producer.produce(name, partition=0, value=b'poison')
    assert producer.flush(10) == 0
    api.update_event_source_mapping(UUID=uuid, Enabled=True)
    settled(database, uuid, {0: 1})
    assert audit.read_text().splitlines() == ['[0]'] * 11
    cloudwatch = cloudwatch_client(endpoint)
    for metric in ['DroppedEventCount', 'DestinationDeliveryFailures',
                   'OnFailureDestinationDeliveryErrorCount', 'CommittedEventCount']:
        until(lambda: sum(point['Sum'] for point in points(cloudwatch, uuid, metric)) == 1)
    assert not points(cloudwatch, uuid, 'OnFailureDestinationDeliveredEventCount')
    api.update_event_source_mapping(
        UUID=uuid, DestinationConfig={'OnFailure': {'Destination': ''}})
    config = api.get_event_source_mapping(UUID=uuid)
    assert not config['DestinationConfig']['OnFailure'].get('Destination')
