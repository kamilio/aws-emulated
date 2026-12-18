import json
import sqlite3
import time

import pytest

from test_cloudwatch_metrics import client as cloudwatch_client
from test_dynamodb_streams import setup as table_stream
from test_kinesis import create as create_stream
from test_lambda_kinesis import settled
from test_lambda_native import native, native_create
from test_lambda_sqs import arn as queue_arn, receive
from test_lambda_sqs_metrics import points
from test_lambda_stream_filters import pattern, write
from test_sns import client as service


@pytest.mark.parametrize('kind', ['kinesis', 'dynamodb'])
@pytest.mark.parametrize('outcome', ['partial', 'dropped', 'destination', 'missing', 'expired'])
def test_native_stream_event_count_metrics(native, name, kind, outcome):
    _, api, database = native
    endpoint = api.meta.endpoint_url
    cloudwatch = cloudwatch_client(endpoint)
    if kind == 'kinesis':
        producer = service(endpoint, 'kinesis')
        source_arn = create_stream(producer, name, count=1)['StreamARN']
    else:
        producer, _, source_arn, _ = table_stream(endpoint, name)
    if outcome == 'partial':
        source = '''seen = False
def handler(event, context):
 global seen
 if seen:
  return {"batchItemFailures": []}
 seen = True
 record = event["Records"][1]
 sequence = record["kinesis"]["sequenceNumber"] if "kinesis" in record else record["dynamodb"]["SequenceNumber"]
 return {"batchItemFailures": [{"itemIdentifier": sequence}]}
'''
    else:
        source = 'def handler(event, context):\n raise ValueError("retry exhausted")\n'
    native_create(api, name, source)
    options = {}
    if outcome == 'expired':
        options['MaximumRecordAgeInSeconds'] = 60
    if outcome in ('destination', 'missing'):
        sqs = service(endpoint, 'sqs')
        queue = sqs.create_queue(QueueName=name + '-failure')['QueueUrl']
        options['DestinationConfig'] = {'OnFailure': {'Destination': queue_arn(sqs, queue)}}
    mapping = api.create_event_source_mapping(
        FunctionName=name, EventSourceArn=source_arn, StartingPosition='TRIM_HORIZON',
        Enabled=False, BatchSize=10, MaximumRetryAttempts=1,
        MetricsConfig={'Metrics': ['EventCount']},
        FunctionResponseTypes=['ReportBatchItemFailures'],
        FilterCriteria={'Filters': [{'Pattern': json.dumps(pattern(kind))}]}, **options)
    uuid = mapping['UUID']
    assert mapping['MetricsConfig'] == {'Metrics': ['EventCount']}
    for label, value in [('filtered', 'drop'), ('good', 'keep'), ('retry', 'keep'), ('tail', 'keep')]:
        last = write(producer, database, name, kind, label, value)
    if outcome == 'missing':
        sqs.delete_queue(QueueUrl=queue)
    if outcome == 'expired':
        table, column = ('kinesis_records', 'arrival') if kind == 'kinesis' else ('dynamodb_stream_records', 'created')
        with sqlite3.connect(database) as db:
            db.execute(f'UPDATE {table} SET {column}=?', [time.time() - 61])
    api.update_event_source_mapping(UUID=uuid, Enabled=True)
    settled(database, uuid, last)
    # The retry includes the successful tail, but only the explicit failed ID is a failure.
    expected = {'PolledEventCount': 4, 'FilteredOutEventCount': 1,
                'InvokedEventCount': 5 if outcome == 'partial' else 6,
                'FailedInvokeEventCount': 1 if outcome == 'partial' else 6,
                'DroppedEventCount': 3 if outcome in ('dropped', 'missing') else 0,
                'DestinationDeliveryFailures': int(outcome == 'missing'),
                'OnFailureDestinationDeliveredEventCount': 3 if outcome == 'destination' else 0}
    if outcome == 'expired':
        # Expiry precedes filtering and does not consume an invocation.
        expected.update(FilteredOutEventCount=0, InvokedEventCount=0,
                        FailedInvokeEventCount=0, DroppedEventCount=4)
    deadline = time.monotonic() + 15
    while True:
        totals = {metric: sum(point['Sum'] for point in points(cloudwatch, uuid, metric))
                  for metric in expected}
        if totals == expected:
            break
        assert time.monotonic() < deadline, totals
        time.sleep(.05)
    if outcome == 'missing':
        assert not points(cloudwatch, uuid, 'OnFailureDestinationDeliveredEventCount')
    if outcome == 'destination':
        failure = receive(sqs, queue)
        info = failure['KinesisBatchInfo' if kind == 'kinesis' else 'DDBStreamBatchInfo']
        assert info['batchSize'] == 3
        assert failure['requestContext']['condition'] == 'RetryAttemptsExhausted'
        assert failure['requestContext']['approximateInvokeCount'] == 2
        assert sqs.receive_message(QueueUrl=queue).get('Messages', []) == []
    api.delete_event_source_mapping(UUID=uuid)
    api.delete_function(FunctionName=name)
    if kind == 'kinesis':
        producer.delete_stream(StreamName=name)
    else:
        producer.delete_table(TableName=name)
    if outcome == 'destination':
        sqs.delete_queue(QueueUrl=queue)


def test_stream_metrics_distinct_failures_and_opt_out(native, name):
    _, api, database = native
    endpoint = api.meta.endpoint_url
    cloudwatch = cloudwatch_client(endpoint)
    producer = service(endpoint, 'kinesis')
    arn = create_stream(producer, name, count=1)['StreamARN']
    native_create(api, name, '''def handler(event, context):
 records = event["Records"]
 if len(records) < 4:
  return {}
 return {"batchItemFailures": [
  {"itemIdentifier": records[i]["kinesis"]["sequenceNumber"]} for i in [3, 1, 3]
 ]}
''')
    mapping = api.create_event_source_mapping(
        FunctionName=name, EventSourceArn=arn, StartingPosition='TRIM_HORIZON',
        Enabled=False, BatchSize=4, MaximumRetryAttempts=1,
        FunctionResponseTypes=['ReportBatchItemFailures'])
    uuid = mapping['UUID']
    for i in range(4):
        last = write(producer, database, name, 'kinesis', str(i))
    api.update_event_source_mapping(UUID=uuid, Enabled=True, MetricsConfig={'Metrics': ['EventCount']})
    settled(database, uuid, last)
    api.update_event_source_mapping(UUID=uuid, MetricsConfig={'Metrics': []})
    last = write(producer, database, name, 'kinesis', 'disabled')
    settled(database, uuid, last)
    from test_discovered_logs import until
    def delivered():
        with sqlite3.connect(database) as db:
            return not db.execute('SELECT 1 FROM service_metric_pending LIMIT 1').fetchone()
    until(delivered)
    for key, expected in [('PolledEventCount', 4), ('InvokedEventCount', 7), ('FailedInvokeEventCount', 2)]:
        assert sum(p['Sum'] for p in points(cloudwatch, uuid, key)) == expected
