import json
import os
import time

import pytest
import requests

from test_scheduler import boot, config, execute, records, wait
from test_sns import client, messages, queue
from test_stepfunctions import machine, finished


def test_scheduler_native_topic_stream_event_and_workflow_targets(emulator):
    _, endpoint, _ = boot(emulator)
    api = client(endpoint, 'scheduler')
    sqs, sns, kinesis, events, states = [client(endpoint, name) for name in ['sqs', 'sns', 'kinesis', 'events', 'stepfunctions']]
    url, queue_arn = queue(sqs, 'results')
    topic = sns.create_topic(Name='scheduled-topic')['TopicArn']
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=queue_arn, Attributes={'RawMessageDelivery': 'true'})
    api.create_schedule(**config('topic', target=topic))
    assert json.loads(messages(sqs, url)[0]['Body']) == {'hello': 'scheduled'}

    kinesis.create_stream(StreamName='scheduled-stream', ShardCount=1)
    stream = kinesis.describe_stream(StreamName='scheduled-stream')['StreamDescription']
    iterator = kinesis.get_shard_iterator(StreamName='scheduled-stream', ShardId=stream['Shards'][0]['ShardId'], ShardIteratorType='TRIM_HORIZON')['ShardIterator']
    request = config('stream', target=stream['StreamARN'])
    request['Target']['KinesisParameters'] = {'PartitionKey': 'scheduled-key'}
    api.create_schedule(**request)
    received = wait(lambda: kinesis.get_records(ShardIterator=iterator)['Records'])
    assert json.loads(received[0]['Data']) == {'hello': 'scheduled'} and received[0]['PartitionKey'] == 'scheduled-key'

    bus = events.create_event_bus(Name='scheduled-events')['EventBusArn']
    events.put_rule(Name='scheduled', EventBusName=bus, EventPattern=json.dumps({'source': ['application.schedule']}))
    assert events.put_targets(Rule='scheduled', EventBusName=bus, Targets=[{'Id': 'queue', 'Arn': queue_arn}])['FailedEntryCount'] == 0
    request = config('event', target=bus)
    request['Target']['EventBridgeParameters'] = {'Source': 'application.schedule', 'DetailType': 'ScheduledJob'}
    api.create_schedule(**request)
    event = json.loads(messages(sqs, url)[0]['Body'])
    assert event['source'] == 'application.schedule' and event['detail-type'] == 'ScheduledJob' and event['detail'] == {'hello': 'scheduled'}

    arn = machine(states, {'Result': {'Type': 'Pass', 'End': True}})['stateMachineArn']
    api.create_schedule(**config('workflow', target=arn))
    execution = wait(lambda: states.list_executions(stateMachineArn=arn)['executions'])[0]['executionArn']
    assert json.loads(finished(states, execution)['output']) == {'hello': 'scheduled'}


def test_scheduler_fifo_defaults_flexible_window_and_expiration(emulator):
    _, endpoint, database = boot(emulator)
    api, sqs = client(endpoint, 'scheduler'), client(endpoint, 'sqs')
    fifo, arn = queue(sqs, 'scheduled.fifo')
    sqs.set_queue_attributes(QueueUrl=fifo, Attributes={'ContentBasedDeduplication': 'true'})
    request = config(target=arn)
    request['Target']['SqsParameters'] = {'MessageGroupId': 'group'}
    request['Target'].pop('Input')
    request['FlexibleTimeWindow'] = {'Mode': 'FLEXIBLE', 'MaximumWindowInMinutes': 1}
    schedule = api.create_schedule(**request)['ScheduleArn']
    wait(lambda: records(database, 'SELECT available FROM scheduler_deliveries') or sqs.get_queue_attributes(QueueUrl=fifo, AttributeNames=['ApproximateNumberOfMessages'])['Attributes']['ApproximateNumberOfMessages'] == '1')
    pending = records(database, 'SELECT scheduled,available FROM scheduler_deliveries')
    if pending:
        due, available = pending[0]
        assert 0 <= available - due < 61
        execute(database, 'UPDATE scheduler_deliveries SET available=?', (time.time()-1,))
    result = messages(sqs, fifo)[0]
    event = json.loads(result['Body'])
    assert event['source'] == 'aws.scheduler' and event['detail'] == '{}' and event['resources'] == [schedule]
    assert result['Attributes']['MessageGroupId'] == 'group'
    # Expired work goes directly to the dead-letter queue rather than invoking its target.
    dead, dead_arn = queue(sqs, 'expired')
    request = config('expired', target='arn:aws:sqs:us-east-1:000000000000:expired-target')
    request['Target'].update(DeadLetterConfig={'Arn': dead_arn}, RetryPolicy={'MaximumEventAgeInSeconds': 60})
    api.create_schedule(**request)
    wait(lambda: records(database, "SELECT id FROM scheduler_deliveries WHERE schedule LIKE '%/expired' AND attempts>0"))
    execute(database, "UPDATE scheduler_deliveries SET available=? WHERE schedule LIKE '%/expired'", (time.time()+60,))
    expired_target, _ = queue(sqs, 'expired-target')
    execute(database, "UPDATE scheduler_deliveries SET available=?,created=? WHERE schedule LIKE '%/expired'", (time.time()-1,time.time()-61))
    result = messages(sqs, dead)[0]
    assert result['MessageAttributes']['EXHAUSTED_RETRY_CONDITION']['StringValue'] == 'MaximumEventAgeInSeconds'
    assert not sqs.receive_message(QueueUrl=expired_target).get('Messages')


def test_scheduler_lambda_alias_admission_is_durable_without_native_execution(emulator):
    from test_lambda_runtime import create
    process, endpoint, database = boot(emulator)
    if 'lambda' not in requests.get(endpoint+'/health', timeout=5).json()['services']:
        pytest.skip('Requires the Lambda module')
    api, functions = client(endpoint, 'scheduler'), client(endpoint, 'lambda')
    create(functions, 'scheduled', Publish=True)
    alias = functions.create_alias(FunctionName='scheduled', Name='live', FunctionVersion='1')['AliasArn']
    # Hold native execution after admission to verify the durable handoff itself.
    execute(database, "CREATE TRIGGER hold_lambda_claim BEFORE UPDATE OF claimed ON lambda_events WHEN NEW.claimed=1 BEGIN SELECT RAISE(FAIL,'held invocation'); END")
    request = config('function', target=alias)
    api.create_schedule(**request)
    queued = wait(lambda: records(database, 'SELECT id,payload,version FROM lambda_events'))
    assert len(queued) == 1 and json.loads(queued[0][1]) == {'hello': 'scheduled'} and queued[0][2] == 'live'
    assert not records(database, 'SELECT * FROM scheduler_deliveries')
    process.kill(); process.wait(timeout=15); boot(emulator)
    assert records(database, 'SELECT id,payload,version FROM lambda_events') == queued
    assert not records(database, 'SELECT * FROM scheduler_deliveries')


def test_scheduler_paths_do_not_shadow_s3_bucket_objects(emulator):
    _, endpoint, _ = boot(emulator)
    if 's3' not in requests.get(endpoint+'/health', timeout=5).json()['services']:
        pytest.skip('Requires S3 for shared endpoint routing')
    s3 = client(endpoint, 's3')
    for bucket, key in [('schedules','job'), ('schedule-groups','group'), ('tags','arn:aws:scheduler:us-east-1:000000000000:schedule-group/group')]:
        s3.create_bucket(Bucket=bucket)
        s3.put_object(Bucket=bucket, Key=key, Body=b's3 data')
        assert s3.get_object(Bucket=bucket, Key=key)['Body'].read() == b's3 data'
        response = requests.get(endpoint+'/'+bucket+'/'+key, timeout=5)
        assert response.status_code == 200 and response.content == b's3 data'


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires Docker and the official Lambda Python image')
def test_scheduler_executes_real_lambda_alias_and_delivers_application_result(emulator):
    from test_lambda_runtime import create, deployment
    _, endpoint, _ = boot(emulator)
    api, functions, sqs = [client(endpoint, name) for name in ['scheduler', 'lambda', 'sqs']]
    create(functions, 'scheduled-runtime', 'def handler(event, context):\n return {"received":event,"version":context.function_version}\n', Publish=True)
    alias = functions.create_alias(FunctionName='scheduled-runtime', Name='live', FunctionVersion='1')['AliasArn']
    url, arn = queue(sqs, 'scheduled-runtime-results')
    functions.put_function_event_invoke_config(FunctionName='scheduled-runtime', Qualifier='live', MaximumRetryAttempts=0, DestinationConfig={'OnSuccess': {'Destination': arn}})
    request = config('runtime', target=alias)
    api.create_schedule(**request)
    record = json.loads(messages(sqs, url, wait=15)[0]['Body'])
    assert record['responsePayload'] == {'received': {'hello': 'scheduled'}, 'version': '1'}
    assert record['requestContext']['functionArn'] == alias
    functions.update_function_code(FunctionName='scheduled-runtime', ZipFile=deployment('def handler(event, context):\n return {"updated":True,"version":context.function_version}\n'), Publish=True)
    functions.update_alias(FunctionName='scheduled-runtime', Name='live', FunctionVersion='2')
    api.create_schedule(**dict(request, Name='runtime-updated'))
    record = json.loads(messages(sqs, url, wait=15)[0]['Body'])
    assert record['responsePayload'] == {'updated': True, 'version': '2'}
    functions.delete_function(FunctionName='scheduled-runtime')
