import json
import os
import sqlite3
import time
from pathlib import Path

import pytest
from botocore.exceptions import ClientError

from test_lambda_runtime import create, deployment
from test_sns import client, messages, queue


RUNTIME = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires official Lambda runtime and Docker')
FUNCTION = 'arn:aws:lambda:us-east-1:000000000000:function:subscriber'


def test_sns_lambda_subscription_validation_and_failed_updates(emulator):
    _, endpoint, _ = emulator()
    sns = client(endpoint, 'sns')
    topic = sns.create_topic(Name='events')['TopicArn']
    subscription = sns.subscribe(TopicArn=topic, Protocol='lambda', Endpoint=FUNCTION + ':live')['SubscriptionArn']
    assert sns.subscribe(TopicArn=topic, Protocol='lambda', Endpoint=FUNCTION + ':live')['SubscriptionArn'] == subscription
    attributes = sns.get_subscription_attributes(SubscriptionArn=subscription)['Attributes']
    assert attributes['Protocol'] == 'lambda' and attributes['PendingConfirmation'] == 'false'
    for invalid in [FUNCTION + ':', FUNCTION + ':bad$qualifier', FUNCTION + ':bad:qualifier', FUNCTION.replace('000000000000', '111222333444'), FUNCTION.replace('us-east-1', 'eu-west-1'), FUNCTION.replace(':function:', ':layer:'), FUNCTION + '/bad']:
        with pytest.raises(ClientError, match='InvalidParameter'):
            sns.subscribe(TopicArn=topic, Protocol='lambda', Endpoint=invalid)
    with pytest.raises(ClientError, match='InvalidParameter'):
        sns.set_subscription_attributes(SubscriptionArn=subscription, AttributeName='RawMessageDelivery', AttributeValue='true')
    assert sns.get_subscription_attributes(SubscriptionArn=subscription)['Attributes'] == attributes
    with pytest.raises(ClientError, match='InvalidParameter'):
        sns.subscribe(TopicArn=topic, Protocol='lambda', Endpoint=FUNCTION, Attributes={'RawMessageDelivery': 'true'})
    fifo = sns.create_topic(Name='events.fifo', Attributes={'FifoTopic': 'true'})['TopicArn']
    with pytest.raises(ClientError, match='InvalidParameter'):
        sns.subscribe(TopicArn=fifo, Protocol='lambda', Endpoint=FUNCTION)
    assert len(sns.list_subscriptions()['Subscriptions']) == 1
    sns.unsubscribe(SubscriptionArn=subscription)
    assert sns.list_subscriptions()['Subscriptions'] == []


def test_sns_lambda_missing_function_retries_and_dead_letters(emulator):
    process, endpoint, database = emulator()
    sns, sqs = client(endpoint, 'sns'), client(endpoint, 'sqs')
    url, arn = queue(sqs, 'subscription-failures')
    topic = sns.create_topic(Name='events')['TopicArn']
    sns.subscribe(TopicArn=topic, Protocol='lambda', Endpoint=FUNCTION, Attributes={'RedrivePolicy': json.dumps({'deadLetterTargetArn': arn})})
    published = sns.publish(TopicArn=topic, Message='survives restart')
    process.kill()
    process.wait(timeout=10)
    emulator()
    result = messages(sqs, url, wait=20)
    assert len(result) == 1
    body = json.loads(result[0]['Body'])
    assert body['MessageId'] == published['MessageId']
    assert body['Message'] == 'survives restart'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM sns_deliveries').fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM lambda_events').fetchone()[0] == 0


@RUNTIME
def test_sns_lambda_real_alias_payload_filters_and_failure_destinations(emulator):
    process, endpoint, database = emulator()
    sns, sqs, functions = [client(endpoint, service) for service in ('sns', 'sqs', 'lambda')]
    create(functions, 'subscriber', 'def handler(event, context):\n return {"event":event,"version":context.function_version}\n', Publish=True)
    alias = functions.create_alias(FunctionName='subscriber', Name='live', FunctionVersion='1')['AliasArn']
    url, arn = queue(sqs, 'function-results')
    raw_url, raw_arn = queue(sqs, 'queue-results')
    dlq_url, dlq_arn = queue(sqs, 'subscription-failures')
    functions.put_function_event_invoke_config(FunctionName='subscriber', Qualifier='live', MaximumRetryAttempts=0, DestinationConfig={'OnSuccess': {'Destination': arn}, 'OnFailure': {'Destination': arn}})
    topic = sns.create_topic(Name='events')['TopicArn']
    subscription = sns.subscribe(TopicArn=topic, Protocol='lambda', Endpoint=alias, Attributes={'FilterPolicy': '{"amount":[{"numeric":[">",10]}],"colors":["blue"]}', 'RedrivePolicy': json.dumps({'deadLetterTargetArn': dlq_arn})})['SubscriptionArn']
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=raw_arn, Attributes={'RawMessageDelivery': 'true'})
    attrs = {'amount': {'DataType': 'Number', 'StringValue': '42'}, 'colors': {'DataType': 'String.Array', 'StringValue': '["blue","red"]'}, 'bytes': {'DataType': 'Binary', 'BinaryValue': b'\x00\xff'}}
    published = sns.publish(TopicArn=topic, MessageStructure='json', Message=json.dumps({'default': 'fallback', 'sqs': 'queue', 'lambda': 'function'}), Subject='test subject', MessageAttributes=attrs)
    assert messages(sqs, raw_url)[0]['Body'] == 'queue'
    result = json.loads(messages(sqs, url, wait=10)[0]['Body'])
    record = result['requestPayload']['Records'][0]
    assert record['EventSource'] == 'aws:sns' and record['EventVersion'] == '1.0'
    assert record['EventSubscriptionArn'] == subscription
    assert record['Sns']['Message'] == 'function' and record['Sns']['Subject'] == 'test subject'
    assert record['Sns']['MessageId'] == published['MessageId']
    assert record['Sns']['MessageAttributes'] == {'amount': {'Type': 'String', 'Value': '42'}, 'colors': {'Type': 'String', 'Value': '["blue","red"]'}, 'bytes': {'Type': 'Binary', 'Value': 'AP8='}}
    assert result['responsePayload'] == {'event': result['requestPayload'], 'version': '1'}
    assert result['requestContext']['functionArn'] == alias
    sns.publish(TopicArn=topic, Message='filtered', MessageAttributes={'amount': {'DataType': 'Number', 'StringValue': '2'}})
    assert messages(sqs, url, wait=1) == []
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert messages(sqs, url, wait=1) == []
    functions.update_function_code(FunctionName='subscriber', ZipFile=deployment('def handler(event, context):\n raise ValueError("application failure")\n'), Publish=True)
    functions.update_alias(FunctionName='subscriber', Name='live', FunctionVersion='2')
    sns.set_subscription_attributes(SubscriptionArn=subscription, AttributeName='FilterPolicy', AttributeValue='{}')
    sns.publish(TopicArn=topic, Message='function failure')
    failure = json.loads(messages(sqs, url, wait=10)[0]['Body'])
    assert failure['responsePayload']['errorMessage'] == 'application failure'
    assert failure['requestPayload']['Records'][0]['Sns']['Subject'] is None
    assert failure['requestPayload']['Records'][0]['Sns']['MessageAttributes'] == {}
    assert messages(sqs, dlq_url, wait=1) == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM sns_deliveries').fetchone()[0] == 0
    functions.delete_function(FunctionName='subscriber')


@RUNTIME
def test_sns_lambda_disabled_module_preserves_pending_delivery(emulator):
    binary = os.environ.get('AWS_MOCK_TEST_SNS_ONLY')
    if not binary or not Path(binary).is_file():
        pytest.skip('Set AWS_MOCK_TEST_SNS_ONLY to the SNS-only binary')
    process, endpoint, database = emulator()
    sns, sqs, functions = [client(endpoint, service) for service in ('sns', 'sqs', 'lambda')]
    create(functions, 'subscriber')
    url, arn = queue(sqs, 'function-results')
    functions.put_function_event_invoke_config(FunctionName='subscriber', MaximumRetryAttempts=0, DestinationConfig={'OnSuccess': {'Destination': arn}})
    topic = sns.create_topic(Name='events')['TopicArn']
    sns.subscribe(TopicArn=topic, Protocol='lambda', Endpoint=FUNCTION, Attributes={'FilterPolicyScope': 'MessageBody', 'FilterPolicy': '{"kind":["accepted"]}', 'RedrivePolicy': json.dumps({'deadLetterTargetArn': arn})})
    process.terminate()
    process.wait(timeout=30)
    process, _, _ = emulator(executable=binary)
    published = sns.publish(TopicArn=topic, Message='{"kind":"accepted"}')
    sns.publish(TopicArn=topic, Message='{"kind":"ignored"}')
    time.sleep(2)
    with sqlite3.connect(database) as db:
        rows = db.execute('SELECT attempts,last_error FROM sns_deliveries').fetchall()
        assert len(rows) == 1 and rows[0][0] == 0 and 'ServiceDisabled' in rows[0][1]
        assert db.execute('SELECT count(*) FROM lambda_events').fetchone()[0] == 0
    process.kill()
    process.wait(timeout=10)
    process, _, _ = emulator()
    result = json.loads(messages(sqs, url, wait=10)[0]['Body'])
    assert result['requestPayload']['Records'][0]['Sns']['MessageId'] == published['MessageId']
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert messages(sqs, url, wait=1) == []
    functions.delete_function(FunctionName='subscriber')


@RUNTIME
def test_sns_lambda_without_sqs_runs_real_function(emulator):
    binary = os.environ.get('AWS_MOCK_TEST_SNS_LAMBDA')
    if not binary or not Path(binary).is_file():
        pytest.skip('Set AWS_MOCK_TEST_SNS_LAMBDA to the SNS/Lambda binary without SQS')
    _, endpoint, database = emulator(executable=binary)
    sns, functions = client(endpoint, 'sns'), client(endpoint, 'lambda')
    create(functions, 'subscriber', 'received=[]\ndef handler(event, context):\n if "Records" in event: received.extend(event["Records"])\n return received\n')
    topic = sns.create_topic(Name='events')['TopicArn']
    sns.subscribe(TopicArn=topic, Protocol='lambda', Endpoint=FUNCTION)
    published = sns.publish(TopicArn=topic, MessageStructure='json', Message='{"default":"fallback","sqs":"queue only"}')
    deadline = time.monotonic() + 20
    while True:
        response = functions.invoke(FunctionName='subscriber', Payload=b'{}')
        assert 'FunctionError' not in response
        records = json.loads(response['Payload'].read())
        if records:
            break
        assert time.monotonic() < deadline
        time.sleep(0.1)
    assert len(records) == 1
    assert records[0]['Sns']['MessageId'] == published['MessageId']
    assert records[0]['Sns']['Message'] == 'fallback'
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT count(*) FROM sqlite_master WHERE type='table' AND name LIKE 'sqs_%'").fetchone()[0] == 0
    functions.delete_function(FunctionName='subscriber')
