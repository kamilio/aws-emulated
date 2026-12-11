import base64
import json
import os
import sqlite3
import time

import boto3
import pytest
from botocore.exceptions import ClientError

from test_lambda_runtime import client, containers, create, deployment
from test_lambda_async import sqs_client

SOURCE = '''import boto3, json, os
sqs = boto3.client("sqs")
def handler(event, context):
 records = event["Records"]
 audit = {"records":records,"version":context.function_version}
 if os.getenv("SUMMARY"):
  audit = {"count":len(records),"ids":[r["messageId"] for r in records],"receives":[r["attributes"]["ApproximateReceiveCount"] for r in records],"bytes":len(json.dumps(event,separators=(",", ":")).encode())}
 sqs.send_message(QueueUrl=os.environ["AUDIT"],MessageBody=json.dumps(audit))
 mode = os.getenv("MODE", "success")
 if mode == "fail": raise ValueError("batch failed")
 if mode == "invalid": return {"batchItemFailures":[{"itemIdentifier":"not-in-this-batch"}]}
 if mode == "partial": return {"batchItemFailures":[{"itemIdentifier":r["messageId"]} for r in records if r["body"]=="retry" and r["attributes"]["ApproximateReceiveCount"]=="1"]}
 return {"batchItemFailures":[]}
'''


def arn(sqs, queue):
    return sqs.get_queue_attributes(QueueUrl=queue, AttributeNames=['QueueArn'])['Attributes']['QueueArn']


def receive(sqs, queue, timeout=40):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        messages = sqs.receive_message(QueueUrl=queue, WaitTimeSeconds=1).get('Messages', [])
        if messages:
            sqs.delete_message(QueueUrl=queue, ReceiptHandle=messages[0]['ReceiptHandle'])
            return json.loads(messages[0]['Body'])
    raise AssertionError('No handler invocation was recorded')


def wait_empty(sqs, queue):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        values = sqs.get_queue_attributes(QueueUrl=queue, AttributeNames=['ApproximateNumberOfMessages','ApproximateNumberOfMessagesNotVisible'])['Attributes']
        if values == {'ApproximateNumberOfMessages':'0','ApproximateNumberOfMessagesNotVisible':'0'}:
            return
        time.sleep(.05)
    raise AssertionError(values)


@pytest.fixture
def runtime():
    if os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1':
        pytest.skip('Set AWS_MOCK_TEST_LAMBDA=1 with native Python or a reachable Docker daemon')


def setup(endpoint, name, mode='success', fifo=False, summary=False, publish=False):
    api, sqs = client(endpoint), sqs_client(endpoint)
    audit = sqs.create_queue(QueueName=name + '-audit')['QueueUrl']
    attributes = {'VisibilityTimeout':'3'}
    if fifo:
        attributes.update(FifoQueue='true', ContentBasedDeduplication='true')
    queue = sqs.create_queue(QueueName=name + ('.fifo' if fifo else ''), Attributes=attributes)['QueueUrl']
    environment = {'AUDIT':audit, 'MODE':mode}
    if summary:
        environment['SUMMARY'] = '1'
    create(api, name, SOURCE, Environment={'Variables':environment}, Publish=publish)
    return api, sqs, queue, audit


def test_lambda_sqs_mapping_crud_tags_validation_and_isolation(emulator, name):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_SQS_BINARY"))
    api, sqs, queue, _ = setup(endpoint, name, publish=True)
    source = arn(sqs, queue)
    mapping = api.create_event_source_mapping(FunctionName=name, EventSourceArn=source, Enabled=False, BatchSize=5, Tags={'team':'local'})
    uuid = mapping['UUID']
    assert mapping['State'] == 'Disabled'
    assert mapping['FunctionArn'].endswith(':function:' + name)
    assert mapping['EventSourceMappingArn'].endswith(':event-source-mapping:' + uuid)
    assert api.list_tags(Resource=mapping['EventSourceMappingArn'])['Tags'] == {'team':'local'}
    api.tag_resource(Resource=mapping['EventSourceMappingArn'], Tags={'stage':'dev'})
    api.untag_resource(Resource=mapping['EventSourceMappingArn'], TagKeys=['team'])
    assert api.list_tags(Resource=mapping['EventSourceMappingArn'])['Tags'] == {'stage':'dev'}
    with pytest.raises(ClientError, match='ResourceConflictException'):
        api.create_event_source_mapping(FunctionName=name, EventSourceArn=source)
    other = api.create_event_source_mapping(FunctionName=name + ':1', EventSourceArn=source, Enabled=False)
    pages = api.get_paginator('list_event_source_mappings').paginate(FunctionName=name, PaginationConfig={'PageSize':1})
    assert {item['UUID'] for page in pages for item in page['EventSourceMappings']} == {uuid, other['UUID']}
    assert [item['UUID'] for item in api.list_event_source_mappings(FunctionName=name + ':1')['EventSourceMappings']] == [other['UUID']]
    for options in [dict(BatchSize=11), dict(MaximumBatchingWindowInSeconds=301), dict(FunctionResponseTypes=['unknown'])]:
        with pytest.raises(ClientError, match='InvalidParameterValueException'):
            api.update_event_source_mapping(UUID=uuid, **options)
    assert api.get_event_source_mapping(UUID=uuid)['BatchSize'] == 5
    import requests
    changed = requests.put(endpoint + '/2015-03-31/event-source-mappings/' + uuid, json={'EventSourceArn':source + '-other'}, timeout=5)
    assert changed.status_code == 400
    assert api.get_event_source_mapping(UUID=uuid)['EventSourceArn'] == source
    assert requests.get(endpoint + '/2015-03-31/event-source-mappings/' + uuid + '/extra', timeout=5).status_code == 501
    with pytest.raises(ClientError, match='InvalidParameterValueException'):
        api.update_event_source_mapping(UUID=uuid, FilterCriteria={'Filters':[{'Pattern':'{'}]})
    updated = api.update_event_source_mapping(UUID=uuid, BatchSize=25, MaximumBatchingWindowInSeconds=1, FunctionResponseTypes=['ReportBatchItemFailures'])
    assert updated['BatchSize'] == 25
    assert updated['FunctionResponseTypes'] == ['ReportBatchItemFailures']
    for region, account in [('us-west-2','test'), ('us-east-1','111111111111')]:
        isolated = boto3.client('lambda', endpoint_url=endpoint, region_name=region, aws_access_key_id=account, aws_secret_access_key='test')
        with pytest.raises(ClientError, match='ResourceNotFoundException'):
            isolated.get_event_source_mapping(UUID=uuid)
    assert api.delete_event_source_mapping(UUID=uuid)['State'] == 'Deleting'
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.get_event_source_mapping(UUID=uuid)
    api.delete_event_source_mapping(UUID=other['UUID'])
    api.delete_function(FunctionName=name)


def test_lambda_sqs_batch_envelope_and_published_version(emulator, name, runtime):
    _, endpoint, database = emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_SQS_BINARY"))
    api, sqs, queue, audit = setup(endpoint, name, publish=True)
    source = arn(sqs, queue)
    mapping = api.create_event_source_mapping(FunctionName=name + ':1', EventSourceArn=source, BatchSize=3, Enabled=False)
    messages = []
    for index in range(3):
        result = sqs.send_message(QueueUrl=queue, MessageBody=f'message-{index}', MessageAttributes={'text':{'DataType':'String','StringValue':'hello'}, 'data':{'DataType':'Binary','BinaryValue':b'\x00\xff'}})
        messages.append(result['MessageId'])
    time.sleep(.3)
    assert sqs.get_queue_attributes(QueueUrl=queue, AttributeNames=['ApproximateNumberOfMessages'])['Attributes']['ApproximateNumberOfMessages'] == '3'
    api.update_event_source_mapping(UUID=mapping['UUID'], Enabled=True)
    result = receive(sqs, audit)
    assert result['version'] == '1'
    records = result['records']
    assert [r['messageId'] for r in records] == messages
    assert [r['body'] for r in records] == ['message-0','message-1','message-2']
    for record in records:
        assert record['eventSource'] == 'aws:sqs'
        assert record['eventSourceARN'] == source
        assert record['awsRegion'] == 'us-east-1'
        assert record['receiptHandle']
        assert record['attributes']['ApproximateReceiveCount'] == '1'
        assert record['messageAttributes']['text'] == {'dataType':'String','stringValue':'hello','stringListValues':[],'binaryListValues':[]}
        assert base64.b64decode(record['messageAttributes']['data']['binaryValue']) == b'\x00\xff'
    wait_empty(sqs, queue)
    api.delete_event_source_mapping(UUID=mapping['UUID'])
    api.delete_function(FunctionName=name)
    if os.environ.get("AWS_MOCK_LAMBDA_DOCKER") == "false":
        assert not list(database.with_suffix(".lambda").iterdir())
    else:
        assert containers(database) == []


def test_lambda_sqs_partial_batch_failure_retries_only_failed_record(emulator, name, runtime):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_SQS_BINARY"))
    api, sqs, queue, audit = setup(endpoint, name, mode='partial')
    mapping = api.create_event_source_mapping(FunctionName=name, EventSourceArn=arn(sqs, queue), Enabled=False, BatchSize=3, FunctionResponseTypes=['ReportBatchItemFailures'])
    sent = [sqs.send_message(QueueUrl=queue, MessageBody=body)['MessageId'] for body in ['one','retry','three']]
    api.update_event_source_mapping(UUID=mapping['UUID'], Enabled=True)
    first = receive(sqs, audit)['records']
    second = receive(sqs, audit)['records']
    assert [r['messageId'] for r in first] == sent
    assert [r['messageId'] for r in second] == [sent[1]]
    assert second[0]['attributes']['ApproximateReceiveCount'] == '2'
    wait_empty(sqs, queue)
    api.delete_event_source_mapping(UUID=mapping['UUID'])
    api.delete_function(FunctionName=name)


@pytest.mark.parametrize('mode', ['fail','invalid'])
def test_lambda_sqs_failed_batches_follow_queue_dead_letter_policy(emulator, name, runtime, mode):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_SQS_BINARY"))
    api, sqs, queue, audit = setup(endpoint, name, mode=mode)
    dlq = sqs.create_queue(QueueName=name + '-dlq')['QueueUrl']
    sqs.set_queue_attributes(QueueUrl=queue, Attributes={'RedrivePolicy':json.dumps({'deadLetterTargetArn':arn(sqs, dlq),'maxReceiveCount':2})})
    mapping = api.create_event_source_mapping(FunctionName=name, EventSourceArn=arn(sqs, queue), BatchSize=2, Enabled=False, FunctionResponseTypes=['ReportBatchItemFailures'])
    sent = [sqs.send_message(QueueUrl=queue, MessageBody=body)['MessageId'] for body in ['one','two']]
    api.update_event_source_mapping(UUID=mapping['UUID'], Enabled=True)
    assert [r['messageId'] for r in receive(sqs, audit)['records']] == sent
    assert [r['attributes']['ApproximateReceiveCount'] for r in receive(sqs, audit)['records']] == ['2','2']
    deadline = time.monotonic() + 15
    dead = []
    while len(dead) < 2 and time.monotonic() < deadline:
        dead.extend(sqs.receive_message(QueueUrl=dlq, MaxNumberOfMessages=10, WaitTimeSeconds=1).get('Messages', []))
    assert {m['MessageId'] for m in dead} == set(sent)
    wait_empty(sqs, queue)
    api.delete_event_source_mapping(UUID=mapping['UUID'])
    api.delete_function(FunctionName=name)


def test_lambda_sqs_large_batches_and_window_expiry(emulator, name, runtime):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_SQS_BINARY"))
    api, sqs, queue, audit = setup(endpoint, name, summary=True)
    mapping = api.create_event_source_mapping(FunctionName=name, EventSourceArn=arn(sqs, queue), BatchSize=25, MaximumBatchingWindowInSeconds=1, Enabled=False)
    sent = [sqs.send_message(QueueUrl=queue, MessageBody=str(index))['MessageId'] for index in range(31)]
    api.update_event_source_mapping(UUID=mapping['UUID'], Enabled=True)
    first, second = receive(sqs, audit), receive(sqs, audit)
    assert [first['count'],second['count']] == [25,6]
    assert first['ids'] + second['ids'] == sent
    assert set(first['receives'] + second['receives']) == {'1'}
    wait_empty(sqs, queue)
    api.delete_event_source_mapping(UUID=mapping['UUID'])
    api.delete_function(FunctionName=name)


def test_lambda_sqs_six_mib_batches_do_not_consume_overflow_receipts(emulator, name, runtime):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_SQS_BINARY"))
    api, sqs, queue, audit = setup(endpoint, name, summary=True)
    mapping = api.create_event_source_mapping(FunctionName=name, EventSourceArn=arn(sqs, queue), BatchSize=10, MaximumBatchingWindowInSeconds=1, Enabled=False)
    body = 'x' * (1024 * 1024)
    sent = [sqs.send_message(QueueUrl=queue, MessageBody=body)['MessageId'] for _ in range(7)]
    api.update_event_source_mapping(UUID=mapping['UUID'], Enabled=True)
    first, second = receive(sqs, audit), receive(sqs, audit)
    assert [first['count'], second['count']] == [5, 2]
    assert first['bytes'] <= 6 * 1024 * 1024 and second['bytes'] <= 6 * 1024 * 1024
    assert first['ids'] + second['ids'] == sent
    assert set(first['receives'] + second['receives']) == {'1'}
    wait_empty(sqs, queue)
    api.delete_event_source_mapping(UUID=mapping['UUID'])
    api.delete_function(FunctionName=name)


def test_lambda_sqs_pending_window_survives_restart_and_disable_releases_it(emulator, name, runtime):
    process, endpoint, database = emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_SQS_BINARY"))
    api, sqs, queue, audit = setup(endpoint, name)
    mapping = api.create_event_source_mapping(FunctionName=name, EventSourceArn=arn(sqs, queue), BatchSize=10, MaximumBatchingWindowInSeconds=5)
    sent = sqs.send_message(QueueUrl=queue, MessageBody='buffered')['MessageId']
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        with sqlite3.connect(database) as db:
            pending = json.loads(db.execute('SELECT pending FROM lambda_mappings').fetchone()[0])
        if pending:
            break
        time.sleep(.05)
    assert pending[0]['MessageId'] == sent
    assert 'Body' not in pending[0]
    process.kill()
    process.wait(timeout=10)
    emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_SQS_BINARY"))
    record = receive(sqs, audit)['records'][0]
    assert record['messageId'] == sent
    assert record['attributes']['ApproximateReceiveCount'] == '1'
    wait_empty(sqs, queue)
    api.update_event_source_mapping(UUID=mapping['UUID'], MaximumBatchingWindowInSeconds=30)
    sent = sqs.send_message(QueueUrl=queue, MessageBody='released')['MessageId']
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        with sqlite3.connect(database) as db:
            pending = json.loads(db.execute('SELECT pending FROM lambda_mappings').fetchone()[0])
        if pending:
            break
        time.sleep(.05)
    api.update_event_source_mapping(UUID=mapping['UUID'], Enabled=False)
    received = sqs.receive_message(QueueUrl=queue, WaitTimeSeconds=1)['Messages']
    assert [m['MessageId'] for m in received] == [sent]
    api.delete_event_source_mapping(UUID=mapping['UUID'])
    api.delete_function(FunctionName=name)


def test_lambda_sqs_fifo_batch_order_and_validation(emulator, name, runtime):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_SQS_BINARY"))
    api, sqs, queue, audit = setup(endpoint, name, fifo=True)
    for options in [dict(BatchSize=11,MaximumBatchingWindowInSeconds=1), dict(MaximumBatchingWindowInSeconds=1)]:
        with pytest.raises(ClientError, match='InvalidParameterValueException'):
            api.create_event_source_mapping(FunctionName=name, EventSourceArn=arn(sqs, queue), **options)
    mapping = api.create_event_source_mapping(FunctionName=name, EventSourceArn=arn(sqs, queue), BatchSize=3, Enabled=False)
    sent = [sqs.send_message(QueueUrl=queue, MessageGroupId='ordered', MessageBody=str(index))['MessageId'] for index in range(7)]
    api.update_event_source_mapping(UUID=mapping['UUID'], Enabled=True)
    batches = [receive(sqs, audit)['records'] for _ in range(3)]
    assert [len(batch) for batch in batches] == [3,3,1]
    assert [record['messageId'] for batch in batches for record in batch] == sent
    assert all(record['attributes']['MessageGroupId'] == 'ordered' for batch in batches for record in batch)
    wait_empty(sqs, queue)
    api.delete_event_source_mapping(UUID=mapping['UUID'])
    api.delete_function(FunctionName=name)


def test_lambda_sqs_lease_heartbeat_protects_slow_cold_start(emulator, name, runtime):
    _, endpoint, database = emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_SQS_BINARY"))
    api, sqs, queue, audit = setup(endpoint, name)
    api.update_function_code(FunctionName=name, ZipFile=deployment('import time\ntime.sleep(36)\n' + SOURCE))
    mapping = api.create_event_source_mapping(FunctionName=name, EventSourceArn=arn(sqs, queue), BatchSize=1)
    started = time.monotonic()
    message = sqs.send_message(QueueUrl=queue, MessageBody='slow initialization')['MessageId']
    # Initial protection is timeout + 30 seconds; cold-start heartbeats must extend it.
    time.sleep(max(0, 34 - (time.monotonic() - started)))
    with sqlite3.connect(database) as db:
        pending, claimed = db.execute('SELECT pending,claimed FROM lambda_mappings').fetchone()
    assert claimed and json.loads(pending)[0]['MessageId'] == message
    assert sqs.receive_message(QueueUrl=queue).get('Messages', []) == []
    result = receive(sqs, audit)
    assert result['records'][0]['messageId'] == message
    assert result['records'][0]['attributes']['ApproximateReceiveCount'] == '1'
    wait_empty(sqs, queue)
    api.delete_event_source_mapping(UUID=mapping['UUID'])
    api.delete_function(FunctionName=name)


def test_lambda_sqs_buffer_does_not_persist_decrypted_body(emulator, name):
    _, endpoint, database = emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_SQS_BINARY"))
    api, sqs, queue, _ = setup(endpoint, name)
    mapping = api.create_event_source_mapping(FunctionName=name, EventSourceArn=arn(sqs, queue), BatchSize=10, MaximumBatchingWindowInSeconds=300)
    secret = 'unique-sensitive-body-' + name
    sent = sqs.send_message(QueueUrl=queue, MessageBody=secret)['MessageId']
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        with sqlite3.connect(database) as db:
            pending = json.loads(db.execute('SELECT pending FROM lambda_mappings').fetchone()[0])
        if pending:
            break
        time.sleep(.05)
    assert pending[0]['MessageId'] == sent
    assert 'Body' not in pending[0]
    for path in [database, database.with_name(database.name + '-wal')]:
        if path.exists():
            assert secret.encode() not in path.read_bytes()
    api.delete_event_source_mapping(UUID=mapping['UUID'])
    assert sqs.receive_message(QueueUrl=queue, WaitTimeSeconds=1)['Messages'][0]['Body'] == secret
    api.delete_function(FunctionName=name)


def test_lambda_sqs_ten_thousand_record_configuration_delivers_without_duplicates(emulator, name, runtime):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_SQS_BINARY"))
    api, sqs, queue, audit = setup(endpoint, name, summary=True)
    sqs.set_queue_attributes(QueueUrl=queue, Attributes={'VisibilityTimeout':'60'})
    api.update_function_configuration(FunctionName=name, Timeout=60)
    mapping = api.create_event_source_mapping(FunctionName=name, EventSourceArn=arn(sqs, queue), BatchSize=10000, MaximumBatchingWindowInSeconds=1, Enabled=False)
    sent = []
    for offset in range(0, 10000, 10):
        batch = sqs.send_message_batch(QueueUrl=queue, Entries=[{'Id':str(index),'MessageBody':'bulk-' + str(index)} for index in range(offset, offset + 10)])
        assert not batch.get('Failed')
        sent.extend(item['MessageId'] for item in batch['Successful'])
    api.update_event_source_mapping(UUID=mapping['UUID'], Enabled=True)
    received = []
    while len(received) < 10000:
        result = receive(sqs, audit, timeout=120)
        assert 0 < result['count'] <= 10000
        assert result['bytes'] <= 6 * 1024 * 1024
        assert set(result['receives']) == {'1'}
        received.extend(result['ids'])
    assert received == sent
    wait_empty(sqs, queue)
    api.delete_event_source_mapping(UUID=mapping['UUID'])
    api.delete_function(FunctionName=name)
