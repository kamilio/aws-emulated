import json
import os
import sqlite3
import time
from pathlib import Path

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError

from test_lambda_runtime import client, containers, create, deployment


def test_lambda_event_configuration_lifecycle_and_versions(emulator, name):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    create(api, name, Publish=True)
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.get_function_event_invoke_config(FunctionName=name)
    config = api.put_function_event_invoke_config(FunctionName=name, MaximumRetryAttempts=1, MaximumEventAgeInSeconds=120)
    assert config['MaximumRetryAttempts'] == 1
    assert config['MaximumEventAgeInSeconds'] == 120
    assert config['FunctionArn'].endswith(':function:' + name + ':$LATEST')
    api.put_function_event_invoke_config(FunctionName=name, Qualifier='1', MaximumRetryAttempts=0)
    api.update_function_event_invoke_config(FunctionName=name, MaximumRetryAttempts=2)
    assert api.get_function_event_invoke_config(FunctionName=name)['MaximumEventAgeInSeconds'] == 120
    with pytest.raises(ClientError, match='InvalidParameterValueException'):
        api.put_function_event_invoke_config(FunctionName=name, MaximumEventAgeInSeconds=21601)
    assert api.get_function_event_invoke_config(FunctionName=name)['MaximumEventAgeInSeconds'] == 120
    pages = api.get_paginator('list_function_event_invoke_configs').paginate(FunctionName=name, PaginationConfig={'PageSize':1})
    values = [value for page in pages for value in page['FunctionEventInvokeConfigs']]
    assert len(values) == 2
    assert {value['MaximumRetryAttempts'] for value in values} == {0, 2}
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert api.get_function_event_invoke_config(FunctionName=name, Qualifier='1')['MaximumRetryAttempts'] == 0
    api.put_function_event_invoke_config(FunctionName=name, MaximumRetryAttempts=0)
    assert 'MaximumEventAgeInSeconds' not in api.get_function_event_invoke_config(FunctionName=name)
    api.delete_function_event_invoke_config(FunctionName=name)
    assert len(api.list_function_event_invoke_configs(FunctionName=name)['FunctionEventInvokeConfigs']) == 1
    api.delete_function(FunctionName=name, Qualifier='1')
    assert api.list_function_event_invoke_configs(FunctionName=name)['FunctionEventInvokeConfigs'] == []
    api.delete_function(FunctionName=name)


@pytest.fixture
def docker_runtime():
    if os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1':
        pytest.skip('Set AWS_MOCK_TEST_LAMBDA=1 with a reachable Docker daemon')


def sqs_client(endpoint):
    return boto3.client('sqs', endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='test', aws_secret_access_key='test', config=Config(retries={'max_attempts':0}))


def destination(api, sqs, name, qualifier=None, retries=0, age=21600):
    url = sqs.create_queue(QueueName=name)['QueueUrl']
    arn = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    options = {'Qualifier':qualifier} if qualifier else {}
    api.put_function_event_invoke_config(FunctionName=name, MaximumRetryAttempts=retries, MaximumEventAgeInSeconds=age, DestinationConfig={'OnSuccess':{'Destination':arn},'OnFailure':{'Destination':arn}}, **options)
    return url


def receive(sqs, url, timeout=45):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        messages = sqs.receive_message(QueueUrl=url, WaitTimeSeconds=1).get('Messages', [])
        if messages:
            assert len(messages) == 1
            sqs.delete_message(QueueUrl=url, ReceiptHandle=messages[0]['ReceiptHandle'])
            return json.loads(messages[0]['Body'])
    raise AssertionError('No Lambda destination record arrived')


def event_row(database, predicate=lambda row: row is not None):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        with sqlite3.connect(database) as db:
            db.row_factory = sqlite3.Row
            row = db.execute('SELECT * FROM lambda_events').fetchone()
        if predicate(row):
            return row
        time.sleep(.05)
    raise AssertionError('Async event did not reach the expected durable state')


def event(api, name, payload, **options):
    started = time.monotonic()
    response = api.invoke(FunctionName=name, InvocationType='Event', Payload=json.dumps(payload).encode(), **options)
    assert response['StatusCode'] == 202
    assert response['Payload'].read() == b''
    assert time.monotonic() - started < 2


def test_lambda_async_published_version_and_success_destination(emulator, name, docker_runtime):
    _, endpoint, database = emulator()
    api, sqs = client(endpoint), sqs_client(endpoint)
    create(api, name, Publish=True)
    queue = destination(api, sqs, name, qualifier='1')
    api.update_function_code(FunctionName=name, ZipFile=deployment('def handler(event, context):\n raise RuntimeError("latest must not execute")\n'))
    event(api, name, {'input':'async'}, Qualifier='1', ClientContext='ignored-for-async')
    result = receive(sqs, queue)
    assert result['requestContext']['condition'] == 'Success'
    assert result['requestContext']['approximateInvokeCount'] == 1
    assert result['requestContext']['functionArn'].endswith(':1')
    assert result['requestPayload'] == {'input':'async'}
    assert result['responsePayload']['event'] == {'input':'async'}
    assert result['responsePayload']['version'] == '1'
    assert result['responsePayload']['custom'] is None
    assert result['responseContext'] == {'statusCode':200, 'executedVersion':'1'}
    assert event_row(database, lambda row: row is None) is None
    api.delete_function(FunctionName=name)
    sqs.delete_queue(QueueUrl=queue)


def test_lambda_async_real_failures_have_aws_backoff_and_failure_record(emulator, name, docker_runtime):
    _, endpoint, database = emulator()
    api, sqs = client(endpoint), sqs_client(endpoint)
    create(api, name)
    queue = destination(api, sqs, name, retries=2)
    event(api, name, {'fail':True})
    for failures, delay in [(1, 60), (2, 120)]:
        row = event_row(database, lambda row: row is not None and row['failures'] == failures and not row['claimed'])
        assert row['attempts'] == failures
        assert delay - 5 < row['available'] - time.time() <= delay
        assert json.loads(row['response'])['errorMessage'] == 'requested failure'
        # Advance only the persisted schedule after checking the real one-/two-minute delay.
        with sqlite3.connect(database) as db:
            db.execute('UPDATE lambda_events SET available=?', (time.time() - 1,))
    result = receive(sqs, queue)
    assert result['requestContext']['condition'] == 'RetriesExhausted'
    assert result['requestContext']['approximateInvokeCount'] == 3
    assert result['responseContext']['functionError'] == 'Unhandled'
    assert result['responsePayload']['errorType'] == 'ValueError'
    assert event_row(database, lambda row: row is None) is None
    api.delete_function(FunctionName=name)
    sqs.delete_queue(QueueUrl=queue)


def test_lambda_async_queued_event_survives_unavailable_docker_and_restart(emulator, name, monkeypatch, docker_runtime):
    monkeypatch.setenv('AWS_MOCK_DOCKER', str(Path('.work/nonexistent-docker').resolve()))
    process, endpoint, database = emulator()
    api, sqs = client(endpoint), sqs_client(endpoint)
    create(api, name)
    queue = destination(api, sqs, name, retries=0)
    event(api, name, {'durable':True})
    row = event_row(database, lambda row: row is not None and row['attempts'] == 1 and not row['claimed'])
    assert row['failures'] == 0
    process.terminate()
    process.wait(timeout=20)
    with sqlite3.connect(database) as db:
        db.execute('UPDATE lambda_events SET available=?', (time.time() - 1,))
    monkeypatch.delenv('AWS_MOCK_DOCKER')
    emulator()
    result = receive(sqs, queue)
    assert result['requestContext']['condition'] == 'Success'
    assert result['requestPayload'] == {'durable':True}
    assert result['requestContext']['approximateInvokeCount'] == 2
    api.delete_function(FunctionName=name)
    sqs.delete_queue(QueueUrl=queue)


def test_lambda_async_expiration_does_not_start_a_runtime(emulator, name, monkeypatch):
    monkeypatch.setenv('AWS_MOCK_DOCKER', str(Path('.work/nonexistent-docker').resolve()))
    process, endpoint, database = emulator()
    api, sqs = client(endpoint), sqs_client(endpoint)
    create(api, name)
    queue = destination(api, sqs, name, age=60)
    event(api, name, {'expires':True})
    process.kill()
    process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('UPDATE lambda_events SET created=?,available=?', (time.time() - 120, time.time() + 10000))
    emulator()
    result = receive(sqs, queue)
    assert result['requestContext']['condition'] == 'EventAgeExceeded'
    assert result['responsePayload']['errorType'] == 'EventAgeExceeded'
    api.delete_function(FunctionName=name)
    sqs.delete_queue(QueueUrl=queue)


def test_lambda_async_graceful_shutdown_during_execution_recovers_event(emulator, name, docker_runtime):
    process, endpoint, database = emulator()
    api, sqs = client(endpoint), sqs_client(endpoint)
    create(api, name)
    api.update_function_configuration(FunctionName=name, Timeout=15)
    queue = destination(api, sqs, name)
    event(api, name, {'sleep':5})
    event_row(database, lambda row: row is not None and row['claimed'])
    deadline = time.monotonic() + 20
    while not containers(database):
        assert time.monotonic() < deadline
        time.sleep(.05)
    process.terminate()
    process.wait(timeout=20)
    assert containers(database) == []
    assert event_row(database) is not None
    emulator()
    result = receive(sqs, queue)
    assert result['requestContext']['condition'] == 'Success'
    assert result['requestPayload'] == {'sleep':5}
    api.delete_function(FunctionName=name)
    sqs.delete_queue(QueueUrl=queue)


def test_lambda_async_payload_limit_validation_and_delete_cleanup(emulator, name, monkeypatch):
    monkeypatch.setenv('AWS_MOCK_DOCKER', str(Path('.work/nonexistent-docker').resolve()))
    _, endpoint, database = emulator()
    api = client(endpoint)
    create(api, name)
    for payload, code in [(b'not JSON', 'InvalidRequestContentException'), (json.dumps('x' * (1024 * 1024)).encode(), 'RequestTooLargeException')]:
        with pytest.raises(ClientError, match=code):
            api.invoke(FunctionName=name, InvocationType='Event', Payload=payload)
    assert event_row(database, lambda row: row is None) is None
    payload = json.dumps('x' * (1024 * 1024 - 2)).encode()
    assert len(payload) == 1024 * 1024
    response = api.invoke(FunctionName=name, InvocationType='Event', Payload=payload)
    assert response['StatusCode'] == 202
    assert event_row(database)['payload'] == payload
    api.delete_function(FunctionName=name)
    assert event_row(database, lambda row: row is None) is None


def test_lambda_async_persisted_result_finishes_without_reinvocation(emulator, name, monkeypatch):
    monkeypatch.setenv('AWS_MOCK_DOCKER', str(Path('.work/nonexistent-docker').resolve()))
    process, endpoint, database = emulator()
    api, sqs = client(endpoint), sqs_client(endpoint)
    create(api, name)
    queue = destination(api, sqs, name)
    event(api, name, {'saved':True})
    process.kill()
    process.wait(timeout=10)
    # Reproduce a crash after the runtime result commit but before destination delivery.
    with sqlite3.connect(database) as db:
        db.execute("UPDATE lambda_events SET terminal='Success',response=?,attempts=1,claimed=1,available=?", (b'{"already_executed":true}', time.time() - 1))
    emulator()
    record = receive(sqs, queue)
    assert record['responsePayload'] == {'already_executed':True}
    assert record['requestContext']['approximateInvokeCount'] == 1
    assert event_row(database, lambda row: row is None) is None
    api.delete_function(FunctionName=name)
    sqs.delete_queue(QueueUrl=queue)


def test_lambda_async_destination_updates_and_invalid_fifo_are_atomic(emulator, name):
    _, endpoint, _ = emulator()
    api, sqs = client(endpoint), sqs_client(endpoint)
    create(api, name)
    queue = destination(api, sqs, name)
    original = api.get_function_event_invoke_config(FunctionName=name)
    arn = original['DestinationConfig']['OnFailure']['Destination']
    api.update_function_event_invoke_config(FunctionName=name, DestinationConfig={'OnSuccess':{'Destination':''}})
    config = api.get_function_event_invoke_config(FunctionName=name)
    assert config['DestinationConfig'] == {'OnSuccess':{},'OnFailure':{'Destination':arn}}
    fifo = sqs.create_queue(QueueName=name + '.fifo', Attributes={'FifoQueue':'true'})['QueueUrl']
    fifo_arn = sqs.get_queue_attributes(QueueUrl=fifo, AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    with pytest.raises(ClientError, match='InvalidParameterValueException'):
        api.update_function_event_invoke_config(FunctionName=name, MaximumRetryAttempts=2, DestinationConfig={'OnFailure':{'Destination':fifo_arn}})
    current = api.get_function_event_invoke_config(FunctionName=name)
    assert current['MaximumRetryAttempts'] == 0
    assert current['DestinationConfig'] == config['DestinationConfig']
    assert current['LastModified'] == config['LastModified']
    api.put_function_event_invoke_config(FunctionName=name, MaximumRetryAttempts=1)
    assert api.get_function_event_invoke_config(FunctionName=name)['DestinationConfig'] == {'OnSuccess':{},'OnFailure':{}}
    api.delete_function(FunctionName=name)
    sqs.delete_queue(QueueUrl=queue)
    sqs.delete_queue(QueueUrl=fifo)
