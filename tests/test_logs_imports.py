"""Import historical CloudTrail Lake records through the real Logs SDK."""
import json
import sqlite3
import time
import uuid
from datetime import datetime, timezone

import pytest
import requests
from botocore.exceptions import ClientError

from test_sns import client
from test_logs import client as logs_client


ROLE = 'arn:aws:iam::000000000000:role/cloudtrail-log-import'
DAY = 86400000


def store(endpoint, name):
    return client(endpoint, 'cloudtrail').create_event_data_store(
        Name=name, RetentionPeriod=90, TerminationProtectionEnabled=False,
    )['EventDataStoreArn']


def record(endpoint, timestamps):
    events = [dict(
        eventID=str(uuid.uuid4()), eventName='HistoricalSample',
        eventSource='sqs.amazonaws.com', recipientAccountId='000000000000',
        awsRegion='us-east-1', eventCategory='Management', readOnly=True,
        eventTime=datetime.fromtimestamp(at / 1000, timezone.utc).isoformat(timespec='milliseconds'),
        requestParameters={'sample': f'{index}: 日本 ☃'},
    ) for index, at in enumerate(timestamps)]
    for index in range(0, len(events), 100):
        requests.post(endpoint, headers={'x-amz-target': 'AwsEmulatedCloudTrail.RecordEvents'},
                      json={'Events': events[index:index+100]}, timeout=5).raise_for_status()
    return events


def create(api, arn, **kwargs):
    return api.create_import_task(importSourceArn=arn, importRoleArn=ROLE, **kwargs)


def wait(api, import_id, status='COMPLETED'):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        value = api.describe_import_tasks(importId=import_id)['imports'][0]
        if value['importStatus'] == status:
            return value
        assert value['importStatus'] == 'IN_PROGRESS', value
        time.sleep(.03)
    raise AssertionError(value)


def logs(api, group):
    return [event for page in api.get_paginator('filter_log_events').paginate(logGroupName=group)
            for event in page['events']]


def test_historical_boundaries_original_records_and_bytes(emulator, name):
    _, endpoint, _ = emulator()
    api = logs_client(endpoint)
    arn = store(endpoint, name)
    at = int(time.time() * 1000) - 30 * DAY
    records = record(endpoint, [at - 1, at, at + 1, at + 2, at + 3])
    # A real request is captured by the same Lake store, outside the selected history.
    client(endpoint, 'sqs').create_queue(QueueName=name)
    selection = {'startEventTime': at, 'endEventTime': at + 2}
    created = create(api, arn, importFilter=selection)
    group = '/aws/cloudtrail/' + arn.rsplit('/', 1)[1]
    destination = 'arn:aws:logs:us-east-1:000000000000:log-group:' + group
    assert created['importDestinationArn'] == destination
    assert isinstance(created['creationTime'], int)
    detail = wait(api, created['importId'])
    assert detail['importSourceArn'] == arn
    assert detail['importDestinationArn'] == destination
    assert detail['importFilter'] == selection
    assert detail['creationTime'] == created['creationTime']
    assert detail['lastUpdatedTime'] >= detail['creationTime']
    events = logs(api, group)
    assert [event['timestamp'] for event in events] == [at, at + 1, at + 2]
    assert [json.loads(event['message']) for event in events] == records[1:4]
    assert detail['importStatistics']['bytesImported'] == sum(len(e['message'].encode()) for e in events)
    assert api.describe_import_tasks(importSourceArn=arn, importStatus='COMPLETED')['imports'] == [detail]
    assert api.describe_import_tasks(importSourceArn=arn, importStatus='FAILED')['imports'] == []
    batches = api.describe_import_task_batches(importId=created['importId'])
    assert batches['importId'] == created['importId']
    assert batches['importSourceArn'] == arn
    assert len(batches['importBatches']) == 1
    assert batches['importBatches'][0]['status'] == 'COMPLETED'
    with pytest.raises(ClientError, match='InvalidOperationException'):
        api.cancel_import_task(importId=created['importId'])


def test_durable_batches_pagination_and_filter(emulator, name):
    process, endpoint, _ = emulator()
    api = logs_client(endpoint)
    arn = store(endpoint, name)
    at = int(time.time() * 1000) - 30 * DAY
    timestamps = [at + i for i in range(201)] + [at + 2 * DAY, at + 4 * DAY]
    records = record(endpoint, timestamps)
    created = create(api, arn, importFilter={'startEventTime': at, 'endEventTime': at + 4 * DAY})
    process.kill()
    process.wait(timeout=10)
    process, _, _ = emulator()
    detail = wait(api, created['importId'])
    group = '/aws/cloudtrail/' + arn.rsplit('/', 1)[1]
    events = logs(api, group)
    assert len(events) == len(records)
    assert {json.loads(e['message'])['eventID']: json.loads(e['message']) for e in events} == {
        e['eventID']: e for e in records}
    assert detail['importStatistics']['bytesImported'] == sum(len(e['message'].encode()) for e in events)
    first = api.describe_import_task_batches(importId=created['importId'], limit=2)
    assert len(first['importBatches']) == 2
    token = first['nextToken']
    process.kill()
    process.wait(timeout=10)
    emulator()
    batches = first['importBatches'][:]
    while token:
        page = api.describe_import_task_batches(importId=created['importId'], limit=2, nextToken=token)
        batches.extend(page['importBatches'])
        token = page.get('nextToken')
    assert len(batches) == 5
    assert len({b['batchId'] for b in batches}) == len(batches)
    assert all(b['status'] == 'COMPLETED' for b in batches)
    assert api.describe_import_task_batches(importId=created['importId'], batchImportStatus=['FAILED', 'CANCELLED'])['importBatches'] == []
    assert api.describe_import_task_batches(importId=created['importId'], batchImportStatus=['COMPLETED'])['importBatches'] == batches
    with pytest.raises(ClientError, match='InvalidParameterException'):
        api.describe_import_task_batches(importId=created['importId'], nextToken=first['nextToken'], batchImportStatus=['COMPLETED'])
    assert logs(api, group) == events


def test_immediate_cancel_survives_restart_without_delivery(emulator, name):
    process, endpoint, _ = emulator()
    api = logs_client(endpoint)
    arn = store(endpoint, name)
    at = int(time.time() * 1000) - 30 * DAY
    record(endpoint, [at + i for i in range(250)])
    created = create(api, arn)
    cancelled = api.cancel_import_task(importId=created['importId'])
    assert cancelled['importId'] == created['importId']
    assert cancelled['importStatus'] == 'CANCELLED'
    assert cancelled['importStatistics']['bytesImported'] == 0
    assert cancelled['creationTime'] == created['creationTime']
    assert cancelled['lastUpdatedTime'] >= cancelled['creationTime']
    process.kill()
    process.wait(timeout=10)
    emulator()
    time.sleep(.6)
    assert wait(api, created['importId'], 'CANCELLED')['importStatistics']['bytesImported'] == 0
    assert logs(api, '/aws/cloudtrail/' + arn.rsplit('/', 1)[1]) == []
    batches = api.describe_import_task_batches(importId=created['importId'], batchImportStatus=['CANCELLED'])['importBatches']
    assert batches  # Only batches already scheduled are cancelled.
    assert all(batch['status'] == 'CANCELLED' for batch in batches)


def test_task_pagination_scope_and_errors(emulator, name):
    process, endpoint, _ = emulator()
    api = logs_client(endpoint)
    arns = [store(endpoint, f'{name}-{i}') for i in range(3)]
    ids = []
    for arn in arns:
        created = create(api, arn)
        ids.append(created['importId'])
        wait(api, created['importId'])
    first = api.describe_import_tasks(limit=1)
    token = first['nextToken']
    for other in [client(endpoint, 'logs', account='111122223333'), client(endpoint, 'logs', region='us-west-2')]:
        assert other.describe_import_tasks()['imports'] == []
        assert other.describe_import_tasks(importId=ids[0])['imports'] == []
        with pytest.raises(ClientError):
            create(other, arns[0])
        for action in [other.cancel_import_task, other.describe_import_task_batches]:
            with pytest.raises(ClientError, match='ResourceNotFoundException'):
                action(importId=ids[0])
        with pytest.raises(ClientError, match='InvalidParameterException'):
            other.describe_import_tasks(nextToken=token)
    process.kill()
    process.wait(timeout=10)
    emulator()
    listed = first['imports'][:]
    while token:
        page = api.describe_import_tasks(limit=1, nextToken=token)
        listed.extend(page['imports'])
        token = page.get('nextToken')
    assert len(listed) == 3
    assert {item['importId'] for item in listed} == set(ids)
    for kwargs in [{'nextToken': 'invalid'}, {'importStatus': 'BOGUS'},
                   {'nextToken': first['nextToken'], 'importStatus': 'COMPLETED'}]:
        with pytest.raises(ClientError, match='InvalidParameterException'):
            api.describe_import_tasks(**kwargs)
    for kwargs in [{'nextToken': 'invalid'}, {'batchImportStatus': ['BOGUS']}]:
        with pytest.raises(ClientError, match='InvalidParameterException'):
            api.describe_import_task_batches(importId=ids[0], **kwargs)
    missing_id = str(uuid.uuid4())
    assert api.describe_import_tasks(importId=missing_id)['imports'] == []
    for action in [api.cancel_import_task, api.describe_import_task_batches]:
        with pytest.raises(ClientError, match='ResourceNotFoundException'):
            action(importId=missing_id)
    missing_arn = arns[0].rsplit('/', 1)[0] + '/' + str(uuid.uuid4())
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        create(api, missing_arn)
    inactive = store(endpoint, name + '-inactive')
    client(endpoint, 'cloudtrail').stop_event_data_store_ingestion(EventDataStore=inactive)
    with pytest.raises(ClientError, match='InvalidOperationException'):
        create(api, inactive)
    fresh = store(endpoint, name + '-validation')
    at = int(time.time() * 1000) - 30 * DAY
    for kwargs in [{'importFilter': {'startEventTime': at + 1, 'endEventTime': at}},
                   {'importFilter': {'startEventTime': -1}},
                   {'importRoleArn': 'not-an-arn'}, {'importSourceArn': 'not-an-arn'}]:
        with pytest.raises(ClientError, match='InvalidParameterException'):
            api.create_import_task(**(dict(importSourceArn=fresh, importRoleArn=ROLE) | kwargs))
    assert api.describe_import_tasks(importSourceArn=fresh)['imports'] == []


def test_restart_after_second_checkpoint_write_fails(emulator, name):
    process, endpoint, state = emulator()
    api = logs_client(endpoint)
    arn = store(endpoint, name)
    at = int(time.time() * 1000) - 20 * DAY
    original = record(endpoint, [at] * 220)
    with sqlite3.connect(state) as db:
        db.execute("""CREATE TRIGGER fail_checkpoint BEFORE UPDATE OF cursor_id ON logs_imports
            WHEN OLD.batch = 2 BEGIN SELECT RAISE(ABORT, 'checkpoint unavailable'); END""")
    task = create(api, arn, importFilter={'startEventTime': at, 'endEventTime': at})['importId']
    group = '/aws/cloudtrail/' + arn.rsplit('/', 1)[1]
    # A late arrival with the same event timestamp must not enter this snapshot.
    record(endpoint, [at])
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        batches = api.describe_import_task_batches(importId=task)['importBatches']
        if len(batches) == 2:
            break
        time.sleep(.05)
    assert [b['status'] for b in batches] == ['COMPLETED', 'IN_PROGRESS']
    time.sleep(.3)
    assert len(logs(api, group)) == 100
    process.kill()
    process.wait(timeout=10)
    with sqlite3.connect(state) as db:
        db.execute('DROP TRIGGER fail_checkpoint')
    emulator()
    detail = wait(api, task)
    events = logs(api, group)
    assert len(events) == 220
    assert {json.loads(e['message'])['eventID'] for e in events} == {e['eventID'] for e in original}
    assert detail['importStatistics']['bytesImported'] == sum(len(e['message'].encode()) for e in events)


def test_lost_destination_fails_without_writing_replacement(emulator, name):
    _, endpoint, _ = emulator()
    api = logs_client(endpoint)
    arn = store(endpoint, name)
    group = '/aws/cloudtrail/' + arn.rsplit('/', 1)[1]
    task = create(api, arn)['importId']
    api.delete_log_group(logGroupName=group)
    api.create_log_group(logGroupName=group)
    api.create_log_stream(logGroupName=group, logStreamName=task)
    detail = wait(api, task, 'FAILED')
    assert detail['errorMessage']
    batch, = api.describe_import_task_batches(importId=task, batchImportStatus=['FAILED'])['importBatches']
    assert batch['errorMessage'] == detail['errorMessage']
    assert logs(api, group) == []


def test_three_active_imports_and_real_management_history(emulator, name):
    _, endpoint, state = emulator()
    api = logs_client(endpoint)
    arns = [store(endpoint, f'{name}-{i}') for i in range(4)]
    request = client(endpoint, 'sqs').create_queue(QueueName=name)['ResponseMetadata']['RequestId']
    # Hold all checkpoints so the quota assertion doesn't race the worker.
    with sqlite3.connect(state) as db:
        db.execute("""CREATE TRIGGER hold_imports BEFORE UPDATE OF cursor_id ON logs_imports
            BEGIN SELECT RAISE(ABORT, 'checkpoint unavailable'); END""")
    ids = [create(api, arn)['importId'] for arn in arns[:3]]
    with pytest.raises(ClientError, match='ThrottlingException'):
        create(api, arns[3])
    api.cancel_import_task(importId=ids[0])
    last = create(api, arns[3])
    with sqlite3.connect(state) as db:
        db.execute('DROP TRIGGER hold_imports')
    wait(api, last['importId'])
    group = last['importDestinationArn'].split(':log-group:')[1]
    messages = [json.loads(event['message']) for event in logs(api, group)]
    captured, = [e for e in messages if e['eventName'] == 'CreateQueue']
    assert captured['requestID'] == request
    assert captured['eventSource'] == 'sqs.amazonaws.com'
    assert not any(e['eventName'] == 'CreateImportTask' and
                   e['requestID'] == last['ResponseMetadata']['RequestId'] for e in messages)


def test_existing_local_import_migrates_without_discovery(emulator, name):
    process, endpoint, database = emulator()
    api = logs_client(endpoint)
    arn = store(endpoint, name)
    at = int(time.time() * 1000) - 21 * DAY
    records = record(endpoint, [at] * 101)
    task = create(api, arn, importFilter={'startEventTime': at, 'endEventTime': at})
    process.kill()
    process.wait(timeout=10)
    # Recreate the pre-discovery schema while a local task is pending.
    with sqlite3.connect(database) as db:
        db.execute('ALTER TABLE logs_imports DROP COLUMN remote')
    emulator()
    wait(api, task['importId'])
    received = logs(api, task['importDestinationArn'].split(':log-group:')[1])
    assert len(received) == 101
    assert {json.loads(e['message'])['eventID'] for e in received} == {e['eventID'] for e in records}
