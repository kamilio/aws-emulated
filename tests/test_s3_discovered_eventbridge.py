"""S3 service envelopes cross process boundaries without weakening PutEvents."""
import json
import os
import sqlite3
import time

import pytest
import requests

from test_discovered_logs import services, until
from test_eventbridge import client, rule
from test_service_discovery import publish
from test_sns import client as service, queue, messages


def target(emulator, services, tmp_path, deployment, account='111122223333', region='eu-west-1'):
    if deployment == 'combined':
        process, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_EVENTS_FULL_BINARY'))
        sqs_endpoint = endpoint
        services.endpoints['events'] = endpoint
        publish(tmp_path, services.endpoints)
    else:
        process, endpoint, database = services('events')
        _, sqs_endpoint, _ = services('sqs')
    events = client(endpoint, account, region)
    sqs = service(sqs_endpoint, 'sqs', account=account, region=region)
    rule(events, pattern={'source': ['aws.s3']})
    url, arn = queue(sqs, 'events')
    assert events.put_targets(Rule='orders', Targets=[{'Id': 'queue', 'Arn': arn}])['FailedEntryCount'] == 0
    return process, events, sqs, url, database


@pytest.fixture(params=['combined', 'independent'])
def deployment(request):
    return request.param


def pending(database):
    with sqlite3.connect(database) as db:
        return db.execute('SELECT document FROM s3_notifications ORDER BY id').fetchall()


def test_s3_eventbridge_versioned_events_scope_and_public_source_rejection(emulator, services, tmp_path, deployment):
    process, events, sqs, url, _ = target(emulator, services, tmp_path, deployment)
    _, endpoint, database = services('s3')
    s3 = service(endpoint, 's3', account='111122223333', region='eu-west-1')
    s3.create_bucket(Bucket='service-events', CreateBucketConfiguration={'LocationConstraint': 'eu-west-1'})
    s3.put_bucket_versioning(Bucket='service-events', VersioningConfiguration={'Status': 'Enabled'})
    s3.put_bucket_notification_configuration(Bucket='service-events', NotificationConfiguration={'EventBridgeConfiguration': {}})
    assert not messages(sqs, url, wait=1)  # No synthetic service event on configuration.
    version = s3.put_object(Bucket='service-events', Key='a key/é', Body=b'actual bytes')['VersionId']
    deleted = s3.delete_object(Bucket='service-events', Key='a key/é')
    received = [json.loads(m['Body']) for m in messages(sqs, url, count=2, wait=5)]
    assert len(received) == 2
    created = next(e for e in received if e['detail-type'] == 'Object Created')
    removed = next(e for e in received if e['detail-type'] == 'Object Deleted')
    for e in received:
        assert e['source'] == 'aws.s3' and e['account'] == '111122223333' and e['region'] == 'eu-west-1'
        assert e['resources'] == ['arn:aws:s3:::service-events']
        assert e['detail']['object']['key'] == 'a key/é'
    assert created['detail']['object']['version-id'] == version
    assert created['detail']['object']['size'] == 12
    assert removed['detail']['object']['version-id'] == deleted['VersionId']
    assert removed['detail']['deletion-type'] == 'Delete Marker Created'
    assert len({e['id'] for e in received}) == 2
    assert events.put_events(Entries=[{'Source': 'aws.s3', 'DetailType': 'Object Created', 'Detail': '{}'}])['Entries'][0]['ErrorCode'] == 'NotAuthorizedForSourceException'
    assert client(events.meta.endpoint_url).list_rules()['Rules'] == []
    until(lambda: not pending(database))
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='eventbridge_deliveries'").fetchone()


def test_s3_eventbridge_outage_source_deletion_restart_and_atomic_enqueue(emulator, services, tmp_path, deployment):
    process, events, sqs, url, target_db = target(emulator, services, tmp_path, deployment)
    source, endpoint, source_db = services('s3')
    s3 = service(endpoint, 's3', account='111122223333', region='eu-west-1')
    s3.create_bucket(Bucket='durable-events', CreateBucketConfiguration={'LocationConstraint': 'eu-west-1'})
    s3.put_bucket_notification_configuration(Bucket='durable-events', NotificationConfiguration={'EventBridgeConfiguration': {}})
    with sqlite3.connect(target_db) as db:
        db.execute("CREATE TRIGGER reject_event BEFORE INSERT ON eventbridge_deliveries BEGIN SELECT RAISE(FAIL,'enqueue unavailable'); END")
    s3.put_object(Bucket='durable-events', Key='retained', Body=b'data')
    envelope = json.loads(until(lambda: pending(source_db))[0][0])
    time.sleep(1.2)
    assert not messages(sqs, url, wait=1)
    assert pending(source_db)
    process.kill(); process.wait(timeout=10)
    s3.delete_object(Bucket='durable-events', Key='retained')
    s3.delete_bucket(Bucket='durable-events')
    source.kill(); source.wait(timeout=10)
    with sqlite3.connect(target_db) as db: db.execute('DROP TRIGGER reject_event')
    if deployment == 'combined': emulator(executable=os.environ.get('AWS_MOCK_EVENTS_FULL_BINARY'))
    else: services('events')
    services('s3')
    received = [json.loads(m['Body']) for m in messages(sqs, url, count=2, wait=10)]
    assert envelope in received
    assert {e['detail-type'] for e in received} == {'Object Created', 'Object Deleted'}
    until(lambda: not pending(source_db))


def test_internal_ingress_rejects_invalid_scope_source_and_envelope(emulator, services, tmp_path, deployment):
    _, events, sqs, url, database = target(emulator, services, tmp_path, deployment)
    envelope = {'version': '0', 'id': '7a252408-a6fd-45c3-b88f-4e8b18550760',
        'source': 'aws.s3', 'detail-type': 'Object Created', 'account': '111122223333',
        'region': 'eu-west-1', 'time': '2026-12-02T00:00:00Z',
        'resources': ['arn:aws:s3:::bucket'], 'detail': {'bucket': {'name': 'bucket'}, 'object': {'key': 'key'}}}
    headers = {'x-amz-target': 'AwsEmulatedEvents.PutS3Event', 'content-type': 'application/x-amz-json-1.0',
        'authorization': 'AWS4-HMAC-SHA256 Credential=111122223333/19700101/eu-west-1/events/aws4_request, SignedHeaders=host, Signature=local'}
    for change in [{'source': 'aws.ec2'}, {'account': '000000000000'}, {'region': 'us-east-1'},
                   {'id': 'bad'}, {'time': 'bad'}, {'resources': ['arn:aws:s3:::another']},
                   {'detail-type': 'Arbitrary'}, {'detail': {}}, {'version': '1'}]:
        response = requests.post(events.meta.endpoint_url, headers=headers, json=envelope | change, timeout=5)
        assert response.status_code == 400, response.text
    assert not messages(sqs, url, wait=1)
    response = requests.post(events.meta.endpoint_url, headers=headers, json=envelope, timeout=5)
    assert response.status_code == 200, response.text
    assert json.loads(messages(sqs, url, wait=5)[0]['Body']) == envelope
