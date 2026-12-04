import json
import os
import sqlite3
import time

import pytest
from test_sns import client, queue, messages
from test_s3_notifications import configuration


def listen(api, sqs, name, pattern):
    url, arn = queue(sqs, name)
    api.put_rule(Name=name, EventPattern=json.dumps(pattern))
    assert api.put_targets(Rule=name, Targets=[{'Id': 'queue', 'Arn': arn}])['FailedEntryCount'] == 0
    return url


def received(sqs, url):
    result = messages(sqs, url, wait=3)
    assert len(result) == 1, result
    return json.loads(result[0]['Body'])


def test_eventbridge_object_envelopes_coexist_with_direct_notifications(emulator, name):
    _, endpoint, _ = emulator(); s3, sqs, api = [client(endpoint, service) for service in ['s3', 'sqs', 'events']]
    s3.create_bucket(Bucket=name)
    s3.put_bucket_versioning(Bucket=name, VersioningConfiguration={'Status': 'Enabled'})
    url = listen(api, sqs, 's3-events', {'source': ['aws.s3'], 'detail': {'bucket': {'name': [name]}}})
    direct_url, direct_arn = queue(sqs, 'direct')
    entry = configuration(direct_arn, prefix='direct/')
    configured = {'QueueConfigurations': [entry], 'EventBridgeConfiguration': {}}
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration=configured)
    assert {k: v for k, v in s3.get_bucket_notification_configuration(Bucket=name).items() if k != 'ResponseMetadata'} == configured
    assert received(sqs, direct_url)['Event'] == 's3:TestEvent'
    key = 'direct/space + ü.json'
    written = s3.put_object(Bucket=name, Key=key, Body=b'created')
    event = received(sqs, url); direct = received(sqs, direct_url)['Records'][0]
    assert event['source'] == 'aws.s3' and event['detail-type'] == 'Object Created'
    assert event['resources'] == [f'arn:aws:s3:::{name}']
    assert event['account'] == '000000000000' and event['region'] == 'us-east-1'
    assert event['detail']['bucket'] == {'name': name}
    assert event['detail']['object'] == {'key': key, 'size': 7, 'etag': written['ETag'].strip('"'), 'version-id': written['VersionId'], 'sequencer': direct['s3']['object']['sequencer']}
    assert event['detail']['reason'] == 'PutObject'
    assert event['detail']['request-id'] == direct['responseElements']['x-amz-request-id']
    s3.copy_object(Bucket=name, Key='copy', CopySource={'Bucket': name, 'Key': key})
    assert received(sqs, url)['detail']['reason'] == 'CopyObject'
    upload = s3.create_multipart_upload(Bucket=name, Key='multipart')['UploadId']
    part = s3.upload_part(Bucket=name, Key='multipart', UploadId=upload, PartNumber=1, Body=b'multipart')
    s3.complete_multipart_upload(Bucket=name, Key='multipart', UploadId=upload, MultipartUpload={'Parts': [{'PartNumber': 1, 'ETag': part['ETag']}]})
    assert received(sqs, url)['detail']['reason'] == 'CompleteMultipartUpload'
    marker = s3.delete_object(Bucket=name, Key=key)
    deleted = received(sqs, url)
    assert deleted['detail-type'] == 'Object Deleted' and deleted['detail']['reason'] == 'DeleteObject'
    assert deleted['detail']['deletion-type'] == 'Delete Marker Created'
    assert deleted['detail']['object']['version-id'] == marker['VersionId']
    s3.delete_object(Bucket=name, Key=key, VersionId=written['VersionId'])
    assert received(sqs, url)['detail']['deletion-type'] == 'Permanently Deleted'
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={'QueueConfigurations': [entry]}, SkipDestinationValidation=True)
    s3.put_object(Bucket=name, Key='direct/disabled', Body=b'direct only')
    assert received(sqs, direct_url)['Records'][0]['eventName'] == 'ObjectCreated:Put'
    assert messages(sqs, url, wait=1) == []
    forged = api.put_events(Entries=[{'Source': 'aws.s3', 'DetailType': 'Object Created', 'Detail': '{}'}])
    assert forged['Entries'][0]['ErrorCode'] == 'NotAuthorizedForSourceException'


def test_eventbridge_routing_uses_bucket_account_and_region(emulator, name):
    _, endpoint, _ = emulator()
    s3, sqs, api = [client(endpoint, service, region='us-west-2') for service in ['s3', 'sqs', 'events']]
    s3.create_bucket(Bucket=name, CreateBucketConfiguration={'LocationConstraint': 'us-west-2'})
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={'EventBridgeConfiguration': {}})
    url = listen(api, sqs, 'scoped', {'source': ['aws.s3'], 'detail': {'object': {'key': [{'prefix': 'accepted/'}]}}})
    other_region = client(endpoint, 'sqs'); other_account = client(endpoint, 'sqs', account='123456789012', region='us-west-2')
    wrong_region = listen(client(endpoint, 'events'), other_region, 'scoped', {'source': ['aws.s3']})
    wrong_account = listen(client(endpoint, 'events', account='123456789012', region='us-west-2'), other_account, 'scoped', {'source': ['aws.s3']})
    s3.put_object(Bucket=name, Key='ignored/object', Body=b'filtered')
    s3.put_object(Bucket=name, Key='accepted/object', Body=b'visible')
    assert received(sqs, url)['region'] == 'us-west-2'
    assert messages(other_region, wrong_region, wait=1) == []
    assert messages(other_account, wrong_account, wait=1) == []


def test_eventbridge_handoff_and_acknowledgement_are_atomic_across_crash(emulator, name):
    process, endpoint, database = emulator(); s3, sqs, api = [client(endpoint, service) for service in ['s3', 'sqs', 'events']]
    s3.create_bucket(Bucket=name); url = listen(api, sqs, 'atomic-s3-events', {'source': ['aws.s3']})
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={'EventBridgeConfiguration': {}})
    with sqlite3.connect(database) as db: db.execute("CREATE TRIGGER fail_handoff BEFORE DELETE ON s3_notifications BEGIN SELECT RAISE(ABORT,'injected handoff checkpoint failure'); END")
    s3.put_object(Bucket=name, Key='saved', Body=b'event')
    time.sleep(.3)
    assert messages(sqs, url, wait=1) == []
    with sqlite3.connect(database) as db: saved = json.loads(db.execute('SELECT document FROM s3_notifications').fetchone()[0])
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={})
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_handoff')
    emulator()
    assert received(sqs, url) == saved
    assert messages(sqs, url, wait=1) == []


def test_s3_only_retains_service_events_until_eventbridge_is_enabled(emulator, name):
    binary = os.environ.get('AWS_MOCK_S3_ONLY_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_S3_ONLY_BINARY')
    process, endpoint, database = emulator(); s3, sqs, api = [client(endpoint, service) for service in ['s3', 'sqs', 'events']]
    s3.create_bucket(Bucket=name); url = listen(api, sqs, 'modular-events', {'source': ['aws.s3']})
    process.kill(); process.wait(timeout=10); process, _, _ = emulator(executable=binary)
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={'EventBridgeConfiguration': {}})
    s3.put_object(Bucket=name, Key='saved', Body=b'event')
    time.sleep(.3)
    with sqlite3.connect(database) as db: assert db.execute('SELECT attempts,last_error FROM s3_notifications').fetchone() == (0, 'ServiceDisabled')
    process.kill(); process.wait(timeout=10); emulator()
    assert received(sqs, url)['detail']['object']['key'] == 'saved'


def test_lifecycle_transition_routes_class_change_without_created_or_deleted_events(emulator, name):
    from test_s3_lifecycle import configure, rule, age
    _, endpoint, database = emulator()
    s3, sqs, events = [client(endpoint, service) for service in ['s3', 'sqs', 'events']]
    s3.create_bucket(Bucket=name)
    s3.put_bucket_versioning(Bucket=name, VersioningConfiguration={'Status': 'Enabled'})
    key = 'archive/space + ü'
    version = s3.put_object(Bucket=name, Key=key, Body=b'preserved')['VersionId']
    url = listen(events, sqs, 'transition-events', {'source': ['aws.s3'], 'detail-type': ['Object Storage Class Changed']})
    unexpected = listen(events, sqs, 'other-events', {'source': ['aws.s3'], 'detail-type': ['Object Created', 'Object Deleted']})
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={'EventBridgeConfiguration': {}})
    age(database, name, 200)
    configure(s3, name, rule(filter={'ObjectSizeGreaterThan': 0}, Transitions=[{'Days': 1, 'StorageClass': 'GLACIER'}]))
    event = received(sqs, url)
    assert event['detail']['object']['key'] == key
    assert event['detail']['object']['version-id'] == version
    assert event['detail']['destination-storage-class'] == 'GLACIER'
    assert event['detail']['requester'] == 's3.amazonaws.com'
    assert 'deletion-type' not in event['detail']
    assert s3.head_object(Bucket=name, Key=key)['StorageClass'] == 'GLACIER'
    assert messages(sqs, unexpected, wait=1) == []
    assert messages(sqs, url, wait=1) == []
