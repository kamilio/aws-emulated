"""Restore notifications follow the public S3 and EventBridge event contracts."""
import datetime
import json
import sqlite3
from email.utils import parsedate_to_datetime
from urllib.parse import unquote_plus

import pytest
from botocore.exceptions import ClientError
from test_sns import client, queue, messages
from test_s3_notifications import configuration, records
from test_s3_eventbridge import listen


@pytest.mark.parametrize('storage', ['GLACIER', 'DEEP_ARCHIVE'])
@pytest.mark.parametrize('events', [
    ['s3:ObjectRestore:*'],
    ['s3:ObjectRestore:Post', 's3:ObjectRestore:Completed'],
])
def test_restore_notifications_follow_selected_version_and_extension_is_silent(emulator, name, storage, events):
    _, endpoint, _ = emulator()
    s3, sqs, bus = [client(endpoint, kind) for kind in ('s3', 'sqs', 'events')]
    s3.create_bucket(Bucket=name)
    s3.put_bucket_versioning(Bucket=name, VersioningConfiguration={'Status': 'Enabled'})
    key = 'archived/space + ü.json'
    old = s3.put_object(Bucket=name, Key=key, Body=b'old', StorageClass=storage)
    current = s3.put_object(Bucket=name, Key=key, Body=b'current', StorageClass=storage)
    target = dict(Bucket=name, Key=key, VersionId=old['VersionId'])
    url, arn = queue(sqs, 'restore-direct')
    bridge = listen(bus, sqs, 'restore-bus', {'source': ['aws.s3'],
        'detail': {'bucket': {'name': [name]}}})
    entry = configuration(arn, events=events, prefix='archived/', suffix='.json')
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={
        'QueueConfigurations': [entry], 'EventBridgeConfiguration': {}}, SkipDestinationValidation=True)
    assert s3.get_bucket_notification_configuration(Bucket=name)['QueueConfigurations'] == [entry]

    result = s3.restore_object(**target, RestoreRequest={'Days': 1, 'GlacierJobParameters': {'Tier': 'Standard'}})
    assert result['ResponseMetadata']['HTTPStatusCode'] == 202
    head = s3.head_object(**target)
    assert head['Restore'].startswith('ongoing-request="false"')
    expiry = parsedate_to_datetime(head['Restore'].split('expiry-date="')[1].rstrip('"'))
    direct = records(sqs, url, count=2)
    envelopes = [json.loads(message['Body']) for message in messages(sqs, bridge, count=2, wait=3)]
    assert [event['eventName'] for event in direct] == ['ObjectRestore:Post', 'ObjectRestore:Completed']
    assert [event['detail-type'] for event in envelopes] == ['Object Restore Initiated', 'Object Restore Completed']
    for record, envelope in zip(direct, envelopes):
        assert record['eventVersion'] == '2.7'
        assert record['eventSource'] == 'aws:s3'
        assert record['s3']['configurationId'] == entry['Id']
        assert record['s3']['bucket']['name'] == name
        obj = record['s3']['object']
        assert unquote_plus(obj['key']) == key
        assert obj['versionId'] == old['VersionId']
        assert obj['size'] == 3 and obj['eTag'] == old['ETag'].strip('"')
        assert envelope['source'] == 'aws.s3'
        assert envelope['resources'] == [f'arn:aws:s3:::{name}']
        detail = envelope['detail']
        assert detail['event-version'] == '1.3'
        assert detail['bucket'] == {'name': name}
        assert detail['object']['key'] == key
        assert detail['object']['version-id'] == old['VersionId']
        assert detail['object']['size'] == 3
        assert detail['object']['etag'] == old['ETag'].strip('"')
        assert detail['request-id'] == record['responseElements']['x-amz-request-id']
        assert detail['source-storage-class'] == storage
        assert 'deletion-type' not in detail
        if record['eventName'] == 'ObjectRestore:Completed':
            assert detail['requester'] == 's3.amazonaws.com'
            restoration = record['glacierEventData']['restoreEventData']
            assert set(restoration) == {'lifecycleRestorationExpiryTime', 'lifecycleRestoreStorageClass'}
            assert restoration['lifecycleRestoreStorageClass'] == storage
            assert datetime.datetime.fromisoformat(restoration['lifecycleRestorationExpiryTime'].replace('Z', '+00:00')) == expiry
            assert datetime.datetime.fromisoformat(detail['restore-expiry-time'].replace('Z', '+00:00')) == expiry
        else:
            assert 'glacierEventData' not in record
            assert 'restore-expiry-time' not in detail
    assert head['StorageClass'] == storage
    assert s3.get_object(**target)['Body'].read() == b'old'
    assert 'Restore' not in s3.head_object(Bucket=name, Key=key, VersionId=current['VersionId'])
    with pytest.raises(ClientError, match='InvalidObjectState'):
        s3.get_object(Bucket=name, Key=key)

    assert s3.restore_object(**target, RestoreRequest={'Days': 3})['ResponseMetadata']['HTTPStatusCode'] == 200
    extended = s3.head_object(**target)['Restore']
    assert parsedate_to_datetime(extended.split('expiry-date="')[1].rstrip('"')) > expiry
    assert messages(sqs, url, wait=1) == []
    assert messages(sqs, bridge, wait=1) == []


@pytest.mark.parametrize('storage', ['GLACIER', 'DEEP_ARCHIVE'])
@pytest.mark.parametrize('path,event', [
    ('$.Records[0].eventName', 'ObjectRestore:Post'),
    ('$.Records[0].eventName', 'ObjectRestore:Completed'),
    ('$.detail-type', 'Object Restore Initiated'),
    ('$.detail-type', 'Object Restore Completed'),
])
def test_restore_and_both_notifications_roll_back_on_enqueue_failure(emulator, name, storage, path, event):
    _, endpoint, database = emulator()
    s3, sqs, bus = [client(endpoint, kind) for kind in ('s3', 'sqs', 'events')]
    s3.create_bucket(Bucket=name)
    s3.put_bucket_versioning(Bucket=name, VersioningConfiguration={'Status': 'Enabled'})
    old = s3.put_object(Bucket=name, Key='archive', Body=b'old', StorageClass=storage)
    s3.put_object(Bucket=name, Key='archive', Body=b'current', StorageClass=storage)
    target = dict(Bucket=name, Key='archive', VersionId=old['VersionId'])
    url, arn = queue(sqs, 'atomic-restore-direct')
    bridge = listen(bus, sqs, 'atomic-restore-bus', {'source': ['aws.s3']})
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={
        'QueueConfigurations': [configuration(arn, events=['s3:ObjectRestore:*'])],
        'EventBridgeConfiguration': {}}, SkipDestinationValidation=True)
    with sqlite3.connect(database) as db:
        before = db.execute('SELECT * FROM s3_objects WHERE bucket=? ORDER BY version', (name,)).fetchall()
        db.execute("CREATE TRIGGER reject_restore_event BEFORE INSERT ON s3_notifications "
            f"WHEN json_extract(NEW.document,'{path}')='{event}' "
            "BEGIN SELECT RAISE(ABORT,'restore notification unavailable'); END")
    with pytest.raises(ClientError, match='InternalError'):
        s3.restore_object(**target, RestoreRequest={'Days': 1})
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT * FROM s3_objects WHERE bucket=? ORDER BY version', (name,)).fetchall() == before
        assert db.execute('SELECT count(*) FROM s3_notifications').fetchone()[0] == 0
        db.execute('DROP TRIGGER reject_restore_event')
    assert 'Restore' not in s3.head_object(**target)
    with pytest.raises(ClientError, match='InvalidObjectState'):
        s3.get_object(**target)
    assert messages(sqs, url, wait=1) == []
    assert messages(sqs, bridge, wait=1) == []

    assert s3.restore_object(**target, RestoreRequest={'Days': 1})['ResponseMetadata']['HTTPStatusCode'] == 202
    assert [record['eventName'] for record in records(sqs, url, count=2)] == ['ObjectRestore:Post', 'ObjectRestore:Completed']
    assert [json.loads(message['Body'])['detail-type'] for message in messages(sqs, bridge, count=2, wait=3)] == [
        'Object Restore Initiated', 'Object Restore Completed']
    assert s3.get_object(**target)['Body'].read() == b'old'
    assert 'Restore' not in s3.head_object(Bucket=name, Key='archive')
    assert messages(sqs, url, wait=1) == []
    assert messages(sqs, bridge, wait=1) == []


@pytest.mark.parametrize('tier', ['ARCHIVE_ACCESS', 'DEEP_ARCHIVE_ACCESS'])
def test_intelligent_tiering_restores_return_to_frequent_access_without_expiry(emulator, name, tier):
    _, endpoint, database = emulator()
    s3, sqs, bus = [client(endpoint, kind) for kind in ('s3', 'sqs', 'events')]
    s3.create_bucket(Bucket=name)
    target = dict(Bucket=name, Key='data')
    s3.put_object(**target, StorageClass='INTELLIGENT_TIERING', Body=b'x' * 131072)
    with sqlite3.connect(database) as db:
        db.execute('UPDATE s3_objects SET access_tier=? WHERE bucket=?', (tier, name))
    assert s3.head_object(**target)['ArchiveStatus'] == tier
    url, arn = queue(sqs, 'tier-restore')
    bridge = listen(bus, sqs, 'tier-restore-bus', {'source': ['aws.s3']})
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={
        'QueueConfigurations': [configuration(arn, events=['s3:ObjectRestore:*'])],
        'EventBridgeConfiguration': {}}, SkipDestinationValidation=True)
    s3.restore_object(**target, RestoreRequest={})
    direct = records(sqs, url, count=2)
    assert [r['eventName'] for r in direct] == ['ObjectRestore:Post', 'ObjectRestore:Completed']
    assert direct[1]['glacierEventData']['restoreEventData'] == {'lifecycleRestoreStorageClass': 'INTELLIGENT_TIERING'}
    events = [json.loads(m['Body']) for m in messages(sqs, bridge, count=2, wait=3)]
    assert [e['detail-type'] for e in events] == ['Object Restore Initiated', 'Object Restore Completed']
    assert all('restore-expiry-time' not in e['detail'] for e in events)
    head = s3.head_object(**target)
    assert 'Restore' not in head and 'ArchiveStatus' not in head
    assert s3.get_object(**target)['Body'].read() == b'x' * 131072
