"""Expired restores enqueue both notification formats once, including after restart."""
import sqlite3
import time
from urllib.parse import unquote_plus

import pytest
from botocore.exceptions import ClientError
from test_sns import client, queue, messages
from test_s3_notifications import configuration, records
from test_s3_eventbridge import listen, received
from test_scheduler import wait


@pytest.mark.parametrize('storage_class', ['GLACIER', 'DEEP_ARCHIVE'])
def test_restore_expiry_is_atomic_and_survives_restart(emulator, name, storage_class):
    process, endpoint, database = emulator()
    s3, sqs, events = [client(endpoint, kind) for kind in ('s3', 'sqs', 'events')]
    s3.create_bucket(Bucket=name)
    s3.put_bucket_versioning(Bucket=name, VersioningConfiguration={'Status': 'Enabled'})
    key = 'archive/space + ü'
    old = s3.put_object(Bucket=name, Key=key, Body=b'archived', StorageClass=storage_class)
    current = s3.put_object(Bucket=name, Key=key, Body=b'current', StorageClass=storage_class)
    target = dict(Bucket=name, Key=key, VersionId=old['VersionId'])
    s3.restore_object(**target, RestoreRequest={'Days': 1})
    s3.restore_object(Bucket=name, Key=key, RestoreRequest={'Days': 1})
    assert s3.get_object(**target)['Body'].read() == b'archived'
    url, arn = queue(sqs, 'restore-expiry')
    bridge = listen(events, sqs, 'restore-expiry-bus', {
        'source': ['aws.s3'], 'detail-type': ['Object Restore Expired'],
        'detail': {'bucket': {'name': [name]}}})
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={
        'QueueConfigurations': [configuration(arn, events=['s3:ObjectRestore:Delete'], prefix='archive/')],
        'EventBridgeConfiguration': {}}, SkipDestinationValidation=True)

    # Restart with an expired stored window and a failing enqueue to exercise rollback.
    process.kill()
    process.wait(timeout=10)
    expired = int(time.time()) - 1
    with sqlite3.connect(database) as db:
        db.execute('UPDATE s3_objects SET restored_until=? WHERE bucket=? AND key=? AND version=?',
                   (expired, name, key, old['VersionId']))
        db.execute("CREATE TRIGGER reject_restore_expiry BEFORE INSERT ON s3_notifications "
                   "WHEN json_extract(NEW.document,'$.Records[0].eventName')='ObjectRestore:Delete' "
                   "BEGIN SELECT RAISE(ABORT,'expiry notification unavailable'); END")
    process, _, _ = emulator()
    assert messages(sqs, url, wait=1) == []
    assert messages(sqs, bridge, wait=1) == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT restored_until FROM s3_objects WHERE bucket=? AND key=? AND version=?',
                          (name, key, old['VersionId'])).fetchone()[0] == expired
        assert db.execute('SELECT count(*) FROM s3_notifications').fetchone()[0] == 0
        db.execute('DROP TRIGGER reject_restore_expiry')

    def cleared():
        with sqlite3.connect(database) as db:
            return db.execute('SELECT restored_until FROM s3_objects WHERE bucket=? AND key=? AND version=?',
                              (name, key, old['VersionId'])).fetchone()[0] is None

    wait(cleared)
    direct = records(sqs, url)[0]
    event = received(sqs, bridge)
    assert direct['eventName'] == 'ObjectRestore:Delete'
    assert direct['eventSource'] == 'aws:s3'
    obj = direct['s3']['object']
    assert unquote_plus(obj['key']) == key
    assert obj['versionId'] == old['VersionId']
    assert obj['size'] == 8 and obj['eTag'] == old['ETag'].strip('"')
    assert event['detail-type'] == 'Object Restore Expired'
    assert event['detail']['requester'] == 's3.amazonaws.com'
    assert event['detail']['object'] == {
        'key': key, 'size': 8, 'etag': old['ETag'].strip('"'),
        'version-id': old['VersionId']}
    assert event['detail']['request-id'] == direct['responseElements']['x-amz-request-id']
    assert 'deletion-type' not in event['detail']
    assert 'Restore' not in s3.head_object(**target)
    with pytest.raises(ClientError, match='InvalidObjectState'):
        s3.get_object(**target)
    assert s3.get_object(Bucket=name, Key=key)['Body'].read() == b'current'
    assert s3.head_object(Bucket=name, Key=key)['VersionId'] == current['VersionId']
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert messages(sqs, url, wait=1) == []
    assert messages(sqs, bridge, wait=1) == []
    assert 'Restore' not in s3.head_object(**target)


def test_failed_expiry_does_not_block_other_objects(emulator, name):
    _, endpoint, database = emulator()
    s3, sqs = [client(endpoint, service) for service in ('s3', 'sqs')]
    s3.create_bucket(Bucket=name)
    url, arn = queue(sqs, 'independent-expiries')
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={
        'QueueConfigurations': [configuration(arn, events=['s3:ObjectRestore:Delete'])]},
        SkipDestinationValidation=True)
    for key in ['first', 'second']:
        s3.put_object(Bucket=name, Key=key, StorageClass='GLACIER', Body=b'archive')
        s3.restore_object(Bucket=name, Key=key, RestoreRequest={'Days': 1})
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER reject_first BEFORE INSERT ON s3_notifications
            WHEN json_extract(NEW.document,'$.Records[0].s3.object.key')='first'
            BEGIN SELECT RAISE(ABORT,'first unavailable'); END""")
        db.execute("UPDATE s3_objects SET restored_until=CASE key WHEN 'first' THEN 1 ELSE 2 END WHERE bucket=?", (name,))
    assert records(sqs, url)[0]['s3']['object']['key'] == 'second'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT key,restored_until FROM s3_objects WHERE bucket=? ORDER BY key', (name,)).fetchall() == [
            ('first', 1), ('second', None)]
        db.execute('DROP TRIGGER reject_first')
    assert records(sqs, url)[0]['s3']['object']['key'] == 'first'
    assert messages(sqs, url, wait=1) == []
