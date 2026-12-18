import datetime
import sqlite3
from urllib.parse import unquote_plus

import pytest
from botocore.exceptions import ClientError
from test_sns import client, queue, messages
from test_s3_notifications import configuration, records
from test_s3_eventbridge import listen, received


@pytest.mark.parametrize('mode', ['GOVERNANCE', 'COMPLIANCE'])
def test_retention_notifications_follow_selected_version_and_roll_back(emulator, name, mode):
    _, endpoint, database = emulator()
    s3, sqs, bus = [client(endpoint, kind) for kind in ('s3', 'sqs', 'events')]
    s3.create_bucket(Bucket=name, ObjectLockEnabledForBucket=True)
    key = 'retained/space + ü'
    old = s3.put_object(Bucket=name, Key=key, Body=b'old')
    current = s3.put_object(Bucket=name, Key=key, Body=b'current')
    target = dict(Bucket=name, Key=key, VersionId=old['VersionId'])
    url, arn = queue(sqs, 'retention-direct')
    bridge = listen(bus, sqs, 'retention-bus', {'source': ['aws.s3'], 'detail': {'bucket': {'name': [name]}}})
    entry = configuration(arn, events=['s3:ObjectRetention:Put'], prefix='retained/')
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={
        'QueueConfigurations': [entry], 'EventBridgeConfiguration': {}}, SkipDestinationValidation=True)
    assert s3.get_bucket_notification_configuration(Bucket=name)['QueueConfigurations'] == [entry]
    until = datetime.datetime(2099, 1, 1, tzinfo=datetime.timezone.utc)
    retention = {'Mode': mode, 'RetainUntilDate': until}

    def check(expected):
        direct = records(sqs, url)[0]
        assert direct['eventName'] == 'ObjectRetention:Put'
        assert direct['eventSource'] == 'aws:s3'
        assert direct['s3']['configurationId'] == entry['Id']
        assert direct['s3']['bucket']['name'] == name
        obj = direct['s3']['object']
        assert unquote_plus(obj['key']) == key
        assert obj['versionId'] == old['VersionId']
        assert obj['size'] == 3 and obj['eTag'] == old['ETag'].strip('"')
        data = direct['objectRetentionEventData']
        assert set(data) == {'mode', 'retainUntilDate'}
        assert data['mode'] == mode
        assert datetime.datetime.fromisoformat(data['retainUntilDate'].replace('Z', '+00:00')) == expected
        envelope = received(sqs, bridge)
        assert envelope['source'] == 'aws.s3'
        assert envelope['detail-type'] == 'Object Retention Updated'
        assert envelope['resources'] == [f'arn:aws:s3:::{name}']
        detail = envelope['detail']
        assert detail['event-version'] == '1.3' and 'size' not in detail['object']
        assert detail['bucket'] == {'name': name}
        assert detail['object']['key'] == key
        assert detail['object']['version-id'] == old['VersionId']
        assert detail['object']['etag'] == old['ETag'].strip('"')
        assert detail['object']['sequencer'] == obj['sequencer']
        assert detail['request-id'] == direct['responseElements']['x-amz-request-id']
        assert 'reason' not in detail and 'deletion-type' not in detail
        assert detail['object-retention-event-data'] == {'mode': mode, 'retain-until-date': data['retainUntilDate']}
        assert s3.get_object_retention(**target)['Retention'] == {'Mode': mode, 'RetainUntilDate': expected}
        return int(obj['sequencer'], 16)

    s3.put_object_retention(**target, Retention=retention)
    first = check(until)
    extended = until + datetime.timedelta(days=30)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_retention BEFORE INSERT ON s3_notifications "
                   "WHEN json_extract(NEW.document,'$.Records[0].eventName')='ObjectRetention:Put' "
                   "BEGIN SELECT RAISE(ABORT,'retention notification failed'); END")
    with pytest.raises(ClientError, match='InternalError'):
        s3.put_object_retention(**target, Retention={'Mode': mode, 'RetainUntilDate': extended})
    assert s3.get_object_retention(**target)['Retention'] == retention
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM s3_notifications').fetchone()[0] == 0
        db.execute('DROP TRIGGER fail_retention')
    assert messages(sqs, url, wait=1) == []
    assert messages(sqs, bridge, wait=1) == []
    s3.put_object_retention(**target, Retention={'Mode': mode, 'RetainUntilDate': extended})
    assert check(extended) > first
    assert s3.get_object_retention(Bucket=name, Key=key, VersionId=current['VersionId']).get('Retention', {}) == {}
    assert s3.get_object(**target)['Body'].read() == b'old'
    assert s3.get_object(Bucket=name, Key=key)['Body'].read() == b'current'
    assert messages(sqs, url, wait=1) == []
    assert messages(sqs, bridge, wait=1) == []
