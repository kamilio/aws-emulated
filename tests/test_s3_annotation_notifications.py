"""Annotation events follow the S3 notification and EventBridge event contracts."""
import sqlite3
from urllib.parse import unquote_plus

import pytest
from botocore.exceptions import ClientError
from test_sns import client, queue, messages
from test_s3_notifications import configuration, records
from test_s3_eventbridge import listen, received


@pytest.mark.parametrize('events', [
    ['s3:ObjectAnnotation:*'],
    ['s3:ObjectAnnotation:Put', 's3:ObjectAnnotation:Delete'],
])
def test_annotation_events_use_selected_version_and_object_key_filter(emulator, name, events):
    _, endpoint, _ = emulator()
    s3, sqs, bus = [client(endpoint, kind) for kind in ('s3', 'sqs', 'events')]
    s3.create_bucket(Bucket=name)
    s3.put_bucket_versioning(Bucket=name, VersioningConfiguration={'Status': 'Enabled'})
    key = 'annotated/space + ü.json'
    old = s3.put_object(Bucket=name, Key=key, Body=b'old')
    s3.put_object(Bucket=name, Key=key, Body=b'current')
    s3.put_object(Bucket=name, Key='ignored', Body=b'ignored')
    url, arn = queue(sqs, 'annotation-events')
    bridge = listen(bus, sqs, 'annotation-bus', {'source': ['aws.s3'],
        'detail-type': ['Object Annotation Created', 'Object Annotation Removed'],
        'detail': {'bucket': {'name': [name]}, 'object': {'key': [key]}}})
    entry = configuration(arn, events=events, prefix='annotated/', suffix='.json')
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={
        'QueueConfigurations': [entry], 'EventBridgeConfiguration': {}}, SkipDestinationValidation=True)
    assert s3.get_bucket_notification_configuration(Bucket=name)['QueueConfigurations'] == [entry]
    # A matching annotation name cannot make a nonmatching object key eligible.
    s3.put_object_annotation(Bucket=name, Key='ignored', AnnotationName='annotated.json', AnnotationPayload=b'ignored')
    assert messages(sqs, url, wait=1) == []
    assert messages(sqs, bridge, wait=1) == []
    target = dict(Bucket=name, Key=key, VersionId=old['VersionId'], AnnotationName='分析_result')
    previous = 0
    for payload in ['café'.encode(), b'updated', None]:
        annotation = {'name': target['AnnotationName']}
        if payload is None:
            s3.delete_object_annotation(**target)
            action, detail_type = 'Delete', 'Object Annotation Removed'
        else:
            written = s3.put_object_annotation(**target, AnnotationPayload=payload)
            annotation.update(size=len(payload), eTag=written['ETag'].strip('"'))
            action, detail_type = 'Put', 'Object Annotation Created'
            assert s3.get_object_annotation(**target)['AnnotationPayload'].read() == payload
        direct = records(sqs, url)[0]
        assert direct['eventName'] == 'ObjectAnnotation:' + action
        assert direct['eventVersion'] == '2.7'
        assert direct['s3']['configurationId'] == entry['Id']
        obj = direct['s3']['object']
        assert unquote_plus(obj['key']) == key
        assert obj['versionId'] == old['VersionId']
        assert obj['eTag'] == old['ETag'].strip('"')
        assert direct['s3']['objectAnnotation'] == [annotation]
        sequence = int(obj['sequencer'], 16)
        assert sequence > previous
        previous = sequence
        event = received(sqs, bridge)
        assert event['source'] == 'aws.s3' and event['detail-type'] == detail_type
        assert event['resources'] == [f'arn:aws:s3:::{name}']
        detail = event['detail']
        assert detail['event-version'] == '1.3'
        assert detail['reason'] == action + 'ObjectAnnotation'
        assert detail['bucket'] == {'name': name}
        assert detail['object']['key'] == key
        assert detail['object']['version-id'] == old['VersionId']
        assert detail['object']['etag'] == old['ETag'].strip('"')
        assert detail['object']['sequencer'] == obj['sequencer']
        assert detail['request-id'] == direct['responseElements']['x-amz-request-id']
        assert detail['object-annotation'] == {
            ('etag' if field == 'eTag' else field): value for field, value in annotation.items()}
        assert 'deletion-type' not in detail
    assert s3.list_object_annotations(Bucket=name, Key=key, VersionId=old['VersionId'])['Annotations'] == []
    assert s3.list_object_annotations(Bucket=name, Key=key)['Annotations'] == []
    assert s3.get_object(Bucket=name, Key=key, VersionId=old['VersionId'])['Body'].read() == b'old'
    assert s3.get_object(Bucket=name, Key=key)['Body'].read() == b'current'
    assert messages(sqs, url, wait=1) == []
    assert messages(sqs, bridge, wait=1) == []


def test_copy_notifications_report_destination_annotations(emulator, name):
    _, endpoint, _ = emulator()
    s3, sqs, bus = [client(endpoint, kind) for kind in ('s3', 'sqs', 'events')]
    s3.create_bucket(Bucket=name)
    s3.put_bucket_versioning(Bucket=name, VersioningConfiguration={'Status': 'Enabled'})
    old = s3.put_object(Bucket=name, Key='source', Body=b'old')
    s3.put_object_annotation(Bucket=name, Key='source', VersionId=old['VersionId'],
        AnnotationName='label', AnnotationPayload=b'copied')
    s3.put_object(Bucket=name, Key='source', Body=b'current')
    url, arn = queue(sqs, 'copy-annotations')
    bridge = listen(bus, sqs, 'copy-annotation-bus', {'source': ['aws.s3'],
        'detail': {'bucket': {'name': [name]}}})
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={
        'QueueConfigurations': [configuration(arn, events=['s3:ObjectCreated:*', 's3:ObjectAnnotation:*'])],
        'EventBridgeConfiguration': {}}, SkipDestinationValidation=True)
    for key, source, options, annotated in [
        ('included', {'Bucket': name, 'Key': 'source', 'VersionId': old['VersionId']}, {}, True),
        ('excluded', {'Bucket': name, 'Key': 'source', 'VersionId': old['VersionId']}, {'AnnotationDirective': 'EXCLUDE'}, False),
        ('current', {'Bucket': name, 'Key': 'source'}, {}, False),
    ]:
        copied = s3.copy_object(Bucket=name, Key=key, CopySource=source, **options)
        direct = records(sqs, url)[0]
        assert direct['eventName'] == 'ObjectCreated:Copy'
        assert direct['s3']['object']['hasObjectAnnotation'] is annotated
        assert direct['s3']['object']['versionId'] == copied['VersionId']
        assert 'objectAnnotation' not in direct['s3']
        event = received(sqs, bridge)
        assert event['detail-type'] == 'Object Created'
        assert event['detail']['reason'] == 'CopyObject'
        assert event['detail']['object']['has-object-annotation'] is annotated
        assert event['detail']['object']['version-id'] == copied['VersionId']
        assert 'object-annotation' not in event['detail']
        assert bool(s3.list_object_annotations(Bucket=name, Key=key)['Annotations']) is annotated
    assert messages(sqs, url, wait=1) == []
    assert messages(sqs, bridge, wait=1) == []


@pytest.mark.parametrize('failed_document', ['$.Records[0].eventName', '$.detail-type'])
def test_annotation_changes_roll_back_when_event_insert_fails(emulator, name, failed_document):
    _, endpoint, database = emulator()
    s3, sqs, bus = [client(endpoint, kind) for kind in ('s3', 'sqs', 'events')]
    s3.create_bucket(Bucket=name)
    s3.put_object(Bucket=name, Key='object', Body=b'parent')
    target = dict(Bucket=name, Key='object', AnnotationName='label')
    url, arn = queue(sqs, 'atomic-annotations')
    bridge = listen(bus, sqs, 'atomic-annotation-bus', {'source': ['aws.s3']})
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={
        'QueueConfigurations': [configuration(arn, events=['s3:ObjectAnnotation:*'])],
        'EventBridgeConfiguration': {}}, SkipDestinationValidation=True)
    for operation in ('create', 'update', 'delete'):
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER reject_annotation_event BEFORE INSERT ON s3_notifications "
                f"WHEN json_extract(NEW.document,'{failed_document}') IS NOT NULL "
                "BEGIN SELECT RAISE(ABORT,'annotation delivery unavailable'); END")
        with pytest.raises(ClientError):
            if operation == 'delete':
                s3.delete_object_annotation(**target)
            else:
                s3.put_object_annotation(**target, AnnotationPayload=b'not committed')
        if operation == 'create':
            assert s3.list_object_annotations(Bucket=name, Key='object')['Annotations'] == []
        else:
            assert s3.get_object_annotation(**target)['AnnotationPayload'].read() == b'committed'
        with sqlite3.connect(database) as db:
            assert db.execute('SELECT count(*) FROM s3_notifications').fetchone()[0] == 0
            db.execute('DROP TRIGGER reject_annotation_event')
        assert messages(sqs, url, wait=1) == []
        assert messages(sqs, bridge, wait=1) == []
        if operation == 'create':
            s3.put_object_annotation(**target, AnnotationPayload=b'committed')
            assert records(sqs, url)[0]['eventName'] == 'ObjectAnnotation:Put'
            assert received(sqs, bridge)['detail-type'] == 'Object Annotation Created'
    s3.delete_object_annotation(**target)
    assert records(sqs, url)[0]['eventName'] == 'ObjectAnnotation:Delete'
    assert received(sqs, bridge)['detail-type'] == 'Object Annotation Removed'
