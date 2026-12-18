import json
import os
import sqlite3
import time
from urllib.parse import unquote_plus

import pytest
from botocore.exceptions import ClientError
from test_sns import client, queue, messages


def configuration(arn, events=None, prefix=None, suffix=None, id='uploads'):
    value = {'Id': id, 'QueueArn': arn, 'Events': events or ['s3:ObjectCreated:*']}
    rules = [{'Name': k, 'Value': v} for k, v in [('prefix', prefix), ('suffix', suffix)] if v is not None]
    if rules: value['Filter'] = {'Key': {'FilterRules': rules}}
    return value


def records(sqs, url, count=1):
    result = []
    for message in messages(sqs, url, count=count, wait=2):
        body = json.loads(message['Body'])
        if 'Message' in body: body = json.loads(body['Message'])
        result.extend(body.get('Records', []))
    assert len(result) == count, result
    return result


def test_queue_notification_put_copy_multipart_versions_and_filter(emulator, name):
    _, endpoint, _ = emulator(); s3, sqs = client(endpoint, 's3'), client(endpoint, 'sqs')
    s3.create_bucket(Bucket=name)
    url, arn = queue(sqs, 'uploads')
    entry = configuration(arn, prefix='uploads/', suffix='.json')
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={'QueueConfigurations': [entry]})
    assert s3.get_bucket_notification_configuration(Bucket=name)['QueueConfigurations'] == [entry]
    assert json.loads(messages(sqs, url)[0]['Body'])['Event'] == 's3:TestEvent'
    s3.put_bucket_versioning(Bucket=name, VersioningConfiguration={'Status': 'Enabled'})
    first = s3.put_object(Bucket=name, Key='uploads/first + ü.json', Body=b'hello')
    event = records(sqs, url)[0]
    assert event['eventName'] == 'ObjectCreated:Put' and event['awsRegion'] == 'us-east-1'
    assert unquote_plus(event['s3']['object']['key']) == 'uploads/first + ü.json'
    assert event['s3']['object']['versionId'] == first['VersionId']
    assert event['s3']['object']['eTag'] == first['ETag'].strip('"') and event['s3']['object']['size'] == 5
    assert event['s3']['configurationId'] == 'uploads'
    s3.put_object(Bucket=name, Key='other/not.json', Body=b'filtered')
    s3.put_object(Bucket=name, Key='uploads/not.txt', Body=b'filtered')
    s3.copy_object(Bucket=name, Key='uploads/copy.json', CopySource={'Bucket': name, 'Key': 'uploads/first + ü.json'})
    assert records(sqs, url)[0]['eventName'] == 'ObjectCreated:Copy'
    upload = s3.create_multipart_upload(Bucket=name, Key='uploads/multi.json')['UploadId']
    part = s3.upload_part(Bucket=name, Key='uploads/multi.json', UploadId=upload, PartNumber=1, Body=b'multipart')
    assert messages(sqs, url, wait=1) == []
    s3.complete_multipart_upload(Bucket=name, Key='uploads/multi.json', UploadId=upload, MultipartUpload={'Parts': [{'PartNumber': 1, 'ETag': part['ETag']}]})
    event = records(sqs, url)[0]
    assert event['eventName'] == 'ObjectCreated:CompleteMultipartUpload' and event['s3']['object']['size'] == 9


def test_delete_notifications_and_per_key_sequence_survive_restart(emulator, name):
    process, endpoint, _ = emulator(); s3, sqs = client(endpoint, 's3'), client(endpoint, 'sqs')
    s3.create_bucket(Bucket=name); url, arn = queue(sqs, 'deletes')
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={'QueueConfigurations': [configuration(arn, events=['s3:ObjectCreated:*', 's3:ObjectRemoved:*'])]}, SkipDestinationValidation=True)
    s3.put_object(Bucket=name, Key='object', Body=b'value'); first = records(sqs, url)[0]
    s3.delete_objects(Bucket=name, Delete={'Objects': [{'Key': 'object'}, {'Key': 'absent'}], 'Quiet': True})
    event = records(sqs, url)[0]; assert event['eventName'] == 'ObjectRemoved:Delete'
    assert first['eventVersion'] == event['eventVersion'] == '2.7'
    assert int(event['s3']['object']['sequencer'], 16) > int(first['s3']['object']['sequencer'], 16)
    assert messages(sqs, url, wait=1) == []
    process.kill(); process.wait(timeout=10); emulator()
    s3.put_bucket_versioning(Bucket=name, VersioningConfiguration={'Status': 'Enabled'})
    first = s3.put_object(Bucket=name, Key='object', Body=b'versioned'); created = records(sqs, url)[0]
    assert int(created['s3']['object']['sequencer'], 16) > int(event['s3']['object']['sequencer'], 16)
    marker = s3.delete_object(Bucket=name, Key='object')
    event = records(sqs, url)[0]; assert event['eventName'] == 'ObjectRemoved:DeleteMarkerCreated'
    assert event['s3']['object']['versionId'] == marker['VersionId']
    s3.delete_object(Bucket=name, Key='object', VersionId=first['VersionId'])
    assert records(sqs, url)[0]['eventName'] == 'ObjectRemoved:Delete'
    s3.delete_object(Bucket=name, Key='object', VersionId=marker['VersionId'])
    assert records(sqs, url)[0]['eventName'] == 'ObjectRemoved:Delete'


def test_notification_validation_rolls_back_test_messages_and_preserves_config(emulator, name):
    _, endpoint, _ = emulator(); s3, sqs = client(endpoint, 's3'), client(endpoint, 'sqs')
    s3.create_bucket(Bucket=name); url, arn = queue(sqs, 'validation')
    valid = configuration(arn, prefix='one/')
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={'QueueConfigurations': [valid]}, SkipDestinationValidation=True)
    missing = configuration(arn.rsplit(':', 1)[0] + ':missing', prefix='two/', id='missing')
    with pytest.raises(ClientError, match='Unable to validate'):
        s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={'QueueConfigurations': [valid, missing]})
    assert s3.get_bucket_notification_configuration(Bucket=name)['QueueConfigurations'] == [valid]
    assert messages(sqs, url, wait=1) == []
    for entries in [[valid, configuration(arn, prefix='one/nested/', id='overlap')], [configuration(arn + '.fifo')], [configuration(arn.replace('us-east-1', 'us-west-2'))]]:
        with pytest.raises(ClientError, match='InvalidArgument'):
            s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={'QueueConfigurations': entries}, SkipDestinationValidation=True)
    explicit_empty = configuration(arn, prefix='', suffix='')
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={'QueueConfigurations': [explicit_empty]}, SkipDestinationValidation=True)
    assert s3.get_bucket_notification_configuration(Bucket=name)['QueueConfigurations'] == [explicit_empty]
    with pytest.raises(ClientError, match='InvalidArgument'):
        s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={'QueueConfigurations': [configuration(arn, prefix='wild*')]}, SkipDestinationValidation=True)
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={})
    assert 'QueueConfigurations' not in s3.get_bucket_notification_configuration(Bucket=name)


def test_sns_notification_and_percent_encoded_filters(emulator, name):
    _, endpoint, _ = emulator(); s3, sqs, sns = [client(endpoint, kind) for kind in ['s3', 'sqs', 'sns']]
    s3.create_bucket(Bucket=name); url, qarn = queue(sqs, 'sns-notification')
    topic = sns.create_topic(Name='objects')['TopicArn']; sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=qarn)
    sns.set_topic_attributes(TopicArn=topic,AttributeName='Policy',AttributeValue=json.dumps({'Statement':[{'Effect':'Allow','Principal':{'Service':'s3.amazonaws.com'},'Action':'sns:Publish','Resource':topic,'Condition':{'ArnEquals':{'aws:SourceArn':f'arn:aws:s3:::{name}'}}}]}))
    entry = configuration(topic, prefix='with+space/%2B', suffix='.json'); entry['TopicArn'] = entry.pop('QueueArn')
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={'TopicConfigurations': [entry]})
    assert s3.get_bucket_notification_configuration(Bucket=name)['TopicConfigurations'] == [entry]
    messages(sqs, url)
    s3.put_object(Bucket=name, Key='with space/+value.json', Body=b'yes')
    assert unquote_plus(records(sqs, url)[0]['s3']['object']['key']) == 'with space/+value.json'


def test_failed_object_write_and_failed_delivery_are_atomic(emulator, name):
    process, endpoint, database = emulator(); s3, sqs = client(endpoint, 's3'), client(endpoint, 'sqs')
    s3.create_bucket(Bucket=name); url, arn = queue(sqs, 'atomic')
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={'QueueConfigurations': [configuration(arn)]}, SkipDestinationValidation=True)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_event BEFORE INSERT ON s3_notifications BEGIN SELECT RAISE(ABORT,'injected event failure'); END")
    with pytest.raises(ClientError): s3.put_object(Bucket=name, Key='atomic', Body=b'not committed')
    with pytest.raises(ClientError, match='NoSuchKey'): s3.get_object(Bucket=name, Key='atomic')
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER fail_event')
        db.execute("CREATE TRIGGER fail_ack BEFORE DELETE ON s3_notifications BEGIN SELECT RAISE(ABORT,'injected ack failure'); END")
    s3.put_object(Bucket=name, Key='atomic', Body=b'committed')
    time.sleep(.4)
    assert messages(sqs, url, wait=1) == []
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_ack')
    emulator()
    assert records(sqs, url)[0]['s3']['object']['size'] == 9
    assert messages(sqs, url, wait=1) == []


def test_missing_destination_recovers_without_rewriting_saved_notification(emulator, name):
    process, endpoint, database = emulator(); s3, sqs = client(endpoint, 's3'), client(endpoint, 'sqs')
    s3.create_bucket(Bucket=name)
    arn = 'arn:aws:sqs:us-east-1:000000000000:created-later'
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={'QueueConfigurations': [configuration(arn)]}, SkipDestinationValidation=True)
    s3.put_object(Bucket=name, Key='pending', Body=b'value')
    deadline = time.monotonic() + 5
    while True:
        with sqlite3.connect(database) as db: row = db.execute('SELECT attempts,document FROM s3_notifications').fetchone()
        if row and row[0]: break
        assert time.monotonic() < deadline
        time.sleep(.05)
    # Accepted notifications survive configuration removal and bucket deletion.
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={})
    s3.delete_object(Bucket=name, Key='pending'); s3.delete_bucket(Bucket=name)
    process.kill(); process.wait(timeout=10); emulator()
    url, _ = queue(sqs, 'created-later')
    assert records(sqs, url)[0] == json.loads(row[1])['Records'][0]


def test_s3_only_build_retains_notifications_for_later_delivery(emulator, name):
    binary = os.environ.get('AWS_MOCK_S3_ONLY_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_S3_ONLY_BINARY')
    process, endpoint, database = emulator(); s3, sqs = client(endpoint, 's3'), client(endpoint, 'sqs')
    s3.create_bucket(Bucket=name); url, arn = queue(sqs, 'modular')
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={'QueueConfigurations': [configuration(arn)]}, SkipDestinationValidation=True)
    process.kill(); process.wait(timeout=10); process, _, _ = emulator(executable=binary)
    s3.put_object(Bucket=name, Key='s3-only', Body=b'pending')
    time.sleep(.3)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT attempts,last_error FROM s3_notifications').fetchone() == (0, 'ServiceDisabled')
    process.kill(); process.wait(timeout=10); emulator()
    assert records(sqs, url)[0]['s3']['object']['key'] == 's3-only'


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires official Lambda runtime and Docker')
def test_lambda_notification_invokes_published_alias_without_test_invocation(emulator, name):
    from test_lambda_runtime import create
    _, endpoint, _ = emulator(); s3, sqs, fn = [client(endpoint, kind) for kind in ['s3', 'sqs', 'lambda']]
    s3.create_bucket(Bucket=name); url, qarn = queue(sqs, 'function-result')
    function = create(fn, name, 'calls=0\ndef handler(event,context):\n global calls\n calls+=1\n return {"calls":calls,"event":event,"version":context.function_version}\n', Publish=True)
    alias = fn.create_alias(FunctionName=name, Name='live', FunctionVersion='1')['AliasArn']
    fn.put_function_event_invoke_config(FunctionName=name, Qualifier='live', MaximumRetryAttempts=0, DestinationConfig={'OnSuccess': {'Destination': qarn}})
    entry = {'Id': 'function', 'LambdaFunctionArn': alias, 'Events': ['s3:ObjectCreated:Put']}
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={'LambdaFunctionConfigurations': [entry]})
    s3.put_object(Bucket=name, Key='invoke', Body=b'code')
    output = json.loads(messages(sqs, url, wait=15)[0]['Body'])['responsePayload']
    assert output['calls'] == 1 and output['version'] == '1'
    assert output['event']['Records'][0]['s3']['object']['key'] == 'invoke'
    assert s3.get_bucket_notification_configuration(Bucket=name)['LambdaFunctionConfigurations'] == [entry]
    fn.delete_function(FunctionName=name)


@pytest.mark.parametrize('events', [['s3:ObjectTagging:*'], ['s3:ObjectTagging:Put', 's3:ObjectTagging:Delete']])
def test_tag_events_use_selected_version_and_commit_with_tags(emulator, name, events):
    from test_s3_eventbridge import listen, received

    process, endpoint, database = emulator()
    s3, sqs, bus = [client(endpoint, kind) for kind in ('s3', 'sqs', 'events')]
    s3.create_bucket(Bucket=name)
    s3.put_bucket_versioning(Bucket=name, VersioningConfiguration={'Status': 'Enabled'})
    key = 'tagged/space + ü'
    old = s3.put_object(Bucket=name, Key=key, Body=b'old')
    s3.put_object(Bucket=name, Key=key, Body=b'current')
    target = dict(Bucket=name, Key=key, VersionId=old['VersionId'])
    url, arn = queue(sqs, 'tag-events')
    bridge = listen(bus, sqs, 'tag-bus', {'source': ['aws.s3'], 'detail': {'bucket': {'name': [name]}}})
    entry = configuration(arn, events=events, prefix='tagged/')
    s3.put_bucket_notification_configuration(Bucket=name, NotificationConfiguration={
        'QueueConfigurations': [entry], 'EventBridgeConfiguration': {}}, SkipDestinationValidation=True)
    assert s3.get_bucket_notification_configuration(Bucket=name)['QueueConfigurations'] == [entry]
    tags = {'TagSet': [{'Key': 'state', 'Value': 'pending'}]}
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_tags BEFORE INSERT ON s3_notifications "
                   "WHEN json_extract(NEW.document,'$.Records[0].eventName')='ObjectTagging:Put' "
                   "BEGIN SELECT RAISE(ABORT,'tag notification failed'); END")
    with pytest.raises(ClientError, match='InternalError'):
        s3.put_object_tagging(**target, Tagging=tags)
    assert s3.get_object_tagging(**target)['TagSet'] == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM s3_notifications').fetchone()[0] == 0
        db.execute('DROP TRIGGER fail_tags')

    def check(action, detail_type):
        direct = records(sqs, url)[0]
        assert direct['eventVersion'] == '2.7'
        assert direct['eventName'] == 'ObjectTagging:' + action
        obj = direct['s3']['object']
        assert unquote_plus(obj['key']) == key and obj['versionId'] == old['VersionId']
        assert obj['size'] == 3 and obj['eTag'] == old['ETag'].strip('"')
        event = received(sqs, bridge)
        assert event['detail-type'] == detail_type
        assert event['detail']['object']['version-id'] == old['VersionId']
        assert event['detail']['object']['key'] == key
        assert 'reason' not in event['detail'] and 'deletion-type' not in event['detail']
        return int(obj['sequencer'], 16)

    s3.put_object_tagging(**target, Tagging=tags)
    first = check('Put', 'Object Tags Added')
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert s3.get_object_tagging(**target)['TagSet'] == tags['TagSet']
    s3.delete_object_tagging(**target)
    assert check('Delete', 'Object Tags Deleted') > first
    assert s3.get_object(**target)['Body'].read() == b'old'
    assert s3.get_object(Bucket=name, Key=key)['Body'].read() == b'current'
    assert not messages(sqs, url, wait=1)
    assert not messages(sqs, bridge, wait=1)


def test_legacy_tag_notification_configuration_round_trips_and_filters(emulator, name):
    _, endpoint, _ = emulator()
    s3, sqs = client(endpoint, 's3'), client(endpoint, 'sqs')
    s3.create_bucket(Bucket=name)
    url, arn = queue(sqs, 'legacy-tags')
    entry = {'Id': 'added', 'Queue': arn, 'Events': ['s3:ObjectTagging:Put']}
    s3.put_bucket_notification(Bucket=name, NotificationConfiguration={'QueueConfiguration': entry})
    assert json.loads(messages(sqs, url)[0]['Body'])['Bucket'] == name
    saved = s3.get_bucket_notification(Bucket=name)['QueueConfiguration']
    assert {key: saved[key] for key in entry} == entry
    assert s3.get_bucket_notification_configuration(Bucket=name)['QueueConfigurations'] == [
        configuration(arn, events=entry['Events'], id='added')]
    target = dict(Bucket=name, Key='legacy')
    s3.put_object(**target, Body=b'data')
    s3.put_object_tagging(**target, Tagging={'TagSet': [{'Key': 'role', 'Value': 'batch'}]})
    assert records(sqs, url)[0]['eventName'] == 'ObjectTagging:Put'
    s3.delete_object_tagging(**target)
    assert not messages(sqs, url, wait=1)
