import json

from botocore.exceptions import ClientError
from test_kinesis_queues_channels import channel, eventually, stream
from test_sns import client


def events(logs, group, name='DestinationDelivery'):
    try:
        response = logs.get_log_events(logGroupName=group, logStreamName=name, startFromHead=True)
    except ClientError as error:
        if error.response['Error']['Code'] == 'ResourceNotFoundException':
            return []
        raise
    return [json.loads(event['message']) for event in response['events']]


def test_channel_logging_defaults_update_disable_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint, 'kinesis')
    s3 = client(endpoint, 's3')
    logs = client(endpoint, 'logs')
    source = stream(api)
    s3.create_bucket(Bucket='archive-records')
    arn = channel(api, source, LoggingConfiguration={'CloudWatchLogs': {'Enabled': True}})
    description = api.describe_channel(ChannelARN=arn)['ChannelDescription']
    group = f"/aws/kinesis/archive/{description['ChannelId']}"
    assert description['LoggingConfiguration']['CloudWatchLogs'] == {
        'Enabled': True, 'LogGroupName': group, 'LogStreamName': 'DestinationDelivery',
    }
    api.put_record(StreamARN=source, PartitionKey='p', Data=b'{"value":1}')
    original = eventually(lambda: events(logs, group), bool)
    assert len(original) == 1
    assert original[0]['channelArn'] == arn
    assert original[0]['status'] == 'SUCCEEDED'
    assert original[0]['recordCount'] == 1
    assert original[0]['invalidRecordCount'] == 0

    custom = {'Enabled': True, 'LogGroupName': '/custom/channel', 'LogStreamName': 'archive'}
    api.update_channel(ChannelARN=arn, LoggingConfiguration={'CloudWatchLogs': custom})
    eventually(lambda: api.describe_channel(ChannelARN=arn), lambda r: r['ChannelDescription']['ChannelStatus'] == 'ACTIVE')
    process.kill()
    process.wait(timeout=10)
    process, _, _ = emulator()
    assert api.describe_channel(ChannelARN=arn)['ChannelDescription']['LoggingConfiguration']['CloudWatchLogs'] == custom
    assert events(logs, group) == original
    api.put_record(StreamARN=source, PartitionKey='p', Data=b'{"value":2}')
    updated = eventually(lambda: events(logs, custom['LogGroupName'], custom['LogStreamName']), bool)
    assert len(updated) == 1
    assert updated[0]['channelArn'] == arn
    assert updated[0]['status'] == 'SUCCEEDED'
    assert updated[0]['recordCount'] == 1
    assert updated[0]['invalidRecordCount'] == 0
    assert events(logs, group) == original

    api.update_channel(ChannelARN=arn, LoggingConfiguration={'CloudWatchLogs': {'Enabled': False}})
    eventually(lambda: api.describe_channel(ChannelARN=arn), lambda r: r['ChannelDescription']['ChannelStatus'] == 'ACTIVE')
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert api.describe_channel(ChannelARN=arn)['ChannelDescription']['LoggingConfiguration']['CloudWatchLogs']['Enabled'] is False
    assert events(logs, custom['LogGroupName'], custom['LogStreamName']) == updated
    api.put_record(StreamARN=source, PartitionKey='p', Data=b'{"value":3}')
    eventually(lambda: s3.list_objects_v2(Bucket='archive-records').get('Contents', []), lambda objects: len(objects) == 3)
    assert events(logs, custom['LogGroupName'], custom['LogStreamName']) == updated
    assert events(logs, group) == original


def test_channel_logging_missing_bucket_recovery_and_invalid_record(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'kinesis')
    s3 = client(endpoint, 's3')
    logs = client(endpoint, 'logs')
    source = stream(api)
    arn = channel(api, source, LoggingConfiguration={'CloudWatchLogs': {'Enabled': True}})
    description = api.describe_channel(ChannelARN=arn)['ChannelDescription']
    group = description['LoggingConfiguration']['CloudWatchLogs']['LogGroupName']
    api.put_record(StreamARN=source, PartitionKey='p', Data=b'{"value":1}')
    failures = eventually(lambda: events(logs, group), lambda values: any(event['status'] == 'FAILED' for event in values))
    for event in failures:
        assert event['channelArn'] == arn
        assert event['status'] == 'FAILED'
        assert event['errorCode'] == 'NoSuchBucket'
    s3.create_bucket(Bucket='archive-records')
    recovered = eventually(lambda: events(logs, group), lambda values: any(event['status'] == 'SUCCEEDED' for event in values))
    success = [event for event in recovered if event['status'] == 'SUCCEEDED']
    assert len(success) == 1
    assert success[0]['channelArn'] == arn
    assert success[0]['recordCount'] == 1
    assert success[0]['invalidRecordCount'] == 0
    assert len(s3.list_objects_v2(Bucket='archive-records')['Contents']) == 1

    api.put_record(StreamARN=source, PartitionKey='p', Data=b'invalid JSON')
    delivered = eventually(lambda: events(logs, group), lambda values: any(event.get('invalidRecordCount') == 1 for event in values))
    invalid = next(event for event in delivered if event.get('invalidRecordCount') == 1)
    assert invalid['channelArn'] == arn
    assert invalid['status'] == 'SUCCEEDED'
    assert invalid['recordCount'] == 1
    objects = s3.list_objects_v2(Bucket='archive-records')['Contents']
    assert len(objects) == 2
    error = next(obj['Key'] for obj in objects if obj['Key'].startswith('errors/'))
    assert json.loads(s3.get_object(Bucket='archive-records', Key=error)['Body'].read())['rawData'] == 'aW52YWxpZCBKU09O'


def test_failed_log_write_does_not_replay_s3_delivery(emulator):
    import sqlite3

    _, endpoint, database = emulator()
    api, s3, logs = (client(endpoint, name) for name in ('kinesis', 's3', 'logs'))
    source = stream(api)
    s3.create_bucket(Bucket='archive-records')
    s3.put_bucket_versioning(Bucket='archive-records', VersioningConfiguration={'Status': 'Enabled'})
    group = '/test/transient'
    channel(api, source, LoggingConfiguration={'CloudWatchLogs': {'Enabled': True, 'LogGroupName': group}})
    with sqlite3.connect(database) as db:
        db.execute("""CREATE TRIGGER reject_log BEFORE INSERT ON logs_events
                      BEGIN SELECT RAISE(ABORT,'log sink unavailable'); END""")
    try:
        api.put_record(StreamARN=source, PartitionKey='batch', Data=b'{"first":true}')
        eventually(lambda: s3.list_object_versions(Bucket='archive-records').get('Versions'), bool)
        assert events(logs, group) == []
    finally:
        with sqlite3.connect(database) as db:
            db.execute('DROP TRIGGER reject_log')
    api.put_record(StreamARN=source, PartitionKey='batch', Data=b'{"next":true}')
    assert len(eventually(lambda: events(logs, group), bool)) == 1
    versions = s3.list_object_versions(Bucket='archive-records')['Versions']
    assert len(versions) == 2 and len({v['Key'] for v in versions}) == 2


def test_invalid_log_names_leave_channel_unchanged(emulator):
    import pytest

    _, endpoint, _ = emulator()
    api = client(endpoint, 'kinesis')
    arn = channel(api, stream(api))
    original = eventually(lambda: api.describe_channel(ChannelARN=arn)['ChannelDescription'],
                          lambda doc: doc['ChannelStatus'] == 'ACTIVE')
    for field, value in [('LogGroupName', 'invalid group'), ('LogGroupName', 'a' * 513),
                         ('LogStreamName', 'bad:name'), ('LogStreamName', 'bad*')]:
        with pytest.raises(ClientError, match='InvalidArgumentException'):
            api.update_channel(ChannelARN=arn, LoggingConfiguration={'CloudWatchLogs': {'Enabled': True, field: value}})
        assert api.describe_channel(ChannelARN=arn)['ChannelDescription'] == original


def test_workflow_creates_and_monitors_delivery(emulator):
    from test_stepfunctions import machine, finished, start
    from test_stepfunctions_kinesis import task

    _, endpoint, _ = emulator()
    api, s3, logs, states = (client(endpoint, name) for name in ('kinesis', 's3', 'logs', 'stepfunctions'))
    source = stream(api)
    s3.create_bucket(Bucket='cleanup-archive')
    group = '/jobs/cleanup'
    arn = machine(states, {
        'Create': task('createChannel', {
            'ChannelName': 'cleanup', 'ServiceExecutionRoleARN': 'arn:aws:iam::000000000000:role/delivery',
            'StreamConfigurationList': [{'StreamARN': source, 'RecordConfiguration': {'RecordFormatType': 'JSON'}}],
            'S3DestinationConfiguration': {'DataFreshnessInSeconds': 1, 'StorageConfiguration': {
                'BucketARN': 'arn:aws:s3:::cleanup-archive', 'ExpectedBucketOwner': '000000000000',
                'OutputKeyTemplate': 'jobs/!{channel-name}/receipt!{extension:.json}',
                'CompressionType': 'NONE'}},
            'LoggingConfiguration': {'CloudWatchLogs': {'Enabled': True, 'LogGroupName': group}},
        }, ResultPath='$.channel', Next='Publish'),
        'Publish': task('putRecord', {'StreamARN': source, 'PartitionKey': 'cleanup',
            'Data.$': 'States.Base64Encode($.receipt)'}, ResultPath=None, Next='Describe'),
        'Describe': task('describeChannel', {'ChannelARN.$': '$.channel.ChannelDescription.ChannelARN'}, End=True),
    })['stateMachineArn']
    receipt = '{"batch":2,"deleted":17}'
    result = json.loads(finished(states, start(states, arn, {'receipt': receipt}))['output'])
    outcome = eventually(lambda: events(logs, group), bool)[0]
    assert outcome['channelArn'] == result['ChannelDescription']['ChannelARN']
    assert outcome['recordCount'] == 1 and outcome['status'] == 'SUCCEEDED'
    key = s3.list_objects_v2(Bucket='cleanup-archive')['Contents'][0]['Key']
    assert key.startswith('jobs/cleanup/receipt') and key.endswith('.json')
    assert s3.get_object(Bucket='cleanup-archive', Key=key)['Body'].read() == receipt.encode() + b'\n'
