import concurrent.futures
import gzip
import json
import sqlite3
import shutil
import subprocess
import time

import pytest
from botocore.exceptions import ClientError
from test_sns import client


def eventually(read, predicate, timeout=8):
    deadline = time.monotonic() + timeout
    while True:
        value = read()
        if predicate(value):
            return value
        assert time.monotonic() < deadline, value
        time.sleep(0.05)


def stream(api):
    api.create_stream(StreamName='events', StreamModeDetails={'StreamMode': 'ON_DEMAND'})
    return api.describe_stream_summary(StreamName='events')['StreamDescriptionSummary']['StreamARN']


def queue(api, source, name='work', **attributes):
    result = api.create_queue(QueueName=name, StreamConfigurationList=[{'StreamARN': source, 'StartingPosition': {'Type': 'TRIM_HORIZON'}}], QueueAttributes=attributes)
    arn = result['QueueDescription']['QueueARN']
    eventually(lambda: api.describe_queue(QueueARN=arn), lambda r: r['QueueDescription']['QueueStatus'] == 'ACTIVE')
    return arn


def receive(api, arn, **kwargs):
    return api.receive_queue_records(QueueARN=arn, WaitTimeSeconds=1, **kwargs)['QueueRecords']


def test_queue_restart_ack_visibility_isolation_and_stream_guards(emulator):
    process, endpoint, database = emulator()
    api = client(endpoint, 'kinesis')
    source = stream(api)
    api.put_record(StreamARN=source, PartitionKey='key', Data=b'\x00\xffpayload')
    arn = queue(api, source)
    other = queue(api, source, 'other')
    summary = api.describe_stream_summary(StreamARN=source)['StreamDescriptionSummary']
    assert (summary['ConsumerCount'], summary['QueueCount'], summary['ChannelCount']) == (0, 2, 0)
    for operation in [lambda: api.delete_stream(StreamARN=source, EnforceConsumerDeletion=True), lambda: api.update_stream_mode(StreamARN=source, StreamModeDetails={'StreamMode': 'PROVISIONED'})]:
        with pytest.raises(ClientError, match='ResourceInUseException'):
            operation()
    first = receive(api, arn)[0]
    assert first['Data'] == b'\x00\xffpayload'
    handle = first['ReceiptHandle']
    assert api.acknowledge_queue_records(QueueARN=other, Entries=[{'ReceiptHandle': handle}])['Failed']
    process.kill(); process.wait(timeout=10); emulator()
    assert receive(api, arn) == []
    assert api.update_queue_records_visibility(QueueARN=arn, Entries=[{'ReceiptHandle': handle, 'VisibilityTimeoutSeconds': 0}])['Successful']
    again = receive(api, arn)[0]
    assert again['RecordId'] == first['RecordId'] and again['ReceiveCount'] == 2
    assert again['FirstReceiveTimestamp'] == first['FirstReceiveTimestamp']
    assert api.acknowledge_queue_records(QueueARN=arn, Entries=[{'ReceiptHandle': handle}])['Failed']
    entries = [{'ReceiptHandle': again['ReceiptHandle']}, {'ReceiptHandle': 'missing'}]
    result = api.acknowledge_queue_records(QueueARN=arn, Entries=entries)
    assert len(result['Successful']) == len(result['Failed']) == 1
    assert api.acknowledge_queue_records(QueueARN=arn, Entries=entries[:1])['Successful']
    assert receive(api, arn) == []
    assert receive(api, other)[0]['Data'] == first['Data']
    assert api.list_queues(StreamFilter=[{'StreamARN': source}])['QueueSummaries']
    api.tag_resource(ResourceARN=arn, Tags={'owner': 'worker'})
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags'] == [{'Key': 'owner', 'Value': 'worker'}]
    for q in [arn, other]:
        api.delete_queue(QueueARN=q)
    time.sleep(.15)
    api.delete_stream(StreamARN=source)


def test_queue_dlq_restore_long_poll_concurrency_and_retention(emulator):
    _, endpoint, database = emulator()
    api = client(endpoint, 'kinesis'); source = stream(api)
    arn = queue(api, source, DeadLetterConfiguration={'TargetType': 'BUILT_IN', 'MaxReceiveCount': 1})
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        waiting = pool.submit(receive, api, arn)
        time.sleep(.1)
        api.put_record(StreamARN=source, PartitionKey='p', Data=b'late')
        normal = waiting.result()[0]
    api.update_queue_records_visibility(QueueARN=arn, Entries=[{'ReceiptHandle': normal['ReceiptHandle'], 'VisibilityTimeoutSeconds': 0}])
    dead = api.receive_dead_letter_queue_records(QueueARN=arn, WaitTimeSeconds=1)['QueueRecords'][0]
    assert dead['RecordId'] == normal['RecordId']
    entries = [{'ReceiptHandle': dead['ReceiptHandle']}]
    assert api.restore_dead_letter_queue_records(QueueARN=arn, Entries=entries)['Successful']
    assert api.restore_dead_letter_queue_records(QueueARN=arn, Entries=entries)['Successful']
    restored = receive(api, arn)[0]
    assert restored['ReceiveCount'] == 1
    api.acknowledge_queue_records(QueueARN=arn, Entries=[{'ReceiptHandle': restored['ReceiptHandle']}])
    for n in range(20):
        api.put_record(StreamARN=source, PartitionKey='p', Data=str(n).encode())
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        pages = list(pool.map(lambda _: receive(api, arn), range(2)))
    ids = [r['RecordId'] for page in pages for r in page]
    assert len(ids) == len(set(ids)) == 20
    with sqlite3.connect(database) as db:
        db.execute('UPDATE kinesis_records SET arrival=0')
    assert api.receive_dead_letter_queue_records(QueueARN=arn, WaitTimeSeconds=1)['QueueRecords'] == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM kinesis_queue_records').fetchone()[0] == 0


def channel(api, source, name='archive', compression='NONE', kind='JSON', bucket='archive-records', **kwargs):
    return api.create_channel(ChannelName=name, ServiceExecutionRoleARN='arn:aws:iam::000000000000:role/delivery', StreamConfigurationList=[{'StreamARN': source, 'RecordConfiguration': {'RecordFormatType': kind}}], S3DestinationConfiguration={'DataFreshnessInSeconds': 1, 'StorageConfiguration': {'BucketARN': f'arn:aws:s3:::{bucket}', 'ExpectedBucketOwner': '000000000000', 'CompressionType': compression, 'StorageClass': 'STANDARD'}}, **kwargs)['ChannelDescription']['ChannelARN']


@pytest.mark.parametrize('compression', ['NONE', 'GZIP', 'ZSTD'])
def test_channel_s3_delivery_compression_restart_and_bad_records(emulator, compression):
    process, endpoint, database = emulator()
    api = client(endpoint, 'kinesis'); s3 = client(endpoint, 's3'); source = stream(api)
    s3.create_bucket(Bucket='archive-records')
    arn = channel(api, source, compression=compression)
    api.put_record(StreamARN=source, PartitionKey='p', Data=b'{"value":1}')
    api.put_record(StreamARN=source, PartitionKey='p', Data=b'invalid JSON')
    objects = eventually(lambda: s3.list_objects_v2(Bucket='archive-records').get('Contents', []), lambda o: len(o) == 2)
    archive = next(o['Key'] for o in objects if not o['Key'].startswith('errors/'))
    body = s3.get_object(Bucket='archive-records', Key=archive)['Body'].read()
    if compression == 'GZIP': body = gzip.decompress(body)
    if compression == 'ZSTD':
        zstd = shutil.which("zstd")
        if not zstd:
            pytest.skip("Install zstd to verify ZSTD channel output")
        body = subprocess.check_output([zstd, "-d", "-c"], input=body)
    assert json.loads(body) == {'value': 1}
    error = next(o['Key'] for o in objects if o['Key'].startswith('errors/'))
    assert json.loads(s3.get_object(Bucket='archive-records', Key=error)['Body'].read())['rawData'] == 'aW52YWxpZCBKU09O'
    process.kill(); process.wait(timeout=10); emulator()
    time.sleep(1.2)
    assert len(s3.list_objects_v2(Bucket='archive-records')['Contents']) == 2
    api.put_record(StreamARN=source, PartitionKey='p', Data=b'{"value":2}')
    eventually(lambda: s3.list_objects_v2(Bucket='archive-records')['Contents'], lambda o: len(o) == 3)
    with pytest.raises(ClientError, match='ResourceInUseException'):
        api.delete_stream(StreamARN=source, EnforceConsumerDeletion=True)
    assert api.list_channels(StreamFilter=[{'StreamARN': source}])['ChannelSummaries'][0]['ChannelARN'] == arn
    api.tag_resource(ResourceARN=arn, Tags={'kind': 'archive'})
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags'] == [{'Key': 'kind', 'Value': 'archive'}]
    api.delete_channel(ChannelARN=arn)
    time.sleep(.15)
    api.delete_stream(StreamARN=source)
    assert len(s3.list_objects_v2(Bucket='archive-records')['Contents']) == 3


def test_channel_failed_destination_rolls_back_archive_and_cursor(emulator):
    _, endpoint, database = emulator()
    api = client(endpoint, 'kinesis'); s3 = client(endpoint, 's3'); source = stream(api)
    s3.create_bucket(Bucket='archive-records')
    arn = channel(api, source, bucket='missing-records')
    # Error archive succeeds first, but the normal destination then fails. Both writes must roll back.
    with sqlite3.connect(database) as db:
        doc = json.loads(db.execute('SELECT document FROM kinesis_channels').fetchone()[0])
        doc['S3DestinationConfiguration']['DeadLetterQueueS3Configuration']['BucketARN'] = 'arn:aws:s3:::archive-records'
        db.execute('UPDATE kinesis_channels SET document=?', (json.dumps(doc),))
    api.put_record(StreamARN=source, PartitionKey='p', Data=b'bad')
    api.put_record(StreamARN=source, PartitionKey='p', Data=b'{"ok":true}')
    eventually(lambda: api.describe_channel(ChannelARN=arn), lambda r: r['ChannelDescription']['ChannelStatus'] == 'FAILED')
    assert s3.list_objects_v2(Bucket='archive-records').get('Contents', []) == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT cursor FROM kinesis_channels').fetchone()[0] == 0
    s3.create_bucket(Bucket='missing-records')
    eventually(lambda: api.describe_channel(ChannelARN=arn), lambda r: r['ChannelDescription']['ChannelStatus'] == 'ACTIVE')
    assert len(s3.list_objects_v2(Bucket='archive-records')['Contents']) == 1
    assert len(s3.list_objects_v2(Bucket='missing-records')['Contents']) == 1
    with pytest.raises(ClientError, match='NotImplemented'):
        channel(api, source, name='logging', LoggingConfiguration={'CloudWatchLogs': {'Enabled': True}})


def test_queue_batch_errors_pagination_starting_positions_and_dlq_ack(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'kinesis'); source = stream(api)
    api.put_record(StreamARN=source, PartitionKey='p', Data=b'before')
    latest = api.create_queue(QueueName='latest', StreamConfigurationList=[{'StreamARN': source}])['QueueDescription']['QueueARN']
    arn = queue(api, source, DeadLetterConfiguration={'TargetType': 'BUILT_IN', 'MaxReceiveCount': 1})
    page = api.list_queues(MaxResults=1)
    assert len(page['QueueSummaries']) == 1 and page['NextToken']
    second = api.list_queues(MaxResults=1, NextToken=page['NextToken'])
    assert second['QueueSummaries'][0]['QueueARN'] != page['QueueSummaries'][0]['QueueARN']
    assert receive(api, latest) == []
    record = receive(api, arn)[0]
    handle = record['ReceiptHandle']
    result = api.update_queue_records_visibility(QueueARN=arn, Entries=[{'ReceiptHandle': handle, 'VisibilityTimeoutSeconds': 43201}])
    assert result['Failed'][0]['ErrorCode'] == 'InvalidArgumentException'
    result = api.update_queue_records_visibility(QueueARN=arn, Entries=[{'ReceiptHandle': handle, 'VisibilityTimeoutSeconds': 0}, {'ReceiptHandle': handle, 'VisibilityTimeoutSeconds': 0}])
    assert len(result['Successful']) == len(result['Failed']) == 1
    dead = api.receive_dead_letter_queue_records(QueueARN=arn, WaitTimeSeconds=1)['QueueRecords'][0]
    entries = [{'ReceiptHandle': dead['ReceiptHandle']}]
    result = api.update_dead_letter_queue_records_visibility(QueueARN=arn, Entries=[dict(entries[0], VisibilityTimeoutSeconds=20)])
    assert result['Successful']
    assert api.acknowledge_dead_letter_queue_records(QueueARN=arn, Entries=entries)['Successful']
    assert api.acknowledge_dead_letter_queue_records(QueueARN=arn, Entries=entries)['Successful']
    assert api.receive_dead_letter_queue_records(QueueARN=arn, WaitTimeSeconds=1)['QueueRecords'] == []
    api.put_record(StreamARN=source, PartitionKey='p', Data=b'after')
    assert receive(api, latest)[0]['Data'] == b'after'
    api.update_queue(QueueARN=latest, QueueAttributes={'VisibilityTimeoutSeconds': 7})
    eventually(lambda: api.describe_queue(QueueARN=latest), lambda r: r['QueueDescription']['QueueStatus'] == 'ACTIVE')
    assert api.describe_queue(QueueARN=latest)['QueueDescription']['QueueAttributes']['VisibilityTimeoutSeconds'] == 7


@pytest.mark.parametrize('kind,data,expected', [('STRING', b'hello', b'hello\n'), ('BYTE_ARRAY', b'\xff\x00', b'\xff\x00')])
def test_channel_string_and_binary_records(emulator, kind, data, expected):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'kinesis'); source = stream(api); s3 = client(endpoint, 's3')
    s3.create_bucket(Bucket='archive-records')
    arn = channel(api, source, kind=kind)
    api.put_record(StreamARN=source, PartitionKey='p', Data=data)
    objects = eventually(lambda: s3.list_objects_v2(Bucket='archive-records').get('Contents', []), bool)
    assert s3.get_object(Bucket='archive-records', Key=objects[0]['Key'])['Body'].read() == expected
    api.update_channel(ChannelARN=arn, S3DestinationConfiguration={'DataFreshnessInSeconds': 2})
    result = eventually(lambda: api.describe_channel(ChannelARN=arn), lambda r: r['ChannelDescription']['ChannelStatus'] == 'ACTIVE')
    assert result['ChannelDescription']['S3DestinationConfiguration']['DataFreshnessInSeconds'] == 2


def test_channel_byte_bound_drains_backlog_without_freshness_delay(emulator):
    _, endpoint, database = emulator()
    api = client(endpoint, 'kinesis'); source = stream(api); s3 = client(endpoint, 's3')
    s3.create_bucket(Bucket='archive-records')
    arn = channel(api, source, kind='BYTE_ARRAY')
    eventually(lambda: api.describe_channel(ChannelARN=arn), lambda r: r['ChannelDescription']['ChannelStatus'] == 'ACTIVE')
    with sqlite3.connect(database) as db:
        db.execute("UPDATE kinesis_channels SET next_delivery=?,document=json_set(document,'$.S3DestinationConfiguration.DataFreshnessInSeconds',300)", (time.time()+300,))
    payload = b'x' * (1024*1024-1)
    for _ in range(6):
        api.put_record(StreamARN=source, PartitionKey='p', Data=payload)
    with sqlite3.connect(database) as db:
        db.execute('UPDATE kinesis_channels SET next_delivery=0')
    objects = eventually(lambda: s3.list_objects_v2(Bucket='archive-records').get('Contents', []), lambda o: len(o) == 2)
    assert sum(o['Size'] for o in objects) == len(payload)*6


def test_channel_checkpoint_failure_rolls_back_versioned_delivery(emulator):
    _, endpoint, database = emulator()
    api = client(endpoint, 'kinesis'); source = stream(api); s3 = client(endpoint, 's3')
    s3.create_bucket(Bucket='archive-records')
    s3.put_bucket_versioning(Bucket='archive-records', VersioningConfiguration={'Status': 'Enabled'})
    arn = channel(api, source)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER refuse_checkpoint BEFORE UPDATE OF cursor ON kinesis_channels BEGIN SELECT RAISE(ABORT,'checkpoint failure'); END")
    api.put_record(StreamARN=source, PartitionKey='p', Data=b'{"ok":true}')
    eventually(lambda: api.describe_channel(ChannelARN=arn), lambda r: r['ChannelDescription']['ChannelStatus'] == 'FAILED')
    assert s3.list_object_versions(Bucket='archive-records').get('Versions', []) == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT cursor FROM kinesis_channels').fetchone()[0] == 0
        db.execute('DROP TRIGGER refuse_checkpoint')
    versions = eventually(lambda: s3.list_object_versions(Bucket='archive-records').get('Versions', []), bool)
    assert len(versions) == 1
    time.sleep(1.1)
    assert len(s3.list_object_versions(Bucket='archive-records')['Versions']) == 1
