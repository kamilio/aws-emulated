import sqlite3

import pytest
from botocore.exceptions import ClientError

from test_kinesis import create, iterator
from test_kinesis_capacity import call
from test_sns import client


def test_retention_bounds_direction_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint, 'kinesis')
    arn = create(api, count=1)['StreamARN']
    assert api.describe_stream_summary(StreamARN=arn)['StreamDescriptionSummary']['RetentionPeriodHours'] == 24

    for operation, hours in (
        (api.increase_stream_retention_period, 24),
        (api.increase_stream_retention_period, 23),
        (api.increase_stream_retention_period, 8761),
        (api.decrease_stream_retention_period, 24),
        (api.decrease_stream_retention_period, 48),
        (api.decrease_stream_retention_period, 23),
    ):
        with pytest.raises(ClientError) as error:
            operation(StreamARN=arn, RetentionPeriodHours=hours)
        assert error.value.response['Error']['Code'] == 'InvalidArgumentException'
        assert api.describe_stream(StreamName='events')['StreamDescription']['RetentionPeriodHours'] == 24

    api.increase_stream_retention_period(StreamName='events', RetentionPeriodHours=8760)
    for operation, hours in (
        (api.increase_stream_retention_period, 48),
        (api.increase_stream_retention_period, 8760),
        (api.decrease_stream_retention_period, 8760),
        (api.decrease_stream_retention_period, 8761),
    ):
        with pytest.raises(ClientError) as error:
            operation(StreamName='events', RetentionPeriodHours=hours)
        assert error.value.response['Error']['Code'] == 'InvalidArgumentException'
    process.terminate()
    process.wait(timeout=10)
    emulator()
    assert api.describe_stream_summary(StreamARN=arn)['StreamDescriptionSummary']['RetentionPeriodHours'] == 8760
    api.decrease_stream_retention_period(StreamARN=arn, RetentionPeriodHours=24)
    assert api.describe_stream(StreamARN=arn)['StreamDescription']['RetentionPeriodHours'] == 24


def test_expired_records_do_not_return_after_retention_increases(emulator):
    process, endpoint, database = emulator()
    api = client(endpoint, 'kinesis')
    create(api, count=1)
    shard = api.list_shards(StreamName='events')['Shards'][0]['ShardId']
    saved = iterator(api, shard)
    api.put_record(StreamName='events', PartitionKey='expired', Data=b'expired before increase')
    with sqlite3.connect(database) as db:
        db.execute('UPDATE kinesis_records SET arrival=arrival-? WHERE partition_key=?', (36 * 3600, 'expired'))
    # Increasing retention must not revive records already older than the old limit.
    api.increase_stream_retention_period(StreamName='events', RetentionPeriodHours=48)
    api.put_record(StreamName='events', PartitionKey='older', Data=b'within extended retention')
    with sqlite3.connect(database) as db:
        db.execute('UPDATE kinesis_records SET arrival=arrival-? WHERE partition_key=?', (36 * 3600, 'older'))
    api.put_record(StreamName='events', PartitionKey='fresh', Data=b'fresh')
    assert [r['Data'] for r in api.get_records(ShardIterator=saved)['Records']] == [b'within extended retention', b'fresh']

    api.decrease_stream_retention_period(StreamName='events', RetentionPeriodHours=24)
    # No read between shrinking and extending the window may be needed to expire data.
    api.increase_stream_retention_period(StreamName='events', RetentionPeriodHours=48)
    process.terminate()
    process.wait(timeout=10)
    emulator()
    assert api.describe_stream_summary(StreamName='events')['StreamDescriptionSummary']['RetentionPeriodHours'] == 48
    for token in (saved, iterator(api, shard)):
        assert [r['Data'] for r in api.get_records(ShardIterator=token)['Records']] == [b'fresh']
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT partition_key FROM kinesis_records').fetchall() == [('fresh',)]


def test_max_record_size_boundaries_and_existing_records(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint, 'kinesis')
    arn = create(api, count=1)['StreamARN']
    shard = api.list_shards(StreamName='events')['Shards'][0]['ShardId']
    for size in (10240, 1024, 2048):
        api.update_max_record_size(StreamARN=arn, MaxRecordSizeInKiB=size)
        assert api.describe_stream_summary(StreamARN=arn)['StreamDescriptionSummary']['MaxRecordSizeInKiB'] == size
    for size in (0, 1023, 10241):
        # Raw JSON reaches server validation even when the SDK rejects the size.
        error = call(endpoint, 'UpdateMaxRecordSize', StreamARN=arn, MaxRecordSizeInKiB=size, status=400)
        assert error['__type'].split('#')[-1] == 'ValidationException'
        assert api.describe_stream_summary(StreamARN=arn)['StreamDescriptionSummary']['MaxRecordSizeInKiB'] == 2048

    description = call(endpoint, 'DescribeStream', StreamARN=arn)['StreamDescription']
    assert description.keys() <= api.meta.service_model.shape_for('StreamDescription').members.keys()
    payload = b'x' * (2048 * 1024 - 1)
    api.put_record(StreamName='events', PartitionKey='p', Data=payload)
    api.update_max_record_size(StreamARN=arn, MaxRecordSizeInKiB=1024)
    with pytest.raises(ClientError) as error:
        api.put_record(StreamName='events', PartitionKey='p', Data=payload)
    assert error.value.response['Error']['Code'] == 'InvalidArgumentException'
    api.put_record(StreamName='events', PartitionKey='p', Data=b'x' * (1024 * 1024 - 1))
    process.terminate()
    process.wait(timeout=10)
    emulator()
    assert api.describe_stream_summary(StreamARN=arn)['StreamDescriptionSummary']['MaxRecordSizeInKiB'] == 1024
    records = api.get_records(ShardIterator=iterator(api, shard))['Records']
    assert [r['Data'] for r in records] == [payload, b'x' * (1024 * 1024 - 1)]
