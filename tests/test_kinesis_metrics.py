"""Enhanced metrics follow successful native shard operations, not configuration alone."""
import datetime
import json
import sqlite3

import pytest
from botocore.exceptions import ClientError
from test_sns import client
from test_kinesis import create, iterator
from test_kinesis_consumers import register, subscription, data
from test_ecs_local_balancers import until

METRICS = ['IncomingBytes', 'IncomingRecords', 'OutgoingBytes', 'OutgoingRecords', 'IteratorAgeMilliseconds']


def statistics(cloud, shard, name):
    now = datetime.datetime.now(datetime.timezone.utc)
    result = cloud.get_metric_statistics(Namespace='AWS/Kinesis', MetricName=name,
        Dimensions=[{'Name': 'StreamName', 'Value': 'events'}, {'Name': 'ShardId', 'Value': shard}],
        StartTime=now-datetime.timedelta(minutes=5), EndTime=now+datetime.timedelta(minutes=1), Period=60,
        Statistics=['Sum', 'SampleCount', 'Minimum', 'Maximum'])['Datapoints']
    return {key: sum(row[key] for row in result) for key in ['Sum', 'SampleCount']} | {
        'Minimum': min((row['Minimum'] for row in result), default=None),
        'Maximum': max((row['Maximum'] for row in result), default=None)}


def pending(database):
    with sqlite3.connect(database) as db:
        return db.execute('SELECT count(*) FROM service_metric_pending').fetchone()[0]


def test_enhanced_metrics_measure_shards_getrecords_and_subscription(emulator):
    _, endpoint, database = emulator()
    api, cloud = client(endpoint, 'kinesis'), client(endpoint, 'cloudwatch')
    stream = create(api)
    shards = api.list_shards(StreamName='events')['Shards']
    first, second = [s['ShardId'] for s in shards]
    keys = [s['HashKeyRange']['StartingHashKey'] for s in shards]
    api.put_record(StreamName='events', PartitionKey='before', ExplicitHashKey=keys[0], Data=b'uncounted')
    assert pending(database) == 0
    response = api.enable_enhanced_monitoring(StreamName='events', ShardLevelMetrics=METRICS)
    assert response['CurrentShardLevelMetrics'] == []
    assert set(response['DesiredShardLevelMetrics']) == set(METRICS)
    for unsupported in [['ALL'], ['ReadProvisionedThroughputExceeded'], ['WriteProvisionedThroughputExceeded'], ['UnknownMetric']]:
        with pytest.raises(ClientError):
            api.enable_enhanced_monitoring(StreamName='events', ShardLevelMetrics=unsupported)
        assert set(api.describe_stream_summary(StreamName='events')['StreamDescriptionSummary']['EnhancedMonitoring'][0]['ShardLevelMetrics']) == set(METRICS)
    api.put_records(StreamName='events', Records=[
        {'PartitionKey': 'partition-🦀', 'ExplicitHashKey': keys[0], 'Data': b'abc'},
        {'PartitionKey': 'long-key', 'ExplicitHashKey': keys[0], 'Data': b'12345'},
        {'PartitionKey': 'other', 'ExplicitHashKey': keys[1], 'Data': b'\x00\xffab'}])
    with pytest.raises(ClientError):
        api.put_records(StreamName='events', Records=[
            {'PartitionKey': 'valid', 'ExplicitHashKey': keys[0], 'Data': b'must rollback'},
            {'PartitionKey': 'bad', 'ExplicitHashKey': str(2**128), 'Data': b'invalid'}])
    until(lambda: statistics(cloud, first, 'IncomingBytes')['Sum'] == 8)
    assert statistics(cloud, first, 'IncomingRecords') == {'Sum': 2, 'SampleCount': 1, 'Minimum': 2, 'Maximum': 2}
    assert statistics(cloud, second, 'IncomingBytes')['Sum'] == 4
    assert statistics(cloud, second, 'IncomingRecords')['Sum'] == 1
    with sqlite3.connect(database) as db:
        db.execute('UPDATE kinesis_records SET arrival=arrival-2 WHERE shard=?', (first,))
    records = api.get_records(ShardIterator=iterator(api, first))['Records']
    assert len(records) == 3
    until(lambda: statistics(cloud, first, 'OutgoingBytes')['Sum'] == 17)
    assert statistics(cloud, first, 'OutgoingRecords')['Sum'] == 3
    assert statistics(cloud, first, 'IteratorAgeMilliseconds')['Minimum'] >= 2000
    consumer = register(api, stream['StreamARN'])
    events, reader = subscription(api, consumer, first)
    try:
        assert len(data(reader)['Records']) == 3
    finally:
        events.close()
    until(lambda: statistics(cloud, first, 'OutgoingBytes')['Sum'] == 34)
    assert statistics(cloud, first, 'OutgoingRecords')['Sum'] == 6
    # Subscription events do not produce the GetRecords-only iterator-age metric.
    assert statistics(cloud, first, 'IteratorAgeMilliseconds')['SampleCount'] == 1
    response = api.disable_enhanced_monitoring(StreamName='events', ShardLevelMetrics=['IncomingBytes'])
    assert set(response['CurrentShardLevelMetrics']) == set(METRICS)
    assert 'IncomingBytes' not in response['DesiredShardLevelMetrics']
    api.put_record(StreamName='events', PartitionKey='after', ExplicitHashKey=keys[0], Data=b'xx')
    until(lambda: statistics(cloud, first, 'IncomingRecords')['Sum'] == 3)
    assert statistics(cloud, first, 'IncomingBytes')['Sum'] == 8
    response = api.disable_enhanced_monitoring(StreamName='events', ShardLevelMetrics=['ALL'])
    assert response['DesiredShardLevelMetrics'] == []
    until(lambda: pending(database) == 0)
    api.put_record(StreamName='events', PartitionKey='disabled', ExplicitHashKey=keys[0], Data=b'not observed')
    api.get_records(ShardIterator=iterator(api, first))
    assert pending(database) == 0
    assert statistics(cloud, first, 'IncomingRecords')['Sum'] == 3
    assert statistics(cloud, first, 'OutgoingRecords')['Sum'] == 6


def test_enhanced_monitoring_and_failed_metric_delivery_survive_restart(emulator):
    process, endpoint, database = emulator()
    api, cloud = client(endpoint, 'kinesis'), client(endpoint, 'cloudwatch')
    create(api, count=1)
    shard = api.list_shards(StreamName='events')['Shards'][0]['ShardId']
    api.enable_enhanced_monitoring(StreamName='events', ShardLevelMetrics=['IncomingRecords', 'IncomingBytes'])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER metrics_unavailable BEFORE INSERT ON cloudwatch_samples BEGIN SELECT RAISE(ABORT,'fixture metrics unavailable'); END")
    api.put_record(StreamName='events', PartitionKey='key', Data=b'persisted')
    until(lambda: pending(database) == 1)
    assert statistics(cloud, shard, 'IncomingRecords')['Sum'] == 0
    process.terminate(); process.wait(timeout=10)
    emulator()
    assert set(api.describe_stream_summary(StreamName='events')['StreamDescriptionSummary']['EnhancedMonitoring'][0]['ShardLevelMetrics']) == {'IncomingRecords', 'IncomingBytes'}
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER metrics_unavailable')
    until(lambda: statistics(cloud, shard, 'IncomingRecords')['Sum'] == 1)
    until(lambda: pending(database) == 0)
    assert statistics(cloud, shard, 'IncomingBytes')['Sum'] == 9
    api.put_record(StreamName='events', PartitionKey='key', Data=b'next')
    until(lambda: statistics(cloud, shard, 'IncomingRecords')['Sum'] == 2)
    assert statistics(cloud, shard, 'IncomingBytes')['Sum'] == 13


def test_enhanced_metrics_fit_one_maximum_putrecords_batch(emulator):
    _, endpoint, database = emulator()
    api, cloud = client(endpoint, 'kinesis'), client(endpoint, 'cloudwatch')
    create(api, count=500)
    shards = api.list_shards(StreamName='events', MaxResults=1000)['Shards']
    assert len(shards) == 500
    api.enable_enhanced_monitoring(StreamName='events', ShardLevelMetrics=['IncomingRecords', 'IncomingBytes'])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER metrics_unavailable BEFORE INSERT ON cloudwatch_samples BEGIN SELECT RAISE(ABORT,'fixture metrics unavailable'); END")
    response = api.put_records(StreamName='events', Records=[{
        'PartitionKey': 'key', 'ExplicitHashKey': shard['HashKeyRange']['StartingHashKey'], 'Data': b'x'} for shard in shards])
    assert response['FailedRecordCount'] == 0
    with sqlite3.connect(database) as db:
        batches = db.execute('SELECT document FROM service_metric_pending').fetchall()
        assert len(batches) == 1
        assert len(json.loads(batches[0][0])['MetricData']) == 1000
        db.execute('DROP TRIGGER metrics_unavailable')
    until(lambda: statistics(cloud, shards[-1]['ShardId'], 'IncomingRecords')['Sum'] == 1)
    assert statistics(cloud, shards[0]['ShardId'], 'IncomingBytes')['Sum'] == 1
    until(lambda: pending(database) == 0)
