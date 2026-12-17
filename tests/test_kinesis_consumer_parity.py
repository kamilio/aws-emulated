"""Native loopback checks against the Kinesis botocore service contract."""
import datetime
import sqlite3

import botocore.session
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError


@pytest.fixture
def catalog(emulator):
    _, endpoint, database = emulator()
    api = botocore.session.get_session().create_client(
        'kinesis', endpoint_url=endpoint, region_name='us-east-1',
        aws_access_key_id='test', aws_secret_access_key='test',
        config=Config(retries={'max_attempts': 0}, connect_timeout=5, read_timeout=10),
    )
    api.create_stream(StreamName='consumer-parity', ShardCount=1)
    stream = api.describe_stream_summary(StreamName='consumer-parity')['StreamDescriptionSummary']
    yield api, stream, database
    api.close()


def register(api, arn, name):
    return api.register_stream_consumer(StreamARN=arn, ConsumerName=name)['Consumer']


def test_consumer_identity_duplicate_and_deregistration(catalog):
    api, stream, _ = catalog
    arn = stream['StreamARN']
    consumer = register(api, arn, 'reader')
    assert isinstance(consumer['ConsumerCreationTimestamp'], datetime.datetime)
    assert consumer['ConsumerStatus'] == 'ACTIVE'
    for identity in [
        {'ConsumerARN': consumer['ConsumerARN']},
        {'StreamARN': arn, 'ConsumerName': 'reader'},
        {'StreamARN': arn, 'ConsumerName': 'reader', 'ConsumerARN': consumer['ConsumerARN']},
    ]:
        assert api.describe_stream_consumer(**identity)['ConsumerDescription'] == {
            **consumer, 'StreamARN': arn,
        }
    with pytest.raises(ClientError, match='ResourceInUseException'):
        register(api, arn, 'reader')
    with pytest.raises(ClientError, match='InvalidArgumentException'):
        api.deregister_stream_consumer(ConsumerARN=consumer['ConsumerARN'], ConsumerName='other')
    api.deregister_stream_consumer(StreamARN=arn, ConsumerName='reader')
    assert api.list_stream_consumers(StreamARN=arn)['Consumers'] == []
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.describe_stream_consumer(ConsumerARN=consumer['ConsumerARN'])
    assert register(api, arn, 'reader')['ConsumerARN'] != consumer['ConsumerARN']


def test_consumer_pagination_timestamp_and_expiry(catalog):
    # AWS ListStreamConsumers: timestamp and NextToken are mutually exclusive;
    # tokens expire after 300 seconds; MaxResults above 100 is accepted.
    api, stream, database = catalog
    arn = stream['StreamARN']
    consumers = [register(api, arn, f'reader-{i}') for i in range(3)]
    first = api.list_stream_consumers(
        StreamARN=arn, StreamCreationTimestamp=stream['StreamCreationTimestamp'], MaxResults=1,
    )
    assert first['Consumers'] == consumers[:1]
    second = api.list_stream_consumers(StreamARN=arn, NextToken=first['NextToken'], MaxResults=1)
    assert second['Consumers'] == consumers[1:2]
    final = api.list_stream_consumers(StreamARN=arn, NextToken=second['NextToken'])
    assert final['Consumers'] == consumers[2:] and 'NextToken' not in final
    assert api.list_stream_consumers(StreamARN=arn, MaxResults=10000)['Consumers'] == consumers
    with pytest.raises(ClientError, match='InvalidArgumentException'):
        api.list_stream_consumers(
            StreamARN=arn, NextToken=first['NextToken'],
            StreamCreationTimestamp=stream['StreamCreationTimestamp'],
        )
    with sqlite3.connect(database) as db:
        db.execute('UPDATE kinesis_tokens SET expires=expires-301 WHERE token=?', (first['NextToken'],))
    with pytest.raises(ClientError, match='ExpiredNextTokenException'):
        api.list_stream_consumers(StreamARN=arn, NextToken=first['NextToken'])


def test_subscribe_delivers_existing_and_live_binary_records(catalog):
    api, stream, _ = catalog
    arn = stream['StreamARN']
    consumer = register(api, arn, 'reader')
    first = api.put_record(StreamARN=arn, PartitionKey='key', Data=b'\x00before\xff')
    events = api.subscribe_to_shard(
        ConsumerARN=consumer['ConsumerARN'], ShardId=first['ShardId'],
        StartingPosition={'Type': 'AT_SEQUENCE_NUMBER', 'SequenceNumber': first['SequenceNumber']},
    )['EventStream']
    reader = iter(events)
    try:
        initial = next(reader)['SubscribeToShardEvent']
        assert initial['Records'][0]['Data'] == b'\x00before\xff'
        assert initial['ContinuationSequenceNumber'] == first['SequenceNumber']
        with pytest.raises(ClientError, match='ResourceInUseException'):
            api.subscribe_to_shard(
                ConsumerARN=consumer['ConsumerARN'], ShardId=first['ShardId'],
                StartingPosition={'Type': 'LATEST'},
            )
        written = api.put_record(StreamARN=arn, PartitionKey='key', Data=b'\x80after\x00')
        for _ in range(5):
            event = next(reader)['SubscribeToShardEvent']
            if event['Records']:
                break
        assert [record['Data'] for record in event['Records']] == [b'\x80after\x00']
        assert event['ContinuationSequenceNumber'] == written['SequenceNumber']
        assert isinstance(event['Records'][0]['ApproximateArrivalTimestamp'], datetime.datetime)
        assert event['MillisBehindLatest'] >= 0
    finally:
        events.close()
