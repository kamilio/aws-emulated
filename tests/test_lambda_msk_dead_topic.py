import base64
import datetime
import json
import shutil
import time
from collections import Counter

import pytest
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from test_lambda_msk import mapping, settled, setup
from test_lambda_native import native_create


SOURCE = '''import base64, json, os
def handler(event, context):
 with open(os.environ['AUDIT'], 'a') as output:
  output.write(json.dumps(event) + '\\n')
 if any(base64.b64decode(record['value'] or '') != b'fresh'
        for records in event['records'].values() for record in records):
  raise ValueError('failed record')
 return {}
'''


@pytest.fixture
def dead_source(emulator, monkeypatch, name):
    if not shutil.which('python3.12'):
        pytest.skip('Native tests require Python 3.12 on PATH')
    monkeypatch.setenv('AWS_MOCK_LAMBDA_DOCKER', 'false')
    process, _, database, kafka, source, brokers, api, sqs, audit_queue = setup(emulator, name, partitions=1)
    api.delete_function(FunctionName=name)
    audit = database.with_name('dead-topic-invocations.jsonl')
    function = native_create(api, name, SOURCE, Environment={'Variables': {'AUDIT': str(audit)}})
    admin = AdminClient({'bootstrap.servers': brokers})
    for topic in [name + '-dead', name + '-replacement']:
        admin.create_topics([NewTopic(topic, num_partitions=3, replication_factor=1)])[topic].result(15)
    try:
        yield api, database, source, brokers, audit, function, process
    finally:
        for item in api.list_event_source_mappings(FunctionName=name)['EventSourceMappings']:
            api.delete_event_source_mapping(UUID=item['UUID'])
        api.delete_function(FunctionName=name)
        sqs.delete_queue(QueueUrl=audit_queue)
        kafka.delete_cluster(ClusterArn=source)
        audit.unlink(missing_ok=True)


def test_dead_topic_configuration_create_update_and_rollback(dead_source, name):
    api, _, source, _, _, _, _ = dead_source
    destination = {'OnFailure': {'Destination': 'kafka://' + name + '-dead'}}
    provisioned = {'MinimumPollers': 1, 'MaximumPollers': 1}
    with pytest.raises(ClientError, match='InvalidParameterValueException'):
        mapping(api, name, source, Enabled=False, DestinationConfig=destination)
    item = mapping(api, name, source, Enabled=False)
    uuid = item['UUID']
    with pytest.raises(ClientError, match='InvalidParameterValueException'):
        api.update_event_source_mapping(UUID=uuid, DestinationConfig=destination)
    updated = api.update_event_source_mapping(
        UUID=uuid, ProvisionedPollerConfig=provisioned, DestinationConfig=destination)
    assert updated['DestinationConfig'] == destination
    for topic in [name, '', '.', '..', 'bad/topic', 'bad topic', 'bad:9092', 'x' * 250]:
        invalid = {'OnFailure': {'Destination': 'kafka://' + topic}}
        with pytest.raises(ClientError, match='InvalidParameterValueException'):
            api.update_event_source_mapping(UUID=uuid, DestinationConfig=invalid)
        assert api.get_event_source_mapping(UUID=uuid)['DestinationConfig'] == destination
    # Delete the successful mapping first so duplicate-source validation cannot mask the error.
    api.delete_event_source_mapping(UUID=uuid)
    for topic in [name, '', '.', '..', 'bad/topic', 'bad topic', 'bad:9092', 'x' * 250]:
        with pytest.raises(ClientError, match='InvalidParameterValueException'):
            mapping(api, name, source, Enabled=False, ProvisionedPollerConfig=provisioned,
                    DestinationConfig={'OnFailure': {'Destination': 'kafka://' + topic}})
    item = mapping(api, name, source, Enabled=False, ProvisionedPollerConfig=provisioned,
                   DestinationConfig=destination)
    uuid = item['UUID']
    with pytest.raises(ClientError, match='InvalidParameterValueException'):
        api.update_event_source_mapping(UUID=uuid, ProvisionedPollerConfig={})
    assert api.get_event_source_mapping(UUID=uuid)['ProvisionedPollerConfig'] == provisioned
    replacement = {'OnFailure': {'Destination': 'kafka://' + name + '-replacement'}}
    assert api.update_event_source_mapping(UUID=uuid, DestinationConfig=replacement)['DestinationConfig'] == replacement
    cleared = api.update_event_source_mapping(
        UUID=uuid, DestinationConfig={'OnFailure': {'Destination': ''}}, ProvisionedPollerConfig={})
    assert not cleared['DestinationConfig']['OnFailure'].get('Destination')
    assert 'ProvisionedPollerConfig' not in cleared


@pytest.mark.parametrize('expired', [False, True])
def test_dead_topic_individual_payload_keys_round_robin_and_progress(dead_source, name, expired):
    api, database, source, brokers, audit, function, _ = dead_source
    dead = name + '-dead'
    producer = Producer({'bootstrap.servers': brokers})
    keys = [b'\x00\xffsame', b'\x00\xffsame', b'', None, None, None, None, None, None]
    values = [b'binary\x00\xff', None, b'', b'3', b'4', b'5', b'6', b'7', b'8']
    stamp = int((time.time() - (120 if expired else 0)) * 1000)
    for key, value in zip(keys, values):
        producer.produce(name, partition=0, key=key, value=value, timestamp=stamp,
                         headers=[('duplicate', b'first'), ('duplicate', b'second')])
    assert producer.flush(10) == 0
    item = mapping(api, name, source, BatchSize=len(keys), MaximumRetryAttempts=0,
                   ProvisionedPollerConfig={'MinimumPollers': 1, 'MaximumPollers': 1},
                   DestinationConfig={'OnFailure': {'Destination': 'kafka://' + dead}},
                   **({'MaximumRecordAgeInSeconds': 60} if expired else {}))
    uuid = item['UUID']
    settled(database, uuid, {0: len(keys)})
    consumer = Consumer({'bootstrap.servers': brokers, 'group.id': name + '-reader',
                         'enable.auto.commit': False})
    consumer.assign([TopicPartition(dead, partition, 0) for partition in range(3)])
    messages = {}
    try:
        deadline = time.monotonic() + 20
        while len(messages) < len(keys) and time.monotonic() < deadline:
            message = consumer.poll(.2)
            if message is None:
                continue
            assert message.error() is None, message.error()
            record = json.loads(message.value())
            info = record['KafkaBatchInfo']
            offset = int(info['recordInfo']['offset'])
            assert offset not in messages
            messages[offset] = message
            assert message.key() == keys[offset]
            assert record['version'] == '1.0'
            datetime.datetime.fromisoformat(record['timestamp'])
            context = record['requestContext']
            assert context['requestId']
            assert context['functionArn'].removesuffix(':$LATEST') == function['FunctionArn']
            assert context['condition'] == ('MaximumRecordAgeExceeded' if expired else 'RetriesExhausted')
            assert context['approximateInvokeCount'] == (0 if expired else 1)
            if expired:
                assert record.get('responseContext') is None
            else:
                assert record['responseContext'] == {
                    'statusCode': 200, 'executedVersion': '$LATEST', 'functionError': 'Unhandled'}
            assert info['batchSize'] == 1
            assert info['eventSourceArn'] == source
            assert info['bootstrapServers'] == brokers
            assert info['payloadSize'] > 0
            assert datetime.datetime.fromisoformat(info['recordInfo']['timestamp']).timestamp() == stamp / 1000
            payload = record['payload']
            assert payload['eventSource'] == 'aws:kafka'
            assert payload['eventSourceArn'] == source
            assert payload['bootstrapServers'] == brokers
            assert set(payload['records']) == {name + '-0'}
            records = payload['records'][name + '-0']
            assert len(records) == 1
            original = records[0]
            assert original['offset'] == offset and original['partition'] == 0
            assert original['topic'] == name
            assert original['timestamp'] == stamp and original['timestampType'] == 'CREATE_TIME'
            assert original.get('key') == (base64.b64encode(keys[offset]).decode() if keys[offset] is not None else None)
            assert original['value'] == (base64.b64encode(values[offset]).decode() if values[offset] is not None else None)
            assert original['headers'] == [{'duplicate': list(b'first')}, {'duplicate': list(b'second')}]
        assert set(messages) == set(range(len(keys)))
        assert messages[0].partition() == messages[1].partition()
        assert Counter(messages[offset].partition() for offset in range(3, 9)) == {0: 2, 1: 2, 2: 2}
        assert consumer.poll(1) is None
        if expired:
            assert not audit.exists()
        producer.produce(name, partition=0, value=b'fresh')
        assert producer.flush(10) == 0
        settled(database, uuid, {0: len(keys) + 1})
        fresh = json.loads(audit.read_text().splitlines()[-1])['records'][name + '-0']
        assert [record['offset'] for record in fresh] == [len(keys)]
        assert consumer.poll(1) is None
        committed = Consumer({'bootstrap.servers': brokers,
                              'group.id': item['AmazonManagedKafkaEventSourceConfig']['ConsumerGroupId'],
                              'enable.auto.commit': False})
        try:
            assert committed.committed([TopicPartition(name, 0)], timeout=10)[0].offset == len(keys) + 1
        finally:
            committed.close()
    finally:
        consumer.close()


def test_dead_topic_outage_survives_restart_and_destination_change(dead_source, emulator, name):
    import sqlite3
    from test_cloudwatch_metrics import client
    from test_discovered_logs import until
    from test_lambda_sqs_metrics import points

    api, database, source, brokers, audit, _, process = dead_source
    cw = client(api.meta.endpoint_url)
    target = name + '-dead'
    item = mapping(api, name, source, BatchSize=1, MaximumRetryAttempts=0,
                   ProvisionedPollerConfig={'MinimumPollers': 1, 'MaximumPollers': 1},
                   MetricsConfig={'Metrics': ['ErrorCount', 'EventCount']},
                   DestinationConfig={'OnFailure': {'Destination': 'kafka://' + target}})
    uuid = item['UUID']
    admin = AdminClient({'bootstrap.servers': brokers})
    admin.delete_topics([target])[target].result(15)
    until(lambda: target not in admin.list_topics(timeout=5).topics)
    producer = Producer({'bootstrap.servers': brokers})
    producer.produce(name, partition=0, value=b'pending')
    assert producer.flush(10) == 0
    until(lambda: points(cw, uuid, 'OnFailureDestinationDeliveryErrorCount'))
    with sqlite3.connect(database) as db:
        checkpoint, discard = db.execute(
            'SELECT checkpoint,discard FROM lambda_kafka_partitions WHERE mapping=?', [uuid]).fetchone()
    assert checkpoint == 0
    request = json.loads(discard)['record']['requestContext']['requestId']
    api.update_event_source_mapping(UUID=uuid, DestinationConfig={
        'OnFailure': {'Destination': 'kafka://' + name + '-replacement'}})
    process.kill()
    process.wait(timeout=10)
    emulator()
    from test_msk_lifecycle import wait_active
    from test_iam_service_linked import client as service
    brokers = wait_active(service(api.meta.endpoint_url, 'kafka'), source)
    admin = AdminClient({'bootstrap.servers': brokers})
    admin.create_topics([NewTopic(target, num_partitions=1, replication_factor=1)])[target].result(15)
    settled(database, uuid, {0: 1})
    consumer = Consumer({'bootstrap.servers': brokers, 'group.id': name + '-reader',
                         'enable.auto.commit': False})
    try:
        consumer.assign([TopicPartition(target, 0, 0)])
        message = consumer.poll(10)
        assert message and not message.error()
        assert json.loads(message.value())['requestContext']['requestId'] == request
    finally:
        consumer.close()
    assert len(audit.read_text().splitlines()) == 1
    until(lambda: points(cw, uuid, 'OnFailureDestinationDeliveredEventCount'))
    assert not points(cw, uuid, 'DroppedEventCount')


def test_dead_topic_oversize_preserves_compressed_record(dead_source, name):
    api, database, source, brokers, audit, _, _ = dead_source
    dead = name + '-dead'
    producer = Producer({'bootstrap.servers': brokers, 'compression.type': 'gzip',
                         'message.max.bytes': 10 * 1024 * 1024})
    original = b'x' * (5 * 1024 * 1024)
    producer.produce(name, partition=0, value=original)
    producer.produce(name, partition=0, value=b'fresh')
    assert producer.flush(15) == 0
    item = mapping(api, name, source,
                   ProvisionedPollerConfig={'MinimumPollers': 1, 'MaximumPollers': 1},
                   DestinationConfig={'OnFailure': {'Destination': 'kafka://' + dead}})
    settled(database, item['UUID'], {0: 2})
    consumer = Consumer({'bootstrap.servers': brokers, 'group.id': name + '-reader',
                         'enable.auto.commit': False})
    try:
        consumer.assign([TopicPartition(dead, i, 0) for i in range(3)])
        message = consumer.poll(15)
        assert message and not message.error()
        record = json.loads(message.value())
        assert record['requestContext']['condition'] == 'MaximumPayloadSizeExceeded'
        assert record['requestContext']['approximateInvokeCount'] == 0
        assert base64.b64decode(record['payload']['records'][name + '-0'][0]['value']) == original
        assert len(audit.read_text().splitlines()) == 1
        assert json.loads(audit.read_text())['records'][name + '-0'][0]['offset'] == 1
    finally:
        consumer.close()
