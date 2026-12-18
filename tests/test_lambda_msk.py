import base64
import json
import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from test_lambda_runtime import client, create
from test_lambda_async import sqs_client
from test_lambda_sqs import runtime, receive
from test_msk_lifecycle import create_cluster, wait_active

SOURCE = '''import boto3,json,os
sqs=boto3.client('sqs')
def handler(event,context):
 sqs.send_message(QueueUrl=os.environ['AUDIT'],MessageBody=json.dumps(event))
 if os.getenv('MODE')=='fail': raise ValueError('retry Kafka batch')
 return {}
'''


def setup(emulator, name, mode='success', partitions=2):
    process, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_LAMBDA_MSK_BINARY'))
    kafka, source = create_cluster(endpoint); brokers = wait_active(kafka, source)
    admin = AdminClient({'bootstrap.servers': brokers})
    admin.create_topics([NewTopic(name, num_partitions=partitions, replication_factor=1)])[name].result(timeout=15)
    api = client(endpoint); sqs = sqs_client(endpoint)
    audit = sqs.create_queue(QueueName=name+'-audit')['QueueUrl']
    create(api, name, SOURCE, Environment={'Variables': {'AUDIT': audit, 'MODE': mode}})
    return process, endpoint, database, kafka, source, brokers, api, sqs, audit


def settled(database, mapping, partitions, timeout=40):
    deadline = time.monotonic()+timeout
    while time.monotonic() < deadline:
        with sqlite3.connect(database) as db:
            actual = dict(db.execute('SELECT partition,checkpoint FROM lambda_kafka_partitions WHERE mapping=?', [mapping]))
            pending = db.execute("SELECT count(*) FROM lambda_kafka_partitions WHERE mapping=? AND pending<>'{}'", [mapping]).fetchone()[0]
        if all(actual.get(p) is not None and actual[p] >= offset for p, offset in partitions.items()) and pending == 0: return
        time.sleep(.05)
    raise AssertionError((actual, pending, database.with_name('server.log').read_text()))


def test_compressed_native_records_duplicate_headers_tombstones_offsets_and_restart(emulator, name, runtime):
    process, endpoint, database, kafka, source, brokers, api, sqs, audit = setup(emulator, name)
    expected = {}
    for index, compression in enumerate(['none', 'gzip', 'snappy', 'lz4', 'zstd']):
        producer = Producer({'bootstrap.servers': brokers, 'compression.type': compression})
        value = f'{compression}: λ'.encode() if index != 4 else None
        partition = index % 2
        def delivered(error, message):
            assert error is None, error
            expected[(message.partition(), message.offset())] = value
        producer.produce(name, partition=partition, key=b'\x00\xffkey', value=value,
            headers=[('duplicate', b'first'), ('duplicate', b'second'), ('empty', b''), ('null', None)], on_delivery=delivered)
        assert producer.flush(10) == 0
    mapping = api.create_event_source_mapping(FunctionName=name, EventSourceArn=source, Topics=[name],
        StartingPosition='TRIM_HORIZON', BatchSize=100, MaximumBatchingWindowInSeconds=0,
        AmazonManagedKafkaEventSourceConfig={'ConsumerGroupId': name})
    actual = {}
    while len(actual) < len(expected):
        event = receive(sqs, audit)
        assert event['eventSource'] == 'aws:kafka' and event['eventSourceArn'] == source
        assert event['bootstrapServers'] == brokers
        for key, records in event['records'].items():
            for record in records:
                assert key == f"{name}-{record['partition']}" and record['topic'] == name
                assert base64.b64decode(record['key']) == b'\x00\xffkey'
                assert record['timestampType'] == 'CREATE_TIME' and record['timestamp'] > 0
                assert record['headers'] == [{'duplicate': list(b'first')}, {'duplicate': list(b'second')}, {'empty': []}, {'null': None}]
                actual[(record['partition'], record['offset'])] = base64.b64decode(record['value']) if record['value'] is not None else None
    assert actual == expected
    offsets = {p: max(offset for partition, offset in expected if partition == p)+1 for p in range(2)}
    settled(database, mapping['UUID'], offsets)
    consumer = Consumer({'bootstrap.servers': brokers, 'group.id': name, 'enable.auto.commit': False})
    try: assert {v.partition: v.offset for v in consumer.committed([TopicPartition(name, p) for p in range(2)], timeout=10)} == offsets
    finally: consumer.close()
    process.kill(); process.wait(timeout=15); emulator(executable=os.environ.get('AWS_MOCK_LAMBDA_MSK_BINARY'))
    assert wait_active(kafka, source) == brokers
    assert sqs.receive_message(QueueUrl=audit, WaitTimeSeconds=2).get('Messages', []) == []
    producer = Producer({'bootstrap.servers': brokers}); producer.produce(name, partition=0, value=b'after restart'); assert producer.flush(10) == 0
    event = receive(sqs, audit)
    records = [r for batch in event['records'].values() for r in batch]
    assert len(records) == 1 and base64.b64decode(records[0]['value']) == b'after restart'
    offsets[0] += 1; settled(database, mapping['UUID'], offsets)
    api.delete_event_source_mapping(UUID=mapping['UUID']); api.delete_function(FunctionName=name); kafka.delete_cluster(ClusterArn=source)


def values(event):
    return [base64.b64decode(record['value']) if record['value'] is not None else None
            for batch in event['records'].values() for record in batch]


def mapping(api, name, source, **options):
    return api.create_event_source_mapping(FunctionName=name, EventSourceArn=source, Topics=[name],
        **({'StartingPosition': 'TRIM_HORIZON', 'MaximumBatchingWindowInSeconds': 0} | options))


def test_read_committed_transactions_and_existing_group_offsets(emulator, name, runtime):
    _, endpoint, database, kafka, source, brokers, api, sqs, audit = setup(emulator, name, partitions=1)
    producer = Producer({'bootstrap.servers': brokers, 'transactional.id': name})
    producer.init_transactions(20)
    producer.begin_transaction()
    producer.produce(name, partition=0, value=b'already consumed')
    producer.commit_transaction(20)
    consumer = Consumer({'bootstrap.servers': brokers, 'group.id': name, 'enable.auto.commit': False})
    try: consumer.commit(offsets=[TopicPartition(name, 0, 2)], asynchronous=False)
    finally: consumer.close()
    producer.begin_transaction()
    producer.produce(name, partition=0, value=b'aborted')
    producer.flush(10); producer.abort_transaction(20)
    producer.begin_transaction()
    producer.produce(name, partition=0, value=b'committed')
    producer.commit_transaction(20)
    producer.begin_transaction()
    producer.produce(name, partition=0, value=b'open transaction'); producer.flush(10)
    item = mapping(api, name, source, AmazonManagedKafkaEventSourceConfig={'ConsumerGroupId': name}, BatchSize=1)
    assert values(receive(sqs, audit)) == [b'committed']
    settled(database, item['UUID'], {0: 6})
    assert sqs.receive_message(QueueUrl=audit, WaitTimeSeconds=2).get('Messages', []) == []
    producer.commit_transaction(20)
    assert values(receive(sqs, audit)) == [b'open transaction']
    settled(database, item['UUID'], {0: 8})
    producer.begin_transaction(); producer.produce(name, partition=0, value=b'aborted later')
    producer.flush(10); producer.abort_transaction(20)
    producer.begin_transaction(); producer.produce(name, partition=0, value=b'committed later')
    producer.commit_transaction(20)
    assert values(receive(sqs, audit)) == [b'committed later']
    settled(database, item['UUID'], {0: 12})
    assert sqs.receive_message(QueueUrl=audit, WaitTimeSeconds=1).get('Messages', []) == []
    api.delete_event_source_mapping(UUID=item['UUID']); api.delete_function(FunctionName=name); kafka.delete_cluster(ClusterArn=source)


def test_completed_batch_survives_checkpoint_failure_and_restart(emulator, name, runtime):
    process, endpoint, database, kafka, source, brokers, api, sqs, audit = setup(emulator, name, partitions=1)
    producer = Producer({'bootstrap.servers': brokers}); producer.produce(name, partition=0, value=b'only once'); assert producer.flush(10) == 0
    item = mapping(api, name, source, Enabled=False)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER block_checkpoint BEFORE UPDATE OF checkpoint ON lambda_kafka_partitions WHEN NEW.checkpoint>0 BEGIN SELECT RAISE(ABORT,'checkpoint failure'); END")
    api.update_event_source_mapping(UUID=item['UUID'], Enabled=True)
    assert values(receive(sqs, audit)) == [b'only once']
    deadline = time.monotonic()+15
    while time.monotonic() < deadline:
        with sqlite3.connect(database) as db:
            saved = db.execute('SELECT checkpoint,pending FROM lambda_kafka_partitions WHERE mapping=?', [item['UUID']]).fetchone()
        if saved and json.loads(saved[1]).get('completed'): break
        time.sleep(.05)
    assert saved[0] == 0 and json.loads(saved[1])['completed']
    consumer = Consumer({'bootstrap.servers': brokers, 'group.id': item['AmazonManagedKafkaEventSourceConfig']['ConsumerGroupId'], 'enable.auto.commit': False})
    try:
        deadline = time.monotonic()+15
        while time.monotonic() < deadline:
            committed = consumer.committed([TopicPartition(name, 0)], timeout=10)[0].offset
            if committed == 1: break
            time.sleep(.05)
        assert committed == 1
    finally: consumer.close()
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER block_checkpoint')
    emulator(executable=os.environ.get('AWS_MOCK_LAMBDA_MSK_BINARY')); wait_active(kafka, source)
    settled(database, item['UUID'], {0: 1})
    assert sqs.receive_message(QueueUrl=audit, WaitTimeSeconds=2).get('Messages', []) == []
    api.delete_event_source_mapping(UUID=item['UUID']); api.delete_function(FunctionName=name); kafka.delete_cluster(ClusterArn=source)


def test_configuration_validation_tags_pagination_isolation_and_rollback(emulator, name):
    import boto3
    import requests
    process, endpoint, database, kafka, source, brokers, api, sqs, audit = setup(emulator, name)
    item = mapping(api, name, source, Enabled=False, Tags={'team': 'local'})
    uuid = item['UUID']
    assert item['BatchSize'] == 100 and item['State'] == 'Disabled'
    assert item['AmazonManagedKafkaEventSourceConfig'] == {'ConsumerGroupId': uuid}
    assert api.list_tags(Resource=item['EventSourceMappingArn'])['Tags'] == {'team': 'local'}
    api.tag_resource(Resource=item['EventSourceMappingArn'], Tags={'stage': 'dev'})
    api.untag_resource(Resource=item['EventSourceMappingArn'], TagKeys=['team'])
    assert api.list_tags(Resource=item['EventSourceMappingArn'])['Tags'] == {'stage': 'dev'}
    with pytest.raises(ClientError, match='ResourceConflictException'): mapping(api, name, source, Enabled=False)
    with pytest.raises(ClientError, match='ResourceConflictException'):
        api.create_event_source_mapping(FunctionName=name, EventSourceArn=source, Topics=[name+'-other'], Enabled=False,
            AmazonManagedKafkaEventSourceConfig={'ConsumerGroupId': uuid})
    other = api.create_event_source_mapping(FunctionName=name, EventSourceArn=source, Topics=[name+'-other'], Enabled=False)
    pages = api.get_paginator('list_event_source_mappings').paginate(FunctionName=name, PaginationConfig={'PageSize': 1})
    assert {v['UUID'] for page in pages for v in page['EventSourceMappings']} == {uuid, other['UUID']}
    for options in [dict(BatchSize=10001), dict(MaximumBatchingWindowInSeconds=301),
                    dict(AmazonManagedKafkaEventSourceConfig={'ConsumerGroupId': 'changed'}),
                    dict(MaximumRetryAttempts=1), dict(FunctionResponseTypes=['ReportBatchItemFailures']),
                    dict(FilterCriteria={'Filters':[{'Pattern':'{'}]})]:
        with pytest.raises(ClientError): api.update_event_source_mapping(UUID=uuid, **options)
    assert api.get_event_source_mapping(UUID=uuid)['BatchSize'] == 100
    for options in [dict(StartingPosition=1), dict(StartingPosition=None), dict(Topics=[]),
                    dict(Topics=['a','b']), dict(Topics=['..']), dict(BatchSize=0),
                    dict(StartingPosition='AT_TIMESTAMP'), dict(StartingPositionTimestamp=time.time()),
                    dict(AmazonManagedKafkaEventSourceConfig={'ConsumerGroupId':''})]:
        response = requests.post(endpoint+'/2015-03-31/event-source-mappings', json={
            'FunctionName': name, 'EventSourceArn': source, 'Topics':[name+'-bad'], 'Enabled':False, **options}, timeout=5)
        assert response.status_code == 400, (options, response.text)
    for region, account in [('us-west-2','test'), ('us-east-1','111111111111')]:
        isolated = boto3.client('lambda', endpoint_url=endpoint, region_name=region, aws_access_key_id=account, aws_secret_access_key='test')
        with pytest.raises(ClientError, match='ResourceNotFoundException'): isolated.get_event_source_mapping(UUID=uuid)
        with pytest.raises(ClientError): isolated.create_event_source_mapping(FunctionName=name, EventSourceArn=source, Topics=[name])
    updated = api.update_event_source_mapping(UUID=uuid, BatchSize=4, MaximumBatchingWindowInSeconds=2)
    assert updated['BatchSize'] == 4 and updated['MaximumBatchingWindowInSeconds'] == 2
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT window FROM lambda_kafka_sources WHERE mapping=?', [uuid]).fetchone()[0] == 2
        assert db.execute('SELECT window FROM lambda_kafka_sources WHERE mapping=?', [other['UUID']]).fetchone()[0] == .5
    api.delete_event_source_mapping(UUID=uuid); api.delete_event_source_mapping(UUID=other['UUID'])
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM lambda_kafka_sources').fetchone()[0] == 0
    api.delete_function(FunctionName=name); kafka.delete_cluster(ClusterArn=source)


def test_previous_mapping_constraint_migrates_without_losing_checkpoints(emulator, name):
    process, endpoint, database, kafka, source, brokers, api, sqs, audit = setup(emulator, name)
    item = mapping(api, name, source, Enabled=False)
    process.terminate(); process.wait(timeout=20)
    with sqlite3.connect(database) as db:
        db.execute("INSERT INTO lambda_kafka_partitions(mapping,partition,checkpoint,pending) VALUES(?,0,42,?)", [item['UUID'], json.dumps({'records': [], 'next': 43, 'completed': True})])
        schema = db.execute("SELECT sql FROM sqlite_master WHERE name='lambda_mappings'").fetchone()[0]
        db.execute(schema.replace('lambda_mappings', 'lambda_mappings_old', 1).removesuffix(')')+', UNIQUE(account,region,source,name,version))')
        db.execute('INSERT INTO lambda_mappings_old SELECT * FROM lambda_mappings')
        db.execute('DROP TABLE lambda_mappings')
        db.execute('ALTER TABLE lambda_mappings_old RENAME TO lambda_mappings')
    emulator(executable=os.environ.get('AWS_MOCK_LAMBDA_MSK_BINARY')); wait_active(kafka, source)
    assert api.get_event_source_mapping(UUID=item['UUID'])['State'] == 'Disabled'
    with sqlite3.connect(database) as db:
        assert db.execute('PRAGMA foreign_key_check').fetchall() == []
        assert db.execute('SELECT checkpoint FROM lambda_kafka_partitions').fetchone()[0] == 42
        assert json.loads(db.execute('SELECT pending FROM lambda_kafka_partitions').fetchone()[0])['next'] == 43
    other = api.create_event_source_mapping(FunctionName=name, EventSourceArn=source, Topics=[name+'-other'], Enabled=False)
    api.delete_event_source_mapping(UUID=item['UUID']); api.delete_event_source_mapping(UUID=other['UUID'])
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM lambda_kafka_partitions').fetchone()[0] == 0
    api.delete_function(FunctionName=name); kafka.delete_cluster(ClusterArn=source)


def wait_result(api, uuid, text):
    deadline = time.monotonic()+20
    while time.monotonic() < deadline:
        result = api.get_event_source_mapping(UUID=uuid)['LastProcessingResult']
        if text in result: return
        time.sleep(.05)
    raise AssertionError(result)


def test_retry_keeps_selected_records_through_filter_change_disable_and_restart(emulator, name, runtime):
    process, endpoint, database, kafka, source, brokers, api, sqs, audit = setup(emulator, name, mode='fail', partitions=1)
    producer = Producer({'bootstrap.servers': brokers})
    for value in [b'{"action":"keep"}', b'{"action":"skip"}', b'not json', None]:
        producer.produce(name, partition=0, value=value)
    assert producer.flush(10) == 0
    item = mapping(api, name, source, FilterCriteria={'Filters':[{'Pattern':json.dumps({'value':{'action':['keep']}})}]})
    assert values(receive(sqs, audit)) == [b'{"action":"keep"}']
    wait_result(api, item['UUID'], 'will retry')
    api.update_event_source_mapping(UUID=item['UUID'], Enabled=False,
        FilterCriteria={'Filters':[{'Pattern':json.dumps({'value':{'action':['skip']}})}]})
    process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_LAMBDA_MSK_BINARY')); wait_active(kafka, source)
    assert sqs.receive_message(QueueUrl=audit, WaitTimeSeconds=1).get('Messages', []) == []
    api.update_function_configuration(FunctionName=name, Environment={'Variables':{'AUDIT':audit}})
    producer = Producer({'bootstrap.servers':brokers})
    for value in [b'{"action":"keep"}', b'{"action":"skip"}']: producer.produce(name, partition=0, value=value)
    assert producer.flush(10) == 0
    api.update_event_source_mapping(UUID=item['UUID'], Enabled=True)
    assert values(receive(sqs, audit)) == [b'{"action":"keep"}']
    assert values(receive(sqs, audit)) == [b'{"action":"skip"}']
    settled(database, item['UUID'], {0:6})
    assert sqs.receive_message(QueueUrl=audit, WaitTimeSeconds=1).get('Messages', []) == []
    api.delete_event_source_mapping(UUID=item['UUID']); api.delete_function(FunctionName=name); kafka.delete_cluster(ClusterArn=source)


def test_pending_write_failure_never_invokes_or_commits_records(emulator, name, runtime):
    _, endpoint, database, kafka, source, brokers, api, sqs, audit = setup(emulator, name, partitions=1)
    producer = Producer({'bootstrap.servers': brokers}); producer.produce(name, partition=0, value=b'wait for durable batch'); assert producer.flush(10) == 0
    item = mapping(api, name, source, Enabled=False)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER block_pending BEFORE UPDATE OF pending ON lambda_kafka_partitions BEGIN SELECT RAISE(ABORT,'pending failure'); END")
    api.update_event_source_mapping(UUID=item['UUID'], Enabled=True)
    wait_result(api, item['UUID'], 'Database operation failed')
    assert sqs.receive_message(QueueUrl=audit, WaitTimeSeconds=1).get('Messages', []) == []
    consumer = Consumer({'bootstrap.servers':brokers, 'group.id':item['UUID'], 'enable.auto.commit':False})
    try: assert consumer.committed([TopicPartition(name, 0)], timeout=10)[0].offset < 0
    finally: consumer.close()
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT checkpoint,pending FROM lambda_kafka_partitions').fetchone() == (0, '{}')
        db.execute('DROP TRIGGER block_pending')
    assert values(receive(sqs, audit)) == [b'wait for durable batch']
    settled(database, item['UUID'], {0:1})
    api.delete_event_source_mapping(UUID=item['UUID']); api.delete_function(FunctionName=name); kafka.delete_cluster(ClusterArn=source)


@pytest.mark.parametrize('position', ['LATEST', 'AT_TIMESTAMP'])
def test_starting_positions_new_partition_and_topic_replacement(emulator, name, runtime, position):
    from datetime import datetime, timezone
    from confluent_kafka.admin import NewPartitions
    _, endpoint, database, kafka, source, brokers, api, sqs, audit = setup(emulator, name, partitions=1)
    producer = Producer({'bootstrap.servers':brokers})
    stamp = int(time.time()*1000)-1000
    producer.produce(name, partition=0, value=b'older', timestamp=stamp-1000)
    producer.produce(name, partition=0, value=b'at timestamp', timestamp=stamp)
    assert producer.flush(10) == 0
    options = {'StartingPosition':position}
    if position == 'AT_TIMESTAMP': options['StartingPositionTimestamp'] = datetime.fromtimestamp(stamp/1000, timezone.utc)
    item = mapping(api, name, source, **options)
    if position == 'AT_TIMESTAMP': assert values(receive(sqs, audit)) == [b'at timestamp']
    settled(database, item['UUID'], {0:2})
    producer.produce(name, partition=0, value=b'new'); assert producer.flush(10) == 0
    assert values(receive(sqs, audit)) == [b'new']; settled(database, item['UUID'], {0:3})
    admin = AdminClient({'bootstrap.servers':brokers})
    admin.create_partitions([NewPartitions(name, 2)])[name].result(15)
    settled(database, item['UUID'], {0:3, 1:0})
    producer = Producer({'bootstrap.servers':brokers})
    producer.produce(name, partition=1, value=b'new partition'); assert producer.flush(10) == 0
    assert values(receive(sqs, audit)) == [b'new partition']; settled(database, item['UUID'], {0:3, 1:1})
    api.update_event_source_mapping(UUID=item['UUID'], Enabled=False)
    admin.delete_topics([name])[name].result(15)
    deadline = time.monotonic()+15
    while time.monotonic()<deadline:
        metadata = admin.list_topics(timeout=5)
        if name not in metadata.topics: break
        time.sleep(.05)
    assert name not in metadata.topics
    admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)])[name].result(15)
    producer = Producer({'bootstrap.servers':brokers}); producer.produce(name, value=b'replacement topic'); assert producer.flush(10) == 0
    api.update_event_source_mapping(UUID=item['UUID'], Enabled=True)
    wait_result(api, item['UUID'], 'topic was replaced')
    assert sqs.receive_message(QueueUrl=audit, WaitTimeSeconds=1).get('Messages', []) == []
    api.delete_event_source_mapping(UUID=item['UUID']); api.delete_function(FunctionName=name); kafka.delete_cluster(ClusterArn=source)


def test_independent_build_and_restoring_msk_module(emulator, name, runtime):
    from test_lambda_runtime import invoke
    binary = os.environ.get('AWS_MOCK_LAMBDA_MSK_ONLY_BINARY')
    other = os.environ.get('AWS_MOCK_LAMBDA_NO_MSK_BINARY')
    if not binary or not other: pytest.skip('Set AWS_MOCK_LAMBDA_MSK_ONLY_BINARY and AWS_MOCK_LAMBDA_NO_MSK_BINARY')
    code = '''history=[]
def handler(event,context):
 if 'records' in event: history.append(event)
 return {'history':history}
'''
    process, endpoint, database = emulator(executable=binary)
    kafka, source = create_cluster(endpoint); brokers = wait_active(kafka, source)
    admin = AdminClient({'bootstrap.servers':brokers})
    admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)])[name].result(15)
    api = client(endpoint); create(api, name, code)
    item = mapping(api, name, source)
    producer = Producer({'bootstrap.servers':brokers}); producer.produce(name, value=b'independent'); assert producer.flush(10) == 0
    settled(database, item['UUID'], {0:1})
    assert [values(event) for event in invoke(api, name)[1]['history']] == [[b'independent']]
    with sqlite3.connect(database) as db:
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert not tables & {'queues', 'kinesis_streams', 'dynamodb_tables', 's3_buckets'}
    api.update_event_source_mapping(UUID=item['UUID'], Enabled=False)
    producer.produce(name, value=b'after restoration'); assert producer.flush(10) == 0
    process.terminate(); process.wait(timeout=20)
    # Upgrade the pre-discovery schema while its locally owned source module is absent.
    with sqlite3.connect(database) as db:
        db.execute('ALTER TABLE lambda_kafka_sources DROP COLUMN remote_source')
        db.execute('ALTER TABLE lambda_kafka_sources DROP COLUMN remote_secret')
        db.execute('ALTER TABLE lambda_kafka_sources DROP COLUMN remote_destination')
        db.execute('ALTER TABLE lambda_kafka_partitions DROP COLUMN discard')
    publication=database.with_name('endpoints.json')
    publication.write_text(json.dumps({'services':{'kafka':endpoint}}))
    process, _, _ = emulator('--service-endpoints',str(publication),executable=other)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT checkpoint FROM lambda_kafka_partitions').fetchone()[0] == 1
        assert db.execute('SELECT remote_source,remote_secret,remote_destination FROM lambda_kafka_sources').fetchone() == (0,0,0)
        assert db.execute('SELECT discard FROM lambda_kafka_partitions').fetchone() == (None,)
        assert db.execute('PRAGMA foreign_key_check').fetchall() == []
    with pytest.raises(ClientError,match='Locally bound MSK'):
        api.update_event_source_mapping(UUID=item['UUID'],Enabled=True)
    process.terminate(); process.wait(timeout=20)
    emulator(executable=binary); wait_active(kafka, source)
    api.update_event_source_mapping(UUID=item['UUID'], Enabled=True)
    settled(database, item['UUID'], {0:2})
    assert [values(event) for event in invoke(api, name)[1]['history']] == [[b'after restoration']]
    api.delete_event_source_mapping(UUID=item['UUID']); api.delete_function(FunctionName=name); kafka.delete_cluster(ClusterArn=source)
