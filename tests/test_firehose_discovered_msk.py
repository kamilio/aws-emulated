"""Real Kafka sources, Firehose buffers and S3 output in separate processes."""
import collections
from concurrent.futures import ThreadPoolExecutor
import os
import sqlite3
import time

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from test_discovered_logs import services, until
from test_firehose import ROLE, description, update
from test_firehose_discovered_s3 import rows, drained
from test_firehose_discovered_kinesis import buffered
from test_firehose_msk import sourced, ready, produce, queued, delivered
from test_msk_discovered_logs import start
from test_msk_iam import oauth_config
from test_msk_serverless import network, create as serverless_cluster, active as active_v2
from test_msk_tls import active, settings
from test_rds import client, error
from test_secretsmanager_discovered_writes import delayed_kms


def setup(services, serverless=False):
    broker, endpoint, kdb = start(services)
    _, _, subnets, group = network(services.endpoints['ec2'])
    kafka = client(endpoint, 'kafka')
    if serverless:
        arn = serverless_cluster(kafka, [{'SubnetIds': subnets, 'SecurityGroupIds': [group]}])
    else:
        arn = kafka.create_cluster(ClusterName='source', KafkaVersion='3.9.x', NumberOfBrokerNodes=2,
            BrokerNodeGroupInfo={'ClientSubnets': subnets, 'InstanceType': 'kafka.t3.small', 'SecurityGroups': [group]},
            ClientAuthentication={'Sasl': {'Iam': {'Enabled': True}}},
            EncryptionInfo={'EncryptionInTransit': {'ClientBroker': 'TLS'}})['ClusterArn']
    _, endpoints = active_v2(kafka, arn)
    config = oauth_config(endpoints, kdb)
    if serverless:
        admin = AdminClient(config)
        admin.create_topics([NewTopic('records', num_partitions=2, replication_factor=3)])['records'].result(timeout=20)
    else:
        kafka.create_topic(ClusterArn=arn, TopicName='records', PartitionCount=2, ReplicationFactor=2)
    target, endpoint, _ = services('s3')
    s3 = client(endpoint, 's3'); s3.create_bucket(Bucket='kafka-delivery')
    process, endpoint, database = services('firehose')
    api = client(endpoint, 'firehose')
    assert not rows(database, "SELECT 1 FROM sqlite_master WHERE name IN ('msk_clusters','s3_buckets','ec2_resources')")
    return process, broker, target, api, kafka, s3, database, kdb, arn, config


def checkpoints(database):
    return dict(rows(database, 'SELECT partition,checkpoint FROM firehose_msk_partitions'))


def committed(config, database):
    identity = rows(database, 'SELECT remote_source FROM firehose_msk_sources')[0][0]
    consumer = Consumer(dict(config, **{'group.id': 'firehose-' + identity}))
    try:
        expected = checkpoints(database)
        until(lambda: {p.partition: p.offset for p in consumer.committed(
            [TopicPartition('records', p) for p in expected], timeout=5)} == expected)
    finally: consumer.close()
    return identity


@pytest.mark.parametrize('serverless', [False, True])
def test_native_codecs_transactions_groups_and_independent_restarts(services, serverless):
    process, broker, target, api, kafka, s3, database, kdb, arn, config = setup(services, serverless)
    produce(config, b'before activation\n')
    sourced(api, arn); ready(api)
    expected = []
    for codec in ['none', 'gzip', 'snappy', 'lz4', 'zstd']:
        value = (codec + '\n').encode(); produce(config, value, **{'compression.type': codec}); expected.append(value)
    producer = Producer(dict(config, **{'transactional.id': 'independent-firehose', 'message.timeout.ms': 10000}))
    producer.init_transactions(20)
    producer.begin_transaction(); producer.produce('records', partition=1, value=b'aborted\n'); producer.flush(15); producer.abort_transaction(20)
    producer.begin_transaction(); producer.produce('records', partition=1, value=b'committed\n'); producer.commit_transaction(20)
    expected.append(b'committed\n')
    produce(config, None, partition=1); produce(config, b'', partition=1); expected.append(b'')
    until(lambda: collections.Counter(queued(database)) == collections.Counter(expected))
    identity = committed(config, database)
    del producer
    process.kill(); process.wait(timeout=15)
    process, _, _ = services('firehose')
    produce(config, b'firehose restarted\n'); expected.append(b'firehose restarted\n')
    until(lambda: collections.Counter(queued(database)) == collections.Counter(expected))
    broker.kill(); broker.wait(timeout=15)
    until(lambda: rows(database, 'SELECT last_error FROM firehose_msk_sources')[0][0])
    start(services); active_v2(kafka, arn)
    produce(config, b'kafka restarted\n'); expected.append(b'kafka restarted\n')
    if not serverless:
        kafka.update_topic(ClusterArn=arn, TopicName='records', PartitionCount=4)
        produce(config, b'new partition\n', partition=3); expected.append(b'new partition\n')
    until(lambda: collections.Counter(queued(database)) == collections.Counter(expected))
    assert committed(config, database) == identity
    with sqlite3.connect(database) as db: db.execute('UPDATE firehose_streams SET retry_at=?', [time.time()+900])
    update(api, BufferingHints={'IntervalInSeconds': 0})
    target.kill(); target.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('UPDATE firehose_streams SET retry_at=0')
    until(lambda: rows(database, 'SELECT last_error FROM firehose_streams')[0][0])
    assert collections.Counter(queued(database)) == collections.Counter(expected)
    services('s3')
    until(lambda: collections.Counter(delivered(s3).splitlines()) == collections.Counter(b''.join(expected).splitlines()))
    until(lambda: drained(database))
    error('InvalidArgumentException', api.put_record, DeliveryStreamName='events', Record={'Data': b'not DirectPut'})
    api.delete_delivery_stream(DeliveryStreamName='events'); kafka.delete_cluster(ClusterArn=arn)


@pytest.mark.parametrize('failure', ['checkpoint', 'record'])
def test_buffer_checkpoint_rollback_and_crash_recovery(services, failure):
    process, _, _, api, kafka, s3, database, _, arn, config = setup(services)
    sourced(api, arn, timestamp=0); ready(api)
    with sqlite3.connect(database) as db:
        if failure == 'checkpoint':
            db.execute("CREATE TRIGGER reject_source BEFORE UPDATE OF checkpoint ON firehose_msk_partitions WHEN NEW.checkpoint>0 BEGIN SELECT RAISE(ABORT,'checkpoint'); END")
        else:
            db.execute("CREATE TRIGGER reject_source BEFORE INSERT ON firehose_records WHEN NEW.data=x'7365636f6e64' BEGIN SELECT RAISE(ABORT,'record'); END")
    producer = Producer(dict(config, **{'linger.ms': 500}))
    producer.produce('records', partition=0, value=b'first'); producer.produce('records', partition=0, value=b'second')
    assert producer.flush(15) == 0
    until(lambda: 'Database operation failed' in (rows(database, 'SELECT last_error FROM firehose_msk_sources')[0][0] or ''))
    assert queued(database) == [] and checkpoints(database) == {0: 0, 1: 0}
    del producer; process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_source')
    services('firehose'); until(lambda: queued(database) == [b'first', b'second'])
    committed(config, database)
    update(api, BufferingHints={'IntervalInSeconds': 0}); until(lambda: delivered(s3) == b'firstsecond')
    api.delete_delivery_stream(DeliveryStreamName='events'); kafka.delete_cluster(ClusterArn=arn)


def test_timestamp_scope_missing_and_replaced_sources(services):
    _, _, _, api, kafka, _, database, _, arn, config = setup(services)
    produce(config, b'old'); time.sleep(.02); stamp = time.time(); time.sleep(.02); produce(config, b'new')
    sourced(api, arn, name='earliest', timestamp=0); ready(api, 'earliest')
    sourced(api, arn, name='timestamp', timestamp=stamp); ready(api, 'timestamp')
    until(lambda: buffered(database, 'earliest') == [b'old', b'new'] and buffered(database, 'timestamp') == [b'new'])
    for changes in [{'MSKClusterARN': arn.replace('us-east-1', 'eu-west-1')},
                    {'MSKClusterARN': arn.replace('000000000000', '111122223333')},
                    {'MSKClusterARN': arn + 'missing'}, {'TopicName': 'bad/name'},
                    {'AuthenticationConfiguration': {'RoleARN': ROLE.replace('000000000000', '111122223333'), 'Connectivity': 'PRIVATE'}}]:
        error('InvalidArgumentException', sourced, api=api, arn=arn, name='invalid', **changes)
    kafka.delete_topic(ClusterArn=arn, TopicName='records')
    kafka.create_topic(ClusterArn=arn, TopicName='records', PartitionCount=2, ReplicationFactor=2)
    produce(config, b'replaced')
    until(lambda: rows(database, "SELECT count(*) FROM firehose_msk_sources WHERE last_error LIKE '%topic was replaced%'")[0][0] == 2)
    assert b'replaced' not in queued(database)
    sourced(api, arn, name='missing', TopicName='missing-topic')
    until(lambda: rows(database, "SELECT last_error FROM firehose_msk_sources WHERE topic='missing-topic'")[0][0])
    assert 'missing-topic' not in AdminClient(config).list_topics(timeout=5).topics
    kafka.delete_cluster(ClusterArn=arn)
    until(lambda: rows(database, "SELECT count(*) FROM firehose_msk_sources WHERE last_error LIKE '%deleted or replaced%'")[0][0] == 3)
    assert b'replaced' not in queued(database)


def test_security_listener_changes_pause_and_resume_offsets(services):
    from test_msk_configuration_updates import complete
    from test_msk_security import update as security
    _, _, _, api, kafka, _, database, kdb, arn, config = setup(services)
    sourced(api, arn, timestamp=0); ready(api); produce(config, b'before')
    until(lambda: queued(database) == [b'before'])
    complete(kafka, security(kafka, arn, ClientAuthentication={'Sasl': {'Iam': {'Enabled': False}}, 'Unauthenticated': {'Enabled': True}}))
    endpoints, _ = active(kafka, arn)
    until(lambda: 'IAM listener' in (rows(database, 'SELECT last_error FROM firehose_msk_sources')[0][0] or ''))
    saved = checkpoints(database)
    produce(settings(endpoints['BootstrapBrokerStringTls'], kdb.with_suffix('.msk') / 'ca.crt'), b'disabled')
    error('InvalidArgumentException', sourced, api=api, arn=arn, name='disabled')
    assert checkpoints(database) == saved
    complete(kafka, security(kafka, arn, ClientAuthentication={'Sasl': {'Iam': {'Enabled': True}}, 'Unauthenticated': {'Enabled': False}}))
    endpoints, _ = active(kafka, arn)
    produce(oauth_config(endpoints, kdb), b'restored')
    until(lambda: queued(database) == [b'before', b'disabled', b'restored'])
    kafka.delete_cluster(ClusterArn=arn)


def test_distinct_groups_for_same_name_and_numeric_id(services, emulator, tmp_path):
    _, _, _, api, kafka, _, database, _, arn, config = setup(services)
    _, endpoint, otherdb = emulator('--service-endpoints', str(tmp_path / 'endpoints.json'), executable=os.environ['AWS_MOCK_FIREHOSE_BINARY'])
    other = client(endpoint, 'firehose')
    sourced(api, arn, timestamp=0); ready(api)
    produce(config, b'only first')
    until(lambda: queued(database) == [b'only first'])
    sourced(other, arn); ready(other)
    assert rows(database, 'SELECT delivery FROM firehose_msk_sources') == rows(otherdb, 'SELECT delivery FROM firehose_msk_sources')
    produce(config, b'both')
    until(lambda: queued(database) == [b'only first', b'both'] and queued(otherdb) == [b'both'])
    assert committed(config, database) != committed(config, otherdb)
    kafka.delete_cluster(ClusterArn=arn)


@pytest.mark.parametrize('change', ['crash', 'replace', 'update'])
def test_inflight_discovery_preserves_concurrent_stream_changes(services, tmp_path, change):
    process, _, _, api, kafka, _, database, _, arn, config = setup(services)
    sourced(api, arn, timestamp=0); ready(api)
    with sqlite3.connect(database) as db: db.execute('UPDATE firehose_msk_sources SET next_poll=?', [time.time()+900])
    produce(config, b'old stream')
    with delayed_kms(services, tmp_path, kafka.meta.endpoint_url, action='GetFirehoseSource', service='kafka') as (accepted, release):
        with sqlite3.connect(database) as db: db.execute('UPDATE firehose_msk_sources SET next_poll=0')
        assert accepted.wait(5)
        if change == 'crash':
            process.kill(); process.wait(timeout=10)
            assert queued(database) == []
        elif change == 'replace':
            api.delete_delivery_stream(DeliveryStreamName='events')
            sourced(api, arn)
            release.set(); ready(api)
            produce(config, b'new stream')
        else:
            api.tag_delivery_stream(DeliveryStreamName='events', Tags=[{'Key': 'concurrent', 'Value': 'kept'}])
            update(api, Prefix='changed/')
        release.set()
    if change == 'crash': services('firehose')
    expected = [b'new stream'] if change == 'replace' else [b'old stream']
    until(lambda: queued(database) == expected)
    if change == 'update':
        assert description(api)['Destinations'][0]['ExtendedS3DestinationDescription']['Prefix'] == 'changed/'
        assert api.list_tags_for_delivery_stream(DeliveryStreamName='events')['Tags'] == [{'Key': 'concurrent', 'Value': 'kept'}]
    kafka.delete_cluster(ClusterArn=arn)


def test_creation_rechecks_stream_identity_after_discovery(services, tmp_path):
    _, _, _, api, kafka, _, database, _, arn, config = setup(services)
    with delayed_kms(services, tmp_path, kafka.meta.endpoint_url, action='GetFirehoseSource', service='kafka') as (accepted, release):
        with ThreadPoolExecutor() as pool:
            future = pool.submit(sourced, api, arn, timestamp=0)
            try:
                assert accepted.wait(5)
                sourced(api, arn); ready(api)
                produce(config, b'winner')
            finally: release.set()
            error('ResourceInUseException', future.result, timeout=10)
    until(lambda: queued(database) == [b'winner'])
    assert len(rows(database, 'SELECT delivery FROM firehose_msk_sources')) == 1
    kafka.delete_cluster(ClusterArn=arn)


def test_persisted_remote_binding_survives_missing_discovery_and_added_local_msk(services, emulator, tmp_path):
    full = os.environ.get('AWS_MOCK_FIREHOSE_FULL_BINARY')
    if not full: pytest.skip('Set AWS_MOCK_FIREHOSE_FULL_BINARY')
    _, _, _, _, kafka, _, _, _, arn, config = setup(services)
    path = str(tmp_path / 'endpoints.json')
    process, endpoint, database = emulator('--service-endpoints', path, executable=os.environ['AWS_MOCK_FIREHOSE_BINARY'])
    api = client(endpoint, 'firehose')
    sourced(api, arn, timestamp=0); ready(api)
    produce(config, b'before'); until(lambda: queued(database) == [b'before'])
    identity = committed(config, database)
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator('--service-endpoints', str(tmp_path / 'missing.json'), executable=os.environ['AWS_MOCK_FIREHOSE_BINARY'])
    produce(config, b'pending')
    until(lambda: 'discovery is not available' in (rows(database, 'SELECT last_error FROM firehose_msk_sources')[0][0] or ''))
    assert queued(database) == [b'before']
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator('--service-endpoints', path, executable=full)
    until(lambda: queued(database) == [b'before', b'pending'])
    assert rows(database, 'SELECT count(*) FROM msk_clusters') == [(0,)]
    assert committed(config, database) == identity
    # Compiled local MSK is authoritative for new bindings, even with discovery.
    client(endpoint, 's3').create_bucket(Bucket='kafka-delivery')
    error('InvalidArgumentException', sourced, api=api, arn=arn, name='must-be-local')
    process.kill(); process.wait(timeout=10)
    emulator(executable=os.environ['AWS_MOCK_FIREHOSE_BINARY'])
    produce(config, b'restored'); until(lambda: queued(database) == [b'before', b'pending', b'restored'])
    assert committed(config, database) == identity
    kafka.delete_cluster(ClusterArn=arn)


def test_existing_combined_database_keeps_local_source_and_group(emulator, monkeypatch):
    from test_firehose_msk import setup as combined_setup
    old = os.environ.get('AWS_MOCK_FIREHOSE_LEGACY_BINARY')
    full = os.environ.get('AWS_MOCK_FIREHOSE_FULL_BINARY')
    if not old or not full: pytest.skip('Set legacy and full Firehose binaries')
    monkeypatch.setenv('AWS_MOCK_FIREHOSE_MSK_BINARY', old)
    process, endpoint, database, kafka, arn, config = combined_setup(emulator)
    api = client(endpoint, 'firehose')
    sourced(api, arn, timestamp=0); ready(api); produce(config, b'before upgrade')
    until(lambda: queued(database) == [b'before upgrade'])
    assert 'remote_source' not in {r[1] for r in rows(database, 'PRAGMA table_info(firehose_msk_sources)')}
    original = checkpoints(database)
    process.kill(); process.wait(timeout=10)
    emulator(executable=full); active(kafka, arn)
    assert rows(database, 'SELECT remote_source FROM firehose_msk_sources') == [(None,)]
    assert checkpoints(database) == original
    produce(config, b'after upgrade'); until(lambda: queued(database) == [b'before upgrade', b'after upgrade'])
    identity = rows(database, 'SELECT delivery FROM firehose_msk_sources')[0][0]
    consumer = Consumer(dict(config, **{'group.id': f'firehose-events-{identity}'}))
    try:
        until(lambda: {p.partition: p.offset for p in consumer.committed([TopicPartition('records', p) for p in original], timeout=5)} == checkpoints(database))
    finally: consumer.close()
    kafka.delete_cluster(ClusterArn=arn)


def test_remote_source_with_compiled_local_s3(services, emulator, tmp_path):
    binary = os.environ.get('AWS_MOCK_FIREHOSE_S3_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_FIREHOSE_S3_BINARY')
    _, _, _, _, kafka, remote_s3, _, _, arn, config = setup(services)
    _, endpoint, database = emulator('--service-endpoints', str(tmp_path / 'endpoints.json'), executable=binary)
    api = client(endpoint, 'firehose'); s3 = client(endpoint, 's3')
    s3.create_bucket(Bucket='kafka-delivery')
    sourced(api, arn, timestamp=0, interval=0); ready(api)
    produce(config, b'local destination\n'); until(lambda: delivered(s3) == b'local destination\n')
    until(lambda: drained(database))
    assert delivered(remote_s3) == b''
    assert not rows(database, "SELECT 1 FROM sqlite_master WHERE name='msk_clusters'")
    kafka.delete_cluster(ClusterArn=arn)
