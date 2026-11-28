import os
import time
import uuid

import pytest
import requests
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, AlterConfigOpType, ConfigEntry, ConfigResource, ResourceType, NewTopic

from test_msk_configuration_updates import broker_state, complete, update
from test_msk_tls import active, cluster, settings


PROPERTIES = b'''auto.create.topics.enable=true
default.replication.factor=1
log.cleanup.policy=compact
log.segment.bytes=1048576
log.cleaner.delete.retention.ms=1000
log.cleaner.min.cleanable.ratio=0.01
'''


def topic_config(admin, topic):
    resource = ConfigResource(ResourceType.TOPIC, topic)
    return {key: value.value for key, value in admin.describe_configs([resource])[resource].result(15).items()}


def records(consumer, topic):
    consumer.assign([TopicPartition(topic, 0, 0)])
    found = []
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        message = consumer.poll(1)
        if message is None:
            continue
        if message.error():
            assert message.error().code() == KafkaError._PARTITION_EOF, message.error()
            return found
        found.append((message.key(), message.value()))
    raise AssertionError('Did not reach the Kafka partition end')


def test_broker_compaction_defaults_clean_real_records_and_survive_restart(emulator):
    binary = os.environ.get('AWS_MOCK_MSK_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api, arn, *_ = cluster(endpoint)
    endpoints, _ = active(api, arn)
    original_brokers = broker_state(database)
    configuration = api.create_configuration(Name='compaction', ServerProperties=PROPERTIES)['Arn']
    complete(api, update(api, arn, configuration, 1))
    config = settings(endpoints['BootstrapBrokerStringTls'], database.with_suffix('.msk') / 'ca.crt')
    admin = AdminClient(config)
    topic = 'compacted'
    admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=2)])[topic].result(20)
    values = topic_config(admin, topic)
    assert values['cleanup.policy'] == 'compact'
    assert values['segment.bytes'] == '1048576'
    assert values['delete.retention.ms'] == '1000'
    assert float(values['min.cleanable.dirty.ratio']) == .01
    assert broker_state(database) == original_brokers

    producer = Producer(dict(config, **{'acks': 'all', 'batch.num.messages': 1, 'message.timeout.ms': 15000}))
    errors = []
    for i in range(24):
        producer.produce(topic, partition=0, key=b'key', value=str(i).encode() + b'x' * 131072,
                         on_delivery=lambda error, _: errors.append(error) if error else None)
    producer.produce(topic, partition=0, key=b'key', value=b'latest',
                     on_delivery=lambda error, _: errors.append(error) if error else None)
    producer.produce(topic, partition=0, key=b'removed', value=b'obsolete',
                     on_delivery=lambda error, _: errors.append(error) if error else None)
    producer.produce(topic, partition=0, key=b'removed', value=None,
                     on_delivery=lambda error, _: errors.append(error) if error else None)
    for i in range(24):
        producer.produce(topic, partition=0, key=b'roll', value=b'roll' + b'x' * 131072,
                         on_delivery=lambda error, _: errors.append(error) if error else None)
    assert producer.flush(30) == 0 and not errors
    del producer, admin
    for restart in [False, True]:
        if restart:
            process.kill(); process.wait(timeout=15); emulator(executable=binary)
            assert active(api, arn)[0]['BootstrapBrokerStringTls'] == endpoints['BootstrapBrokerStringTls']
            admin = AdminClient(config)
            assert topic_config(admin, topic)['cleanup.policy'] == 'compact'
            del admin
        producer = Producer(dict(config, **{'acks': 'all', 'batch.num.messages': 1, 'message.timeout.ms': 15000}))
        consumer = Consumer(dict(config, **{'group.id': uuid.uuid4().hex, 'enable.auto.commit': False, 'enable.partition.eof': True}))
        try:
            deadline = time.monotonic() + 90
            while True:
                compacted = records(consumer, topic)
                values = [value for key, value in compacted if key == b'key']
                removed = [value for key, value in compacted if key == b'removed']
                assert values and values[-1] == b'latest'
                assert not removed or removed[-1] is None, 'Deleted key was resurrected'
                if values == [b'latest'] and not removed:
                    break
                assert time.monotonic() < deadline, f'Compaction retained {len(compacted)} records (restart={restart})'
                # Each replica compacts independently. A different leader after
                # restart can still expose old records followed by a tombstone.
                # Keep rolling dirty segments to make later cleanup passes eligible.
                for _ in range(8):
                    producer.produce(topic, partition=0, key=b'roll', value=b'x' * 131072,
                                     on_delivery=lambda error, _: errors.append(error) if error else None)
                assert producer.flush(15) == 0 and not errors
                time.sleep(2)
        finally:
            consumer.close()
        del producer
    api.delete_cluster(ClusterArn=arn)
    api.delete_configuration(Arn=configuration)


def test_live_compaction_defaults_preserve_topic_overrides_and_reset_when_omitted(emulator):
    binary = os.environ.get('AWS_MOCK_MSK_BINARY')
    _, endpoint, database = emulator(executable=binary)
    api, arn, *_ = cluster(endpoint)
    endpoints, _ = active(api, arn)
    brokers, pids = broker_state(database)
    config = settings(endpoints['BootstrapBrokerStringTls'], database.with_suffix('.msk') / 'ca.crt')
    admin = AdminClient(config)
    topics = [NewTopic('inherited', num_partitions=1, replication_factor=2),
              NewTopic('override', num_partitions=1, replication_factor=2, config={
                  'cleanup.policy': 'delete', 'segment.bytes': '2097152',
                  'delete.retention.ms': '60000', 'min.cleanable.dirty.ratio': '0.5'})]
    for future in admin.create_topics(topics).values():
        future.result(20)
    keys = ['cleanup.policy', 'segment.bytes', 'delete.retention.ms', 'min.cleanable.dirty.ratio']
    original = {key: topic_config(admin, 'inherited')[key] for key in keys}
    override = {key: topic_config(admin, 'override')[key] for key in keys}
    native_keys = ['log_cleanup_policy', 'log_segment_size', 'compacted_log_segment_size',
                   'log_segment_size_min', 'tombstone_retention_ms', 'min_cleanable_dirty_ratio']

    def native():
        values = requests.get(f'http://127.0.0.1:{brokers[0]["admin"]}/v1/cluster_config?include_defaults=true', timeout=5).json()
        return {key: values[key] for key in native_keys}

    native_original = native()
    configuration = api.create_configuration(Name='live-cleanup', ServerProperties=PROPERTIES)['Arn']
    complete(api, update(api, arn, configuration, 1))
    values = topic_config(admin, 'inherited')
    assert {key: values[key] for key in keys} == {
        'cleanup.policy': 'compact', 'segment.bytes': '1048576',
        'delete.retention.ms': '1000', 'min.cleanable.dirty.ratio': '0.01'}
    assert {key: topic_config(admin, 'override')[key] for key in keys} == override
    api.update_configuration(Arn=configuration, ServerProperties=b'log.cleanup.policy=delete, compact\nlog.segment.bytes=1048576\nlog.cleaner.delete.retention.ms=1\nlog.cleaner.min.cleanable.ratio=0\n')
    complete(api, update(api, arn, configuration, 2))
    values = topic_config(admin, 'inherited')
    assert set(values['cleanup.policy'].split(',')) == {'compact', 'delete'}
    assert values['segment.bytes'] == '1048576' and values['delete.retention.ms'] == '1'
    assert float(values['min.cleanable.dirty.ratio']) == 0
    assert broker_state(database)[1] == pids
    api.update_configuration(Arn=configuration, ServerProperties=b'log.segment.bytes=2147483647\nlog.cleaner.delete.retention.ms=9223372036854\nlog.cleaner.min.cleanable.ratio=1\n')
    complete(api, update(api, arn, configuration, 3))
    values = topic_config(admin, 'inherited')
    assert values['segment.bytes'] == '2147483647' and values['delete.retention.ms'] == '9223372036854'
    assert float(values['min.cleanable.dirty.ratio']) == 1
    api.update_configuration(Arn=configuration, ServerProperties=b'# reset all compaction defaults\n')
    complete(api, update(api, arn, configuration, 4))
    assert {key: topic_config(admin, 'inherited')[key] for key in keys} == original
    assert {key: topic_config(admin, 'override')[key] for key in keys} == override
    assert native() == native_original
    assert broker_state(database)[1] == pids
    api.delete_cluster(ClusterArn=arn)
    api.delete_configuration(Arn=configuration)


def test_invalid_compaction_defaults_leave_operation_history_and_native_settings_unchanged(emulator):
    binary = os.environ.get('AWS_MOCK_MSK_BINARY')
    _, endpoint, database = emulator(executable=binary)
    api, arn, *_ = cluster(endpoint)
    endpoints, before = active(api, arn)
    saved_brokers = broker_state(database)
    invalid = [b'log.cleanup.policy=', b'log.cleanup.policy=compact,', b'log.cleanup.policy=none',
               b'log.cleanup.policy=COMPACT', b'log.segment.bytes=13', b'log.segment.bytes=2147483648',
               b'log.cleaner.delete.retention.ms=-1', b'log.cleaner.delete.retention.ms=9223372036854775808',
               b'log.cleaner.min.cleanable.ratio=-0.1', b'log.cleaner.min.cleanable.ratio=1.01',
               b'log.cleaner.min.cleanable.ratio=NaN', b'log.cleaner.min.cleanable.ratio=inf']
    unsupported = [b'log.segment.bytes=14', b'log.segment.bytes=1048575',
                   b'log.cleaner.delete.retention.ms=0',
                   b'log.cleaner.delete.retention.ms=9223372036855']
    brokers, _ = saved_brokers
    native_url = f'http://127.0.0.1:{brokers[0]["admin"]}/v1/cluster_config?include_defaults=true'
    native_before = requests.get(native_url, timeout=5).json()
    for i, properties in enumerate(invalid + unsupported):
        configuration = api.create_configuration(Name=f'invalid-cleanup-{i}', ServerProperties=properties)['Arn']
        with pytest.raises(ClientError) as caught:
            update(api, arn, configuration, 1)
        assert caught.value.response['Error']['Code'] == ('BadRequestException' if properties in invalid else 'NotImplemented')
        assert api.describe_cluster(ClusterArn=arn)['ClusterInfo'] == before
        assert api.list_cluster_operations(ClusterArn=arn)['ClusterOperationInfoList'] == []
        assert broker_state(database) == saved_brokers
        assert requests.get(native_url, timeout=5).json() == native_before
        api.delete_configuration(Arn=configuration)
    api.delete_cluster(ClusterArn=arn)


def test_legacy_disabled_tombstone_retention_survives_restart_until_explicit_reset(emulator):
    binary = os.environ.get('AWS_MOCK_MSK_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api, arn, *_ = cluster(endpoint)
    endpoints, _ = active(api, arn)
    brokers, _ = broker_state(database)
    # Reproduce the native default used by older builds before creating a topic.
    native = f'http://127.0.0.1:{brokers[0]["admin"]}/v1/cluster_config'
    response = requests.put(native, json={'upsert': {'tombstone_retention_ms': None}, 'remove': []}, timeout=5)
    response.raise_for_status()
    version = response.json()['config_version']
    deadline = time.monotonic() + 15
    while True:
        response = requests.get(native + '/status', timeout=5)
        response.raise_for_status()
        nodes = response.json()
        if len(nodes) == len(brokers) and all(node['config_version'] >= version for node in nodes):
            break
        assert time.monotonic() < deadline, nodes
        time.sleep(.05)
    config = settings(endpoints['BootstrapBrokerStringTls'], database.with_suffix('.msk') / 'ca.crt')
    admin = AdminClient(config)
    admin.create_topics([NewTopic('legacy', num_partitions=1, replication_factor=2)])['legacy'].result(20)
    assert topic_config(admin, 'legacy')['delete.retention.ms'] == '-1'
    producer = Producer(dict(config, **{'acks': 'all', 'message.timeout.ms': 15000}))
    errors = []
    producer.produce('legacy', partition=0, key=b'preserved', value=b'before upgrade',
                     on_delivery=lambda error, _: errors.append(error) if error else None)
    assert producer.flush(20) == 0 and not errors
    del producer, admin
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    active(api, arn)
    admin = AdminClient(config)
    assert topic_config(admin, 'legacy')['delete.retention.ms'] == '-1'
    admin.create_topics([NewTopic('new-default', num_partitions=1, replication_factor=2)])['new-default'].result(20)
    assert topic_config(admin, 'new-default')['delete.retention.ms'] == '86400000'
    resource = ConfigResource(ResourceType.TOPIC, 'legacy', incremental_configs=[
        ConfigEntry('delete.retention.ms', None, incremental_operation=AlterConfigOpType.DELETE)])
    admin.incremental_alter_configs([resource])[resource].result(15)
    assert topic_config(admin, 'legacy')['delete.retention.ms'] == '86400000'
    consumer = Consumer(dict(config, **{'group.id': uuid.uuid4().hex, 'enable.auto.commit': False, 'enable.partition.eof': True}))
    try:
        assert records(consumer, 'legacy') == [(b'preserved', b'before upgrade')]
    finally:
        consumer.close()
    api.delete_cluster(ClusterArn=arn)
