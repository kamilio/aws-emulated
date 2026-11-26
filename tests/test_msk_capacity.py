import os
import uuid

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient
from test_msk_configuration_updates import broker_state, complete, send
from test_msk_lifecycle import assert_closed
from test_msk_scaling import scale, create_topic
from test_msk_tls import cluster, active, settings


def test_repeated_growth_to_six_brokers_keeps_connections_and_recovers_replication(emulator):
    binary = os.environ.get('AWS_MOCK_MSK_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api, arn, _, _, _ = cluster(endpoint)
    endpoints, _ = active(api, arn)
    config = settings(endpoints['BootstrapBrokerStringTls'], database.with_suffix('.msk') / 'ca.crt')
    admin = AdminClient(config)
    create_topic(admin, 'original', 2)
    producer = send(config, 'original', b'before-growth')
    for count in [4, 6]:
        before, pids = broker_state(database)
        complete(api, scale(api, arn, count))
        updated, info = active(api, arn)
        assert info['NumberOfBrokerNodes'] == count
        assert updated['BootstrapBrokerStringTls'] == endpoints['BootstrapBrokerStringTls']
        assert broker_state(database)[0][:len(before)] == before
        assert set(pids) <= set(broker_state(database)[1])
        create_topic(admin, f'replicas-{count}', count)
        metadata = admin.list_topics(f'replicas-{count}', timeout=15)
        assert set(metadata.brokers) == set(range(count))
        assert all(set(partition.replicas) == set(range(count)) for partition in metadata.topics[f'replicas-{count}'].partitions.values())
        send(config, f'replicas-{count}', f'data-{count}'.encode())
        send(config, 'original', f'after-{count}'.encode(), producer=producer)
    del admin, producer
    saved = broker_state(database)[0]
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    assert active(api, arn)[1]['NumberOfBrokerNodes'] == 6
    assert broker_state(database)[0] == saved
    consumer = Consumer(dict(config, **{'group.id': uuid.uuid4().hex, 'enable.auto.commit': False}))
    try:
        for count in [4, 6]:
            consumer.assign([TopicPartition(f'replicas-{count}', index, 0) for index in range(2)])
            message = consumer.poll(15)
            assert message is not None and not message.error() and message.value() == f'data-{count}'.encode()
    finally:
        consumer.close()
    api.delete_cluster(ClusterArn=arn)
    assert_closed([port for broker in saved for port in broker.values() if port is not None])
