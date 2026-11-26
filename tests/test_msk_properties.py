import uuid

import pytest
import requests
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, ConfigResource, ResourceType

from test_msk_configuration_updates import broker_state, complete, send, update
from test_msk_tls import active, cluster, settings


PROPERTIES = ["auto_create_topics_enabled", "default_topic_replications", "default_topic_partitions", "log_retention_ms", "retention_bytes", "kafka_batch_max_bytes"]


def native(brokers):
    return [{key: value for key, value in requests.get(f'http://127.0.0.1:{broker["admin"]}/v1/cluster_config?include_defaults=true', timeout=5).json().items() if key in PROPERTIES} for broker in brokers]


def test_partition_retention_and_batch_defaults_apply_live_and_restore_after_restart(emulator):
    process, endpoint, database = emulator()
    api, arn, _, _, _ = cluster(endpoint)
    endpoints, _ = active(api, arn)
    brokers, pids = broker_state(database)
    defaults = native(brokers)
    configuration = api.create_configuration(Name="topic-defaults", ServerProperties=b"auto.create.topics.enable=true\ndefault.replication.factor=1\nnum.partitions=3\nlog.retention.ms=600000\nlog.retention.hours=1\nlog.retention.minutes=20\nlog.retention.bytes=8388608\nmessage.max.bytes=4096\n")["Arn"]
    complete(api, update(api, arn, configuration, 1))
    expected = {"auto_create_topics_enabled": True, "default_topic_replications": 1, "default_topic_partitions": 3, "log_retention_ms": 600000, "retention_bytes": 8388608, "kafka_batch_max_bytes": 4096}
    assert native(brokers) == [expected] * 2
    config = settings(endpoints["BootstrapBrokerStringTls"], database.with_suffix(".msk") / "ca.crt")
    producer = send(config, "configured", b"before")
    admin = AdminClient(config)
    assert len(admin.list_topics("configured", timeout=15).topics["configured"].partitions) == 3

    def topic_defaults(retention, size, maximum):
        resource = ConfigResource(ResourceType.TOPIC, "configured")
        values = admin.describe_configs([resource])[resource].result(15)
        assert {key: values[key].value for key in ["retention.ms", "retention.bytes", "max.message.bytes"]} == {"retention.ms": str(retention), "retention.bytes": str(size), "max.message.bytes": str(maximum)}

    topic_defaults(600000, 8388608, 4096)
    errors = []
    producer.produce("configured", value=b"x" * 5000, on_delivery=lambda error, _: errors.append(error))
    assert producer.flush(10) == 0
    assert len(errors) == 1 and errors[0].code() == KafkaError.MSG_SIZE_TOO_LARGE
    api.update_configuration(Arn=configuration, ServerProperties=b"auto.create.topics.enable=true\ndefault.replication.factor=1\nnum.partitions=4\nlog.retention.minutes=2\nlog.retention.hours=1\nlog.retention.bytes=-1\nmessage.max.bytes=8192\n")
    complete(api, update(api, arn, configuration, 2))
    expected.update(default_topic_partitions=4, log_retention_ms=120000, retention_bytes=None, kafka_batch_max_bytes=8192)
    assert native(brokers) == [expected] * 2
    assert broker_state(database)[1] == pids
    topic_defaults(120000, -1, 8192)
    assert send(config, "configured", b"x" * 5000, producer=producer) is producer
    send(config, "new-defaults", b"four partitions")
    assert len(admin.list_topics("new-defaults", timeout=15).topics["new-defaults"].partitions) == 4
    assert len(admin.list_topics("configured", timeout=15).topics["configured"].partitions) == 3
    del producer, admin
    process.kill()
    process.wait(timeout=15)
    emulator()
    assert active(api, arn)[0]["BootstrapBrokerStringTls"] == endpoints["BootstrapBrokerStringTls"]
    assert native(brokers) == [expected] * 2
    consumer = Consumer(dict(config, **{"group.id": uuid.uuid4().hex, "enable.auto.commit": False}))
    try:
        consumer.assign([TopicPartition("configured", partition, 0) for partition in range(3)])
        records = [consumer.poll(15), consumer.poll(15)]
        assert all(record is not None and not record.error() for record in records)
        assert {record.value() for record in records} == {b"before", b"x" * 5000}
    finally:
        consumer.close()
    for revision, properties, retention in [(3, b"log.retention.hours=2\n", 7200000), (4, b"log.retention.hours=-1\n", -1)]:
        api.update_configuration(Arn=configuration, ServerProperties=properties)
        complete(api, update(api, arn, configuration, revision))
        # Redpanda admin serializes its -1 duration as an unsigned value.
        expected = [{**default, "log_retention_ms": (2**64 - 1 if retention == -1 else retention)} for default in defaults]
        assert native(brokers) == expected
        resource = ConfigResource(ResourceType.TOPIC, "configured")
        admin = AdminClient(config)
        values = admin.describe_configs([resource])[resource].result(15)
        assert values["retention.ms"].value == str(retention)
        del admin
    api.update_configuration(Arn=configuration, ServerProperties=b"# Restore every inherited native default\n")
    complete(api, update(api, arn, configuration, 5))
    assert native(brokers) == defaults
    api.delete_cluster(ClusterArn=arn)


def test_invalid_topic_defaults_reject_updates_without_operation_or_native_changes(emulator):
    _, endpoint, database = emulator()
    api, arn, _, _, _ = cluster(endpoint)
    _, original = active(api, arn)
    brokers, _ = broker_state(database)
    defaults = native(brokers)
    for index, properties in enumerate([b"num.partitions=0", b"num.partitions=-1", b"num.partitions=2147483648", b"message.max.bytes=-1", b"message.max.bytes=2147483648", b"log.retention.bytes=-2", b"log.retention.bytes=9223372036854775808", b"log.retention.hours=-2", b"log.retention.hours=2147483648", b"log.retention.minutes=invalid", b"log.retention.ms=-2", b"log.retention.ms=9223372036854775808"]):
        configuration = api.create_configuration(Name=f"invalid-default-{index}", ServerProperties=properties)["Arn"]
        with pytest.raises(ClientError) as error:
            update(api, arn, configuration, 1)
        assert error.value.response["Error"]["Code"] == "BadRequestException"
        assert api.list_cluster_operations(ClusterArn=arn)["ClusterOperationInfoList"] == []
        assert api.describe_cluster(ClusterArn=arn)["ClusterInfo"]["CurrentVersion"] == original["CurrentVersion"]
        assert native(brokers) == defaults
        api.delete_configuration(Arn=configuration)
    api.delete_cluster(ClusterArn=arn)
