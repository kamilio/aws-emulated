"""Broker type control-plane updates against native local Redpanda processes."""
import json
import socket
import sqlite3
import uuid

import pytest
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from test_msk_tls import cluster, active, settings
from test_msk_configuration_updates import complete, broker_state


def messages(config, topic, count):
    consumer = Consumer(dict(config, **{'group.id': uuid.uuid4().hex, 'enable.auto.commit': False}))
    try:
        consumer.assign([TopicPartition(topic, 0, 0)])
        result = []
        for _ in range(count):
            message = consumer.poll(15)
            assert message is not None and not message.error(), message
            result.append(message.value())
        return result
    finally:
        consumer.close()


def test_native_broker_type_preserves_records_processes_and_history(emulator):
    process, endpoint, state = emulator()
    api, arn, _, _, _ = cluster(endpoint, 'PLAINTEXT', False)
    endpoints, original = active(api, arn)
    config = settings(endpoints['BootstrapBrokerString'])
    admin = AdminClient(config)
    admin.create_topics([NewTopic('type-update', num_partitions=1, replication_factor=2)], operation_timeout=20)['type-update'].result(timeout=25)
    producer = Producer(dict(config, **{'acks':'all','message.timeout.ms':10000}))
    producer.produce('type-update', partition=0, value=b'before')
    assert producer.flush(15) == 0
    assert messages(config, 'type-update', 1) == [b'before']
    brokers, pids = broker_state(state)
    update = api.update_broker_type(ClusterArn=arn, CurrentVersion=original['CurrentVersion'], TargetInstanceType='kafka.m5.large')
    operation = complete(api, update['ClusterOperationArn'])
    assert operation['OperationType'] == 'UPDATE_BROKER_TYPE'
    assert operation['SourceClusterInfo']['InstanceType'] == 'kafka.t3.small'
    assert operation['TargetClusterInfo']['InstanceType'] == 'kafka.m5.large'
    current = api.describe_cluster(ClusterArn=arn)['ClusterInfo']
    assert current['BrokerNodeGroupInfo']['InstanceType'] == 'kafka.m5.large'
    assert current['CurrentVersion'] != original['CurrentVersion']
    assert current['State'] == 'ACTIVE'
    assert current['CurrentBrokerSoftwareInfo'] == original['CurrentBrokerSoftwareInfo']
    assert api.get_bootstrap_brokers(ClusterArn=arn)['BootstrapBrokerString'] == endpoints['BootstrapBrokerString']
    assert broker_state(state)[1] == pids
    producer.produce('type-update', partition=0, value=b'after')
    assert producer.flush(15) == 0
    assert messages(config, 'type-update', 2) == [b'before', b'after']
    assert api.describe_cluster_operation_v2(ClusterOperationArn=update['ClusterOperationArn'])['ClusterOperationInfo']['Provisioned']['TargetClusterInfo']['InstanceType'] == 'kafka.m5.large'
    for version, target in [(original['CurrentVersion'],'kafka.m7g.large'), (current['CurrentVersion'],'kafka.m5.large'), (current['CurrentVersion'],'invalid'), (current['CurrentVersion'],'kafka.m7g.24xlarge')]:
        with pytest.raises(ClientError) as caught:
            api.update_broker_type(ClusterArn=arn, CurrentVersion=version, TargetInstanceType=target)
        assert caught.value.response['Error']['Code'] == 'BadRequestException'
    assert len(api.list_cluster_operations(ClusterArn=arn)['ClusterOperationInfoList']) == 1
    process.terminate(); process.wait(timeout=30); emulator()
    endpoints, restored = active(api, arn)
    assert restored['BrokerNodeGroupInfo']['InstanceType'] == 'kafka.m5.large'
    assert restored['CurrentVersion'] == current['CurrentVersion']
    assert complete(api, update['ClusterOperationArn'])['TargetClusterInfo']['InstanceType'] == 'kafka.m5.large'
    assert messages(settings(endpoints['BootstrapBrokerString']), 'type-update', 2) == [b'before', b'after']
    api.delete_cluster(ClusterArn=arn)


def test_unavailable_native_admin_endpoint_never_reports_type_update_success(emulator):
    _, endpoint, state = emulator()
    api, arn, _, _, _ = cluster(endpoint, 'PLAINTEXT', False)
    _, original = active(api, arn)
    # Make only the emulator's saved admin endpoint unreachable. Native brokers
    # remain running; no host processes or external endpoints are affected.
    with socket.socket() as reservation:
        reservation.bind(('127.0.0.1', 0))
        unavailable = reservation.getsockname()[1]
        with sqlite3.connect(state) as db:
            saved = db.execute('SELECT brokers FROM msk_clusters WHERE arn=?', (arn,)).fetchone()[0]
            brokers = json.loads(saved); brokers[0]['admin'] = unavailable
            db.execute('UPDATE msk_clusters SET brokers=? WHERE arn=?', (json.dumps(brokers), arn))
        try:
            update = api.update_broker_type(ClusterArn=arn, CurrentVersion=original['CurrentVersion'], TargetInstanceType='kafka.m7g.large')
            result = complete(api, update['ClusterOperationArn'], 'UPDATE_FAILED')
            assert result['ErrorInfo']['ErrorCode']
            current = api.describe_cluster(ClusterArn=arn)['ClusterInfo']
            assert current['BrokerNodeGroupInfo']['InstanceType'] == 'kafka.t3.small'
            assert current['CurrentVersion'] == original['CurrentVersion']
            assert current['State'] == 'FAILED'
            with pytest.raises(ClientError):
                api.update_broker_type(ClusterArn=arn, CurrentVersion=current['CurrentVersion'], TargetInstanceType='kafka.m7g.large')
        finally:
            with sqlite3.connect(state) as db:
                db.execute('UPDATE msk_clusters SET brokers=? WHERE arn=?', (saved, arn))
    api.delete_cluster(ClusterArn=arn)


def test_interrupted_broker_type_update_resumes_after_native_restart(emulator):
    import os
    import signal
    process, endpoint, state = emulator()
    api, arn, _, _, _ = cluster(endpoint, 'PLAINTEXT', False)
    _, original = active(api, arn)
    _, pids = broker_state(state)
    for pid in pids:
        os.kill(pid, signal.SIGSTOP)
    try:
        operation = api.update_broker_type(ClusterArn=arn, CurrentVersion=original['CurrentVersion'], TargetInstanceType='kafka.m7g.large')['ClusterOperationArn']
        current = api.describe_cluster(ClusterArn=arn)['ClusterInfo']
        assert current['State'] == 'UPDATING'
        assert current['BrokerNodeGroupInfo']['InstanceType'] == 'kafka.t3.small'
        with pytest.raises(ClientError):
            api.update_broker_type(ClusterArn=arn, CurrentVersion=original['CurrentVersion'], TargetInstanceType='kafka.m5.large')
        process.kill(); process.wait(timeout=15)
    finally:
        for pid in pids:
            try:
                os.kill(pid, signal.SIGCONT)
            except ProcessLookupError:
                pass
    emulator()
    result = complete(api, operation)
    assert result['TargetClusterInfo']['InstanceType'] == 'kafka.m7g.large'
    endpoints, current = active(api, arn)
    assert current['BrokerNodeGroupInfo']['InstanceType'] == 'kafka.m7g.large'
    assert current['CurrentVersion'] != original['CurrentVersion']
    from test_msk_tls import kafka_roundtrip
    kafka_roundtrip(settings(endpoints['BootstrapBrokerString']), 'after-pending-recovery', b'ready')
    api.delete_cluster(ClusterArn=arn)
