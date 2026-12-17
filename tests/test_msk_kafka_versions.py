"""Version metadata updates on native brokers; no Kafka/Redpanda binary upgrade."""
import json
import socket
import sqlite3

import pytest
import requests
from botocore.exceptions import ClientError
from test_msk_lifecycle import client
from test_msk_tls import active, settings, kafka_roundtrip
from test_msk_configuration_updates import complete, broker_state, native_settings
from test_msk_broker_type import messages


def legacy_cluster(endpoint):
    ec2 = client('ec2', endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.96.0.0/16')['Vpc']['VpcId']
    subnets = [ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.96.{i}.0/24', AvailabilityZone=f'us-east-1{zone}')['Subnet']['SubnetId'] for i, zone in enumerate(['a', 'b'])]
    api = client('kafka', endpoint)
    arn = api.create_cluster(ClusterName='version-update', KafkaVersion='3.8.0', NumberOfBrokerNodes=2,
        BrokerNodeGroupInfo={'ClientSubnets': subnets, 'InstanceType': 'kafka.t3.small'},
        ClientAuthentication={'Unauthenticated': {'Enabled': True}},
        EncryptionInfo={'EncryptionInTransit': {'ClientBroker': 'PLAINTEXT', 'InCluster': False}})['ClusterArn']
    endpoints, original = active(api, arn)
    return api, arn, endpoints, original


def test_native_version_update_configuration_records_and_restart(emulator):
    process, endpoint, state = emulator()
    api, arn, endpoints, original = legacy_cluster(endpoint)
    assert api.get_compatible_kafka_versions()['CompatibleKafkaVersions'] == [
        {'SourceVersion': '3.9.x', 'TargetVersions': []}]
    assert api.get_compatible_kafka_versions(ClusterArn=arn)['CompatibleKafkaVersions'] == [
        {'SourceVersion': '3.8.0', 'TargetVersions': ['3.9.x']}]
    kafka_roundtrip(settings(endpoints['BootstrapBrokerString']), 'version-durable', b'before')
    brokers, pids = broker_state(state)
    configuration = api.create_configuration(Name='version-config', KafkaVersions=['3.9.x'],
        ServerProperties=b'auto.create.topics.enable=false\ndefault.replication.factor=1\n')['Arn']
    operation = api.update_cluster_kafka_version(ClusterArn=arn, CurrentVersion=original['CurrentVersion'],
        TargetKafkaVersion='3.9.x', ConfigurationInfo={'Arn': configuration, 'Revision': 1})['ClusterOperationArn']
    result = complete(api, operation)
    assert result['OperationType'] == 'UPDATE_CLUSTER_KAFKA_VERSION'
    assert result['SourceClusterInfo']['KafkaVersion'] == '3.8.0'
    assert result['TargetClusterInfo']['KafkaVersion'] == '3.9.x'
    current = api.describe_cluster(ClusterArn=arn)['ClusterInfo']
    assert current['CurrentBrokerSoftwareInfo'] == {'KafkaVersion': '3.9.x', 'ConfigurationArn': configuration, 'ConfigurationRevision': 1}
    assert current['CurrentVersion'] != original['CurrentVersion']
    assert current['State'] == 'ACTIVE'
    assert broker_state(state)[1] == pids
    assert native_settings(brokers) == [{'auto_create_topics_enabled': False, 'default_topic_replications': 1}] * 2
    assert api.get_bootstrap_brokers(ClusterArn=arn)['BootstrapBrokerString'] == endpoints['BootstrapBrokerString']
    assert api.get_compatible_kafka_versions(ClusterArn=arn)['CompatibleKafkaVersions'][0]['TargetVersions'] == []
    assert api.describe_cluster_operation_v2(ClusterOperationArn=operation)['ClusterOperationInfo']['Provisioned']['TargetClusterInfo']['KafkaVersion'] == '3.9.x'
    assert len(api.list_cluster_operations(ClusterArn=arn)['ClusterOperationInfoList']) == 1
    assert messages(settings(endpoints['BootstrapBrokerString']), 'version-durable', 1) == [b'before']
    process.terminate(); process.wait(timeout=30); emulator()
    endpoints, restored = active(api, arn)
    assert restored['CurrentBrokerSoftwareInfo'] == current['CurrentBrokerSoftwareInfo']
    assert restored['CurrentVersion'] == current['CurrentVersion']
    for broker in brokers:
        response = requests.get(f'http://127.0.0.1:{broker["admin"]}/v1/cluster_config', timeout=3)
        assert response.json()['storage_min_free_bytes'] == 1024 ** 3
    assert complete(api, operation)['TargetClusterInfo'] == result['TargetClusterInfo']
    assert messages(settings(endpoints['BootstrapBrokerString']), 'version-durable', 1) == [b'before']
    kafka_roundtrip(settings(endpoints['BootstrapBrokerString']), 'version-after', b'after')
    api.delete_cluster(ClusterArn=arn)


def test_version_validation_leaves_no_operations(emulator):
    _, endpoint, _ = emulator()
    api, arn, _, original = legacy_cluster(endpoint)
    configuration = api.create_configuration(Name='incompatible-version', KafkaVersions=['3.8.0'], ServerProperties=b'auto.create.topics.enable=false\n')['Arn']
    requests = [dict(TargetKafkaVersion=target) for target in ['3.8.0', '3.7.0', '4.0.x', 'invalid']]
    requests += [dict(TargetKafkaVersion='3.9.x', CurrentVersion='stale'),
        dict(TargetKafkaVersion='3.9.x', ConfigurationInfo={'Arn': configuration, 'Revision': 1}),
        dict(TargetKafkaVersion='3.9.x', ConfigurationInfo={'Arn': configuration, 'Revision': 999})]
    for request in requests:
        with pytest.raises(ClientError):
            api.update_cluster_kafka_version(**(dict(ClusterArn=arn, CurrentVersion=original['CurrentVersion']) | request))
    current = api.describe_cluster(ClusterArn=arn)['ClusterInfo']
    assert current['CurrentVersion'] == original['CurrentVersion']
    assert current['CurrentBrokerSoftwareInfo'] == original['CurrentBrokerSoftwareInfo']
    assert api.list_cluster_operations(ClusterArn=arn)['ClusterOperationInfoList'] == []
    with pytest.raises(ClientError) as error:
        api.get_compatible_kafka_versions(ClusterArn=arn + '-missing')
    assert error.value.response['Error']['Code'] == 'NotFoundException'
    api.delete_cluster(ClusterArn=arn)


def test_unavailable_native_broker_cannot_complete_version_update(emulator):
    _, endpoint, state = emulator()
    api, arn, _, original = legacy_cluster(endpoint)
    with socket.socket() as reservation:
        reservation.bind(('127.0.0.1', 0))
        with sqlite3.connect(state) as db:
            saved = db.execute('SELECT brokers FROM msk_clusters WHERE arn=?', (arn,)).fetchone()[0]
            brokers = json.loads(saved)
            brokers[0]['admin'] = reservation.getsockname()[1]
            db.execute('UPDATE msk_clusters SET brokers=? WHERE arn=?', (json.dumps(brokers), arn))
        try:
            operation = api.update_cluster_kafka_version(ClusterArn=arn, CurrentVersion=original['CurrentVersion'], TargetKafkaVersion='3.9.x')['ClusterOperationArn']
            complete(api, operation, 'UPDATE_FAILED')
            current = api.describe_cluster(ClusterArn=arn)['ClusterInfo']
            assert current['CurrentBrokerSoftwareInfo'] == original['CurrentBrokerSoftwareInfo']
            assert current['CurrentVersion'] == original['CurrentVersion']
        finally:
            with sqlite3.connect(state) as db:
                db.execute('UPDATE msk_clusters SET brokers=? WHERE arn=?', (saved, arn))
    api.delete_cluster(ClusterArn=arn)


def test_interrupted_version_update_without_configuration_recovers(emulator):
    import os
    import signal
    process, endpoint, state = emulator()
    api, arn, _, original = legacy_cluster(endpoint)
    _, pids = broker_state(state)
    for pid in pids:
        os.kill(pid, signal.SIGSTOP)
    try:
        operation = api.update_cluster_kafka_version(ClusterArn=arn, CurrentVersion=original['CurrentVersion'], TargetKafkaVersion='3.9.x')['ClusterOperationArn']
        pending = api.describe_cluster(ClusterArn=arn)['ClusterInfo']
        assert pending['State'] == 'UPDATING'
        assert pending['CurrentBrokerSoftwareInfo'] == original['CurrentBrokerSoftwareInfo']
        with pytest.raises(ClientError):
            api.update_cluster_kafka_version(ClusterArn=arn, CurrentVersion=original['CurrentVersion'], TargetKafkaVersion='3.9.x')
        process.kill(); process.wait(timeout=15)
    finally:
        for pid in pids:
            try:
                os.kill(pid, signal.SIGCONT)
            except ProcessLookupError:
                pass
    emulator()
    assert complete(api, operation)['TargetClusterInfo'] == {'KafkaVersion': '3.9.x'}
    endpoints, current = active(api, arn)
    assert current['CurrentBrokerSoftwareInfo'] == {'KafkaVersion': '3.9.x'}
    assert current['CurrentVersion'] != original['CurrentVersion']
    kafka_roundtrip(settings(endpoints['BootstrapBrokerString']), 'version-recovered', b'ready')
    api.delete_cluster(ClusterArn=arn)
