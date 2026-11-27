import os
import sqlite3
import uuid
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote

import pytest
import requests
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, TopicPartition

from test_msk_configuration_pagination import client
from test_msk_configuration_updates import broker_state, complete, send
from test_msk_lifecycle import client as service
from test_msk_tls import active, cluster, kafka_roundtrip, settings


@pytest.mark.parametrize('operation', ['update_broker_storage', 'update_storage'])
def test_storage_expansion_preserves_live_brokers_records_versions_and_restart(emulator, operation):
    binary = os.environ.get('AWS_MOCK_MSK_BINARY')
    process, endpoint, state = emulator(executable=binary)
    api, arn, ec2, vpc, subnets = cluster(endpoint)
    endpoints, initial = active(api, arn)
    assert initial['BrokerNodeGroupInfo']['StorageInfo']['EbsStorageInfo']['VolumeSize'] == 1000
    config = settings(endpoints['BootstrapBrokerStringTls'], state.with_suffix('.msk') / 'ca.crt')
    kafka_roundtrip(config, 'storage-data', b'before expansion')
    producer = send(config, 'storage-data', b'open producer connection')
    before = broker_state(state)

    def update(size, version, api=api):
        arguments = {'ClusterArn': arn, 'CurrentVersion': version}
        if operation == 'update_broker_storage':
            arguments['TargetBrokerEBSVolumeInfo'] = [{'KafkaBrokerNodeId': 'All', 'VolumeSizeGB': size}]
        else:
            arguments.update(VolumeSizeGB=size, StorageMode='LOCAL')
        return getattr(api, operation)(**arguments)

    first = update(1100, initial['CurrentVersion'])['ClusterOperationArn']
    done = complete(api, first)
    assert done['OperationType'] == ('UPDATE_BROKER_STORAGE' if operation == 'update_broker_storage' else 'UPDATE_STORAGE')
    assert done['SourceClusterInfo']['BrokerEBSVolumeInfo'] == [{'KafkaBrokerNodeId': 'All', 'VolumeSizeGB': 1000}]
    assert done['TargetClusterInfo']['BrokerEBSVolumeInfo'] == [{'KafkaBrokerNodeId': 'All', 'VolumeSizeGB': 1100}]
    v2 = api.describe_cluster_operation_v2(ClusterOperationArn=first)['ClusterOperationInfo']
    assert v2['Provisioned']['TargetClusterInfo'] == done['TargetClusterInfo']
    current = api.describe_cluster(ClusterArn=arn)['ClusterInfo']
    assert current['CurrentVersion'] != initial['CurrentVersion']
    assert current['BrokerNodeGroupInfo']['StorageInfo']['EbsStorageInfo']['VolumeSize'] == 1100
    assert api.describe_cluster_v2(ClusterArn=arn)['ClusterInfo']['Provisioned']['BrokerNodeGroupInfo'] == current['BrokerNodeGroupInfo']
    assert broker_state(state) == before
    send(config, 'storage-data', b'after expansion', producer=producer)
    for size, version in [(1200, initial['CurrentVersion']), (1100, current['CurrentVersion']), (1000, current['CurrentVersion']), (16385, current['CurrentVersion'])]:
        with pytest.raises(ClientError): update(size, version)
    for other in [client(endpoint, key='123456789012'), client(endpoint, region='eu-west-1')]:
        with pytest.raises(ClientError, match='NotFoundException'): update(1200, current['CurrentVersion'], other)

    def competing(size):
        try:
            return update(size, current['CurrentVersion'])['ClusterOperationArn']
        except ClientError as error:
            assert error.response['Error']['Code'] == 'BadRequestException'
            return None
    with ThreadPoolExecutor(max_workers=2) as pool:
        winners = [result for result in pool.map(competing, [1200, 1300]) if result]
    assert len(winners) == 1
    assert broker_state(state) == before
    updated = api.describe_cluster(ClusterArn=arn)['ClusterInfo']
    assert updated['BrokerNodeGroupInfo']['StorageInfo']['EbsStorageInfo']['VolumeSize'] in [1200, 1300]
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    restored = active(api, arn)[1]
    assert restored['CurrentVersion'] == updated['CurrentVersion']
    assert restored['BrokerNodeGroupInfo'] == updated['BrokerNodeGroupInfo']
    assert api.get_bootstrap_brokers(ClusterArn=arn)['BootstrapBrokerStringTls'] == endpoints['BootstrapBrokerStringTls']
    send(config, 'storage-data', b'after restart', producer=producer)
    assert complete(api, first)['TargetClusterInfo'] == done['TargetClusterInfo']
    assert len(api.list_cluster_operations(ClusterArn=arn)['ClusterOperationInfoList']) == 2
    consumer = Consumer(dict(config, **{'group.id': uuid.uuid4().hex, 'enable.auto.commit': False}))
    try:
        consumer.assign([TopicPartition('storage-data', 0, 0)])
        message = consumer.poll(15)
        assert message is not None and not message.error() and message.value() == b'before expansion'
    finally:
        consumer.close()
    api.delete_cluster(ClusterArn=arn)
    for subnet in subnets: ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=vpc)


def test_storage_failures_are_atomic_and_legacy_defaults_can_expand(emulator):
    _, endpoint, state = emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    api, arn, _, _, _ = cluster(endpoint)
    _, original = active(api, arn)
    with sqlite3.connect(state) as db:
        db.execute("UPDATE msk_clusters SET info=json_remove(info,'$.brokerNodeGroupInfo.storageInfo')")
        db.execute("CREATE TRIGGER fail_storage_save BEFORE UPDATE ON msk_clusters BEGIN SELECT RAISE(ABORT,'injected storage failure'); END")
    with pytest.raises(ClientError):
        api.update_storage(ClusterArn=arn, CurrentVersion=original['CurrentVersion'], VolumeSizeGB=1200)
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM msk_operations').fetchone()[0] == 0
        db.execute('DROP TRIGGER fail_storage_save')
    assert api.describe_cluster(ClusterArn=arn)['ClusterInfo']['CurrentVersion'] == original['CurrentVersion']
    url = endpoint + '/v1/clusters/' + quote(arn, safe='') + '/nodes/storage'
    for entry in [None, {}, {'kafkaBrokerNodeId': 'All', 'volumeSizeGB': True},
                  {'kafkaBrokerNodeId': 'All', 'volumeSizeGB': -1},
                  {'kafkaBrokerNodeId': 'All', 'volumeSizeGB': 0},
                  {'kafkaBrokerNodeId': 'All', 'volumeSizeGB': 1200.5},
                  {'kafkaBrokerNodeId': 'All', 'volumeSizeGB': 1200, 'provisionedThroughput': {'enabled': True, 'volumeThroughput': 250}},
                  {'kafkaBrokerNodeId': '1', 'volumeSizeGB': 1200}]:
        response = requests.put(url, json={'currentVersion': original['CurrentVersion'], 'targetBrokerEBSVolumeInfo': [entry]}, timeout=5)
        assert response.status_code in [400, 501], response.text
    with pytest.raises(ClientError):
        api.update_storage(ClusterArn=arn, CurrentVersion=original['CurrentVersion'], VolumeSizeGB=1200, StorageMode='TIERED')
    assert api.describe_cluster(ClusterArn=arn)['ClusterInfo']['CurrentVersion'] == original['CurrentVersion']
    assert api.list_cluster_operations(ClusterArn=arn)['ClusterOperationInfoList'] == []
    operation = api.update_storage(ClusterArn=arn, CurrentVersion=original['CurrentVersion'], VolumeSizeGB=1200)['ClusterOperationArn']
    assert complete(api, operation)['SourceClusterInfo']['BrokerEBSVolumeInfo'][0]['VolumeSizeGB'] == 1000
    assert api.describe_cluster(ClusterArn=arn)['ClusterInfo']['BrokerNodeGroupInfo']['StorageInfo']['EbsStorageInfo']['VolumeSize'] == 1200
    api.delete_cluster(ClusterArn=arn)


def test_storage_creation_rejects_invalid_or_unsupported_values_without_resources(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    ec2, api = service('ec2', endpoint), service('kafka', endpoint)
    vpc = ec2.create_vpc(CidrBlock='10.83.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock='10.83.1.0/24')['Subnet']['SubnetId']
    request = {'clusterName': 'invalid-storage', 'kafkaVersion': '3.9.x', 'numberOfBrokerNodes': 1,
               'brokerNodeGroupInfo': {'instanceType': 'kafka.t3.small', 'clientSubnets': [subnet]}}
    for storage in [None, [], {'ebsStorageInfo': None}, {'ebsStorageInfo': []},
                    *[{'ebsStorageInfo': {'volumeSize': value}} for value in [0, -1, 16385, True, 1.5, None]],
                    {'ebsStorageInfo': {'volumeSize': 100, 'provisionedThroughput': {'enabled': True}}}]:
        request['brokerNodeGroupInfo']['storageInfo'] = storage
        response = requests.post(endpoint + '/v1/clusters', json=request, timeout=5)
        assert response.status_code in [400, 501], response.text
    assert api.list_clusters()['ClusterInfoList'] == []
    ec2.delete_subnet(SubnetId=subnet); ec2.delete_vpc(VpcId=vpc)
