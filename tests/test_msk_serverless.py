import copy
import os
import sqlite3
import time
import uuid

import boto3
import pytest
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from test_msk_iam import oauth_config
from test_msk_lifecycle import client


def network(endpoint, index=0):
    ec2 = client('ec2', endpoint)
    vpc = ec2.create_vpc(CidrBlock=f'10.{248 + index}.0.0/16')['Vpc']['VpcId']
    subnets = [ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.{248 + index}.{i}.0/24', AvailabilityZone=f'us-east-1{zone}')['Subnet']['SubnetId'] for i, zone in enumerate(['a', 'b'])]
    group = ec2.create_security_group(VpcId=vpc, GroupName='serverless', Description='Serverless test')['GroupId']
    return ec2, vpc, subnets, group


def create(api, configs, name='serverless'):
    return api.create_cluster_v2(ClusterName=name, Serverless={
        'VpcConfigs': configs, 'ClientAuthentication': {'Sasl': {'Iam': {'Enabled': True}}}},
        Tags={'Environment': 'development'})['ClusterArn']


def active(api, arn):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        info = api.describe_cluster_v2(ClusterArn=arn)['ClusterInfo']
        assert info['State'] != 'FAILED', info
        if info['State'] == 'ACTIVE': return info, api.get_bootstrap_brokers(ClusterArn=arn)
        time.sleep(.1)
    raise AssertionError(info)


def traffic(config, topic, create_topic=True):
    admin = AdminClient(config)
    if create_topic:
        admin.create_topics([NewTopic(topic, num_partitions=1)], request_timeout=20, operation_timeout=15)[topic].result(timeout=25)
    metadata = admin.list_topics(topic, timeout=10)
    assert len(metadata.brokers) == 3
    assert len(metadata.topics[topic].partitions[0].replicas) == 3
    producer = Producer(dict(config, **{'message.timeout.ms': 10000, 'acks': 'all'}))
    errors = []
    producer.produce(topic, partition=0, value=b'Serverless Kafka', on_delivery=lambda error, _: errors.append(error) if error else None)
    assert producer.flush(15) == 0
    assert not errors
    consumer = Consumer(dict(config, **{'group.id': uuid.uuid4().hex, 'enable.auto.commit': False}))
    try:
        consumer.assign([TopicPartition(topic, 0, 0)])
        record = consumer.poll(15)
        assert record and not record.error() and record.value() == b'Serverless Kafka'
    finally:
        consumer.close()


def test_serverless_real_kafka_multiple_vpcs_restart_and_dependencies(emulator):
    process, endpoint, state = emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    first = network(endpoint)
    second = network(endpoint, 1)
    api = client('kafka', endpoint)
    configs = [{'SubnetIds': first[2], 'SecurityGroupIds': [first[3]]}, {'SubnetIds': second[2]}]
    arn = create(api, configs)
    assert arn.endswith('-s2')
    info, endpoints = active(api, arn)
    assert info['ClusterType'] == 'SERVERLESS' and 'Provisioned' not in info
    assert info['Serverless']['ConnectivityInfo'] == {'NetworkType': 'IPV4'}
    assert info['Serverless']['ClientAuthentication'] == {'Sasl': {'Iam': {'Enabled': True}}}
    assert len(info['Serverless']['VpcConfigs']) == 2
    default = second[0].describe_security_groups(Filters=[{'Name': 'vpc-id', 'Values': [second[1]]}, {'Name': 'group-name', 'Values': ['default']}])['SecurityGroups'][0]['GroupId']
    assert info['Serverless']['VpcConfigs'][1]['SecurityGroupIds'] == [default]
    assert not {'BootstrapBrokerString', 'BootstrapBrokerStringTls', 'BootstrapBrokerStringSaslScram'} & endpoints.keys()
    assert len(endpoints['BootstrapBrokerStringSaslIam'].split(',')) == 1
    assert api.list_clusters()['ClusterInfoList'] == []
    assert [c['ClusterArn'] for c in api.list_clusters_v2(ClusterTypeFilter='SERVERLESS')['ClusterInfoList']] == [arn]
    assert api.list_clusters_v2(ClusterTypeFilter='PROVISIONED')['ClusterInfoList'] == []
    for operation, args in [
        (api.describe_cluster, {}), (api.list_nodes, {}), (api.list_scram_secrets, {}),
        (api.update_broker_count, {'CurrentVersion': info['CurrentVersion'], 'TargetNumberOfBrokerNodes': 6}),
        (api.update_storage, {'CurrentVersion': info['CurrentVersion'], 'VolumeSizeGB': 1200}),
        (api.update_broker_storage, {'CurrentVersion': info['CurrentVersion'], 'TargetBrokerEBSVolumeInfo': [{'KafkaBrokerNodeId': 'All', 'VolumeSizeGB': 1200}]}),
        (api.update_cluster_configuration, {'CurrentVersion': info['CurrentVersion'], 'ConfigurationInfo': {'Arn': 'missing', 'Revision': 1}}),
    ]:
        with pytest.raises(ClientError) as error: operation(ClusterArn=arn, **args)
        assert error.value.response['Error']['Code'] == 'BadRequestException'
        assert 'provisioned' in error.value.response['Error']['Message']
    for ec2, _, subnets, group in [first, second]:
        for subnet in subnets:
            with pytest.raises(ClientError) as error: ec2.delete_subnet(SubnetId=subnet)
            assert error.value.response['Error']['Code'] == 'DependencyViolation'
    with pytest.raises(ClientError) as error: first[0].delete_security_group(GroupId=first[3])
    assert error.value.response['Error']['Code'] == 'DependencyViolation'
    config = oauth_config(endpoints, state)
    traffic(config, 'serverless-persistent')
    # Serverless clients must create topics; metadata requests do not create them.
    missing = AdminClient(config).list_topics('never-created', timeout=10)
    assert missing.topics['never-created'].error is not None
    process.kill(); process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    restored, addresses = active(api, arn)
    assert restored['Serverless'] == info['Serverless']
    assert addresses['BootstrapBrokerStringSaslIam'] == endpoints['BootstrapBrokerStringSaslIam']
    traffic(config, 'serverless-persistent', create_topic=False)
    with pytest.raises(ClientError) as error: api.delete_cluster(ClusterArn=arn, CurrentVersion='stale')
    assert error.value.response['Error']['Code'] == 'BadRequestException'
    assert api.describe_cluster_v2(ClusterArn=arn)['ClusterInfo']['State'] == 'ACTIVE'
    api.delete_cluster(ClusterArn=arn, CurrentVersion=restored['CurrentVersion'])
    assert api.list_clusters_v2()['ClusterInfoList'] == []
    for ec2, vpc, subnets, group in [first, second]:
        for subnet in subnets: ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_security_group(GroupId=group)
        ec2.delete_vpc(VpcId=vpc)


def test_serverless_validation_is_atomic_and_scoped(emulator):
    _, endpoint, state = emulator()
    ec2, vpc, subnets, group = network(endpoint)
    other = network(endpoint, 1)
    api = client('kafka', endpoint)
    valid = {'ClusterName': 'invalid', 'Serverless': {'VpcConfigs': [{'SubnetIds': subnets, 'SecurityGroupIds': [group]}], 'ClientAuthentication': {'Sasl': {'Iam': {'Enabled': True}}}}}
    invalid = []
    for configs in [[], [{'SubnetIds': []}], [{'SubnetIds': [subnets[0], subnets[0]]}],
        [{'SubnetIds': [subnets[0], other[2][0]]}], [{'SubnetIds': subnets, 'SecurityGroupIds': [other[3]]}],
        [{'SubnetIds': subnets, 'SecurityGroupIds': ['sg-missing']}], [{'SubnetIds': ['subnet-missing']}],
        [{'SubnetIds': subnets}, {'SubnetIds': subnets}]]:
        item = copy.deepcopy(valid); item['Serverless']['VpcConfigs'] = configs; invalid.append(item)
    for auth in [{}, {'Sasl': {'Iam': {'Enabled': False}}}]:
        item = copy.deepcopy(valid); item['Serverless']['ClientAuthentication'] = auth; invalid.append(item)
    invalid.append({'ClusterName': 'invalid'})
    invalid.append(dict(valid, Provisioned={'BrokerNodeGroupInfo': {'ClientSubnets': subnets, 'InstanceType': 'kafka.t3.small'}, 'KafkaVersion': '3.9.x', 'NumberOfBrokerNodes': 2}))
    for item in invalid:
        with pytest.raises(ClientError) as error: api.create_cluster_v2(**item)
        assert error.value.response['Error']['Code'] == 'BadRequestException'
        assert api.list_clusters_v2()['ClusterInfoList'] == []
    for key, region in [('test', 'eu-west-1'), ('123456789012', 'us-east-1')]:
        other_api = boto3.client('kafka', endpoint_url=endpoint, region_name=region, aws_access_key_id=key, aws_secret_access_key='test')
        with pytest.raises(ClientError) as error: other_api.create_cluster_v2(**valid)
        assert error.value.response['Error']['Code'] == 'BadRequestException'
    with sqlite3.connect(state) as db: assert db.execute('SELECT COUNT(*) FROM msk_clusters').fetchone()[0] == 0


def test_create_cluster_v2_provisioned_and_mixed_catalog(emulator):
    _, endpoint, state = emulator()
    _, _, subnets, group = network(endpoint)
    api = client('kafka', endpoint)
    result = api.create_cluster_v2(ClusterName='provisioned', Provisioned={
        'BrokerNodeGroupInfo': {'ClientSubnets': subnets, 'InstanceType': 'kafka.t3.small', 'SecurityGroups': [group]},
        'KafkaVersion': '3.9.x', 'NumberOfBrokerNodes': 2, 'ClientAuthentication': {'Sasl': {'Iam': {'Enabled': True}}}})
    assert result['ClusterType'] == 'PROVISIONED'
    provisioned = result['ClusterArn']
    active(api, provisioned)
    serverless = create(api, [{'SubnetIds': subnets, 'SecurityGroupIds': [group]}])
    active(api, serverless)
    assert {v['ClusterArn'] for v in api.list_clusters_v2()['ClusterInfoList']} == {provisioned, serverless}
    assert [v['ClusterArn'] for v in api.list_clusters()['ClusterInfoList']] == [provisioned]
    assert [v['ClusterArn'] for v in api.list_clusters_v2(ClusterNameFilter='server')['ClusterInfoList']] == [serverless]
    assert api.describe_cluster(ClusterArn=provisioned)['ClusterInfo']['CurrentBrokerSoftwareInfo']['KafkaVersion'] == '3.9.x'
    page = api.list_clusters_v2(MaxResults=1)
    assert [v['ClusterArn'] for v in page['ClusterInfoList']] == [provisioned]
    rest = api.list_clusters_v2(MaxResults=1, NextToken=page['NextToken'])
    assert [v['ClusterArn'] for v in rest['ClusterInfoList']] == [serverless]
    assert 'NextToken' not in rest
    for method, args in [(api.list_clusters, {}), (api.list_clusters_v2, {'ClusterTypeFilter': 'SERVERLESS'}), (api.list_clusters_v2, {'ClusterNameFilter': 'server'})]:
        with pytest.raises(ClientError) as error: method(NextToken=page['NextToken'], **args)
        assert error.value.response['Error']['Code'] == 'BadRequestException'
    for key, region in [('test', 'eu-west-1'), ('123456789012', 'us-east-1')]:
        other = boto3.client('kafka', endpoint_url=endpoint, region_name=region, aws_access_key_id=key, aws_secret_access_key='test')
        with pytest.raises(ClientError) as error: other.list_clusters_v2(NextToken=page['NextToken'])
        assert error.value.response['Error']['Code'] == 'BadRequestException'
    api.delete_cluster(ClusterArn=serverless)
    api.delete_cluster(ClusterArn=provisioned)


def test_serverless_network_dependencies_remain_when_msk_module_is_omitted(emulator):
    binary = os.environ.get('AWS_MOCK_EC2_ONLY_BINARY')
    if not binary: pytest.skip('AWS_MOCK_EC2_ONLY_BINARY is required')
    process, endpoint, _ = emulator()
    first = network(endpoint)
    second = network(endpoint, 1)
    api = client('kafka', endpoint)
    arn = create(api, [{'SubnetIds': net[2], 'SecurityGroupIds': [net[3]]} for net in [first, second]])
    active(api, arn)
    process.terminate(); process.wait(timeout=30)
    process, _, _ = emulator(executable=binary)
    for ec2, _, subnets, group in [first, second]:
        for subnet in subnets:
            with pytest.raises(ClientError) as error: ec2.delete_subnet(SubnetId=subnet)
            assert error.value.response['Error']['Code'] == 'DependencyViolation'
        with pytest.raises(ClientError) as error: ec2.delete_security_group(GroupId=group)
        assert error.value.response['Error']['Code'] == 'DependencyViolation'
    process.terminate(); process.wait(timeout=30)
    emulator()
    active(api, arn)
    api.delete_cluster(ClusterArn=arn)
    for ec2, vpc, subnets, group in [first, second]:
        for subnet in subnets: ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_security_group(GroupId=group)
        ec2.delete_vpc(VpcId=vpc)
