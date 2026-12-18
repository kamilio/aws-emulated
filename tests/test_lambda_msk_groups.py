import pytest
from botocore.exceptions import ClientError

from test_lambda_msk_retries import retry_source
from test_lambda_native import native, native_create


# https://docs.aws.amazon.com/lambda/latest/dg/kafka-scaling-modes.html
# https://docs.aws.amazon.com/lambda/latest/api/API_ProvisionedPollerConfig.html

def test_poller_group_names_and_partial_updates(retry_source, name):
    api, _, source, _, _ = retry_source
    native_create(api, name)
    options = dict(FunctionName=name, EventSourceArn=source, Topics=[name],
                   StartingPosition='LATEST', Enabled=False)
    for group in ['has space', 'has.dot', 'has/slash', 'é', 'x' * 129]:
        with pytest.raises(ClientError, match='InvalidParameterValueException'):
            api.create_event_source_mapping(
                **options, ProvisionedPollerConfig={
                    'MinimumPollers': 2, 'MaximumPollers': 10, 'PollerGroupName': group})
    group = 'Az_09-' + 'x' * 122
    expected = {'MinimumPollers': 2, 'MaximumPollers': 10, 'PollerGroupName': group}
    item = api.create_event_source_mapping(**options, ProvisionedPollerConfig=expected)
    uuid = item['UUID']
    assert item['ProvisionedPollerConfig'] == expected
    for patch in [{'MinimumPollers': 3}, {'MaximumPollers': 12},
                  {'PollerGroupName': name + '-moved'}]:
        expected.update(patch)
        changed = api.update_event_source_mapping(UUID=uuid, ProvisionedPollerConfig=patch)
        assert changed['ProvisionedPollerConfig'] == expected
        assert api.get_event_source_mapping(UUID=uuid)['ProvisionedPollerConfig'] == expected
    for patch in [{'PollerGroupName': 'bad.name'}, {'MaximumPollers': 2}]:
        with pytest.raises(ClientError, match='InvalidParameterValueException'):
            api.update_event_source_mapping(UUID=uuid, BatchSize=7, ProvisionedPollerConfig=patch)
        persisted = api.get_event_source_mapping(UUID=uuid)
        assert persisted['ProvisionedPollerConfig'] == expected
        assert persisted['BatchSize'] == item['BatchSize']
    removed = api.update_event_source_mapping(
        UUID=uuid, ProvisionedPollerConfig={'PollerGroupName': ''})
    config = removed['ProvisionedPollerConfig']
    assert not config.get('PollerGroupName')
    assert config['MinimumPollers'] == 3 and config['MaximumPollers'] == 12
    assert api.get_event_source_mapping(UUID=uuid)['ProvisionedPollerConfig'] == config


def test_poller_group_mapping_limit_and_deletion(retry_source, name):
    api, _, source, _, _ = retry_source
    native_create(api, name)
    options = dict(FunctionName=name, EventSourceArn=source,
                   StartingPosition='LATEST', Enabled=False)
    config = {'MinimumPollers': 1, 'MaximumPollers': 1, 'PollerGroupName': name}
    mappings = [api.create_event_source_mapping(
        **options, Topics=[f'{name}-{index}'], ProvisionedPollerConfig=config)
        for index in range(100)]
    with pytest.raises(ClientError):
        api.create_event_source_mapping(
            **options, Topics=[name + '-overflow'], ProvisionedPollerConfig=config)
    outside = api.create_event_source_mapping(
        **options, Topics=[name + '-outside'], ProvisionedPollerConfig={
            **config, 'PollerGroupName': name + '-other'})
    with pytest.raises(ClientError):
        api.update_event_source_mapping(
            UUID=outside['UUID'], ProvisionedPollerConfig={'PollerGroupName': name})
    assert api.get_event_source_mapping(UUID=outside['UUID'])['ProvisionedPollerConfig'] == outside['ProvisionedPollerConfig']
    # Updating a member does not count that member twice.
    api.update_event_source_mapping(UUID=mappings[0]['UUID'], ProvisionedPollerConfig={'MaximumPollers': 2})
    api.delete_event_source_mapping(UUID=mappings[0]['UUID'])
    moved = api.update_event_source_mapping(
        UUID=outside['UUID'], ProvisionedPollerConfig={'PollerGroupName': name})
    assert moved['ProvisionedPollerConfig'] == config
    with pytest.raises(ClientError):
        api.create_event_source_mapping(
            **options, Topics=[name + '-overflow'], ProvisionedPollerConfig=config)
    api.update_event_source_mapping(UUID=outside['UUID'], ProvisionedPollerConfig={'PollerGroupName': ''})
    replacement = api.create_event_source_mapping(
        **options, Topics=[name + '-overflow'], ProvisionedPollerConfig=config)
    assert replacement['ProvisionedPollerConfig'] == config
    api.delete_event_source_mapping(UUID=outside['UUID'])


def test_poller_group_aggregate_limit_and_failed_update_rollback(retry_source, name):
    api, _, source, _, _ = retry_source
    native_create(api, name)
    options = dict(FunctionName=name, EventSourceArn=source,
                   StartingPosition='LATEST', Enabled=False)
    config = {'MinimumPollers': 1, 'MaximumPollers': 1000, 'PollerGroupName': name}
    first = api.create_event_source_mapping(**options, Topics=[name + '-first'], ProvisionedPollerConfig=config)
    second = api.create_event_source_mapping(**options, Topics=[name + '-second'], ProvisionedPollerConfig=config)
    with pytest.raises(ClientError):
        api.create_event_source_mapping(**options, Topics=[name + '-overflow'], ProvisionedPollerConfig={
            **config, 'MaximumPollers': 1})
    with pytest.raises(ClientError):
        api.update_event_source_mapping(UUID=first['UUID'], BatchSize=7,
                                        ProvisionedPollerConfig={'MaximumPollers': 1001})
    persisted = api.get_event_source_mapping(UUID=first['UUID'])
    assert persisted['ProvisionedPollerConfig'] == config
    assert persisted['BatchSize'] == first['BatchSize']
    # Moving out releases capacity in the old group immediately.
    moved = api.update_event_source_mapping(
        UUID=second['UUID'], ProvisionedPollerConfig={'PollerGroupName': name + '-other'})
    increased = api.update_event_source_mapping(
        UUID=first['UUID'], ProvisionedPollerConfig={'MaximumPollers': 2000})
    assert increased['ProvisionedPollerConfig'] == {**config, 'MaximumPollers': 2000}
    with pytest.raises(ClientError):
        api.update_event_source_mapping(UUID=second['UUID'], ProvisionedPollerConfig={'PollerGroupName': name})
    assert api.get_event_source_mapping(UUID=second['UUID'])['ProvisionedPollerConfig'] == moved['ProvisionedPollerConfig']
    api.delete_event_source_mapping(UUID=first['UUID'])
    restored = api.update_event_source_mapping(
        UUID=second['UUID'], ProvisionedPollerConfig={'PollerGroupName': name})
    assert restored['ProvisionedPollerConfig'] == config
    replacement = api.create_event_source_mapping(
        **options, Topics=[name + '-overflow'], ProvisionedPollerConfig=config)
    assert replacement['ProvisionedPollerConfig'] == config


def test_group_pools_partition_workers_and_drains_both_topics(native, name, tmp_path):
    from confluent_kafka import Producer
    from confluent_kafka.admin import AdminClient, NewTopic
    from test_discovered_logs import until
    from test_lambda_msk import settled
    from test_msk_lifecycle import create_cluster, wait_active

    _, api, database = native
    kafka, source = create_cluster(api.meta.endpoint_url)
    brokers = wait_active(kafka, source)
    admin = AdminClient({'bootstrap.servers': brokers})
    producer = Producer({'bootstrap.servers': brokers})
    native_create(api, name, '''import os, time
from pathlib import Path
def handler(event, context):
 root = Path(os.environ['ROOT'])
 (root / ('started-' + next(iter(event['records'])))).touch()
 while not (root / 'release').exists():
  time.sleep(.02)
 return {}
''', Environment={'Variables': {'ROOT': str(tmp_path)}})
    api.update_function_configuration(FunctionName=name, Timeout=60)
    mappings = []
    try:
        for topic in [name, name + '-second']:
            admin.create_topics([NewTopic(topic, num_partitions=6, replication_factor=1)])[topic].result(20)
            for partition in range(6):
                producer.produce(topic, partition=partition, value=b'work')
            assert producer.flush(15) == 0
            item = api.create_event_source_mapping(
                FunctionName=name, EventSourceArn=source, Topics=[topic], StartingPosition='TRIM_HORIZON',
                BatchSize=1, ProvisionedPollerConfig={'MaximumPollers': 6, 'PollerGroupName': name})
            mappings.append(item['UUID'])
        try:
            until(lambda: len(list(tmp_path.glob('started-*'))) >= 10, timeout=40)
            assert len(list(tmp_path.glob('started-*'))) == 10
        finally:
            (tmp_path / 'release').touch()
        for uuid in mappings:
            settled(database, uuid, dict.fromkeys(range(6), 1))
        assert len(list(tmp_path.glob('started-*'))) == 12
    finally:
        for uuid in mappings:
            api.delete_event_source_mapping(UUID=uuid)
        api.delete_function(FunctionName=name)
        kafka.delete_cluster(ClusterArn=source)


def test_group_quota_spans_clusters_only_inside_source_vpc(retry_source, name, native, emulator):
    from test_msk_lifecycle import client, wait_active

    api, _, source, _, _ = retry_source
    endpoint = api.meta.endpoint_url
    ec2 = client('ec2', endpoint)
    kafka = client('kafka', endpoint)
    first = kafka.describe_cluster(ClusterArn=source)['ClusterInfo']
    subnet = first['BrokerNodeGroupInfo']['ClientSubnets'][0]
    vpc = ec2.describe_subnets(SubnetIds=[subnet])['Subnets'][0]['VpcId']
    other = ec2.create_vpc(CidrBlock='10.91.0.0/16')['Vpc']['VpcId']
    native_create(api, name)
    options = dict(FunctionName=name, Topics=[name], Enabled=False,
                   ProvisionedPollerConfig={'MaximumPollers': 2000, 'PollerGroupName': name})
    api.create_event_source_mapping(EventSourceArn=source, **options)
    native[0].terminate()
    native[0].wait(timeout=20)
    emulator('--docker', '/nonexistent/docker')
    wait_active(kafka, source)
    for index, network in enumerate([vpc, other]):
        subnet = ec2.create_subnet(VpcId=network, CidrBlock=f'10.{90+index}.1.0/24')['Subnet']['SubnetId']
        arn = kafka.create_cluster(
            ClusterName=f'sibling-{index}', KafkaVersion='3.9.x', NumberOfBrokerNodes=1,
            BrokerNodeGroupInfo={'ClientSubnets': [subnet], 'InstanceType': 'kafka.t3.small'},
            ClientAuthentication={'Unauthenticated': {'Enabled': True}},
            EncryptionInfo={'EncryptionInTransit': {'ClientBroker': 'PLAINTEXT', 'InCluster': True}})['ClusterArn']
        try:
            wait_active(kafka, arn)
            if network == vpc:
                with pytest.raises(ClientError, match='2000'):
                    api.create_event_source_mapping(EventSourceArn=arn, **options)
            else:
                item = api.create_event_source_mapping(EventSourceArn=arn, **options)
                api.delete_event_source_mapping(UUID=item['UUID'])
        finally:
            kafka.delete_cluster(ClusterArn=arn)


def test_concurrent_group_admission_reserves_final_capacity_once(retry_source, name):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    api, _, source, _, _ = retry_source
    native_create(api, name)
    barrier = Barrier(2)

    def create(index):
        barrier.wait(timeout=10)
        try:
            return api.create_event_source_mapping(
                FunctionName=name, EventSourceArn=source, Topics=[f'{name}-{index}'], Enabled=False,
                ProvisionedPollerConfig={'PollerGroupName': name, 'MaximumPollers': 1001})['UUID']
        except ClientError as error:
            assert error.response['Error']['Code'] == 'InvalidParameterValueException'
            assert '2000' in error.response['Error']['Message']
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(create, [1, 2]))
    assert results.count(None) == 1
    items = api.list_event_source_mappings(FunctionName=name)['EventSourceMappings']
    assert [item['UUID'] for item in items] == [result for result in results if result]
