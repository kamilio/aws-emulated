import time
import uuid

import pytest
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic


@pytest.fixture
def cluster(aws, network, name):
    kafka = aws("kafka")
    _, subnets = network
    created = kafka.create_cluster(
        ClusterName=name,
        KafkaVersion="3.9.x",
        NumberOfBrokerNodes=2,
        BrokerNodeGroupInfo={"ClientSubnets": subnets, "InstanceType": "kafka.t3.small", "StorageInfo": {"EbsStorageInfo": {"VolumeSize": 10}}},
        ClientAuthentication={"Unauthenticated": {"Enabled": True}},
        EncryptionInfo={"EncryptionInTransit": {"ClientBroker": "PLAINTEXT", "InCluster": True}},
        Tags={"Environment": "local"},
    )
    arn = created["ClusterArn"]
    try:
        deadline = time.monotonic() + 90
        while True:
            info = kafka.describe_cluster(ClusterArn=arn)["ClusterInfo"]
            if info["State"] == "ACTIVE":
                break
            assert info["State"] != "FAILED", info
            assert time.monotonic() < deadline, info
            time.sleep(0.2)
        yield kafka, arn
    finally:
        kafka.delete_cluster(ClusterArn=arn)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            try:
                kafka.describe_cluster(ClusterArn=arn)
            except ClientError as error:
                if error.response["Error"]["Code"] == "NotFoundException":
                    break
                raise
            time.sleep(0.2)
        else:
            raise AssertionError("MSK cluster was not deleted")


def test_cluster_tags_and_real_kafka(cluster, name, aws):
    kafka, arn = cluster
    info = kafka.describe_cluster(ClusterArn=arn)["ClusterInfo"]
    assert info["NumberOfBrokerNodes"] == 2
    with pytest.raises(ClientError) as error:
        aws("ec2").delete_subnet(SubnetId=info["BrokerNodeGroupInfo"]["ClientSubnets"][0])
    assert error.value.response["Error"]["Code"] == "DependencyViolation"
    v2 = kafka.describe_cluster_v2(ClusterArn=arn)["ClusterInfo"]
    assert v2["ClusterType"] == "PROVISIONED"
    assert v2["Provisioned"]["NumberOfBrokerNodes"] == 2
    assert v2["CreationTime"] == info["CreationTime"]
    listed = kafka.list_clusters_v2(ClusterNameFilter=name)["ClusterInfoList"]
    assert [item["ClusterArn"] for item in listed] == [arn]
    assert listed[0]["Provisioned"]["CurrentBrokerSoftwareInfo"]["KafkaVersion"] == "3.9.x"
    assert info["Tags"] == {"Environment": "local"}
    kafka.tag_resource(ResourceArn=arn, Tags={"Service": "app"})
    assert kafka.list_tags_for_resource(ResourceArn=arn)["Tags"]["Service"] == "app"
    brokers = kafka.get_bootstrap_brokers(ClusterArn=arn)["BootstrapBrokerString"]
    assert brokers
    admin = AdminClient({"bootstrap.servers": brokers, "socket.timeout.ms": 5000})
    future = admin.create_topics([NewTopic(name, num_partitions=2, replication_factor=2)], request_timeout=10)[name]
    future.result(timeout=15)
    metadata = admin.list_topics(name, timeout=10)
    assert len(metadata.brokers) == 2
    assert len(metadata.topics[name].partitions) == 2
    producer = Producer({"bootstrap.servers": brokers, "message.timeout.ms": 10000, "compression.type": "gzip"})
    failures = []
    producer.produce(name, key=b"key", value="Kafka message: λ".encode(), on_delivery=lambda error, _: failures.append(error) if error else None)
    assert producer.flush(15) == 0
    assert failures == []
    consumer = Consumer({"bootstrap.servers": brokers, "group.id": uuid.uuid4().hex, "auto.offset.reset": "earliest", "enable.auto.commit": False, "group.protocol": "classic"})
    try:
        consumer.subscribe([name])
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is not None:
                assert not message.error(), message.error()
                assert message.key() == b"key"
                assert message.value() == "Kafka message: λ".encode()
                consumer.commit(message=message, asynchronous=False)
                break
        else:
            raise AssertionError("Kafka consumer received no message")
    finally:
        consumer.close()


def test_configuration_revision_and_missing_errors(aws, name):
    kafka = aws("kafka")
    created = kafka.create_configuration(Name=name, KafkaVersions=["3.9.x"], ServerProperties=b"auto.create.topics.enable=true\n")
    arn = created["Arn"]
    try:
        updated = kafka.update_configuration(Arn=arn, ServerProperties=b"auto.create.topics.enable=false\n", Description="disable auto creation")
        assert updated["LatestRevision"]["Revision"] == 2
        old = kafka.describe_configuration_revision(Arn=arn, Revision=1)
        new = kafka.describe_configuration_revision(Arn=arn, Revision=2)
        assert old["ServerProperties"] == b"auto.create.topics.enable=true\n"
        assert new["ServerProperties"] == b"auto.create.topics.enable=false\n"
        assert new["Description"] == "disable auto creation"
    finally:
        kafka.delete_configuration(Arn=arn)
    deadline = time.monotonic() + 30
    while True:
        try:
            info = kafka.describe_configuration(Arn=arn)
        except ClientError as error:
            assert error.response["Error"]["Code"] == "BadRequestException"
            assert "Configuration ARN does not exist" in error.response["Error"]["Message"]
            break
        assert info["State"] == "DELETING"
        assert time.monotonic() < deadline, info
        time.sleep(0.1)
    with pytest.raises(ClientError) as error:
        kafka.delete_configuration(Arn=arn)
    assert error.value.response["Error"]["Code"] == "BadRequestException"
    assert "Configuration ARN does not exist" in error.value.response["Error"]["Message"]


@pytest.mark.parametrize('compressed', [False, True])
def test_rest_configuration_routing_and_compressed_bodies(emulator, name, compressed):
    import base64
    import gzip
    import json
    import requests
    from test_rds import client

    _, endpoint, _ = emulator()
    if compressed and 'cloudwatch' not in requests.get(endpoint + '/health', timeout=5).json()['services']:
        pytest.skip('Shared gzip decoding is enabled by the CloudWatch module')
    api = client(endpoint, 'kafka')
    properties = b'auto.create.topics.enable=true\n'
    body = json.dumps({'name': name, 'kafkaVersions': ['3.9.x'], 'serverProperties': base64.b64encode(properties).decode()}).encode()
    headers = {'Content-Type': 'application/json'}
    if compressed:
        body = gzip.compress(body)
        headers['Content-Encoding'] = 'gzip'
    response = requests.post(endpoint + '/v1/configurations', data=body, headers=headers, timeout=5)
    assert response.status_code == 200, response.text
    assert response.headers['content-type'] == 'application/json'
    arn = response.json()['arn']
    assert api.describe_configuration_revision(Arn=arn, Revision=1)['ServerProperties'] == properties
    assert api.describe_configuration(Arn=arn)['Name'] == name
    api.delete_configuration(Arn=arn)
