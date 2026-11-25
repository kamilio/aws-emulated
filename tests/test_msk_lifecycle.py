import json
import os
import re
import signal
import socket
import sqlite3
import subprocess
import time
from pathlib import Path

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic


@pytest.fixture
def emulator(tmp_path):
    metadata = json.loads(subprocess.check_output(["cargo", "metadata", "--no-deps", "--format-version", "1"]))
    binary = Path(metadata["target_directory"]) / "debug" / "aws-mock"
    redpanda = os.environ.get("AWS_MOCK_REDPANDA", str(Path(".tools/redpanda/run").resolve()))
    database = tmp_path / "state.sqlite"
    log = tmp_path / "server.log"
    processes = []
    endpoint = None

    def start():
        nonlocal endpoint
        with log.open("w") as output:
            process = subprocess.Popen([str(binary), "--bind", endpoint.removeprefix("http://") if endpoint else "127.0.0.1:0", "--data", str(database), "--redpanda", redpanda], stdout=output, stderr=output)
        processes.append(process)
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            assert process.poll() is None, log.read_text()
            match = re.search(r"address=(127\.0\.0\.1:\d+)", log.read_text())
            if match:
                endpoint = f"http://{match.group(1)}"
                try:
                    if requests.get(f"{endpoint}/health", timeout=1).status_code == 200:
                        return process, endpoint, database
                except requests.ConnectionError:
                    pass
            time.sleep(0.05)
        raise AssertionError(log.read_text())

    yield start
    for process in processes:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=30)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=10)
                raise


def client(service, endpoint):
    return boto3.client(service, endpoint_url=endpoint, region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test", config=Config(retries={"max_attempts": 0}))


def create_cluster(endpoint):
    ec2 = client("ec2", endpoint)
    vpc = ec2.create_vpc(CidrBlock="10.90.0.0/16")["Vpc"]["VpcId"]
    subnet = ec2.create_subnet(VpcId=vpc, CidrBlock="10.90.0.0/24")["Subnet"]["SubnetId"]
    kafka = client("kafka", endpoint)
    arn = kafka.create_cluster(ClusterName="persistence", KafkaVersion="3.9.x", NumberOfBrokerNodes=1, BrokerNodeGroupInfo={"ClientSubnets": [subnet], "InstanceType": "kafka.t3.small"}, ClientAuthentication={"Unauthenticated": {"Enabled": True}}, EncryptionInfo={"EncryptionInTransit": {"ClientBroker": "PLAINTEXT", "InCluster": True}})["ClusterArn"]
    return kafka, arn


def wait_active(kafka, arn):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        info = kafka.describe_cluster(ClusterArn=arn)["ClusterInfo"]
        assert info["State"] != "FAILED", info
        if info["State"] == "ACTIVE":
            return kafka.get_bootstrap_brokers(ClusterArn=arn)["BootstrapBrokerString"]
        time.sleep(0.1)
    raise AssertionError("Cluster startup timed out")


def assert_closed(ports):
    deadline = time.monotonic() + 10
    pending = set(ports)
    while pending and time.monotonic() < deadline:
        for port in list(pending):
            with socket.socket() as sock:
                sock.settimeout(0.1)
                if sock.connect_ex(("127.0.0.1", port)) != 0:
                    pending.remove(port)
        if pending:
            time.sleep(0.05)
    assert not pending, f"Ports are still listening: {pending}"


@pytest.mark.parametrize("crash", [False, True], ids=["graceful", "crash"])
def test_broker_messages_and_offsets_survive_restart(emulator, crash):
    process, endpoint, database = emulator()
    kafka, arn = create_cluster(endpoint)
    brokers = wait_active(kafka, arn)
    topic = "persistent"
    admin = AdminClient({"bootstrap.servers": brokers})
    admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])[topic].result(timeout=10)
    producer = Producer({"bootstrap.servers": brokers, "acks": "all"})
    errors = []
    for value in (b"committed", b"unread"):
        producer.produce(topic, value=value, on_delivery=lambda error, _: errors.append(error) if error else None)
    assert producer.flush(10) == 0
    assert not errors
    settings = {"bootstrap.servers": brokers, "group.id": "persistent-group", "auto.offset.reset": "earliest", "enable.auto.commit": False}
    consumer = Consumer(settings)
    try:
        consumer.assign([TopicPartition(topic, 0, 0)])
        message = consumer.poll(10)
        assert message is not None and not message.error()
        assert message.value() == b"committed"
        consumer.commit(message=message, asynchronous=False)
    finally:
        consumer.close()
    del producer, admin
    with sqlite3.connect(database) as db:
        ports = [port for broker in json.loads(db.execute("SELECT brokers FROM msk_clusters").fetchone()[0]) for port in broker.values()]
    process.send_signal(signal.SIGKILL if crash else signal.SIGTERM)
    process.wait(timeout=30)
    _, restored_endpoint, _ = emulator()
    assert restored_endpoint == endpoint
    assert wait_active(kafka, arn) == brokers
    consumer = Consumer(settings)
    try:
        consumer.assign([TopicPartition(topic, 0)])
        message = consumer.poll(10)
        assert message is not None and not message.error(), message
        assert message.value() == b"unread"
    finally:
        consumer.close()
    kafka.delete_cluster(ClusterArn=arn)
    assert_closed(ports)
    assert not list(database.with_suffix(".msk").iterdir())


def test_delete_during_startup_releases_brokers(emulator):
    _, endpoint, database = emulator()
    kafka, arn = create_cluster(endpoint)
    with sqlite3.connect(database) as db:
        ports = [port for broker in json.loads(db.execute("SELECT brokers FROM msk_clusters").fetchone()[0]) for port in broker.values()]
    kafka.delete_cluster(ClusterArn=arn)
    with pytest.raises(ClientError) as error:
        kafka.describe_cluster(ClusterArn=arn)
    assert error.value.response["Error"]["Code"] == "NotFoundException"
    assert_closed(ports)
    time.sleep(0.3)
    assert not list(database.with_suffix(".msk").iterdir())


def test_broker_failure_is_reported_and_connections_close(emulator):
    _, endpoint, database = emulator()
    kafka, arn = create_cluster(endpoint)
    wait_active(kafka, arn)
    with sqlite3.connect(database) as db:
        ports = [port for broker in json.loads(db.execute("SELECT brokers FROM msk_clusters").fetchone()[0]) for port in broker.values()]
    pidfile = next(database.with_suffix(".msk").glob("*/0/data/pid.lock"))
    os.kill(int(pidfile.read_text()), signal.SIGKILL)
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        info = kafka.describe_cluster_v2(ClusterArn=arn)["ClusterInfo"]
        if info["State"] == "FAILED":
            break
        time.sleep(0.1)
    assert info["State"] == "FAILED", info
    assert info["StateInfo"]["Code"] == "BROKER_EXITED"
    with pytest.raises(ClientError):
        kafka.get_bootstrap_brokers(ClusterArn=arn)
    assert_closed(ports)
    kafka.delete_cluster(ClusterArn=arn)


def test_restart_finishes_interrupted_deletion(emulator):
    process, endpoint, database = emulator()
    kafka, arn = create_cluster(endpoint)
    wait_active(kafka, arn)
    # Inject a crash at the persisted DELETING state, before broker cleanup.
    with sqlite3.connect(database) as db:
        db.execute("UPDATE msk_clusters SET info=json_set(info, '$.state', 'DELETING') WHERE arn=?", [arn])
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert kafka.list_clusters()["ClusterInfoList"] == []
    assert not list(database.with_suffix(".msk").iterdir())


def test_second_process_cannot_open_live_state(emulator):
    process, endpoint, database = emulator()
    metadata = json.loads(subprocess.check_output(["cargo", "metadata", "--no-deps", "--format-version", "1"]))
    binary = Path(metadata["target_directory"]) / "debug" / "aws-mock"
    result = subprocess.run([str(binary), "--bind", "127.0.0.1:0", "--data", str(database)], capture_output=True, text=True, timeout=5)
    assert result.returncode != 0
    assert "State is already in use" in result.stderr
    assert process.poll() is None
    assert requests.get(f"{endpoint}/health", timeout=1).status_code == 200
