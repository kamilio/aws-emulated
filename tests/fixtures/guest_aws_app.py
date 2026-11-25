"""Run inside the guest with real AWS and Kafka clients; expose the outcome over HTTP."""
import json
import os
import traceback
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import boto3
from botocore.config import Config
from kafka import KafkaConsumer, KafkaProducer


def exchange(config):
    def client(service):
        return boto3.client(service, endpoint_url=config["endpoint"], region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test", config=Config(proxies={}, connect_timeout=5, read_timeout=15, retries={"max_attempts": 0}))

    sqs = client("sqs")
    queue = sqs.get_queue_url(QueueName="guest-input")["QueueUrl"]
    assert queue == config["input_queue"]
    # Use the returned URL directly as the endpoint as well, so SDK endpoint
    # precedence cannot hide a queue URL that is unreachable from the guest.
    sqs_at_queue = boto3.client("sqs", endpoint_url=queue, region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test", config=Config(proxies={}, retries={"max_attempts": 0}))
    messages = sqs_at_queue.receive_message(QueueUrl=queue, WaitTimeSeconds=10)["Messages"]
    payload = messages[0]["Body"]
    sqs_at_queue.delete_message(QueueUrl=queue, ReceiptHandle=messages[0]["ReceiptHandle"])
    sqs.send_message(QueueUrl=config["output_queue"], MessageBody="guest:" + payload)

    brokers = client("kafka").get_bootstrap_brokers(ClusterArn=config["cluster"])["BootstrapBrokerString"]
    assert brokers == config["brokers"]
    consumer = KafkaConsumer("guest-input", bootstrap_servers=brokers.split(","), group_id="guest-application", auto_offset_reset="earliest", enable_auto_commit=False, consumer_timeout_ms=20000)
    try:
        message = next(consumer)
        assert message.value.decode() == payload
        consumer.commit()
    finally:
        consumer.close()
    producer = KafkaProducer(bootstrap_servers=brokers.split(","), acks="all", compression_type="gzip")
    try:
        producer.send("guest-output", key=b"guest", value=message.value).get(timeout=20)
        producer.flush(timeout=20)
    finally:
        producer.close(timeout=10)
    return {"payload": payload, "brokers": brokers, "queue": queue}


os.chdir(Path(__file__).parent)
try:
    result = exchange(json.loads(Path("config.json").read_text()))
except Exception:
    result = {"error": traceback.format_exc()}
Path("index.html").write_text(json.dumps(result))
ThreadingHTTPServer(("0.0.0.0", 8080), SimpleHTTPRequestHandler).serve_forever()
