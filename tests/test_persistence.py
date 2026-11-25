import json
import re
import subprocess
import time
from pathlib import Path

import boto3
import requests


def test_queue_messages_and_receipts_survive_process_crash(tmp_path):
    metadata = json.loads(subprocess.check_output(["cargo", "metadata", "--no-deps", "--format-version", "1"]))
    binary = Path(metadata["target_directory"]) / "debug" / "aws-mock"
    database = tmp_path / "state.sqlite"
    log = tmp_path / "server.log"
    process = None

    def start(bind):
        nonlocal process
        with log.open("w") as output:
            process = subprocess.Popen([str(binary), "--bind", bind, "--data", str(database)], stdout=output, stderr=output)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            assert process.poll() is None, log.read_text()
            match = re.search(r"address=(127\.0\.0\.1:\d+)", log.read_text())
            if match:
                endpoint = f"http://{match.group(1)}"
                try:
                    if requests.get(f"{endpoint}/health", timeout=1).status_code == 200:
                        return endpoint
                except requests.ConnectionError:
                    pass
            time.sleep(0.05)
        raise AssertionError(f"Server did not start: {log.read_text()}")

    try:
        endpoint = start("127.0.0.1:0")
        sqs = boto3.client("sqs", endpoint_url=endpoint, region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
        url = sqs.create_queue(QueueName="persistent", tags={"Environment": "local"})["QueueUrl"]
        first = sqs.send_message(QueueUrl=url, MessageBody="in flight")["MessageId"]
        receipt = sqs.receive_message(QueueUrl=url, VisibilityTimeout=30)["Messages"][0]["ReceiptHandle"]
        second = sqs.send_message(QueueUrl=url, MessageBody="available")["MessageId"]
        process.kill()
        process.wait(timeout=10)
        assert start(endpoint.removeprefix("http://")) == endpoint
        assert sqs.get_queue_url(QueueName="persistent")["QueueUrl"] == url
        assert sqs.list_queue_tags(QueueUrl=url)["Tags"] == {"Environment": "local"}
        received = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10)["Messages"]
        assert [m["MessageId"] for m in received] == [second]
        sqs.change_message_visibility(QueueUrl=url, ReceiptHandle=receipt, VisibilityTimeout=0)
        assert sqs.receive_message(QueueUrl=url)["Messages"][0]["MessageId"] == first
        sqs.delete_queue(QueueUrl=url)
    finally:
        if process is not None and process.poll() is None:
            process.terminate()
            process.wait(timeout=10)
