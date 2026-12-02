import json
import re
import subprocess
import time
from pathlib import Path

import requests

import os
import uuid

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError


def pytest_configure():
    Path(".work").mkdir(exist_ok=True)


@pytest.fixture
def name():
    return f"rust-compat-{uuid.uuid4().hex[:12]}"


@pytest.fixture
def aws():
    endpoint = os.environ.get("AWS_ENDPOINT_URL", "http://127.0.0.1:4566")
    verify = os.environ.get("AWS_CA_BUNDLE", True)
    session = boto3.Session(
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name="us-east-1",
    )

    def client(service, region="us-east-1"):
        return session.client(
            service,
            region_name=region,
            endpoint_url=endpoint,
            verify=verify,
            config=Config(retries={"max_attempts": 0}, connect_timeout=5, read_timeout=30),
        )

    return client


@pytest.fixture
def sqs(aws):
    return aws("sqs")


@pytest.fixture
def queue(sqs, name):
    url = sqs.create_queue(QueueName=name)["QueueUrl"]
    yield url
    sqs.delete_queue(QueueUrl=url)


@pytest.fixture
def network(aws):
    ec2 = aws("ec2")
    vpc = ec2.create_vpc(CidrBlock="10.88.0.0/16")["Vpc"]["VpcId"]
    subnets = []
    try:
        for index, zone in enumerate(["us-east-1a", "us-east-1b"]):
            subnet = ec2.create_subnet(
                VpcId=vpc, CidrBlock=f"10.88.{index}.0/24", AvailabilityZone=zone
            )["Subnet"]["SubnetId"]
            subnets.append(subnet)
        yield vpc, subnets
    finally:
        for subnet in subnets:
            try:
                ec2.delete_subnet(SubnetId=subnet)
            except ClientError as error:
                if error.response["Error"]["Code"] != "InvalidSubnetID.NotFound":
                    raise
        ec2.delete_vpc(VpcId=vpc)


@pytest.fixture
def emulator(tmp_path):
    metadata = json.loads(subprocess.check_output(["cargo", "metadata", "--no-deps", "--format-version", "1"]))
    binary = Path(os.environ.get("AWS_MOCK_BINARY", str(Path(metadata["target_directory"]) / "debug" / "aws-mock")))
    database = tmp_path / "state.sqlite"
    log = tmp_path / "server.log"
    processes = []
    endpoint = None
    extra_arguments = ()

    def start(*arguments, bind="127.0.0.1", executable=None):
        nonlocal endpoint, extra_arguments
        if arguments:
            extra_arguments = arguments
        executable = str(executable or binary)
        help_text = subprocess.check_output([executable, "--help"], text=True)
        supports_brokers = "--redpanda" in help_text
        command = [executable, "--bind", endpoint.removeprefix("http://") if endpoint else f"{bind}:0", "--data", str(database)]
        if ("--lambda-docker" in help_text and os.environ.get("AWS_MOCK_TEST_LAMBDA") == "1"
                and "AWS_MOCK_LAMBDA_DOCKER" not in os.environ and "--lambda-docker" not in extra_arguments):
            command.append("--lambda-docker")
        if supports_brokers:
            redpanda = os.environ.get("AWS_MOCK_REDPANDA", str(Path(".tools/redpanda/run").resolve()))
            command += ["--redpanda", redpanda]
        with log.open("w") as output:
            process = subprocess.Popen([*command, *extra_arguments], stdout=output, stderr=output)
        processes.append(process)
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            assert process.poll() is None, log.read_text()
            match = re.search(r"address=([0-9.]+:\d+)", log.read_text())
            if match:
                endpoint = f"http://{match.group(1)}"
                try:
                    if requests.get(f"{endpoint}/health", timeout=1).status_code == 200:
                        return process, endpoint, database
                except requests.ConnectionError:
                    pass
            time.sleep(0.05)
        raise AssertionError(log.read_text())

    def stop():
        for process in processes:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=10)
                    raise

    start.stop = stop
    yield start
    stop()
