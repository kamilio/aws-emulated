import os
import uuid

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError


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
