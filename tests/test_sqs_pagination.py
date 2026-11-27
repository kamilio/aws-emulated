import json
import os
import xml.etree.ElementTree as ET

import boto3
import requests
from botocore.config import Config


NS = {"s": "http://queue.amazonaws.com/doc/2012-11-05/"}


def test_large_queue_catalog_requires_explicit_page_size_for_tokens(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get("AWS_MOCK_SQS_BINARY"))
    api = boto3.client("sqs", endpoint_url=endpoint, region_name="us-east-1",
                       aws_access_key_id="test", aws_secret_access_key="test",
                       config=Config(retries={"max_attempts": 0}))
    dlq = api.create_queue(QueueName="catalog-dead-letters")["QueueUrl"]
    arn = api.get_queue_attributes(QueueUrl=dlq, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    policy = json.dumps({"deadLetterTargetArn": arn, "maxReceiveCount": 2})
    sources = [api.create_queue(QueueName=f"source-{index:04}", Attributes={"RedrivePolicy": policy})["QueueUrl"]
               for index in range(1001)]
    for method, arguments, member, action in [
        (api.list_queues, {"QueueNamePrefix": "source-"}, "QueueUrls", "ListQueues"),
        (api.list_dead_letter_source_queues, {"QueueUrl": dlq}, "queueUrls", "ListDeadLetterSourceQueues"),
    ]:
        plain = method(**arguments)
        assert plain[member] == sources[:1000]
        assert "NextToken" not in plain
        first = method(MaxResults=1000, **arguments)
        assert first[member] == sources[:1000]
        last = method(MaxResults=1000, NextToken=first["NextToken"], **arguments)
        assert last[member] == sources[1000:]
        assert "NextToken" not in last
        small = method(MaxResults=1, **arguments)
        # A token can be resumed without requesting another continuation token.
        resumed = method(NextToken=small["NextToken"], **arguments)
        assert resumed[member] == sources[1:]
        assert "NextToken" not in resumed
        for maximum in [None, 1000]:
            data = {"Action": action, "Version": "2012-11-05", **arguments}
            if maximum is not None:
                data["MaxResults"] = maximum
            response = requests.post(endpoint, data=data, timeout=10)
            response.raise_for_status()
            root = ET.fromstring(response.content)
            assert [item.text for item in root.findall(".//s:QueueUrl", NS)] == sources[:1000]
            token = root.findtext(".//s:NextToken", namespaces=NS)
            assert bool(token) == (maximum is not None)
            if token:
                response = requests.post(endpoint, data={**data, "NextToken": token}, timeout=10)
                response.raise_for_status()
                last = ET.fromstring(response.content)
                assert [item.text for item in last.findall(".//s:QueueUrl", NS)] == sources[1000:]
                assert last.find(".//s:NextToken", NS) is None
