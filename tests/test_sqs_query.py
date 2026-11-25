import os
import xml.etree.ElementTree as ET

import requests


NS = {"s": "http://queue.amazonaws.com/doc/2012-11-05/"}


def query(action, **parameters):
    response = requests.post(
        os.environ.get("AWS_ENDPOINT_URL", "http://127.0.0.1:4566"),
        data={"Action": action, "Version": "2012-11-05", **parameters},
        timeout=10,
    )
    response.raise_for_status()
    return ET.fromstring(response.content)


def test_query_queue_and_message_roundtrip(name):
    response = query("CreateQueue", QueueName=name)
    url = response.findtext(".//s:QueueUrl", namespaces=NS)
    assert url
    try:
        query("TagQueue", QueueUrl=url, **{"Tag.1.Key": "Environment", "Tag.1.Value": "local"})
        tags = query("ListQueueTags", QueueUrl=url)
        assert tags.findtext(".//s:Tag/s:Key", namespaces=NS) == "Environment"
        assert tags.findtext(".//s:Tag/s:Value", namespaces=NS) == "local"
        query("SendMessage", QueueUrl=url, MessageBody="xml <>& message", **{
            "MessageAttribute.1.Name": "kind",
            "MessageAttribute.1.Value.DataType": "String",
            "MessageAttribute.1.Value.StringValue": "<&value>",
        })
        message = query("ReceiveMessage", QueueUrl=url, **{"MessageAttributeName.1": "All"})
        assert message.findtext(".//s:Message/s:Body", namespaces=NS) == "xml <>& message"
        assert message.findtext(".//s:MessageAttribute/s:Name", namespaces=NS) == "kind"
        assert message.findtext(".//s:MessageAttribute/s:Value/s:StringValue", namespaces=NS) == "<&value>"
        receipt = message.findtext(".//s:ReceiptHandle", namespaces=NS)
        query("DeleteMessage", QueueUrl=url, ReceiptHandle=receipt)
    finally:
        query("DeleteQueue", QueueUrl=url)


def test_query_batch_results(queue):
    result = query("SendMessageBatch", QueueUrl=queue, **{
        "SendMessageBatchRequestEntry.1.Id": "first",
        "SendMessageBatchRequestEntry.1.MessageBody": "one",
        "SendMessageBatchRequestEntry.2.Id": "second",
        "SendMessageBatchRequestEntry.2.MessageBody": "two",
    })
    assert [entry.findtext("s:Id", namespaces=NS) for entry in result.findall(".//s:SendMessageBatchResultEntry", NS)] == ["first", "second"]


def test_json_errors_include_legacy_code_for_terraform(name):
    response = requests.post(
        os.environ.get("AWS_ENDPOINT_URL", "http://127.0.0.1:4566"),
        headers={"X-Amz-Target": "AmazonSQS.GetQueueUrl", "Content-Type": "application/x-amz-json-1.0"},
        json={"QueueName": name},
        timeout=10,
    )
    assert response.status_code == 400
    assert response.json()["__type"] == "QueueDoesNotExist"
    assert response.headers["x-amzn-query-error"] == "AWS.SimpleQueueService.NonExistentQueue;Sender"


def test_oversized_batch_has_legacy_query_error(queue):
    response = requests.post(
        os.environ.get("AWS_ENDPOINT_URL", "http://127.0.0.1:4566"),
        data={"Action": "SendMessageBatch", "Version": "2012-11-05", "QueueUrl": queue,
              "SendMessageBatchRequestEntry.1.Id": "a", "SendMessageBatchRequestEntry.1.MessageBody": "x" * 524288,
              "SendMessageBatchRequestEntry.2.Id": "b", "SendMessageBatchRequestEntry.2.MessageBody": "x" * 524289},
        timeout=10,
    )
    assert response.status_code == 400
    assert ET.fromstring(response.content).findtext(".//s:Code", namespaces=NS) == "AWS.SimpleQueueService.BatchRequestTooLong"
    assert not query("ReceiveMessage", QueueUrl=queue).findall(".//s:Message", NS)
