import hashlib
import time

import pytest
from botocore.exceptions import ClientError


def test_send_receive_delete(sqs, queue):
    body = "Unicode message: λ, café, 日本語"
    sent = sqs.send_message(QueueUrl=queue, MessageBody=body)
    assert sent["MD5OfMessageBody"] == hashlib.md5(body.encode()).hexdigest()
    message = sqs.receive_message(QueueUrl=queue, WaitTimeSeconds=1)["Messages"][0]
    assert message["Body"] == body
    assert message["MessageId"] == sent["MessageId"]
    sqs.delete_message(QueueUrl=queue, ReceiptHandle=message["ReceiptHandle"])
    assert not sqs.receive_message(QueueUrl=queue).get("Messages")


def test_visibility_and_receipt_rotation(sqs, queue):
    sqs.send_message(QueueUrl=queue, MessageBody="retry")
    first = sqs.receive_message(QueueUrl=queue, VisibilityTimeout=30)["Messages"][0]
    assert not sqs.receive_message(QueueUrl=queue).get("Messages")
    sqs.change_message_visibility(
        QueueUrl=queue, ReceiptHandle=first["ReceiptHandle"], VisibilityTimeout=0
    )
    second = sqs.receive_message(
        QueueUrl=queue, MessageSystemAttributeNames=["All"]
    )["Messages"][0]
    assert second["MessageId"] == first["MessageId"]
    assert second["ReceiptHandle"] != first["ReceiptHandle"]
    assert second["Attributes"]["ApproximateReceiveCount"] == "2"
    sqs.delete_message(QueueUrl=queue, ReceiptHandle=second["ReceiptHandle"])


def test_long_poll_waits(sqs, queue):
    start = time.monotonic()
    assert not sqs.receive_message(QueueUrl=queue, WaitTimeSeconds=1).get("Messages")
    assert time.monotonic() - start >= 0.8


def test_message_attributes(sqs, queue):
    attributes = {
        "text": {"DataType": "String", "StringValue": "hello"},
        "binary": {"DataType": "Binary", "BinaryValue": b"\x00\xff\x10"},
        "number": {"DataType": "Number", "StringValue": "42"},
    }
    sent = sqs.send_message(QueueUrl=queue, MessageBody="attributes", MessageAttributes=attributes)
    received = sqs.receive_message(QueueUrl=queue, MessageAttributeNames=["All"])["Messages"][0]
    assert received["MessageAttributes"] == attributes
    assert received["MD5OfMessageAttributes"] == sent["MD5OfMessageAttributes"]


def test_queue_attributes_tags_and_idempotency(sqs, queue, name):
    assert sqs.create_queue(QueueName=name)["QueueUrl"] == queue
    sqs.set_queue_attributes(QueueUrl=queue, Attributes={"VisibilityTimeout": "7"})
    attrs = sqs.get_queue_attributes(QueueUrl=queue, AttributeNames=["All"])["Attributes"]
    assert attrs["VisibilityTimeout"] == "7"
    assert attrs["QueueArn"].endswith(f":{name}")
    sqs.tag_queue(QueueUrl=queue, Tags={"Environment": "local", "Delete": "yes"})
    sqs.untag_queue(QueueUrl=queue, TagKeys=["Delete"])
    assert sqs.list_queue_tags(QueueUrl=queue)["Tags"] == {"Environment": "local"}


def test_batch_partial_failure(sqs, queue):
    sqs.send_message(QueueUrl=queue, MessageBody="batch")
    receipt = sqs.receive_message(QueueUrl=queue)["Messages"][0]["ReceiptHandle"]
    result = sqs.delete_message_batch(
        QueueUrl=queue,
        Entries=[{"Id": "good", "ReceiptHandle": receipt}, {"Id": "bad", "ReceiptHandle": "invalid"}],
    )
    assert [entry["Id"] for entry in result["Successful"]] == ["good"]
    assert result["Failed"][0]["Id"] == "bad"
    assert result["Failed"][0]["SenderFault"] is True


def test_missing_queue_is_an_error(sqs, name):
    with pytest.raises(ClientError) as error:
        sqs.get_queue_url(QueueName=name)
    assert error.value.response["Error"]["Code"] in {
        "AWS.SimpleQueueService.NonExistentQueue", "QueueDoesNotExist"
    }


def test_fifo_deduplication_and_order(sqs, name):
    url = sqs.create_queue(
        QueueName=f"{name}.fifo",
        Attributes={"FifoQueue": "true", "ContentBasedDeduplication": "true"},
    )["QueueUrl"]
    try:
        first = sqs.send_message(QueueUrl=url, MessageBody="first", MessageGroupId="group")
        duplicate = sqs.send_message(QueueUrl=url, MessageBody="first", MessageGroupId="group")
        assert duplicate["MessageId"] == first["MessageId"]
        sqs.send_message(QueueUrl=url, MessageBody="second", MessageGroupId="group")
        messages = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10)["Messages"]
        assert [m["Body"] for m in messages] == ["first", "second"]
    finally:
        sqs.delete_queue(QueueUrl=url)


def test_regions_are_isolated(aws, sqs, name):
    url = sqs.create_queue(QueueName=name)["QueueUrl"]
    try:
        with pytest.raises(ClientError):
            aws("sqs", region="eu-west-1").get_queue_url(QueueName=name)
    finally:
        sqs.delete_queue(QueueUrl=url)


def test_delayed_delivery(sqs, queue):
    sqs.send_message(QueueUrl=queue, MessageBody="later", DelaySeconds=1)
    assert not sqs.receive_message(QueueUrl=queue).get("Messages")
    received = sqs.receive_message(QueueUrl=queue, WaitTimeSeconds=2)
    assert received["Messages"][0]["Body"] == "later"


def test_dead_letter_delivery(sqs, queue, name):
    import json

    dlq = sqs.create_queue(QueueName=f"{name}-dlq")["QueueUrl"]
    try:
        arn = sqs.get_queue_attributes(QueueUrl=dlq, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
        sqs.set_queue_attributes(
            QueueUrl=queue,
            Attributes={"RedrivePolicy": json.dumps({"deadLetterTargetArn": arn, "maxReceiveCount": 2})},
        )
        sqs.send_message(QueueUrl=queue, MessageBody="poison")
        for _ in range(2):
            assert sqs.receive_message(QueueUrl=queue, VisibilityTimeout=0)["Messages"][0]["Body"] == "poison"
        assert not sqs.receive_message(QueueUrl=queue).get("Messages")
        assert sqs.receive_message(QueueUrl=dlq)["Messages"][0]["Body"] == "poison"
    finally:
        sqs.set_queue_attributes(QueueUrl=queue, Attributes={"RedrivePolicy": ""})
        sqs.delete_queue(QueueUrl=dlq)


def test_batch_rejects_duplicate_ids_without_sending(sqs, queue):
    with pytest.raises(ClientError) as error:
        sqs.send_message_batch(QueueUrl=queue, Entries=[{"Id": "same", "MessageBody": "one"}, {"Id": "same", "MessageBody": "two"}])
    assert error.value.response["Error"]["Code"] in {"BatchEntryIdsNotDistinct", "AWS.SimpleQueueService.BatchEntryIdsNotDistinct"}
    assert not sqs.receive_message(QueueUrl=queue).get("Messages")


def test_concurrent_receivers_do_not_duplicate_visible_messages(sqs, queue):
    from concurrent.futures import ThreadPoolExecutor

    sqs.send_message_batch(QueueUrl=queue, Entries=[{"Id": str(i), "MessageBody": str(i)} for i in range(10)])
    with ThreadPoolExecutor(max_workers=10) as executor:
        results = list(executor.map(lambda _: sqs.receive_message(QueueUrl=queue), range(10)))
    ids = [m["MessageId"] for result in results for m in result.get("Messages", [])]
    assert len(ids) == len(set(ids)) == 10


def test_fifo_inflight_group_does_not_block_other_groups(sqs, name):
    url = sqs.create_queue(QueueName=f"{name}.fifo", Attributes={"FifoQueue": "true", "ContentBasedDeduplication": "true"})["QueueUrl"]
    try:
        for body, group in [("one", "a"), ("two", "a"), ("three", "b")]:
            sqs.send_message(QueueUrl=url, MessageBody=body, MessageGroupId=group)
        first = sqs.receive_message(QueueUrl=url)["Messages"][0]
        assert first["Body"] == "one"
        assert sqs.receive_message(QueueUrl=url)["Messages"][0]["Body"] == "three"
        assert not sqs.receive_message(QueueUrl=url).get("Messages")
        sqs.delete_message(QueueUrl=url, ReceiptHandle=first["ReceiptHandle"])
        assert sqs.receive_message(QueueUrl=url)["Messages"][0]["Body"] == "two"
    finally:
        sqs.delete_queue(QueueUrl=url)


@pytest.mark.parametrize("kind,value", [("String", "é" * 508), ("Binary", b"\xff" * 1016)])
def test_message_size_counts_attribute_bytes(sqs, queue, kind, value):
    sqs.set_queue_attributes(QueueUrl=queue, Attributes={"MaximumMessageSize": "1024"})
    field = "StringValue" if kind == "String" else "BinaryValue"
    attributes = {"x": {"DataType": kind, field: value}}
    # One body byte, one name byte, six type bytes, and 1,016 value bytes.
    sqs.send_message(QueueUrl=queue, MessageBody="a", MessageAttributes=attributes)
    with pytest.raises(ClientError) as error:
        sqs.send_message(QueueUrl=queue, MessageBody="ab", MessageAttributes=attributes)
    assert error.value.response["Error"]["Code"] == "InvalidParameterValue"
    messages = sqs.receive_message(QueueUrl=queue, MaxNumberOfMessages=10, MessageAttributeNames=["All"])["Messages"]
    assert len(messages) == 1 and messages[0]["MessageAttributes"] == attributes


def test_batch_total_size_is_atomic_and_counts_attributes(sqs, queue):
    attributes = {"x": {"DataType": "String", "StringValue": "v"}}
    entries = [{"Id": str(index), "MessageBody": "a" * (524288 - 8), "MessageAttributes": attributes} for index in range(2)]
    result = sqs.send_message_batch(QueueUrl=queue, Entries=entries)
    assert len(result["Successful"]) == 2
    sqs.purge_queue(QueueUrl=queue)
    entries[1]["MessageBody"] += "a"
    with pytest.raises(ClientError) as error:
        sqs.send_message_batch(QueueUrl=queue, Entries=entries)
    assert error.value.response["Error"]["Code"] in {"BatchRequestTooLong", "AWS.SimpleQueueService.BatchRequestTooLong"}
    assert not sqs.receive_message(QueueUrl=queue).get("Messages")


def test_batch_queue_size_failure_does_not_reject_valid_entry(sqs, queue):
    sqs.set_queue_attributes(QueueUrl=queue, Attributes={"MaximumMessageSize": "1024"})
    result = sqs.send_message_batch(QueueUrl=queue, Entries=[{"Id": "good", "MessageBody": "ok"}, {"Id": "large", "MessageBody": "x" * 1025}])
    assert [m["Id"] for m in result["Successful"]] == ["good"]
    assert result["Failed"][0]["Code"] == "InvalidParameterValue"
