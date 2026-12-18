"""Native SNS PublishBatch validates the whole batch before delivering messages."""

import pytest
from botocore.exceptions import ClientError

from test_sns import client, messages, queue


@pytest.fixture
def batch_topic(emulator):
    _, endpoint, _ = emulator()
    sns, sqs = client(endpoint, "sns"), client(endpoint, "sqs")
    topic = sns.create_topic(Name="batch")["TopicArn"]
    url, arn = queue(sqs, "batch")
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn,
                  Attributes={"RawMessageDelivery": "true"})
    return sns, sqs, topic, url


def test_publish_batch_request_errors_deliver_nothing(batch_topic):
    sns, sqs, topic, url = batch_topic
    first = {"Id": "first", "Message": "must not be delivered"}
    invalid = [
        ("EmptyBatchRequest", []),
        ("TooManyEntriesInBatchRequest", [
            {"Id": str(index), "Message": "message"} for index in range(11)
        ]),
        ("BatchEntryIdsNotDistinct", [first, dict(first, Message="duplicate")]),
        ("BatchRequestTooLong", [first, {"Id": "large", "Message": "x" * 262144}]),
    ]
    invalid += [("InvalidBatchEntryId", [first, {"Id": value, "Message": "invalid"}])
                for value in ("", "bad id", "bad.id", "λ", "x" * 81)]
    for code, entries in invalid:
        with pytest.raises(ClientError) as error:
            sns.publish_batch(TopicArn=topic, PublishBatchRequestEntries=entries)
        assert error.value.response["Error"]["Code"] == code
        assert error.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
        assert not sqs.receive_message(QueueUrl=url, WaitTimeSeconds=1).get("Messages")


def test_publish_batch_accepts_ten_entries_and_id_boundary(batch_topic):
    sns, sqs, topic, url = batch_topic
    entries = [{"Id": f"entry_{index}-ok", "Message": f"message-{index}"}
               for index in range(10)]
    entries[-1]["Id"] = "A" * 78 + "_-"
    result = sns.publish_batch(TopicArn=topic, PublishBatchRequestEntries=entries)
    assert result.get("Failed", []) == []
    assert {item["Id"] for item in result["Successful"]} == {item["Id"] for item in entries}
    assert len({item["MessageId"] for item in result["Successful"]}) == 10
    assert sorted(item["Body"] for item in messages(sqs, url, count=10)) == [
        f"message-{index}" for index in range(10)
    ]


@pytest.mark.parametrize("attributes,attribute_bytes", [
    ({}, 0),
    ({"kind": {"DataType": "String", "StringValue": "café"}}, 4 + 6 + 5),
    ({"data": {"DataType": "Binary", "BinaryValue": b"\x00\xff\x10"}}, 4 + 6 + 3),
])
def test_publish_batch_utf8_and_attribute_size_boundary(batch_topic, attributes, attribute_bytes):
    sns, sqs, topic, url = batch_topic
    remaining = 262144 - len("first".encode("utf-8")) - attribute_bytes
    body = "λ" * (remaining // 2) + "x" * (remaining % 2)
    entries = [
        {"Id": "first", "Message": "first"},
        {"Id": "boundary", "Message": body, "MessageAttributes": attributes},
    ]
    assert sum(len(entry["Message"].encode("utf-8")) for entry in entries) + attribute_bytes == 262144

    oversized = [entries[0], dict(entries[1], Message=body + "x")]
    with pytest.raises(ClientError) as error:
        sns.publish_batch(TopicArn=topic, PublishBatchRequestEntries=oversized)
    assert error.value.response["Error"]["Code"] == "BatchRequestTooLong"
    assert error.value.response["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert not sqs.receive_message(QueueUrl=url, WaitTimeSeconds=1).get("Messages")

    result = sns.publish_batch(TopicArn=topic, PublishBatchRequestEntries=entries)
    assert result.get("Failed", []) == []
    assert {item["Id"] for item in result["Successful"]} == {"first", "boundary"}
    delivered = messages(sqs, url, count=2)
    assert sorted(item["Body"] for item in delivered) == sorted(["first", body])
    boundary, = [item for item in delivered if item["Body"] == body]
    assert boundary.get("MessageAttributes", {}) == attributes
