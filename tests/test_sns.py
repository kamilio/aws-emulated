import base64
import concurrent.futures
import json
import sqlite3
import time

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError


def client(endpoint, service, account="test", region="us-east-1"):
    return boto3.client(service, endpoint_url=endpoint, aws_access_key_id=account, aws_secret_access_key="test", region_name=region, config=Config(retries={"max_attempts": 0}, read_timeout=30))


def queue(sqs, name):
    url = sqs.create_queue(QueueName=name, **({"Attributes": {"FifoQueue": "true"}} if name.endswith(".fifo") else {}))["QueueUrl"]
    arn = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    return url, arn


def messages(sqs, url, count=1, wait=2):
    result = []
    deadline = time.monotonic() + wait + 5
    while len(result) < count and time.monotonic() < deadline:
        response = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10, WaitTimeSeconds=wait, MessageAttributeNames=["All"], MessageSystemAttributeNames=["All"])
        for message in response.get("Messages", []):
            result.append(message)
            sqs.delete_message(QueueUrl=url, ReceiptHandle=message["ReceiptHandle"])
        if not response.get("Messages"):
            break
    return result


def test_topic_attributes_tags_permissions_pagination_and_scope(emulator):
    _, endpoint, _ = emulator()
    sns = client(endpoint, "sns")
    arn = sns.create_topic(Name="topic", Tags=[{"Key": "env", "Value": "local"}], Attributes={"DisplayName": "application"})["TopicArn"]
    assert sns.create_topic(Name="topic")["TopicArn"] == arn
    attributes = sns.get_topic_attributes(TopicArn=arn)["Attributes"]
    assert attributes["TopicArn"] == arn and attributes["DisplayName"] == "application"
    sns.set_topic_attributes(TopicArn=arn, AttributeName="DisplayName", AttributeValue="updated")
    sns.tag_resource(ResourceArn=arn, Tags=[{"Key": "env", "Value": "dev"}, {"Key": "team", "Value": "infra"}])
    sns.untag_resource(ResourceArn=arn, TagKeys=["team"])
    assert sns.list_tags_for_resource(ResourceArn=arn)["Tags"] == [{"Key": "env", "Value": "dev"}]
    sns.add_permission(TopicArn=arn, Label="application", AWSAccountId=["111222333444"], ActionName=["Publish"])
    policy = json.loads(sns.get_topic_attributes(TopicArn=arn)["Attributes"]["Policy"])
    assert policy["Statement"][-1]["Principal"]["AWS"] == ["arn:aws:iam::111222333444:root"]
    sns.remove_permission(TopicArn=arn, Label="application")
    assert len(json.loads(sns.get_topic_attributes(TopicArn=arn)["Attributes"]["Policy"])["Statement"]) == 1
    for index in range(100):
        sns.create_topic(Name=f"pagination-{index:03}")
    pages = list(sns.get_paginator("list_topics").paginate())
    assert [len(page["Topics"]) for page in pages] == [100, 1]
    other = client(endpoint, "sns", account="111222333444")
    assert other.list_topics()["Topics"] == []
    with pytest.raises(ClientError):
        other.get_topic_attributes(TopicArn=arn)
    with pytest.raises(ClientError):
        other.list_topics(NextToken=pages[0]["NextToken"])
    sns.delete_topic(TopicArn=arn)
    sns.delete_topic(TopicArn=arn)


def test_raw_and_envelope_delivery_preserve_attributes_and_wake_receivers(emulator):
    _, endpoint, _ = emulator()
    sns, sqs = client(endpoint, "sns"), client(endpoint, "sqs")
    topic = sns.create_topic(Name="fanout")["TopicArn"]
    raw_url, raw_arn = queue(sqs, "raw")
    wrapped_url, wrapped_arn = queue(sqs, "wrapped")
    sub = sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=raw_arn, Attributes={"RawMessageDelivery": "true"})["SubscriptionArn"]
    assert sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=raw_arn)["SubscriptionArn"] == sub
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=wrapped_arn)
    assert sns.get_subscription_attributes(SubscriptionArn=sub)["Attributes"]["RawMessageDelivery"] == "true"
    attrs = {"kind": {"DataType": "String", "StringValue": "created"}, "amount": {"DataType": "Number", "StringValue": "42.5"}, "payload": {"DataType": "Binary", "BinaryValue": b"binary-data"}}
    with concurrent.futures.ThreadPoolExecutor() as pool:
        waiting = pool.submit(messages, sqs, raw_url)
        published = sns.publish(TopicArn=topic, Message="application-event", Subject="event", MessageAttributes=attrs)
        raw = waiting.result(timeout=10)
    assert len(raw) == 1 and raw[0]["Body"] == "application-event"
    assert raw[0]["MessageAttributes"] == attrs
    wrapped = messages(sqs, wrapped_url)
    envelope = json.loads(wrapped[0]["Body"])
    assert envelope["MessageId"] == published["MessageId"]
    assert envelope["Message"] == "application-event" and envelope["Subject"] == "event"
    assert envelope["MessageAttributes"]["payload"] == {"Type": "Binary", "Value": base64.b64encode(b"binary-data").decode()}
    assert len(sns.list_subscriptions_by_topic(TopicArn=topic)["Subscriptions"]) == 2
    sns.unsubscribe(SubscriptionArn=sub)
    assert sns.get_topic_attributes(TopicArn=topic)["Attributes"]["SubscriptionsConfirmed"] == "1"


def test_attribute_and_nested_body_filters_and_failed_policy_update(emulator):
    _, endpoint, _ = emulator()
    sns, sqs = client(endpoint, "sns"), client(endpoint, "sqs")
    topic = sns.create_topic(Name="filtered")["TopicArn"]
    attr_url, attr_arn = queue(sqs, "attribute-filter")
    body_url, body_arn = queue(sqs, "body-filter")
    policy = {"environment": [{"equals-ignore-case": "dev"}], "amount": [{"numeric": [">=", 10, "<", 100]}], "ip": [{"cidr": "10.0.0.0/8"}], "color": ["blue"], "excluded": [{"exists": False}]}
    subscription = sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=attr_arn, Attributes={"RawMessageDelivery": "true", "FilterPolicy": json.dumps(policy)})["SubscriptionArn"]
    body_policy = {"detail": {"kind": [{"prefix": "order-"}], "$or": [{"state": ["created"]}, {"state": ["updated"]}]}}
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=body_arn, Attributes={"RawMessageDelivery": "true", "FilterPolicyScope": "MessageBody", "FilterPolicy": json.dumps(body_policy)})
    attrs = {"environment": {"DataType": "String", "StringValue": "DEV"}, "amount": {"DataType": "Number", "StringValue": "42"}, "ip": {"DataType": "String", "StringValue": "10.2.3.4"}, "color": {"DataType": "String.Array", "StringValue": '["red","blue"]'}}
    sns.publish(TopicArn=topic, Message=json.dumps({"detail": {"kind": "order-checkout", "state": "created"}}), MessageAttributes=attrs)
    assert len(messages(sqs, attr_url)) == len(messages(sqs, body_url)) == 1
    attrs["amount"]["StringValue"] = "100"
    sns.publish(TopicArn=topic, Message=json.dumps({"detail": {"kind": "order-checkout", "state": "ignored"}}), MessageAttributes=attrs)
    assert messages(sqs, attr_url, wait=1) == []
    assert messages(sqs, body_url, wait=1) == []
    with pytest.raises(ClientError):
        sns.set_subscription_attributes(SubscriptionArn=subscription, AttributeName="FilterPolicy", AttributeValue=json.dumps({"amount": [{"numeric": [">", "bad"]}]}))
    assert json.loads(sns.get_subscription_attributes(SubscriptionArn=subscription)["Attributes"]["FilterPolicy"]) == policy


def test_fifo_order_deduplication_and_crash_persistence(emulator):
    process, endpoint, _ = emulator()
    sns, sqs = client(endpoint, "sns"), client(endpoint, "sqs")
    topic = sns.create_topic(Name="events.fifo", Attributes={"FifoTopic": "true", "ContentBasedDeduplication": "true", "FifoThroughputScope": "MessageGroup"})["TopicArn"]
    url, arn = queue(sqs, "events.fifo")
    sqs.set_queue_attributes(QueueUrl=url, Attributes={"DeduplicationScope": "messageGroup", "FifoThroughputLimit": "perMessageGroupId"})
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn, Attributes={"RawMessageDelivery": "true"})
    first = sns.publish(TopicArn=topic, Message="one", MessageGroupId="orders")
    second = sns.publish(TopicArn=topic, Message="two", MessageGroupId="orders")
    assert int(second["SequenceNumber"]) > int(first["SequenceNumber"])
    assert sns.publish(TopicArn=topic, Message="one", MessageGroupId="orders")["MessageId"] == first["MessageId"]
    assert [message["Body"] for message in messages(sqs, url, count=2)] == ["one", "two"]
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert sns.publish(TopicArn=topic, Message="one", MessageGroupId="orders")["MessageId"] == first["MessageId"]
    assert messages(sqs, url, wait=1) == []
    third = sns.publish(TopicArn=topic, Message="one", MessageGroupId="other")
    assert third["MessageId"] != first["MessageId"]
    assert messages(sqs, url)[0]["Attributes"]["MessageGroupId"] == "other"


def test_pending_delivery_survives_restart_until_queue_exists(emulator):
    process, endpoint, database = emulator()
    sns, sqs = client(endpoint, "sns"), client(endpoint, "sqs")
    topic = sns.create_topic(Name="delayed-target")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint="arn:aws:sqs:us-east-1:000000000000:later", Attributes={"RawMessageDelivery": "true"})
    sns.publish(TopicArn=topic, Message="survives unavailable destination")
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT COUNT(*) FROM sns_deliveries").fetchone()[0] == 1
    process.kill()
    process.wait(timeout=10)
    process, _, _ = emulator()
    url, _ = queue(sqs, "later")
    received = messages(sqs, url, wait=5)
    assert len(received) == 1 and received[0]["Body"] == "survives unavailable destination"
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT COUNT(*) FROM sns_deliveries").fetchone()[0] == 0
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert messages(sqs, url, wait=1) == []


def test_failed_delivery_moves_to_subscription_dead_letter_queue(emulator):
    _, endpoint, database = emulator()
    sns, sqs = client(endpoint, "sns"), client(endpoint, "sqs")
    dlq, dlq_arn = queue(sqs, "deadletters")
    topic = sns.create_topic(Name="undeliverable")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint="arn:aws:sqs:us-east-1:000000000000:absent", Attributes={"RawMessageDelivery": "true", "RedrivePolicy": json.dumps({"deadLetterTargetArn": dlq_arn})})
    sns.publish(TopicArn=topic, Message="dead-lettered event")
    received = messages(sqs, dlq, wait=20)
    assert len(received) == 1 and received[0]["Body"] == "dead-lettered event"
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT COUNT(*) FROM sns_deliveries").fetchone()[0] == 0


def test_publish_batch_partial_failures_and_protocol_messages(emulator):
    _, endpoint, _ = emulator()
    sns, sqs = client(endpoint, "sns"), client(endpoint, "sqs")
    topic = sns.create_topic(Name="batch")["TopicArn"]
    url, arn = queue(sqs, "batch")
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn, Attributes={"RawMessageDelivery": "true"})
    result = sns.publish_batch(TopicArn=topic, PublishBatchRequestEntries=[{"Id": "one", "Message": "first"}, {"Id": "bad", "Message": ""}, {"Id": "two", "Message": json.dumps({"default": "default", "sqs": "queue-specific"}), "MessageStructure": "json"}])
    assert [entry["Id"] for entry in result["Successful"]] == ["one", "two"]
    assert result["Failed"][0]["Id"] == "bad" and result["Failed"][0]["SenderFault"] is True
    assert sorted(message["Body"] for message in messages(sqs, url, count=2)) == ["first", "queue-specific"]
    with pytest.raises(ClientError) as error:
        sns.publish_batch(TopicArn=topic, PublishBatchRequestEntries=[{"Id": "same", "Message": "one"}, {"Id": "same", "Message": "two"}])
    assert error.value.response["Error"]["Code"] == "BatchEntryIdsNotDistinct"
    assert messages(sqs, url, wait=1) == []


def test_cross_account_queue_delivery_and_subscription_deletion(emulator):
    _, endpoint, database = emulator()
    sns, sqs = client(endpoint, "sns"), client(endpoint, "sqs", account="111222333444")
    topic = sns.create_topic(Name="cross-account")["TopicArn"]
    url, arn = queue(sqs, "target")
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn, Attributes={"RawMessageDelivery": "true"})
    confirmation = json.loads(messages(sqs, url)[0]["Body"])
    assert confirmation["Type"] == "SubscriptionConfirmation"
    sns.confirm_subscription(TopicArn=topic, Token=confirmation["Token"])
    sns.publish(TopicArn=topic, Message="target account")
    assert messages(sqs, url)[0]["Body"] == "target account"
    pending = sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint="arn:aws:sqs:us-east-1:000000000000:missing")["SubscriptionArn"]
    sns.publish(TopicArn=topic, Message="pending")
    sns.unsubscribe(SubscriptionArn=pending)
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT COUNT(*) FROM sns_deliveries WHERE subscription=?", [pending]).fetchone()[0] == 0
    sns.delete_topic(TopicArn=topic)
    assert sns.list_subscriptions()["Subscriptions"] == []


def test_message_size_boundaries_and_fifo_group_token_collisions(emulator):
    _, endpoint, _ = emulator()
    sns, sqs = client(endpoint, "sns"), client(endpoint, "sqs")
    topic = sns.create_topic(Name="sizes")["TopicArn"]
    assert sns.publish(TopicArn=topic, Message="x" * 262144)["MessageId"]
    with pytest.raises(ClientError):
        sns.publish(TopicArn=topic, Message="x" * 262145)
    with pytest.raises(ClientError):
        sns.publish(TopicArn=topic, Message="x" * 262140, MessageAttributes={"x": {"DataType": "String", "StringValue": "value"}})
    fifo = sns.create_topic(Name="group-collision.fifo", Attributes={"FifoTopic": "true", "FifoThroughputScope": "MessageGroup"})["TopicArn"]
    url, arn = queue(sqs, "group-collision.fifo")
    sqs.set_queue_attributes(QueueUrl=url, Attributes={"DeduplicationScope": "messageGroup", "FifoThroughputLimit": "perMessageGroupId"})
    sns.subscribe(TopicArn=fifo, Protocol="sqs", Endpoint=arn, Attributes={"RawMessageDelivery": "true"})
    first = sns.publish(TopicArn=fifo, Message="first", MessageGroupId="a:b", MessageDeduplicationId="c")
    second = sns.publish(TopicArn=fifo, Message="second", MessageGroupId="a", MessageDeduplicationId="b:c")
    assert first["MessageId"] != second["MessageId"]
    received = messages(sqs, url, count=2)
    assert {m["Body"] for m in received} == {"first", "second"}
    assert {m["Attributes"]["MessageDeduplicationId"] for m in received} == {"c", "b:c"}


def test_shared_fifo_dead_letter_queue_preserves_each_failed_subscription(emulator):
    _, endpoint, _ = emulator()
    sns, sqs = client(endpoint, "sns"), client(endpoint, "sqs")
    url, arn = queue(sqs, "shared-deadletters.fifo")
    topic = sns.create_topic(Name="failed-fanout.fifo", Attributes={"FifoTopic": "true"})["TopicArn"]
    for name in ("first-missing.fifo", "second-missing.fifo"):
        sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint="arn:aws:sqs:us-east-1:000000000000:" + name, Attributes={"RawMessageDelivery": "true", "RedrivePolicy": json.dumps({"deadLetterTargetArn": arn})})
    sns.publish(TopicArn=topic, Message="each subscriber failed", MessageGroupId="orders", MessageDeduplicationId="one-publication")
    received = messages(sqs, url, count=2, wait=20)
    assert len(received) == 2
    assert all(message["Body"] == "each subscriber failed" for message in received)
    assert len({message["Attributes"]["MessageDeduplicationId"] for message in received}) == 2


def test_sns_rejects_nonfinite_filter_numbers_without_changing_subscription(emulator, name):
    _, endpoint, _ = emulator()
    sns, sqs = client(endpoint, 'sns'), client(endpoint, 'sqs')
    topic = sns.create_topic(Name=name)['TopicArn']
    url, arn = queue(sqs, name)
    subscription = sns.subscribe(TopicArn=topic,Protocol='sqs',Endpoint=arn,Attributes={'FilterPolicyScope':'MessageBody','FilterPolicy':'{"amount":[2]}'})['SubscriptionArn']
    for policy in ['{"amount":[1e309]}','{"amount":[{"anything-but":1e309}]}','{"amount":[{"anything-but":[1e309]}]}']:
        with pytest.raises(ClientError,match='InvalidParameter'):
            sns.set_subscription_attributes(SubscriptionArn=subscription,AttributeName='FilterPolicy',AttributeValue=policy)
        assert json.loads(sns.get_subscription_attributes(SubscriptionArn=subscription)['Attributes']['FilterPolicy']) == {'amount':[2]}
    sns.publish(TopicArn=topic,Message='{"amount":1e309}')
    assert sqs.receive_message(QueueUrl=url).get('Messages',[]) == []
    sns.publish(TopicArn=topic,Message='{"amount":2}')
    assert len(messages(sqs,url)) == 1
    sns.delete_topic(TopicArn=topic)
    sqs.delete_queue(QueueUrl=url)
