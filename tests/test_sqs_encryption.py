import hashlib
import json
import sqlite3

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError


def client(endpoint, service="sqs"):
    return boto3.client(service, endpoint_url=endpoint, aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1", config=Config(retries={"max_attempts": 0}))


def receive(sqs, queue):
    return sqs.receive_message(QueueUrl=queue, MaxNumberOfMessages=10, VisibilityTimeout=0, MessageSystemAttributeNames=["All"]).get("Messages", [])


def test_managed_encryption_modes_and_restart(emulator):
    process, endpoint, database = emulator()
    sqs = client(endpoint)
    queue = sqs.create_queue(QueueName="encrypted")["QueueUrl"]
    bodies = ["private message " + "x" * 10000, "plain message", "encrypted again"]
    for index, body in enumerate(bodies):
        if index:
            sqs.set_queue_attributes(QueueUrl=queue, Attributes={"SqsManagedSseEnabled": str(index == 2).lower()})
        result = sqs.send_message(QueueUrl=queue, MessageBody=body)
        assert result["MD5OfMessageBody"] == hashlib.md5(body.encode()).hexdigest()
    with sqlite3.connect(database) as db:
        rows = db.execute("SELECT body,encryption FROM messages ORDER BY sequence").fetchall()
        assert rows[0][0] != bodies[0] and json.loads(rows[0][1])["SqsKeyId"]
        assert rows[1] == (bodies[1], None)
        assert rows[2][0] != bodies[2] and json.loads(rows[2][1])["SqsKeyId"]
    process.kill()
    process.wait(timeout=10)
    emulator()
    messages = receive(sqs, queue)
    assert [m["Body"] for m in messages] == bodies
    assert [m["Attributes"]["SqsManagedSseEnabled"] for m in messages] == ["true", "false", "true"]
    for message in messages:
        assert message["MD5OfBody"] == hashlib.md5(message["Body"].encode()).hexdigest()
        sqs.delete_message(QueueUrl=queue, ReceiptHandle=message["ReceiptHandle"])
    sqs.delete_queue(QueueUrl=queue)
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT COUNT(*) FROM sqs_keys").fetchone()[0] == 0


def test_old_plaintext_database_upgrade(emulator):
    process, endpoint, database = emulator()
    sqs = client(endpoint)
    queue = sqs.create_queue(QueueName="legacy", Attributes={"SqsManagedSseEnabled": "false"})["QueueUrl"]
    sqs.send_message(QueueUrl=queue, MessageBody="old plaintext")
    process.kill()
    process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute("DROP INDEX IF EXISTS messages_data_key")
        db.execute("ALTER TABLE messages DROP COLUMN encryption")
        db.execute("DROP TABLE sqs_keys")
        attrs = json.loads(db.execute("SELECT attributes FROM queues").fetchone()[0])
        attrs["SqsManagedSseEnabled"] = "true"
        db.execute("UPDATE queues SET attributes=?", (json.dumps(attrs),))
    emulator()
    sqs.send_message(QueueUrl=queue, MessageBody="new encrypted")
    assert [m["Body"] for m in receive(sqs, queue)] == ["old plaintext", "new encrypted"]
    with sqlite3.connect(database) as db:
        rows = db.execute("SELECT body,encryption FROM messages ORDER BY sequence").fetchall()
        assert rows[0] == ("old plaintext", None)
        assert rows[1][0] != "new encrypted" and rows[1][1]


def test_tampering_rolls_back_entire_receive(emulator):
    _, endpoint, database = emulator()
    sqs = client(endpoint)
    queue = sqs.create_queue(QueueName="tampered")["QueueUrl"]
    sqs.send_message_batch(QueueUrl=queue, Entries=[{"Id": "a", "MessageBody": "one"}, {"Id": "b", "MessageBody": "two"}])
    with sqlite3.connect(database) as db:
        rows = db.execute("SELECT id,body FROM messages ORDER BY sequence").fetchall()
        db.execute("UPDATE messages SET body=? WHERE id=?", (rows[0][1], rows[1][0]))
    with pytest.raises(ClientError):
        receive(sqs, queue)
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT receives,receipt,first_received FROM messages").fetchall() == [(0, None, None), (0, None, None)]
        db.execute("UPDATE messages SET body=? WHERE id=?", (rows[1][1], rows[1][0]))
    assert [m["Body"] for m in receive(sqs, queue)] == ["one", "two"]


def test_encrypted_dead_letter_survives_source_deletion(emulator):
    process, endpoint, database = emulator()
    sqs = client(endpoint)
    dead = sqs.create_queue(QueueName="dead", Attributes={"SqsManagedSseEnabled": "false"})["QueueUrl"]
    arn = sqs.get_queue_attributes(QueueUrl=dead, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    source = sqs.create_queue(QueueName="source", Attributes={"VisibilityTimeout": "0", "RedrivePolicy": json.dumps({"deadLetterTargetArn": arn, "maxReceiveCount": 1})})["QueueUrl"]
    sqs.send_message(QueueUrl=source, MessageBody="preserve source key")
    assert receive(sqs, source)[0]["Body"] == "preserve source key"
    assert not receive(sqs, source)
    sqs.delete_queue(QueueUrl=source)
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT queue FROM sqs_keys").fetchall() == [(None,)]
    process.kill()
    process.wait(timeout=10)
    emulator()
    message = receive(sqs, dead)[0]
    assert message["Body"] == "preserve source key"
    assert message["Attributes"]["SqsManagedSseEnabled"] == "true"
    sqs.delete_message(QueueUrl=dead, ReceiptHandle=message["ReceiptHandle"])
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT COUNT(*) FROM sqs_keys").fetchone()[0] == 0


@pytest.mark.parametrize("attributes", [
    {"KmsDataKeyReusePeriodSeconds": "1"},
    {"KmsMasterKeyId": "alias/aws/sqs", "SqsManagedSseEnabled": "true"},
    {"KmsMasterKeyId": "alias/aws/sqs", "SqsManagedSseEnabled": "invalid"},
])
def test_invalid_encryption_configuration_is_atomic(emulator, attributes):
    _, endpoint, _ = emulator()
    sqs = client(endpoint)
    with pytest.raises(ClientError) as error:
        sqs.create_queue(QueueName="bad", Attributes=attributes)
    assert error.value.response["Error"]["Code"] == "InvalidAttributeValue"
    queue = sqs.create_queue(QueueName="valid")["QueueUrl"]
    before = sqs.get_queue_attributes(QueueUrl=queue, AttributeNames=["All"])["Attributes"]
    with pytest.raises(ClientError):
        sqs.set_queue_attributes(QueueUrl=queue, Attributes=attributes)
    assert sqs.get_queue_attributes(QueueUrl=queue, AttributeNames=["All"])["Attributes"] == before


def test_kms_keys_alias_changes_failures_and_restart(emulator):
    process, endpoint, database = emulator()
    if "kms" not in requests.get(endpoint + "/health", timeout=5).json()["services"]:
        pytest.skip("KMS feature is required")
    sqs, kms = client(endpoint), client(endpoint, "kms")
    first, second = [kms.create_key()["KeyMetadata"]["KeyId"] for _ in range(2)]
    kms.create_alias(AliasName="alias/queue", TargetKeyId=first)
    queue = sqs.create_queue(QueueName="kms", Attributes={"KmsMasterKeyId": "alias/queue"})["QueueUrl"]
    assert sqs.get_queue_attributes(QueueUrl=queue, AttributeNames=["All"])["Attributes"]["SqsManagedSseEnabled"] == "false"
    bodies = ["original " + "x" * 5000, "rotated", "managed"]
    sqs.send_message(QueueUrl=queue, MessageBody=bodies[0])
    kms.update_alias(AliasName="alias/queue", TargetKeyId=second)
    # A warm SQS data key still belongs to the old alias target. A restart
    # forces the next send to resolve the alias and obtain a new envelope.
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator()
    sqs.send_message(QueueUrl=queue, MessageBody=bodies[1])
    kms.disable_key(KeyId=first)
    with pytest.raises(ClientError) as error:
        receive(sqs, queue)
    assert error.value.response["Error"]["Code"] in {"KmsDisabled", "KMS.DisabledException"}
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT receives FROM messages").fetchall() == [(0,), (0,)]
    kms.enable_key(KeyId=first)
    sqs.set_queue_attributes(QueueUrl=queue, Attributes={"KmsMasterKeyId": "alias/aws/sqs"})
    sqs.send_message(QueueUrl=queue, MessageBody=bodies[2])
    managed = kms.describe_key(KeyId="alias/aws/sqs")["KeyMetadata"]
    assert managed["KeyManager"] == "AWS"
    with pytest.raises(ClientError):
        kms.disable_key(KeyId=managed["KeyId"])
    sqs.set_queue_attributes(QueueUrl=queue, Attributes={"SqsManagedSseEnabled": "true"})
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert kms.describe_key(KeyId="alias/aws/sqs")["KeyMetadata"]["KeyId"] == managed["KeyId"]
    assert [m["Body"] for m in receive(sqs, queue)] == bodies
    with sqlite3.connect(database) as db:
        rows = db.execute("SELECT body,encryption FROM messages ORDER BY sequence").fetchall()
        assert all(body != expected for (body, _), expected in zip(rows, bodies))
        assert json.loads(rows[0][1])["KmsKeyId"].endswith(first)
        assert json.loads(rows[1][1])["KmsKeyId"].endswith(second)
    for key, code in [("alias/missing", "KmsNotFound"), (second, "KmsDisabled")]:
        kms.disable_key(KeyId=second)
        sqs.set_queue_attributes(QueueUrl=queue, Attributes={"KmsMasterKeyId": key})
        result = sqs.send_message_batch(QueueUrl=queue, Entries=[{"Id": "a", "MessageBody": "must fail"}])
        assert result["Failed"][0]["Code"] == code
        assert not result["Successful"]
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT COUNT(*) FROM messages").fetchone()[0] == 3


def test_legacy_kms_attributes_normalize_and_create_is_idempotent(emulator):
    process, endpoint, database = emulator()
    sqs = client(endpoint)
    queue = sqs.create_queue(QueueName="legacy-kms", Attributes={"KmsMasterKeyId": "alias/aws/sqs"})["QueueUrl"]
    process.kill()
    process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        attrs = json.loads(db.execute("SELECT attributes FROM queues").fetchone()[0])
        attrs["SqsManagedSseEnabled"] = "true"
        attrs.pop("KmsDataKeyReusePeriodSeconds", None)
        db.execute("UPDATE queues SET attributes=?", (json.dumps(attrs),))
    emulator()
    attrs = sqs.get_queue_attributes(QueueUrl=queue, AttributeNames=["All"])["Attributes"]
    assert attrs["SqsManagedSseEnabled"] == "false"
    assert attrs["KmsDataKeyReusePeriodSeconds"] == "300"
    assert sqs.create_queue(QueueName="legacy-kms", Attributes={"KmsMasterKeyId": "alias/aws/sqs", "SqsManagedSseEnabled": "false"})["QueueUrl"] == queue
    sqs.set_queue_attributes(QueueUrl=queue, Attributes={"KmsMasterKeyId": "", "SqsManagedSseEnabled": "false"})
    assert sqs.create_queue(QueueName="legacy-kms", Attributes={"KmsMasterKeyId": "", "SqsManagedSseEnabled": "false"})["QueueUrl"] == queue
    sqs.send_message(QueueUrl=queue, MessageBody="explicitly unencrypted")
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT body,encryption FROM messages").fetchone() == ("explicitly unencrypted", None)


def test_sns_retries_until_kms_key_is_available(emulator):
    import time

    _, endpoint, database = emulator()
    if not {"kms", "sns"}.issubset(requests.get(endpoint + "/health", timeout=5).json()["services"]):
        pytest.skip("KMS and SNS features are required")
    sqs, kms, sns = client(endpoint), client(endpoint, "kms"), client(endpoint, "sns")
    key = kms.create_key()["KeyMetadata"]["KeyId"]
    queue = sqs.create_queue(QueueName="subscriber", Attributes={"KmsMasterKeyId": key})["QueueUrl"]
    arn = sqs.get_queue_attributes(QueueUrl=queue, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    topic = sns.create_topic(Name="encrypted-delivery")["TopicArn"]
    sns.subscribe(TopicArn=topic, Protocol="sqs", Endpoint=arn, Attributes={"RawMessageDelivery": "true"})
    kms.disable_key(KeyId=key)
    sns.publish(TopicArn=topic, Message="deliver when enabled")
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        with sqlite3.connect(database) as db:
            attempts = db.execute("SELECT attempts FROM sns_deliveries").fetchone()
        if attempts and attempts[0] > 0:
            break
        time.sleep(0.05)
    else:
        pytest.fail("SNS did not attempt the encrypted delivery")
    assert not receive(sqs, queue)
    kms.enable_key(KeyId=key)
    messages = sqs.receive_message(QueueUrl=queue, WaitTimeSeconds=5).get("Messages", [])
    assert [m["Body"] for m in messages] == ["deliver when enabled"]
    with sqlite3.connect(database) as db:
        body, metadata = db.execute("SELECT body,encryption FROM messages").fetchone()
        assert body != "deliver when enabled"
        assert json.loads(metadata)["KmsKeyId"].endswith(key)
        assert db.execute("SELECT COUNT(*) FROM sns_deliveries").fetchone()[0] == 0


def test_kms_errors_use_json_and_legacy_query_names(emulator):
    import xml.etree.ElementTree as ET

    _, endpoint, _ = emulator()
    if "kms" not in requests.get(endpoint + "/health", timeout=5).json()["services"]:
        pytest.skip("KMS feature is required")
    sqs = client(endpoint)
    queue = sqs.create_queue(QueueName="missing-key", Attributes={"KmsMasterKeyId": "alias/missing"})["QueueUrl"]
    response = requests.post(endpoint, headers={"X-Amz-Target": "AmazonSQS.SendMessage"}, json={"QueueUrl": queue, "MessageBody": "payload"}, timeout=5)
    assert response.status_code == 400
    assert response.json()["__type"] == "KmsNotFound"
    assert response.headers["x-amzn-query-error"] == "KMS.NotFoundException;Sender"
    response = requests.post(endpoint, data={"Action": "SendMessage", "Version": "2012-11-05", "QueueUrl": queue, "MessageBody": "payload"}, timeout=5)
    assert response.status_code == 400
    assert ET.fromstring(response.content).findtext(".//{http://queue.amazonaws.com/doc/2012-11-05/}Code") == "KMS.NotFoundException"
