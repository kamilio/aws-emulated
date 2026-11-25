import sqlite3
import time

import boto3
import pytest
from botocore.config import Config


def client(endpoint):
    return boto3.client("sqs", endpoint_url=endpoint, aws_access_key_id="test", aws_secret_access_key="test", region_name="us-east-1", config=Config(retries={"max_attempts": 0}))


def test_fifo_group_and_deduplication_ids_are_separate_values(emulator):
    _, endpoint, _ = emulator()
    sqs = client(endpoint)
    url = sqs.create_queue(QueueName="separate-keys.fifo", Attributes={"FifoQueue": "true", "DeduplicationScope": "messageGroup"})["QueueUrl"]
    first = sqs.send_message(QueueUrl=url, MessageBody="first", MessageGroupId="a:b", MessageDeduplicationId="c")
    second = sqs.send_message(QueueUrl=url, MessageBody="second", MessageGroupId="a", MessageDeduplicationId="b:c")
    assert first["MessageId"] != second["MessageId"]
    assert sqs.send_message(QueueUrl=url, MessageBody="duplicate", MessageGroupId="a:b", MessageDeduplicationId="c")["MessageId"] == first["MessageId"]
    assert sqs.send_message(QueueUrl=url, MessageBody="duplicate", MessageGroupId="a", MessageDeduplicationId="b:c")["MessageId"] == second["MessageId"]
    assert {m["Body"] for m in sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10)["Messages"]} == {"first", "second"}


def test_changing_deduplication_scope_does_not_confuse_cached_keys(emulator):
    _, endpoint, _ = emulator()
    sqs = client(endpoint)
    url = sqs.create_queue(QueueName="scope.fifo", Attributes={"FifoQueue": "true", "DeduplicationScope": "messageGroup"})["QueueUrl"]
    first = sqs.send_message(QueueUrl=url, MessageBody="group-scoped", MessageGroupId="alpha", MessageDeduplicationId="bravo")
    sqs.set_queue_attributes(QueueUrl=url, Attributes={"DeduplicationScope": "queue"})
    second = sqs.send_message(QueueUrl=url, MessageBody="queue-scoped", MessageGroupId="other", MessageDeduplicationId="alpha:bravo")
    assert second["MessageId"] != first["MessageId"]
    assert sqs.send_message(QueueUrl=url, MessageBody="duplicate", MessageGroupId="another", MessageDeduplicationId="alpha:bravo")["MessageId"] == second["MessageId"]
    sqs.set_queue_attributes(QueueUrl=url, Attributes={"DeduplicationScope": "messageGroup"})
    assert sqs.send_message(QueueUrl=url, MessageBody="duplicate", MessageGroupId="alpha", MessageDeduplicationId="bravo")["MessageId"] == first["MessageId"]


@pytest.mark.parametrize("invalid_legacy_row", [False, True], ids=["upgrade", "rollback-and-recover"])
def test_legacy_cache_migration_preserves_receipts_and_deleted_message_acknowledgements(emulator, invalid_legacy_row):
    process, endpoint, database = emulator()
    sqs = client(endpoint)
    grouped = sqs.create_queue(QueueName="legacy-groups.fifo", Attributes={"FifoQueue": "true", "DeduplicationScope": "messageGroup"})["QueueUrl"]
    wide = sqs.create_queue(QueueName="legacy-wide.fifo", Attributes={"FifoQueue": "true"})["QueueUrl"]
    retained = sqs.send_message(QueueUrl=grouped, MessageBody="retained", MessageGroupId="a:b", MessageDeduplicationId="c")
    deleted = sqs.send_message(QueueUrl=grouped, MessageBody="deleted", MessageGroupId="old:group", MessageDeduplicationId="x:y")
    wide_message = sqs.send_message(QueueUrl=wide, MessageBody="queue-wide", MessageGroupId="original", MessageDeduplicationId="whole-queue")
    received = {m["Body"]: m for m in sqs.receive_message(QueueUrl=grouped, MaxNumberOfMessages=10)["Messages"]}
    receipt = received["retained"]["ReceiptHandle"]
    sqs.delete_message(QueueUrl=grouped, ReceiptHandle=received["deleted"]["ReceiptHandle"])
    process.terminate()
    process.wait(timeout=10)
    expiration = int(time.time() * 1000) + 300000
    with sqlite3.connect(database) as db:
        queues = dict(db.execute("SELECT name,id FROM queues"))
        db.execute("DROP TABLE deduplication")
        db.execute("CREATE TABLE deduplication(queue INTEGER NOT NULL REFERENCES queues(id) ON DELETE CASCADE, token TEXT NOT NULL, message TEXT NOT NULL, sequence TEXT NOT NULL, expires INTEGER NOT NULL, PRIMARY KEY(queue,token))")
        for name, token, message in [("legacy-groups.fifo", "a:b:c", retained), ("legacy-groups.fifo", "old:group:x:y", deleted), ("legacy-wide.fifo", "whole-queue", wide_message)]:
            db.execute("INSERT INTO deduplication VALUES(?,?,?,?,?)", [queues[name], token, message["MessageId"], message["SequenceNumber"], expiration])
        if invalid_legacy_row:
            db.execute("INSERT INTO deduplication VALUES(?,?,?,?,?)", [-1, "invalid-queue", "invalid-message", "0", expiration])
    if invalid_legacy_row:
        with pytest.raises(AssertionError, match="FOREIGN KEY"):
            emulator()
        with sqlite3.connect(database) as db:
            assert "scope" not in {row[1] for row in db.execute("PRAGMA table_info(deduplication)")}
            assert db.execute("SELECT COUNT(*) FROM deduplication").fetchone()[0] == 4
            assert db.execute("SELECT COUNT(*) FROM sqlite_master WHERE name='deduplication_new'").fetchone()[0] == 0
            db.execute("DELETE FROM deduplication WHERE queue=-1")
    process, _, _ = emulator()
    with sqlite3.connect(database) as db:
        assert {row[0] for row in db.execute("SELECT scope FROM deduplication")} == {"queue", "messageGroup", "legacy"}
    assert sqs.send_message(QueueUrl=grouped, MessageBody="duplicate", MessageGroupId="a:b", MessageDeduplicationId="c")["MessageId"] == retained["MessageId"]
    other = sqs.send_message(QueueUrl=grouped, MessageBody="formerly-colliding", MessageGroupId="a", MessageDeduplicationId="b:c")
    assert other["MessageId"] != retained["MessageId"]
    assert sqs.send_message(QueueUrl=wide, MessageBody="duplicate", MessageGroupId="other", MessageDeduplicationId="whole-queue")["MessageId"] == wide_message["MessageId"]
    assert sqs.send_message(QueueUrl=grouped, MessageBody="already-deleted", MessageGroupId="old:group", MessageDeduplicationId="x:y")["MessageId"] == deleted["MessageId"]
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT scope,group_id,token,expires FROM deduplication WHERE message=?", [deleted["MessageId"]]).fetchone() == ("messageGroup", "old:group", "x:y", expiration)
        assert db.execute("SELECT COUNT(*) FROM messages WHERE id=?", [deleted["MessageId"]]).fetchone()[0] == 0
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert sqs.send_message(QueueUrl=grouped, MessageBody="still-deleted", MessageGroupId="old:group", MessageDeduplicationId="x:y")["MessageId"] == deleted["MessageId"]
    sqs.change_message_visibility(QueueUrl=grouped, ReceiptHandle=receipt, VisibilityTimeout=0)
    assert {m["Body"] for m in sqs.receive_message(QueueUrl=grouped, MaxNumberOfMessages=10)["Messages"]} == {"retained", "formerly-colliding"}
