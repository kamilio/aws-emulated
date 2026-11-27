import os
import sqlite3
import time

import pytest
import requests
from botocore.exceptions import ClientError

from test_rds import client
from test_sqs_dead_letters import queues, receive


@pytest.mark.parametrize("protocol", ["json", "query"])
@pytest.mark.parametrize("fifo", [False, True])
@pytest.mark.parametrize("old,new,age,visible", [(900, 0, 0, True), (0, 900, 0, False), (900, 300, 60, False), (900, 60, 120, True)])
def test_queue_delay_changes_only_retime_unreceived_fifo_messages(emulator, fifo, old, new, age, visible, protocol):
    binary = os.environ.get("AWS_MOCK_SQS_BINARY")
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint, "sqs")
    url = api.create_queue(QueueName="delay" + (".fifo" if fifo else ""),
                          Attributes={"DelaySeconds": str(old), **({"FifoQueue": "true", "ContentBasedDeduplication": "true"} if fifo else {})})["QueueUrl"]
    sent = api.send_message(QueueUrl=url, MessageBody="pending", **({"MessageGroupId": "jobs"} if fifo else {}))
    if age:
        with sqlite3.connect(database) as db:
            db.execute("UPDATE messages SET sent=sent-?1,available=available-?1,expires=expires-?1", [age * 1000])
    if protocol == "json":
        api.set_queue_attributes(QueueUrl=url, Attributes={"DelaySeconds": str(new)})
    else:
        response = requests.post(endpoint, data={"Action": "SetQueueAttributes", "Version": "2012-11-05",
            "QueueUrl": url, "Attribute.1.Name": "DelaySeconds", "Attribute.1.Value": str(new)}, timeout=5)
        assert response.status_code == 200, response.text
    process.kill()
    process.wait(timeout=15)
    emulator(executable=binary)
    attributes = api.get_queue_attributes(QueueUrl=url, AttributeNames=["All"])["Attributes"]
    expected = visible if fifo else old <= age
    assert attributes["ApproximateNumberOfMessages"] == str(int(expected))
    assert attributes["ApproximateNumberOfMessagesDelayed"] == str(int(not expected))
    received = api.receive_message(QueueUrl=url).get("Messages", [])
    assert bool(received) == expected
    if received:
        assert received[0]["MessageId"] == sent["MessageId"]


def test_delay_update_preserves_inflight_and_previously_received_messages(emulator):
    _, endpoint, database = emulator(executable=os.environ.get("AWS_MOCK_SQS_BINARY"))
    api = client(endpoint, "sqs")
    url = api.create_queue(QueueName="held.fifo", Attributes={"FifoQueue": "true", "ContentBasedDeduplication": "true"})["QueueUrl"]
    api.send_message(QueueUrl=url, MessageBody="in flight", MessageGroupId="one")
    held = api.receive_message(QueueUrl=url, VisibilityTimeout=300)["Messages"][0]
    api.send_message(QueueUrl=url, MessageBody="returned", MessageGroupId="two")
    returned = api.receive_message(QueueUrl=url, VisibilityTimeout=0)["Messages"][0]
    pending = api.send_message(QueueUrl=url, MessageBody="unreceived", MessageGroupId="three")
    with sqlite3.connect(database) as db:
        before = db.execute("SELECT id,receipt,available FROM messages WHERE queue_receives>0 ORDER BY id").fetchall()
    api.set_queue_attributes(QueueUrl=url, Attributes={"DelaySeconds": "900", "MessageRetentionPeriod": "120"})
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT id,receipt,available FROM messages WHERE queue_receives>0 ORDER BY id").fetchall() == before
        origin, available = db.execute("SELECT expires-120000,available FROM messages WHERE id=?", [pending["MessageId"]]).fetchone()
        assert available == origin + 900000
    rows = api.receive_message(QueueUrl=url, MaxNumberOfMessages=10)["Messages"]
    assert [row["MessageId"] for row in rows] == [returned["MessageId"]]
    api.delete_message(QueueUrl=url, ReceiptHandle=held["ReceiptHandle"])


def test_fifo_dead_letter_delay_uses_its_arrival_in_the_destination_queue(emulator, name):
    _, endpoint, database = emulator(executable=os.environ.get("AWS_MOCK_SQS_BINARY"))
    api = client(endpoint, "sqs")
    source, dlq, _ = queues(api, name, True, retention=600)
    api.send_message(QueueUrl=source, MessageBody="old source message", MessageGroupId="jobs", MessageDeduplicationId="old")
    with sqlite3.connect(database) as db:
        db.execute("UPDATE messages SET sent=sent-120000,expires=expires-120000")
    assert receive(api, source)
    assert not receive(api, source)
    api.set_queue_attributes(QueueUrl=dlq, Attributes={"DelaySeconds": "60", "MessageRetentionPeriod": "120"})
    assert not receive(api, dlq)
    with sqlite3.connect(database) as db:
        sent, available, expires = db.execute("SELECT sent,available,expires FROM messages").fetchone()
        assert available == expires - 120000 + 60000
        assert sent < int(time.time() * 1000) - 100000
    api.set_queue_attributes(QueueUrl=dlq, Attributes={"DelaySeconds": "0"})
    assert receive(api, dlq)[0]["Body"] == "old source message"


def test_retiming_failure_rolls_back_queue_attributes_and_messages(emulator):
    _, endpoint, database = emulator(executable=os.environ.get("AWS_MOCK_SQS_BINARY"))
    api = client(endpoint, "sqs")
    url = api.create_queue(QueueName="atomic.fifo", Attributes={"FifoQueue": "true", "ContentBasedDeduplication": "true", "DelaySeconds": "900"})["QueueUrl"]
    api.send_message(QueueUrl=url, MessageBody="delayed", MessageGroupId="jobs")
    with sqlite3.connect(database) as db:
        original = db.execute("SELECT * FROM messages").fetchall()
        db.execute("CREATE TRIGGER fail_delay BEFORE UPDATE OF available ON messages BEGIN SELECT RAISE(ABORT,'injected delay failure'); END")
    with pytest.raises(ClientError):
        api.set_queue_attributes(QueueUrl=url, Attributes={"DelaySeconds": "0", "MessageRetentionPeriod": "120"})
    attributes = api.get_queue_attributes(QueueUrl=url, AttributeNames=["All"])["Attributes"]
    assert attributes["DelaySeconds"] == "900" and attributes["MessageRetentionPeriod"] == "345600"
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT * FROM messages").fetchall() == original
        db.execute("DROP TRIGGER fail_delay")
    api.set_queue_attributes(QueueUrl=url, Attributes={"DelaySeconds": "0"})
    assert api.receive_message(QueueUrl=url)["Messages"][0]["Body"] == "delayed"
