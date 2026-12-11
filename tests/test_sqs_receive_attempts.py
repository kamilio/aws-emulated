import os
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
import requests

from test_rds import client, error
from test_sqs_dead_letters import receive


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_SQS_BINARY'))


def fifo_queue(api, name):
    return api.create_queue(QueueName=name + '.fifo', Attributes={
        'FifoQueue': 'true', 'ContentBasedDeduplication': 'true',
    })['QueueUrl']


def send(api, url, body, group='group'):
    return api.send_message(QueueUrl=url, MessageBody=body, MessageGroupId=group,
        MessageAttributes={'kind': {'DataType': 'String', 'StringValue': 'retry'}})['MessageId']


def test_fifo_receive_retry_preserves_receipts_counts_and_resets_visibility(emulator):
    process, endpoint, database = start(emulator)
    api = client(endpoint, 'sqs')
    url = fifo_queue(api, 'retry')
    ids = [send(api, url, body) for body in ['one', 'two']]
    options = dict(MaxNumberOfMessages=2, VisibilityTimeout=3, ReceiveRequestAttemptId='lost-response')
    first = receive(api, url, **options)
    assert [m['MessageId'] for m in first] == ids
    assert not receive(api, url)
    time.sleep(.1)
    with sqlite3.connect(database) as db:
        before = db.execute('SELECT available FROM messages ORDER BY sequence').fetchall()
    retried = receive(api, url, **options)
    assert retried == first
    with sqlite3.connect(database) as db:
        after = db.execute('SELECT available FROM messages ORDER BY sequence').fetchall()
        assert all(a[0] > b[0] for a, b in zip(after, before))
        assert db.execute('SELECT receives,queue_receives FROM messages').fetchall() == [(1, 1), (1, 1)]
    process.kill(); process.wait(timeout=10)
    # Reopen the earlier queue-index layout without losing live receive attempts.
    with sqlite3.connect(database) as db:
        db.execute('CREATE INDEX messages_queue ON messages(queue, sequence)')
        db.execute('DROP INDEX messages_receive')
        db.execute('DROP INDEX messages_expiry')
    start(emulator)
    assert receive(api, url, **options) == first
    for message in first:
        api.delete_message(QueueUrl=url, ReceiptHandle=message['ReceiptHandle'])
    assert not receive(api, url)


def test_retry_projects_requested_attributes_and_keeps_original_batch(emulator):
    _, endpoint, database = start(emulator)
    api = client(endpoint, 'sqs')
    url = fifo_queue(api, 'projection')
    for body in ['one', 'two']:
        send(api, url, body)
    first = api.receive_message(QueueUrl=url, MaxNumberOfMessages=2, ReceiveRequestAttemptId='projection')['Messages']
    assert all('Attributes' not in m and 'MessageAttributes' not in m for m in first)
    # A retry names the original batch, even if the requested maximum changes.
    retry = receive(api, url, MaxNumberOfMessages=1, ReceiveRequestAttemptId='projection', VisibilityTimeout=60)
    assert [m['ReceiptHandle'] for m in retry] == [m['ReceiptHandle'] for m in first]
    assert all(m['Attributes']['ApproximateReceiveCount'] == '1' for m in retry)
    assert all(m['MessageAttributes']['kind']['StringValue'] == 'retry' for m in retry)
    with sqlite3.connect(database) as db:
        assert all(row[0] > int(time.time() * 1000) + 58000 for row in db.execute('SELECT available FROM messages'))
        saved = db.execute('SELECT messages FROM sqs_receive_attempts').fetchone()[0]
        assert 'one' not in saved and 'two' not in saved and 'StringValue' not in saved


def test_identical_concurrent_attempts_and_long_poll_receive_one_batch(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'sqs')
    url = fifo_queue(api, 'concurrent')
    with ThreadPoolExecutor(max_workers=6) as executor:
        waiting = [executor.submit(receive, api, url, WaitTimeSeconds=3, ReceiveRequestAttemptId='concurrent') for _ in range(6)]
        time.sleep(.2)
        assert all(not future.done() for future in waiting)
        send(api, url, 'delayed arrival')
        results = [future.result(timeout=4) for future in waiting]
    assert len(results[0]) == 1 and all(result == results[0] for result in results)
    send(api, url, 'blocked same group')
    other_id = send(api, url, 'other group', group='other')
    assert receive(api, url)[0]['MessageId'] == other_id
    assert not receive(api, url)


@pytest.mark.parametrize('mutation', ['delete', 'delete_batch', 'visibility', 'visibility_batch', 'purge', 'retention', 'redelivery'])
def test_modified_batch_cannot_be_partially_replayed(emulator, mutation):
    process, endpoint, database = start(emulator)
    api = client(endpoint, 'sqs')
    url = fifo_queue(api, 'modified')
    for body in ['first', 'second']:
        send(api, url, body)
    options = dict(MaxNumberOfMessages=2, ReceiveRequestAttemptId='modified')
    batch = receive(api, url, **options)
    target = batch[1]
    if mutation == 'delete':
        api.delete_message(QueueUrl=url, ReceiptHandle=target['ReceiptHandle'])
    elif mutation == 'delete_batch':
        result = api.delete_message_batch(QueueUrl=url, Entries=[{'Id': 'one', 'ReceiptHandle': target['ReceiptHandle']}])
        assert not result.get('Failed')
    elif mutation == 'visibility':
        api.change_message_visibility(QueueUrl=url, ReceiptHandle=target['ReceiptHandle'], VisibilityTimeout=30)
    elif mutation == 'visibility_batch':
        result = api.change_message_visibility_batch(QueueUrl=url, Entries=[{'Id': 'one', 'ReceiptHandle': target['ReceiptHandle'], 'VisibilityTimeout': 30}])
        assert not result.get('Failed')
    elif mutation == 'purge':
        api.purge_queue(QueueUrl=url)
    elif mutation == 'retention':
        with sqlite3.connect(database) as db:
            db.execute('UPDATE messages SET expires=0 WHERE id=?', [target['MessageId']])
    else:
        with sqlite3.connect(database) as db:
            db.execute('UPDATE messages SET available=0')
        fresh = receive(api, url, MaxNumberOfMessages=2)
        assert [m['ReceiptHandle'] for m in fresh] != [m['ReceiptHandle'] for m in batch]
    with sqlite3.connect(database) as db:
        before = db.execute('SELECT id,receipt,receives,available FROM messages ORDER BY sequence').fetchall()
    error('InvalidParameterValue', api.receive_message, QueueUrl=url, **options)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT id,receipt,receives,available FROM messages ORDER BY sequence').fetchall() == before
    process.kill(); process.wait(timeout=10); start(emulator)
    error('InvalidParameterValue', api.receive_message, QueueUrl=url, **options)


def test_attempt_window_expires_without_sliding_and_visibility_expiry_allows_retry(emulator):
    _, endpoint, database = start(emulator)
    api = client(endpoint, 'sqs')
    url = fifo_queue(api, 'expiry')
    send(api, url, 'expiry')
    options = dict(ReceiveRequestAttemptId='expiry', VisibilityTimeout=1)
    first = receive(api, url, **options)
    with sqlite3.connect(database) as db:
        expiry = db.execute('SELECT expires FROM sqs_receive_attempts').fetchone()[0]
    time.sleep(1.05)
    assert receive(api, url, **options) == first
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT expires FROM sqs_receive_attempts').fetchone()[0] == expiry
        db.execute('UPDATE sqs_receive_attempts SET expires=0')
        db.execute('UPDATE messages SET available=0')
    fresh = receive(api, url, **options)
    assert fresh[0]['ReceiptHandle'] != first[0]['ReceiptHandle']
    assert fresh[0]['Attributes']['ApproximateReceiveCount'] == '2'
    api.delete_queue(QueueUrl=url)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM sqs_receive_attempts').fetchone()[0] == 0


def test_empty_receives_do_not_claim_attempts_and_tokens_are_scoped(emulator):
    _, endpoint, database = start(emulator)
    clients = [client(endpoint, 'sqs'), client(endpoint, 'sqs', account='123456789012'), client(endpoint, 'sqs', region='eu-west-1')]
    clients.append(clients[0])
    pairs = [(api, fifo_queue(api, 'scope' if i < 3 else 'another')) for i, api in enumerate(clients)]
    for api, url in pairs:
        assert not receive(api, url, ReceiveRequestAttemptId='shared')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM sqs_receive_attempts').fetchone()[0] == 0
    for i, (api, url) in enumerate(pairs):
        send(api, url, str(i))
        first = receive(api, url, ReceiveRequestAttemptId='shared')
        assert first[0]['Body'] == str(i)
        assert receive(api, url, ReceiveRequestAttemptId='shared') == first
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM sqs_receive_attempts').fetchone()[0] == 4


def test_token_validation_and_standard_queue_behavior(emulator):
    _, endpoint, database = start(emulator)
    api = client(endpoint, 'sqs')
    url = fifo_queue(api, 'validation')
    send(api, url, 'untouched')
    for token in ['', 'a' * 129, 'has space', '\n', 'café']:
        error('InvalidParameterValue', api.receive_message, QueueUrl=url, ReceiveRequestAttemptId=token)
    response = requests.post(endpoint, headers={'X-Amz-Target': 'AmazonSQS.ReceiveMessage'}, json={'QueueUrl': url, 'ReceiveRequestAttemptId': 123}, timeout=5)
    assert response.status_code == 400
    # All printable ASCII other than space is valid, including Query punctuation.
    token = ''.join(chr(c) for c in range(33, 127)) + 'x' * 34
    first = receive(api, url, ReceiveRequestAttemptId=token)
    assert first[0]['Attributes']['ApproximateReceiveCount'] == '1'
    assert receive(api, url, ReceiveRequestAttemptId=token) == first
    standard = api.create_queue(QueueName='standard')['QueueUrl']
    for body in ['one', 'two']:
        api.send_message(QueueUrl=standard, MessageBody=body)
    assert receive(api, standard, ReceiveRequestAttemptId='ignored')[0]['Body'] == 'one'
    assert receive(api, standard, ReceiveRequestAttemptId='ignored')[0]['Body'] == 'two'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM sqs_receive_attempts').fetchone()[0] == 1


def test_attempt_and_visibility_checkpoint_failures_roll_back(emulator):
    _, endpoint, database = start(emulator)
    api = client(endpoint, 'sqs')
    url = fifo_queue(api, 'atomic')
    for body in ['one', 'two']:
        send(api, url, body)
    options = dict(MaxNumberOfMessages=2, ReceiveRequestAttemptId='atomic')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_attempt BEFORE INSERT ON sqs_receive_attempts BEGIN SELECT RAISE(FAIL, 'injected'); END")
    error('InternalError', api.receive_message, QueueUrl=url, **options)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT receipt,receives FROM messages').fetchall() == [(None, 0), (None, 0)]
        db.execute('DROP TRIGGER reject_attempt')
    first = receive(api, url, **options)
    with sqlite3.connect(database) as db:
        before = db.execute('SELECT receipt,available,receives FROM messages ORDER BY sequence').fetchall()
        db.execute("CREATE TRIGGER reject_retry BEFORE UPDATE ON messages WHEN OLD.body=(SELECT body FROM messages ORDER BY sequence DESC LIMIT 1) BEGIN SELECT RAISE(FAIL, 'injected'); END")
    error('InternalError', api.receive_message, QueueUrl=url, **options)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT receipt,available,receives FROM messages ORDER BY sequence').fetchall() == before
        db.execute('DROP TRIGGER reject_retry')
        db.execute("CREATE TRIGGER reject_invalidation BEFORE UPDATE ON sqs_receive_attempts BEGIN SELECT RAISE(FAIL, 'injected'); END")
    error('InternalError', api.change_message_visibility, QueueUrl=url, ReceiptHandle=first[0]['ReceiptHandle'], VisibilityTimeout=0)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT receipt,available,receives FROM messages ORDER BY sequence').fetchall() == before
        db.execute('DROP TRIGGER reject_invalidation')
    assert receive(api, url, **options) == first


def test_retry_rechecks_kms_after_cache_restart(emulator):
    process, endpoint, database = start(emulator)
    if 'kms' not in requests.get(endpoint + '/health', timeout=5).json()['services']:
        pytest.skip('KMS feature is required')
    api, kms = client(endpoint, 'sqs'), client(endpoint, 'kms')
    key = kms.create_key()['KeyMetadata']['KeyId']
    url = fifo_queue(api, 'kms')
    api.set_queue_attributes(QueueUrl=url, Attributes={'KmsMasterKeyId': key})
    send(api, url, 'secret retry payload')
    first = receive(api, url, ReceiveRequestAttemptId='kms')
    with sqlite3.connect(database) as db:
        before = db.execute('SELECT available,receipt,receives FROM messages').fetchall()
        assert 'secret retry payload' not in str(db.execute('SELECT * FROM sqs_receive_attempts').fetchall())
    kms.disable_key(KeyId=key)
    process.kill(); process.wait(timeout=10)
    process, _, _ = start(emulator)  # retained attempt, cold consumer data key
    failure = error('KMS.DisabledException', api.receive_message, QueueUrl=url, ReceiveRequestAttemptId='kms')
    assert failure['Error']['QueryErrorCode'] == 'KmsDisabled'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT available,receipt,receives FROM messages').fetchall() == before
    kms.enable_key(KeyId=key)
    assert receive(api, url, ReceiveRequestAttemptId='kms') == first
    reduced = os.environ.get('AWS_MOCK_SQS_NO_KMS_BINARY')
    if reduced:
        process.kill(); process.wait(timeout=10)
        process, _, _ = emulator(executable=reduced)
        error('NotImplemented', api.receive_message, QueueUrl=url, ReceiveRequestAttemptId='kms')
        process.kill(); process.wait(timeout=10); start(emulator)
        assert receive(api, url, ReceiveRequestAttemptId='kms') == first


def test_query_and_json_share_attempts_and_modification_errors(emulator):
    import xml.etree.ElementTree as ET
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'sqs')
    url = fifo_queue(api, 'query')
    send(api, url, 'xml <>& λ')
    token = 'attempt/<>&?+="'
    parameters = {'Action': 'ReceiveMessage', 'Version': '2012-11-05', 'ReceiveRequestAttemptId': token,
                  'MessageSystemAttributeName.1': 'All', 'MessageAttributeName.1': 'All'}
    response = requests.get(url, params=parameters, timeout=5)
    assert response.status_code == 200, response.text
    ns = {'s': 'http://queue.amazonaws.com/doc/2012-11-05/'}
    root = ET.fromstring(response.content)
    receipt = root.findtext('.//s:ReceiptHandle', namespaces=ns)
    retry = receive(api, url, ReceiveRequestAttemptId=token)
    assert retry[0]['ReceiptHandle'] == receipt and retry[0]['Body'] == 'xml <>& λ'
    api.delete_message(QueueUrl=url, ReceiptHandle=receipt)
    response = requests.post(url, data=parameters, timeout=5)
    assert response.status_code == 400
    assert ET.fromstring(response.content).findtext('.//s:Code', namespaces=ns) == 'InvalidParameterValue'


def test_retry_does_not_advance_dead_letter_count_and_move_invalidates_attempt(emulator):
    from test_sqs_dead_letters import queues
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'sqs')
    source, dlq, _ = queues(api, 'dead', fifo=True)
    send(api, source, 'poison')
    first = receive(api, source, ReceiveRequestAttemptId='dead')
    for _ in range(3):
        assert receive(api, source, ReceiveRequestAttemptId='dead') == first
        assert not receive(api, dlq)
    assert not receive(api, source)
    error('InvalidParameterValue', api.receive_message, QueueUrl=source, ReceiveRequestAttemptId='dead')
    moved = receive(api, dlq)[0]
    assert moved['MessageId'] == first[0]['MessageId'] and moved['Attributes']['ApproximateReceiveCount'] == '2'


def test_upgrade_preserves_existing_receipts_and_creates_attempt_table(emulator):
    old = os.environ.get('AWS_MOCK_SQS_PRE_ATTEMPTS_BINARY')
    if not old:
        pytest.skip('Set AWS_MOCK_SQS_PRE_ATTEMPTS_BINARY to verify an existing database upgrade')
    process, endpoint, database = emulator(executable=old)
    api = client(endpoint, 'sqs')
    url = fifo_queue(api, 'upgrade')
    send(api, url, 'existing delivery')
    first = receive(api, url)[0]
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='sqs_receive_attempts'").fetchone()
    start(emulator)
    api.change_message_visibility(QueueUrl=url, ReceiptHandle=first['ReceiptHandle'], VisibilityTimeout=0)
    received = receive(api, url, ReceiveRequestAttemptId='upgraded')
    assert received[0]['MessageId'] == first['MessageId']
    assert received[0]['Attributes']['ApproximateReceiveCount'] == '2'
    assert receive(api, url, ReceiveRequestAttemptId='upgraded') == received
