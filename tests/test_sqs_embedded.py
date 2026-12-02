import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
import xml.etree.ElementTree as ET

import pytest
import requests
from test_rds import client, error
from test_sqs_dead_letters import queues, receive
from test_sqs_redrive import arn, poison
import test_terraform_sqs


@pytest.fixture
def embedded_sqs(tmp_path, monkeypatch):
    metadata = json.loads(subprocess.check_output(['cargo', 'metadata', '--no-deps', '--format-version', '1']))
    binary = Path(os.environ.get('AWS_MOCK_SQS_EXAMPLE_BINARY', str(Path(metadata['target_directory']) / 'debug/examples/sqs')))
    if not binary.is_file():
        pytest.skip('Build the SQS-only example first')
    database = tmp_path / 'embedded.sqlite'
    log = tmp_path / 'server.log'
    endpoint = None
    processes = []
    monkeypatch.delenv('AWS_MOCK_SQS_BINARY', raising=False)

    def start(executable=None):
        nonlocal endpoint
        env = dict(os.environ, AWS_MOCK_BIND=endpoint.removeprefix('http://') if endpoint else '127.0.0.1:0', AWS_MOCK_DATA=str(database))
        with log.open('w') as output:
            process = subprocess.Popen([str(executable or binary)], env=env, stdout=output, stderr=output)
        processes.append(process)
        for _ in range(200):
            assert process.poll() is None, log.read_text()
            match = re.search(r'address=([0-9.]+:\d+)', log.read_text())
            if match:
                endpoint = 'http://' + match.group(1)
                if requests.post(endpoint, headers={'X-Amz-Target': 'AmazonSQS.ListQueues'}, json={}, timeout=1).status_code == 200:
                    return process, endpoint, database
            time.sleep(.05)
        raise AssertionError(log.read_text())
    yield start
    for process in processes:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=10)


def test_embedded_sqs_json_query_long_poll_and_crash_persistence(embedded_sqs):
    process, endpoint, database = embedded_sqs()
    api = client(endpoint, 'sqs')
    url = api.create_queue(QueueName='embedded')['QueueUrl']
    assert url.startswith(endpoint + '/')
    with ThreadPoolExecutor() as executor:
        waiting = executor.submit(api.receive_message, QueueUrl=url, WaitTimeSeconds=3)
        time.sleep(.2)
        assert not waiting.done()
        api.send_message(QueueUrl=url, MessageBody='Unicode <>& λ', MessageAttributes={'binary': {'DataType': 'Binary', 'BinaryValue': b'\x00\xff'}})
        message = waiting.result(timeout=2)['Messages'][0]
    api.change_message_visibility(QueueUrl=url, ReceiptHandle=message['ReceiptHandle'], VisibilityTimeout=0)
    ns = {'s': 'http://queue.amazonaws.com/doc/2012-11-05/'}
    response = requests.get(url, params={'Action': 'ReceiveMessage', 'Version': '2012-11-05', 'MessageAttributeName.1': 'All'}, timeout=5)
    assert response.status_code == 200
    root = ET.fromstring(response.content)
    assert root.findtext('.//s:Message/s:Body', namespaces=ns) == 'Unicode <>& λ'
    assert root.findtext('.//s:MessageAttribute/s:Value/s:BinaryValue', namespaces=ns) == 'AP8='
    receipt = root.findtext('.//s:ReceiptHandle', namespaces=ns)
    process.kill(); process.wait(timeout=10); embedded_sqs()
    response = requests.post(url, data={'Action': 'DeleteMessage', 'Version': '2012-11-05', 'ReceiptHandle': receipt}, timeout=5)
    assert response.status_code == 200
    assert not api.receive_message(QueueUrl=url).get('Messages')
    for other in [client(endpoint, 'sqs', region='eu-west-1'), client(endpoint, 'sqs', account='123456789012')]:
        error('AWS.SimpleQueueService.NonExistentQueue', other.get_queue_url, QueueName='embedded')
    response = requests.post(endpoint, headers={'X-Amz-Target': 'AmazonSQS.GetQueueUrl'}, json={'QueueName': 'missing'}, timeout=5)
    assert response.headers['x-amzn-query-error'] == 'AWS.SimpleQueueService.NonExistentQueue;Sender'
    response = requests.post(endpoint, headers={'X-Amz-Target': 'secretsmanager.CreateSecret'}, json={'Name': 'not-sqs'}, timeout=5)
    assert response.status_code >= 400
    with sqlite3.connect(database) as db:
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert tables == {'queues', 'messages', 'deduplication', 'sqs_keys', 'sqs_move_tasks', 'sqs_receive_attempts', 'sqs_lambda_settlements', 'sqlite_sequence'}, tables


def test_embedded_redrive_runs_without_http_traffic_and_resumes_after_crash(embedded_sqs):
    process, endpoint, database = embedded_sqs()
    api = client(endpoint, 'sqs')
    source, dlq, _ = queues(api, 'embedded-redrive')
    old = poison(api, source, 3)
    handle = api.start_message_move_task(SourceArn=arn(api, dlq), MaxNumberOfMessagesPerSecond=1)['TaskHandle']
    process.kill(); process.wait(timeout=10); embedded_sqs()
    # Inspect state directly: an HTTP polling loop would run tick() itself and
    # could hide a missing background worker in the embedded router.
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        with sqlite3.connect(database) as db:
            task = json.loads(db.execute('SELECT document FROM sqs_move_tasks WHERE handle=?', (handle,)).fetchone()[0])
        if task['Status'] == 'COMPLETED':
            break
        assert task['Status'] == 'RUNNING', task
        time.sleep(.05)
    assert task['Status'] == 'COMPLETED' and task['ApproximateNumberOfMessagesMoved'] == 3
    delivered = receive(api, source, MaxNumberOfMessages=10)
    assert {m['Body'] for m in delivered} == {'message-0', 'message-1', 'message-2'}
    assert not set(old) & {m['MessageId'] for m in delivered}


def test_embedded_sqs_supports_terraform_encryption_import_update_restart_destroy(embedded_sqs, tmp_path):
    test_terraform_sqs.test_terraform_queue_encryption_import_redrive_updates_and_restart(embedded_sqs, tmp_path, False)


@pytest.mark.parametrize('check', [
    'test_permissions_preserve_custom_policy_messages_and_restart',
    'test_query_json_interoperability_and_injected_write_rollback',
    'test_invalid_grants_policy_limits_and_scope_do_not_change_state',
])
def test_embedded_permissions(embedded_sqs, check):
    import test_sqs_permissions
    getattr(test_sqs_permissions, check)(embedded_sqs)


@pytest.mark.parametrize('check', [
    'test_fifo_receive_retry_preserves_receipts_counts_and_resets_visibility',
    'test_identical_concurrent_attempts_and_long_poll_receive_one_batch',
    'test_attempt_window_expires_without_sliding_and_visibility_expiry_allows_retry',
    'test_attempt_and_visibility_checkpoint_failures_roll_back',
    'test_query_and_json_share_attempts_and_modification_errors',
    'test_empty_receives_do_not_claim_attempts_and_tokens_are_scoped',
    'test_retry_does_not_advance_dead_letter_count_and_move_invalidates_attempt',
])
def test_embedded_receive_attempts(embedded_sqs, check):
    import test_sqs_receive_attempts
    getattr(test_sqs_receive_attempts, check)(embedded_sqs)


def test_embedded_redrive_commit_failure(embedded_sqs, name):
    from test_sqs_redrive import test_redrive_commit_failure_preserves_all_messages_and_progress
    test_redrive_commit_failure_preserves_all_messages_and_progress(embedded_sqs, name)


def test_embedded_queue_supports_independent_lambda_receipts(embedded_sqs):
    _,endpoint,database=embedded_sqs()
    api=client(endpoint,'sqs');queue=api.create_queue(QueueName='lambda-source')['QueueUrl'];source=arn(api,queue)
    message=api.send_message(QueueUrl=queue,MessageBody='encrypted source body')['MessageId']
    def rpc(operation,data):
        return requests.post(endpoint,headers={'x-amz-target':'AwsEmulatedSqs.'+operation},json={'SourceARN':source}|data,timeout=5)
    assert rpc('GetLambdaSource',{}).json()['SourceARN']==source
    assert rpc('ReceiveLambdaMessages',{'Bytes':0}).json()=={'Full':True}
    response=rpc('ReceiveLambdaMessages',{'MaxNumberOfMessages':1,'VisibilityTimeout':30,'Bytes':6291456})
    assert response.status_code==200,response.text
    record=response.json()['Messages'][0]
    assert record['MessageId']==message and record['Attributes']['ApproximateReceiveCount']=='1'
    reference={key:value for key,value in record.items() if key!='Body'}
    assert rpc('ReadLambdaMessages',{'Messages':[reference]}).json()['Messages'][0]['Body']=='encrypted source body'
    acknowledge={'RequestId':'embedded-completion','Messages':[reference],'Retained':[]}
    assert rpc('SettleLambdaMessages',acknowledge).status_code==200
    assert rpc('SettleLambdaMessages',acknowledge).status_code==200
    assert not api.receive_message(QueueUrl=queue).get('Messages')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM sqs_lambda_settlements').fetchone()[0]==1
        assert not db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'lambda_%'").fetchall()
