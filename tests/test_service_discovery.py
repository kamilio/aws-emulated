"""Real AWS calls between independently built services with separate databases."""
import json
import os
import sqlite3
import subprocess
import time
from urllib.parse import unquote_plus

import pytest
from botocore.exceptions import ClientError

from test_sns import client, queue, messages
from test_s3_notifications import configuration, records


@pytest.fixture
def stack(tmp_path):
    binaries = {name: os.environ.get('AWS_MOCK_' + name.upper() + '_BINARY') for name in ('s3', 'sqs')}
    if not all(binaries.values()):
        pytest.skip('Set AWS_MOCK_S3_BINARY and AWS_MOCK_SQS_BINARY to standalone executables')
    processes = []
    announcement = tmp_path / 'endpoints.json'

    def start(service=None):
        published = tmp_path / service / "endpoint.json" if service else announcement
        command = ([binaries[service], "--bind", "127.0.0.1:0", "--data", str(tmp_path / service / "state.sqlite"),
                    "--endpoint-file", str(published), "--service-endpoints", str(announcement)] if service else
                   [binaries["s3"], "stack", "--data-dir", str(tmp_path), "--service", "s3=" + binaries["s3"],
                    "--service", "sqs=" + binaries["sqs"]])
        with (tmp_path / 'stack.log').open('a') as output:
            process = subprocess.Popen(command,
                stdout=output, stderr=output)
        processes.append(process)
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            assert process.poll() is None, (tmp_path / 'stack.log').read_text()
            if published.exists():
                doc = json.loads(published.read_text())
                if doc['pid'] == process.pid:
                    return process, doc['services'], tmp_path
            time.sleep(.05)
        raise AssertionError((tmp_path / 'stack.log').read_text())

    yield start
    for process in processes:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                process.kill(); process.wait(timeout=5)
                raise


def test_independent_s3_notifications_validate_deliver_and_resume(stack):
    process, endpoints, root = stack()
    s3, sqs = client(endpoints['s3'], 's3'), client(endpoints['sqs'], 'sqs')
    s3.create_bucket(Bucket='independent-events')
    url, arn = queue(sqs, 'objects')
    entry = configuration(arn, prefix='uploads/')
    s3.put_bucket_notification_configuration(Bucket='independent-events', NotificationConfiguration={'QueueConfigurations': [entry]})
    assert json.loads(messages(sqs, url)[0]['Body'])['Event'] == 's3:TestEvent'
    assert s3.get_bucket_notification_configuration(Bucket='independent-events')['QueueConfigurations'] == [entry]
    missing = configuration(arn.rsplit(':', 1)[0] + ':missing', prefix='elsewhere/', id='missing')
    with pytest.raises(ClientError, match='Unable to validate'):
        s3.put_bucket_notification_configuration(Bucket='independent-events', NotificationConfiguration={'QueueConfigurations': [entry, missing]})
    assert s3.get_bucket_notification_configuration(Bucket='independent-events')['QueueConfigurations'] == [entry]
    assert messages(sqs, url, wait=1) == []
    s3.put_object(Bucket='independent-events', Key='uploads/first', Body=b'one')
    assert unquote_plus(records(sqs, url)[0]['s3']['object']['key']) == 'uploads/first'
    s3.put_object(Bucket='independent-events', Key='filtered', Body=b'ignored')
    assert messages(sqs, url, wait=1) == []
    # A destination outage must not discard the source's committed event.
    with sqlite3.connect(root / 'sqs/state.sqlite') as db:
        db.execute("CREATE TRIGGER unavailable BEFORE INSERT ON messages BEGIN SELECT RAISE(FAIL,'destination unavailable'); END")
    s3.put_object(Bucket='independent-events', Key='uploads/pending', Body=b'two')
    deadline = time.monotonic() + 10
    while True:
        with sqlite3.connect(root / 's3/state.sqlite') as db:
            row = db.execute('SELECT attempts FROM s3_notifications').fetchone()
        if row and row[0] > 0: break
        assert time.monotonic() < deadline
        time.sleep(.1)
    process.terminate(); assert process.wait(timeout=20) == 0
    with sqlite3.connect(root / 'sqs/state.sqlite') as db: db.execute('DROP TRIGGER unavailable')
    _, endpoints, _ = stack()
    s3, sqs = client(endpoints['s3'], 's3'), client(endpoints['sqs'], 'sqs')
    url = sqs.get_queue_url(QueueName='objects')['QueueUrl']
    assert unquote_plus(records(sqs, url)[0]['s3']['object']['key']) == 'uploads/pending'
    assert s3.get_object(Bucket='independent-events', Key='uploads/pending')['Body'].read() == b'two'
    for service, forbidden in [('s3', 'queues'), ('sqs', 's3_buckets')]:
        with sqlite3.connect(root / service / 'state.sqlite') as db:
            assert not db.execute('SELECT 1 FROM sqlite_master WHERE name=?', [forbidden]).fetchone()


@pytest.mark.parametrize('account,region', [('111122223333', 'eu-west-1'), ('444455556666', 'us-gov-west-1')])
def test_discovered_notifications_preserve_account_region_and_bucket_ownership(stack, account, region):
    _, endpoints, _ = stack()
    s3, sqs = [client(endpoints[kind], kind, account=account, region=region) for kind in ('s3', 'sqs')]
    s3.create_bucket(Bucket='scoped-events', CreateBucketConfiguration={'LocationConstraint': region})
    url, arn = queue(sqs, 'scoped')
    body = {'QueueConfigurations': [configuration(arn)]}
    foreign = client(endpoints['s3'], 's3', account='777788889999', region=region)
    with pytest.raises(ClientError, match='AccessDenied'):
        foreign.put_bucket_notification_configuration(Bucket='scoped-events', NotificationConfiguration=body)
    with pytest.raises(ClientError, match='AccessDenied'):
        s3.put_bucket_notification_configuration(Bucket='scoped-events', NotificationConfiguration=body, ExpectedBucketOwner='777788889999')
    assert messages(sqs, url, wait=1) == []
    s3.put_bucket_notification_configuration(Bucket='scoped-events', NotificationConfiguration=body)
    assert json.loads(messages(sqs, url)[0]['Body'])['Event'] == 's3:TestEvent'
    s3.put_object(Bucket='scoped-events', Key='created', Body=b'bytes')
    record = records(sqs, url)[0]
    assert record['awsRegion'] == region
    assert record['s3']['bucket']['ownerIdentity']['principalId'] == account
    assert client(endpoints['sqs'], 'sqs').list_queues().get('QueueUrls', []) == []


def publish(root, endpoints):
    temporary = root / 'endpoints.new'
    temporary.write_text(json.dumps({'pid': os.getpid(), 'services': endpoints}))
    temporary.replace(root / 'endpoints.json')


def test_destination_can_restart_independently_and_lost_acknowledgements_retry(stack):
    import socket
    target, queue_endpoints, root = stack('sqs')
    source, object_endpoints, _ = stack('s3')
    endpoints = {**queue_endpoints, **object_endpoints}
    publish(root, endpoints)
    s3, sqs = client(endpoints['s3'], 's3'), client(endpoints['sqs'], 'sqs')
    s3.create_bucket(Bucket='recovery-events'); url, arn = queue(sqs, 'restart')
    s3.put_bucket_notification_configuration(Bucket='recovery-events', NotificationConfiguration={'QueueConfigurations': [configuration(arn)]})
    messages(sqs, url)
    target.terminate(); assert target.wait(timeout=10) == 0
    with sqlite3.connect(root / 's3/state.sqlite') as db:
        db.execute("CREATE TRIGGER fail_ack BEFORE DELETE ON s3_notifications BEGIN SELECT RAISE(FAIL,'acknowledgement unavailable'); END")
    s3.put_object(Bucket='recovery-events', Key='pending', Body=b'durable')
    assert source.poll() is None
    # Guarantee that the destination moves, without restarting the producer.
    with socket.socket() as occupied:
        occupied.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        occupied.bind(('127.0.0.1', int(endpoints['sqs'].rsplit(':', 1)[1])))
        _, replacement, _ = stack('sqs')
    assert replacement['sqs'] != endpoints['sqs']
    endpoints.update(replacement); publish(root, endpoints)
    sqs = client(endpoints['sqs'], 'sqs'); url = sqs.get_queue_url(QueueName='restart')['QueueUrl']
    received = messages(sqs, url)
    assert received
    first = json.loads(received[0]['Body'])['Records'][0]
    assert all(json.loads(message['Body'])['Records'] == [first] for message in received)
    assert first['s3']['object']['key'] == 'pending'
    with sqlite3.connect(root / 's3/state.sqlite') as db:
        assert db.execute('SELECT count(*) FROM s3_notifications').fetchone()[0] == 1
        db.execute('DROP TRIGGER fail_ack')
    deadline = time.monotonic() + 10
    while True:
        with sqlite3.connect(root / 's3/state.sqlite') as db:
            pending = db.execute('SELECT count(*) FROM s3_notifications').fetchone()[0]
        if not pending: break
        assert time.monotonic() < deadline
        time.sleep(.1)
    replay = messages(sqs, url, wait=1)
    assert replay
    assert all(json.loads(message['Body'])['Records'] == [first] for message in replay)
    assert source.poll() is None
    assert s3.get_object(Bucket='recovery-events', Key='pending')['Body'].read() == b'durable'


def test_remote_validation_releases_database_and_preserves_concurrent_bucket_settings(stack):
    import concurrent.futures
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    import requests

    _, endpoints, root = stack()
    s3, sqs = client(endpoints['s3'], 's3'), client(endpoints['sqs'], 'sqs')
    s3.create_bucket(Bucket='concurrent-events'); url, arn = queue(sqs, 'concurrent')
    s3.put_bucket_cors(Bucket='concurrent-events', CORSConfiguration={'CORSRules': [{'AllowedOrigins': ['https://app.example'], 'AllowedMethods': ['PUT']}]})
    malformed = requests.put(endpoints['s3'] + '/concurrent-events?notification', data=b'<Invalid/>', headers={'Origin': 'https://app.example'}, timeout=5)
    assert malformed.status_code == 400
    assert malformed.headers['Access-Control-Allow-Origin'] == 'https://app.example'

    entered, release = threading.Event(), threading.Event()
    real_endpoint = endpoints['sqs']

    class DelayedQueue(BaseHTTPRequestHandler):
        def log_message(self, *args): pass
        def do_POST(self):
            if self.headers['X-Amz-Target'].endswith('GetQueueUrl'):
                entered.set()
                assert release.wait(timeout=5)
            with requests.Session() as session:
                session.trust_env = False
                response = session.post(real_endpoint, data=self.rfile.read(int(self.headers['Content-Length'])),
                    headers={key: value for key, value in self.headers.items() if key.lower() != 'host'}, timeout=5)
            self.send_response(response.status_code)
            self.send_header('Content-Type', response.headers['Content-Type'])
            self.send_header('Content-Length', str(len(response.content)))
            self.end_headers(); self.wfile.write(response.content)

    server = ThreadingHTTPServer(('127.0.0.1', 0), DelayedQueue)
    thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
    publish(root, {**endpoints, 'sqs': 'http://127.0.0.1:' + str(server.server_port)})
    try:
        with concurrent.futures.ThreadPoolExecutor() as executor:
            pending = executor.submit(s3.put_bucket_notification_configuration, Bucket='concurrent-events',
                NotificationConfiguration={'QueueConfigurations': [configuration(arn)]})
            assert entered.wait(timeout=3)
            changed = executor.submit(s3.put_bucket_tagging, Bucket='concurrent-events', Tagging={'TagSet': [{'Key': 'during-validation', 'Value': 'preserved'}]})
            try:
                changed.result(timeout=2)
            finally:
                release.set()
            pending.result(timeout=5)
        assert s3.get_bucket_tagging(Bucket='concurrent-events')['TagSet'] == [{'Key': 'during-validation', 'Value': 'preserved'}]
        assert json.loads(messages(sqs, url)[0]['Body'])['Event'] == 's3:TestEvent'
        publish(root, {**endpoints, 'sqs': 'http://192.0.2.1:4566'})
        with pytest.raises(ClientError, match='loopback HTTP origin'):
            s3.put_bucket_notification_configuration(Bucket='concurrent-events', NotificationConfiguration={'QueueConfigurations': [configuration(arn, prefix='changed/')]})
        assert s3.get_bucket_notification_configuration(Bucket='concurrent-events')['QueueConfigurations'][0].get('Filter') is None
    finally:
        release.set(); publish(root, endpoints)
        server.shutdown(); server.server_close(); thread.join(timeout=5)
