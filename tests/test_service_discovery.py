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
    binaries = {name: os.environ.get('AWS_MOCK_' + name.upper() + '_BINARY') for name in ('s3', 'sqs', 'sns')}
    if not all(binaries[name] for name in ('s3', 'sqs')):
        pytest.skip('Set AWS_MOCK_S3_BINARY and AWS_MOCK_SQS_BINARY to standalone executables')
    processes = []
    announcement = tmp_path / 'endpoints.json'

    def start(service=None, include_sns=False, bind="127.0.0.1:0"):
        if (include_sns or service == "sns") and not binaries["sns"]:
            pytest.skip("Set AWS_MOCK_SNS_BINARY to a standalone SNS executable")
        published = tmp_path / service / "endpoint.json" if service else announcement
        command = ([binaries[service], "--bind", bind, "--data", str(tmp_path / service / "state.sqlite"),
                    "--endpoint-file", str(published), "--service-endpoints", str(announcement)] if service else
                   [binaries["s3"], "stack", "--data-dir", str(tmp_path), "--service", "s3=" + binaries["s3"],
                    "--service", "sqs=" + binaries["sqs"]])
        if include_sns:
            command += ["--service", "sns=" + binaries["sns"]]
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
        with socket.socket() as candidate:
            candidate.bind(('127.0.0.1', 0))
            new_bind = '127.0.0.1:' + str(candidate.getsockname()[1])
        _, replacement, _ = stack('sqs', bind=new_bind)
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


def test_three_independent_services_deliver_signed_s3_topic_notifications(stack):
    from test_sns_signatures import verify
    process, endpoints, root = stack(include_sns=True)
    s3, sns, sqs = [client(endpoints[kind], kind) for kind in ('s3', 'sns', 'sqs')]
    topic = sns.create_topic(Name='object-events', Attributes={'SignatureVersion': '2'})['TopicArn']
    wrapped_url, wrapped_arn = queue(sqs, 'wrapped-events')
    raw_url, raw_arn = queue(sqs, 'raw-events')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=wrapped_arn)
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=raw_arn, Attributes={'RawMessageDelivery': 'true'})
    attributes = {'kind': {'DataType': 'String', 'StringValue': 'probe'}, 'binary': {'DataType': 'Binary', 'BinaryValue': b'bytes'}}
    message = sns.publish(TopicArn=topic, Message='probe', MessageAttributes=attributes)
    raw = messages(sqs, raw_url)
    assert len(raw) == 1 and raw[0]['Body'] == 'probe' and raw[0]['MessageAttributes'] == attributes
    wrapped = json.loads(messages(sqs, wrapped_url)[0]['Body']); verify(wrapped)
    assert wrapped['MessageId'] == message['MessageId']
    s3.create_bucket(Bucket='topic-events')
    sns.set_topic_attributes(TopicArn=topic,AttributeName='Policy',AttributeValue=json.dumps({'Statement':[{'Effect':'Allow','Principal':{'Service':'s3.amazonaws.com'},'Action':'sns:Publish','Resource':topic,'Condition':{'ArnEquals':{'aws:SourceArn':'arn:aws:s3:::topic-events'}}}]}))
    entry = {'Id': 'fanout', 'TopicArn': topic, 'Events': ['s3:ObjectCreated:*']}
    s3.put_bucket_notification_configuration(Bucket='topic-events', NotificationConfiguration={'TopicConfigurations': [entry]})
    assert json.loads(messages(sqs, raw_url)[0]['Body'])['Event'] == 's3:TestEvent'
    wrapped = json.loads(messages(sqs, wrapped_url)[0]['Body']); verify(wrapped)
    assert json.loads(wrapped['Message'])['Event'] == 's3:TestEvent'
    s3.put_object(Bucket='topic-events', Key='first', Body=b'one')
    assert records(sqs, raw_url)[0]['s3']['object']['key'] == 'first'
    wrapped = json.loads(messages(sqs, wrapped_url)[0]['Body']); certificate = verify(wrapped)
    assert json.loads(wrapped['Message'])['Records'][0]['s3']['object']['key'] == 'first'
    with sqlite3.connect(root / 'sqs/state.sqlite') as db:
        db.execute("CREATE TRIGGER unavailable BEFORE INSERT ON messages BEGIN SELECT RAISE(FAIL,'destination unavailable'); END")
    s3.put_object(Bucket='topic-events', Key='pending-at-restart', Body=b'pending')
    deadline = time.monotonic() + 10
    while True:
        with sqlite3.connect(root / 'sns/state.sqlite') as db:
            pending = db.execute('SELECT count(*) FROM sns_deliveries').fetchone()[0]
        if pending == 2: break
        assert time.monotonic() < deadline
        time.sleep(.05)
    process.terminate(); assert process.wait(timeout=20) == 0
    with sqlite3.connect(root / 'sqs/state.sqlite') as db: db.execute('DROP TRIGGER unavailable')
    _, endpoints, _ = stack(include_sns=True)
    s3, sqs = client(endpoints['s3'], 's3'), client(endpoints['sqs'], 'sqs')
    wrapped_url = sqs.get_queue_url(QueueName='wrapped-events')['QueueUrl']
    pending = json.loads(messages(sqs, wrapped_url)[0]['Body'])
    assert json.loads(pending['Message'])['Records'][0]['s3']['object']['key'] == 'pending-at-restart'
    assert verify(pending) == certificate
    s3.put_object(Bucket='topic-events', Key='after-restart', Body=b'two')
    wrapped = json.loads(messages(sqs, wrapped_url)[0]['Body'])
    assert verify(wrapped) == certificate
    assert json.loads(wrapped['Message'])['Records'][0]['s3']['object']['key'] == 'after-restart'
    with sqlite3.connect(root / 'sns/state.sqlite') as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name IN ('queues','s3_buckets')").fetchone()


def test_discovered_sns_fifo_order_filtering_and_acknowledgement_replay(stack):
    _, endpoints, root = stack(include_sns=True)
    sns, sqs = client(endpoints['sns'], 'sns'), client(endpoints['sqs'], 'sqs')
    topic = sns.create_topic(Name='ordered.fifo', Attributes={'FifoTopic': 'true'})['TopicArn']
    url, arn = queue(sqs, 'ordered.fifo')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn, Attributes={
        'RawMessageDelivery': 'true', 'FilterPolicyScope': 'MessageBody', 'FilterPolicy': '{"deliver":[true]}'})
    with sqlite3.connect(root / 'sns/state.sqlite') as db:
        db.execute("CREATE TRIGGER fail_ack BEFORE DELETE ON sns_deliveries BEGIN SELECT RAISE(FAIL,'source acknowledgement unavailable'); END")
    sns.publish(TopicArn=topic, Message='{"deliver":false}', MessageGroupId='orders', MessageDeduplicationId='ignored')
    for number in [1, 1, 2]:
        sns.publish(TopicArn=topic, Message=json.dumps({'deliver': True, 'number': number}), MessageGroupId='orders', MessageDeduplicationId=str(number))
    first = messages(sqs, url)
    assert len(first) == 1 and json.loads(first[0]['Body'])['number'] == 1
    assert messages(sqs, url, wait=1) == []  # Retry is deduplicated; later group members stay queued.
    with sqlite3.connect(root / 'sns/state.sqlite') as db:
        assert db.execute('SELECT count(*) FROM sns_deliveries').fetchone()[0] == 2
        db.execute('DROP TRIGGER fail_ack')
    second = messages(sqs, url)
    assert len(second) == 1 and json.loads(second[0]['Body'])['number'] == 2
    assert messages(sqs, url, wait=1) == []


def test_discovered_sns_delivers_each_failed_subscription_to_shared_fifo_deadletter_queue(stack):
    _, endpoints, _ = stack(include_sns=True)
    sns, sqs = client(endpoints['sns'], 'sns'), client(endpoints['sqs'], 'sqs')
    topic = sns.create_topic(Name='failed.fifo', Attributes={'FifoTopic': 'true'})['TopicArn']
    url, arn = queue(sqs, 'deadletters.fifo')
    for name in ['first-missing.fifo', 'second-missing.fifo']:
        sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn.rsplit(':', 1)[0] + ':' + name,
            Attributes={'RawMessageDelivery': 'true', 'RedrivePolicy': json.dumps({'deadLetterTargetArn': arn})})
    sns.publish(TopicArn=topic, Message='each subscription matters', MessageGroupId='orders', MessageDeduplicationId='one-publication')
    received = messages(sqs, url, count=2, wait=20)
    assert len(received) == 2
    assert all(message['Body'] == 'each subscription matters' for message in received)
    assert len({message['Attributes']['MessageDeduplicationId'] for message in received}) == 2


def test_discovered_sns_routes_to_the_queue_account_and_region(stack):
    _, endpoints, _ = stack(include_sns=True)
    sns = client(endpoints['sns'], 'sns', account='111122223333', region='eu-west-1')
    sqs = client(endpoints['sqs'], 'sqs', account='444455556666', region='eu-west-2')
    topic = sns.create_topic(Name='scoped')['TopicArn']; url, arn = queue(sqs, 'scoped')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn, Attributes={'RawMessageDelivery': 'true'})
    sns.publish(TopicArn=topic, Message='cross-scope')
    assert messages(sqs, url)[0]['Body'] == 'cross-scope'
    assert client(endpoints['sqs'], 'sqs', account='111122223333', region='eu-west-1').list_queues().get('QueueUrls', []) == []


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_terraform_independent_fanout_import_update_restart_and_destroy(stack, version):
    import shutil
    from pathlib import Path
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    process, endpoints, root = stack(include_sns=True)
    work = root / 'terraform'; work.mkdir()
    source = Path('tests/terraform/standalone-fanout/main.tf').read_text()
    (work / 'main.tf').write_text(source.replace('= 6.74.0', '= ' + version))
    shutil.copyfile('tests/terraform/provider-compatibility/' + version + '.lock.hcl', work / '.terraform.lock.hcl')
    env = {**os.environ, 'TF_VAR_discovery_file': str(root / 'endpoints.json'), 'TMPDIR': str(Path('.work').resolve()), 'CHECKPOINT_DISABLE': '1'}

    def run(*arguments):
        result = subprocess.run([terraform, *arguments], cwd=work, env=env, capture_output=True, text=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    def delivered(prefix):
        sqs = client(endpoints['sqs'], 'sqs'); url = sqs.get_queue_url(QueueName='standalone-fanout')['QueueUrl']
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            for message in messages(sqs, url, wait=1):
                envelope = json.loads(message['Body']); event = json.loads(envelope['Message'])
                if event.get('Records') and unquote_plus(event['Records'][0]['s3']['object']['key']) == prefix + '/probe': return
        raise AssertionError('Terraform object did not reach the independent queue through SNS')

    run('init', '-input=false', '-no-color', '-lockfile=readonly')
    run('apply', '-input=false', '-no-color', '-auto-approve')
    assert 'No changes' in run('plan', '-input=false', '-no-color', '-detailed-exitcode')
    delivered('development')
    subscription = json.loads(run('output', '-json'))['subscription']['value']
    run('state', 'rm', 'aws_s3_bucket_notification.events', 'aws_sns_topic_subscription.events')
    run('import', '-input=false', '-no-color', 'aws_sns_topic_subscription.events', subscription)
    run('import', '-input=false', '-no-color', 'aws_s3_bucket_notification.events', 'standalone-fanout')
    # The AWS provider does not recover these two configuration-only defaults on import.
    run('plan', '-input=false', '-no-color', '-out=import.plan')
    plan = json.loads(run('show', '-json', 'import.plan'))
    changed = [change for change in plan['resource_changes'] if change['change']['actions'] != ['no-op']]
    assert len(changed) == 1 and changed[0]['address'] == 'aws_sns_topic_subscription.events'
    assert changed[0]['change']['actions'] == ['update']
    before, after = changed[0]['change']['before'], changed[0]['change']['after']
    assert {key for key in before.keys() | after.keys() if before.get(key) != after.get(key)} == {'confirmation_timeout_in_minutes', 'endpoint_auto_confirms'}
    run('apply', '-input=false', '-no-color', 'import.plan')
    assert 'No changes' in run('plan', '-input=false', '-no-color', '-detailed-exitcode')
    (work / 'settings.auto.tfvars.json').write_text('{"environment":"updated"}')
    run('apply', '-input=false', '-no-color', '-auto-approve'); delivered('updated')
    process.terminate(); assert process.wait(timeout=20) == 0
    _, endpoints, _ = stack(include_sns=True)
    assert 'No changes' in run('plan', '-input=false', '-no-color', '-detailed-exitcode')
    client(endpoints['s3'], 's3').put_object(Bucket='standalone-fanout', Key='updated/probe', Body=b'after restart')
    delivered('updated')
    # Restore the Terraform-managed object's content before checking the stable plan.
    run('apply', '-input=false', '-no-color', '-auto-approve')
    assert 'No changes' in run('plan', '-input=false', '-no-color', '-detailed-exitcode')
    run('destroy', '-input=false', '-no-color', '-auto-approve')
    assert client(endpoints['s3'], 's3').list_buckets()['Buckets'] == []
    assert client(endpoints['sns'], 'sns').list_topics()['Topics'] == []
    assert client(endpoints['sqs'], 'sqs').list_queues().get('QueueUrls', []) == []


def test_independent_sns_stores_do_not_collide_in_a_shared_fifo_deadletter_queue(stack):
    _, endpoints, root = stack('sqs')
    publish(root, endpoints)
    sqs = client(endpoints['sqs'], 'sqs'); url, arn = queue(sqs, 'shared.fifo')
    for index in [1, 2]:
        process, source, _ = stack('sns')
        sns = client(source['sns'], 'sns')
        topic = sns.create_topic(Name='same.fifo', Attributes={'FifoTopic': 'true'})['TopicArn']
        sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn.rsplit(':', 1)[0] + ':missing.fifo',
            Attributes={'RawMessageDelivery': 'true', 'RedrivePolicy': json.dumps({'deadLetterTargetArn': arn})})
        sns.publish(TopicArn=topic, Message='store-' + str(index), MessageGroupId='same', MessageDeduplicationId='same')
        with sqlite3.connect(root / 'sns/state.sqlite') as db:
            assert db.execute('SELECT id FROM sns_deliveries').fetchone()[0] == 1
            db.execute('UPDATE sns_deliveries SET attempts=4,available=0')
        received = messages(sqs, url, wait=20)
        assert len(received) == 1 and received[0]['Body'] == 'store-' + str(index)
        process.terminate(); assert process.wait(timeout=10) == 0
        (root / 'sns').rename(root / ('sns-store-' + str(index)))


def test_existing_clients_and_signed_messages_survive_stack_restarts(stack):
    from test_sns_signatures import verify
    process, endpoints, root = stack(include_sns=True)
    s3, sns, sqs = [client(endpoints[kind], kind) for kind in ('s3', 'sns', 'sqs')]
    s3.create_bucket(Bucket='stable-clients'); s3.put_object(Bucket='stable-clients', Key='saved', Body=b'persistent')
    topic = sns.create_topic(Name='stable-certificates')['TopicArn']
    url, arn = queue(sqs, 'stable-certificates')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn)
    sns.publish(TopicArn=topic, Message='queued before restart')
    envelope = json.loads(sqs.receive_message(QueueUrl=url, WaitTimeSeconds=3, VisibilityTimeout=0)['Messages'][0]['Body'])
    certificate = verify(envelope)
    process.terminate(); assert process.wait(timeout=20) == 0
    process, restarted, _ = stack(include_sns=True)
    assert restarted == endpoints
    # Keep using the original SDK clients, queue URL and signed envelope.
    assert verify(envelope) == certificate
    assert s3.get_object(Bucket='stable-clients', Key='saved')['Body'].read() == b'persistent'
    assert sns.get_topic_attributes(TopicArn=topic)['Attributes']['TopicArn'] == topic
    queued = sqs.receive_message(QueueUrl=url, VisibilityTimeout=0)['Messages'][0]
    assert json.loads(queued['Body']) == envelope
    # A killed child also brings down the supervisor; restart must keep its addresses.
    pid = json.loads((root / 'sns/endpoint.json').read_text())['pid']
    os.kill(pid, 9)
    assert process.wait(timeout=20) != 0
    _, recovered, _ = stack(include_sns=True)
    assert recovered == endpoints
    assert verify(envelope) == certificate
    assert json.loads(sqs.receive_message(QueueUrl=url)['Messages'][0]['Body']) == envelope
