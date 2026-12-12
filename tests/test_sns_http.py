import datetime as dt
import json
import os
import queue as queues
import sqlite3
import ssl
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests
from botocore.exceptions import ClientError
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

from test_sns import client, messages, queue
from test_sns_signatures import verify


def wait(predicate, timeout=15):
    until = time.monotonic() + timeout
    while time.monotonic() < until:
        if result := predicate(): return result
        time.sleep(.1)
    assert predicate()


@pytest.fixture
def webhook():
    servers = []
    def create(auto_confirm=False, tls=None):
        received = queues.Queue()
        state = {'status': 200, 'callback': None, 'errors': []}
        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers['Content-Length']))
                headers = {key.lower(): value for key, value in self.headers.items()}
                try:
                    if auto_confirm and headers['x-amz-sns-message-type'] == 'SubscriptionConfirmation':
                        envelope = json.loads(body)
                        verify(envelope)
                        response = requests.get(envelope['SubscribeURL'], timeout=5)
                        assert response.status_code == 200, response.text
                    status = state['callback'](headers, body) if state['callback'] else state['status']
                    received.put((headers, body))
                    self.send_response(status); self.end_headers()
                except Exception as error:
                    state['errors'].append(str(error))
                    self.send_response(500); self.end_headers()
            def log_message(self, *args): pass
        server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        if tls:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(*tls)
            server.socket = context.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start(); servers.append((server, thread))
        return ('https' if tls else 'http') + f'://127.0.0.1:{server.server_port}/events', received, state
    yield create
    for server, thread in servers:
        server.shutdown(); server.server_close(); thread.join(timeout=5)


def receive(inbox, kind):
    headers, body = inbox.get(timeout=15)
    assert headers['x-amz-sns-message-type'] == kind
    return headers, body


def drained(database):
    with sqlite3.connect(database) as db:
        return db.execute('SELECT count(*) FROM sns_http_deliveries').fetchone()[0] == 0


def certificate(tmp_path):
    import ipaddress
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, 'SNS local webhook')])
    now = dt.datetime.now(dt.timezone.utc)
    ca = (x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(key.public_key())
        .serial_number(x509.random_serial_number()).not_valid_before(now - dt.timedelta(minutes=1))
        .not_valid_after(now + dt.timedelta(days=1)).add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .add_extension(x509.SubjectAlternativeName([x509.IPAddress(ipaddress.ip_address('127.0.0.1'))]), critical=False)
        .sign(key, hashes.SHA256()))
    server_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    cert = (x509.CertificateBuilder().subject_name(name).issuer_name(name).public_key(server_key.public_key())
        .serial_number(x509.random_serial_number()).not_valid_before(now - dt.timedelta(minutes=1))
        .not_valid_after(now + dt.timedelta(days=1)).add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(x509.SubjectAlternativeName([x509.IPAddress(ipaddress.ip_address('127.0.0.1'))]), critical=False)
        .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False)
        .sign(key, hashes.SHA256()))
    cert_file, key_file = tmp_path / 'server.pem', tmp_path / 'server.key'
    (tmp_path / 'ca.pem').write_bytes(ca.public_bytes(serialization.Encoding.PEM))
    cert_file.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_file.write_bytes(server_key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
    return str(cert_file), str(key_file)


@pytest.mark.parametrize('https', [False, True])
def test_confirmation_signatures_filtering_raw_delivery_and_restart(emulator, webhook, tmp_path, monkeypatch, https):
    tls = certificate(tmp_path) if https else None
    if tls: monkeypatch.setenv('AWS_CA_BUNDLE', str(tmp_path / 'ca.pem'))
    target, inbox, state = webhook(tls=tls)
    binary = os.environ.get('AWS_MOCK_SNS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint, 'sns', account='123456789012', region='eu-west-1')
    topic = api.create_topic(Name='http-events', Attributes={'SignatureVersion': '2'})['TopicArn']
    protocol = 'https' if https else 'http'
    subscription = api.subscribe(TopicArn=topic, Protocol=protocol, Endpoint=target, ReturnSubscriptionArn=True,
        Attributes={'FilterPolicyScope': 'MessageBody', 'FilterPolicy': '{"kind":["accepted"]}'})['SubscriptionArn']
    assert api.get_subscription_attributes(SubscriptionArn=subscription)['Attributes']['PendingConfirmation'] == 'true'
    assert api.list_subscriptions_by_topic(TopicArn=topic)['Subscriptions'][0]['SubscriptionArn'] == 'PendingConfirmation'
    attrs = api.get_topic_attributes(TopicArn=topic)['Attributes']
    assert attrs['SubscriptionsPending'] == '1' and attrs['SubscriptionsConfirmed'] == '0'
    api.publish(TopicArn=topic, Message='{"kind":"accepted","before_confirmation":true}')
    headers, body = receive(inbox, 'SubscriptionConfirmation'); confirmation = json.loads(body)
    assert headers['x-amz-sns-subscription-arn'] == 'PendingConfirmation'
    verify(confirmation)
    with pytest.raises(ClientError): api.unsubscribe(SubscriptionArn=subscription)
    with pytest.raises(ClientError): api.confirm_subscription(TopicArn=topic, Token='wrong')
    assert requests.get(confirmation['SubscribeURL'], timeout=5).status_code == 200
    assert api.confirm_subscription(TopicArn=topic, Token=confirmation['Token'])['SubscriptionArn'] == subscription
    assert api.get_subscription_attributes(SubscriptionArn=subscription)['Attributes']['ConfirmationWasAuthenticated'] == 'false'
    attrs = api.get_topic_attributes(TopicArn=topic)['Attributes']
    assert attrs['SubscriptionsPending'] == '0' and attrs['SubscriptionsConfirmed'] == '1'
    with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM sns_http_deliveries').fetchone()[0] == 0
    api.publish(TopicArn=topic, Message='{"kind":"ignored"}')
    message = '{"kind":"accepted","value":"café"}'
    published = api.publish(TopicArn=topic, Message=message, Subject='event')['MessageId']
    headers, body = receive(inbox, 'Notification'); envelope = json.loads(body)
    assert headers['x-amz-sns-message-id'] == envelope['MessageId'] == published
    assert headers['x-amz-sns-topic-arn'] == topic and headers['x-amz-sns-subscription-arn'] == subscription
    assert headers['content-type'] == 'text/plain; charset=UTF-8'
    assert envelope['Message'] == message and envelope['SignatureVersion'] == '2'
    verify(envelope)
    wait(lambda: drained(database))
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    # The confirmation token expiring must not stop an already confirmed subscription.
    with sqlite3.connect(database) as db: db.execute('UPDATE sns_http_confirmations SET expires=0')
    api.set_subscription_attributes(SubscriptionArn=subscription, AttributeName='RawMessageDelivery', AttributeValue='true')
    api.publish(TopicArn=topic, MessageStructure='json', Message=json.dumps({'default': 'ignored', protocol: message}))
    headers, raw = receive(inbox, 'Notification')
    assert raw.decode() == message and headers['x-amz-sns-rawdelivery'] == 'true'
    assert state['errors'] == []
    api.unsubscribe(SubscriptionArn=subscription); api.delete_topic(TopicArn=topic)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM sns_http_deliveries').fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM sns_http_confirmations').fetchone()[0] == 0


def test_inline_confirmation_unsubscribe_links_and_resubscribe(emulator, webhook):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_SNS_BINARY'))
    api = client(endpoint, 'sns')
    target, inbox, state = webhook(auto_confirm=True)
    topic = api.create_topic(Name='inline-confirmation')['TopicArn']
    response = api.subscribe(TopicArn=topic, Protocol='http', Endpoint=target)
    assert response['SubscriptionArn'] == 'pending confirmation'
    receive(inbox, 'SubscriptionConfirmation')
    subscription = api.list_subscriptions_by_topic(TopicArn=topic)['Subscriptions'][0]['SubscriptionArn']
    api.publish(TopicArn=topic, Message='first')
    notification = json.loads(receive(inbox, 'Notification')[1]); verify(notification)
    assert requests.get(notification['UnsubscribeURL'], timeout=5).status_code == 200
    assert api.list_subscriptions_by_topic(TopicArn=topic)['Subscriptions'] == []
    confirmation = json.loads(receive(inbox, 'UnsubscribeConfirmation')[1]); verify(confirmation)
    assert requests.get(confirmation['SubscribeURL'], timeout=5).status_code == 200
    restored = api.list_subscriptions_by_topic(TopicArn=topic)['Subscriptions'][0]['SubscriptionArn']
    assert restored != subscription
    api.publish(TopicArn=topic, Message='restored')
    assert json.loads(receive(inbox, 'Notification')[1])['Message'] == 'restored'
    assert state['errors'] == []
    api.delete_topic(TopicArn=topic)


def test_authenticated_unsubscribe_and_token_validation_are_atomic(emulator, webhook):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_SNS_BINARY'))
    api = client(endpoint, 'sns')
    target, inbox, _ = webhook()
    topic = api.create_topic(Name='authenticated-confirmation')['TopicArn']
    other = api.create_topic(Name='other')['TopicArn']
    subscription = api.subscribe(TopicArn=topic, Protocol='http', Endpoint=target, ReturnSubscriptionArn=True)['SubscriptionArn']
    confirmation = json.loads(receive(inbox, 'SubscriptionConfirmation')[1])
    with pytest.raises(ClientError): api.confirm_subscription(TopicArn=other, Token=confirmation['Token'])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_confirm BEFORE UPDATE ON sns_subscriptions BEGIN SELECT RAISE(ABORT,'injected confirmation failure'); END")
    with pytest.raises(ClientError): api.confirm_subscription(TopicArn=topic, Token=confirmation['Token'])
    assert api.get_subscription_attributes(SubscriptionArn=subscription)['Attributes']['PendingConfirmation'] == 'true'
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_confirm')
    api.confirm_subscription(TopicArn=topic, Token=confirmation['Token'], AuthenticateOnUnsubscribe='true')
    api.publish(TopicArn=topic, Message='protected')
    notification = json.loads(receive(inbox, 'Notification')[1])
    response = requests.get(notification['UnsubscribeURL'], timeout=5)
    assert response.status_code >= 400 and 'AuthorizationError' in response.text
    assert len(api.list_subscriptions_by_topic(TopicArn=topic)['Subscriptions']) == 1
    api.unsubscribe(SubscriptionArn=subscription)
    for arn in [topic, other]: api.delete_topic(TopicArn=arn)


def test_http_status_retries_policy_content_type_and_dead_letters(emulator, webhook):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_SNS_BINARY'))
    api, sqs = client(endpoint, 'sns'), client(endpoint, 'sqs')
    target, inbox, state = webhook(auto_confirm=True)
    topic = api.create_topic(Name='retry-http')['TopicArn']
    url, arn = queue(sqs, 'http-deadletters')
    policy = {'healthyRetryPolicy': {'numRetries': 2, 'numNoDelayRetries': 2}, 'requestPolicy': {'headerContentType': 'application/json'}}
    subscription = api.subscribe(TopicArn=topic, Protocol='http', Endpoint=target, ReturnSubscriptionArn=True,
        Attributes={'DeliveryPolicy': json.dumps(policy), 'RedrivePolicy': json.dumps({'deadLetterTargetArn': arn})})['SubscriptionArn']
    receive(inbox, 'SubscriptionConfirmation')
    for status, attempts in [(500, 3), (429, 3), (400, 1), (302, 1)]:
        state['status'] = status
        published = api.publish(TopicArn=topic, Message=f'HTTP {status}')['MessageId']
        bodies = []
        for _ in range(attempts):
            headers, body = receive(inbox, 'Notification')
            assert headers['content-type'] == 'application/json'
            assert headers['x-amz-sns-message-id'] == published
            bodies.append(body)
        assert len(set(bodies)) == 1
        dead = json.loads(messages(sqs, url, wait=10)[0]['Body'])
        assert dead['MessageId'] == published; verify(dead)
        with sqlite3.connect(database) as db: assert db.execute('SELECT count(*) FROM sns_http_deliveries').fetchone()[0] == 0
    before = api.get_subscription_attributes(SubscriptionArn=subscription)['Attributes']
    for invalid in [{'healthyRetryPolicy': {'numRetries': -1}}, {'healthyRetryPolicy': {'numRetries': 1, 'numNoDelayRetries': 2}}, {'requestPolicy': {'headerContentType': 'invalid'}}, {'throttlePolicy': {'maxReceivesPerSecond': 0}}]:
        with pytest.raises(ClientError): api.set_subscription_attributes(SubscriptionArn=subscription, AttributeName='DeliveryPolicy', AttributeValue=json.dumps(invalid))
        assert api.get_subscription_attributes(SubscriptionArn=subscription)['Attributes'] == before
    api.delete_topic(TopicArn=topic)


def test_inflight_delivery_recovers_after_crash_without_blocking_other_subscriptions(emulator, webhook):
    binary = os.environ.get('AWS_MOCK_SNS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api = client(endpoint, 'sns')
    slow, slow_inbox, slow_state = webhook(auto_confirm=True)
    fast, fast_inbox, _ = webhook(auto_confirm=True)
    topic = api.create_topic(Name='concurrent-http')['TopicArn']
    subscription = api.subscribe(TopicArn=topic, Protocol='http', Endpoint=slow, ReturnSubscriptionArn=True)['SubscriptionArn']
    api.subscribe(TopicArn=topic, Protocol='http', Endpoint=fast)
    receive(slow_inbox, 'SubscriptionConfirmation'); receive(fast_inbox, 'SubscriptionConfirmation')
    entered, release = threading.Event(), threading.Event()
    def hold(headers, body):
        entered.set()
        release.wait(timeout=20)
        return 200
    slow_state['callback'] = hold
    try:
        published = api.publish(TopicArn=topic, Message='in flight')['MessageId']
        assert entered.wait(timeout=10)
        fast_body = receive(fast_inbox, 'Notification')[1]
        assert json.loads(fast_body)['MessageId'] == published
        assert api.get_subscription_attributes(SubscriptionArn=subscription)['Attributes']['PendingConfirmation'] == 'false'
        with sqlite3.connect(database) as db:
            saved = db.execute("SELECT document FROM sns_http_deliveries WHERE subscription=?", (subscription,)).fetchone()[0]
        process.kill(); process.wait(timeout=15)
        release.set(); receive(slow_inbox, 'Notification')
        slow_state['callback'] = None
        emulator(executable=binary)
        replay = receive(slow_inbox, 'Notification')[1]
        assert replay.decode() == json.loads(saved)['MessageBody']
        verify(json.loads(replay))
        assert fast_inbox.empty()
        api.delete_topic(TopicArn=topic)
    finally:
        release.set()


def test_dead_letters_survive_removing_sqs_without_redelivering_http(emulator, webhook):
    only = os.environ.get('AWS_MOCK_SNS_ONLY_BINARY')
    if not only: pytest.skip('Set AWS_MOCK_SNS_ONLY_BINARY to exercise removing SQS')
    binary = os.environ.get('AWS_MOCK_SNS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    api, sqs = client(endpoint, 'sns'), client(endpoint, 'sqs')
    target, inbox, state = webhook(auto_confirm=True)
    topic = api.create_topic(Name='modular-http')['TopicArn']
    url, arn = queue(sqs, 'modular-http-dlq')
    api.subscribe(TopicArn=topic, Protocol='http', Endpoint=target, Attributes={
        'DeliveryPolicy': '{"healthyRetryPolicy":{"numRetries":0}}',
        'RedrivePolicy': json.dumps({'deadLetterTargetArn': arn})})
    receive(inbox, 'SubscriptionConfirmation')
    process.terminate(); process.wait(timeout=15)
    process, _, _ = emulator(executable=only)
    assert requests.get(endpoint + '/health', timeout=5).json()['services'] == {'sns': 'running'}
    state['status'] = 400
    api.publish(TopicArn=topic, Message='durable dead letter')
    envelope = json.loads(receive(inbox, 'Notification')[1])
    def terminal():
        with sqlite3.connect(database) as db:
            return db.execute('SELECT terminal FROM sns_http_deliveries').fetchone() == (1,)
    wait(terminal)
    time.sleep(1.2)
    assert inbox.empty()
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    dead = json.loads(messages(sqs, url, wait=10)[0]['Body'])
    assert dead == envelope
    verify(dead)
    assert inbox.empty()
    api.delete_topic(TopicArn=topic); sqs.delete_queue(QueueUrl=url)


def test_policy_inheritance_throttling_and_failed_publication_are_atomic(emulator, webhook):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_SNS_BINARY'))
    api = client(endpoint, 'sns')
    target, inbox, _ = webhook(auto_confirm=True)
    topic_policy = {'http': {'defaultHealthyRetryPolicy': {'numRetries': 0},
        'defaultRequestPolicy': {'headerContentType': 'application/json'}, 'disableSubscriptionOverrides': True}}
    topic = api.create_topic(Name='http-policy', Attributes={'DeliveryPolicy': json.dumps(topic_policy)})['TopicArn']
    policy = {'healthyRetryPolicy': {'numRetries': 2, 'numNoDelayRetries': 2},
              'throttlePolicy': {'maxReceivesPerSecond': 2}}
    subscription = api.subscribe(TopicArn=topic, Protocol='http', Endpoint=target, ReturnSubscriptionArn=True,
        Attributes={'DeliveryPolicy': json.dumps(policy)})['SubscriptionArn']
    receive(inbox, 'SubscriptionConfirmation')
    effective = json.loads(api.get_subscription_attributes(SubscriptionArn=subscription)['Attributes']['EffectiveDeliveryPolicy'])
    assert effective['healthyRetryPolicy']['numRetries'] == 0 and 'throttlePolicy' not in effective
    topic_policy['http']['disableSubscriptionOverrides'] = False
    api.set_topic_attributes(TopicArn=topic, AttributeName='DeliveryPolicy', AttributeValue=json.dumps(topic_policy))
    effective = json.loads(api.get_subscription_attributes(SubscriptionArn=subscription)['Attributes']['EffectiveDeliveryPolicy'])
    assert effective['healthyRetryPolicy']['numRetries'] == 2
    assert effective['requestPolicy']['headerContentType'] == 'application/json'
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_http BEFORE INSERT ON sns_http_deliveries BEGIN SELECT RAISE(ABORT,'injected publish failure'); END")
    with pytest.raises(ClientError): api.publish(TopicArn=topic, Message='must roll back')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM sns_http_deliveries').fetchone()[0] == 0
        db.execute('DROP TRIGGER fail_http')
    for i in range(3): api.publish(TopicArn=topic, Message=str(i))
    received = []
    for _ in range(3):
        headers, body = receive(inbox, 'Notification')
        received.append((time.monotonic(), json.loads(body)['Message']))
        assert headers['content-type'] == 'application/json'
    assert sorted(message for _, message in received) == ['0', '1', '2']
    assert received[-1][0] - received[0][0] >= .8
    api.set_subscription_attributes(SubscriptionArn=subscription, AttributeName='DeliveryPolicy', AttributeValue='')
    inherited = json.loads(api.get_subscription_attributes(SubscriptionArn=subscription)['Attributes']['EffectiveDeliveryPolicy'])
    assert inherited['healthyRetryPolicy']['numRetries'] == 0
    assert 'throttlePolicy' not in inherited
    api.set_topic_attributes(TopicArn=topic, AttributeName='DeliveryPolicy', AttributeValue='')
    attrs = api.get_subscription_attributes(SubscriptionArn=subscription)['Attributes']
    assert 'DeliveryPolicy' not in attrs
    assert json.loads(attrs['EffectiveDeliveryPolicy'])['healthyRetryPolicy']['numRetries'] == 3
    api.delete_topic(TopicArn=topic)


def test_untrusted_https_is_not_delivered_and_confirmation_expires(emulator, webhook, tmp_path):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_SNS_BINARY'))
    api = client(endpoint, 'sns')
    target, inbox, _ = webhook(tls=certificate(tmp_path))
    topic = api.create_topic(Name='untrusted-https')['TopicArn']
    subscription = api.subscribe(TopicArn=topic, Protocol='https', Endpoint=target, ReturnSubscriptionArn=True,
        Attributes={'DeliveryPolicy': '{"healthyRetryPolicy":{"numRetries":0}}'})['SubscriptionArn']
    def delivered():
        with sqlite3.connect(database) as db:
            return db.execute('SELECT count(*) FROM sns_http_deliveries').fetchone()[0] == 0
    wait(delivered)
    assert inbox.empty()
    with sqlite3.connect(database) as db:
        token = db.execute('SELECT token FROM sns_http_confirmations').fetchone()[0]
        db.execute('UPDATE sns_http_confirmations SET expires=0')
    with pytest.raises(ClientError) as error: api.confirm_subscription(TopicArn=topic, Token=token)
    assert 'expired' in str(error.value)
    assert api.get_subscription_attributes(SubscriptionArn=subscription)['Attributes']['PendingConfirmation'] == 'true'
    for protocol, bad in [('http', 'https://localhost/'), ('https', 'file:///etc/passwd'), ('http', 'http://localhost/#fragment')]:
        with pytest.raises(ClientError): api.subscribe(TopicArn=topic, Protocol=protocol, Endpoint=bad)
    assert len(api.list_subscriptions()['Subscriptions']) == 1
    api.delete_topic(TopicArn=topic)
