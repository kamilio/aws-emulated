import base64
import copy
import hashlib
import json
import os
import sqlite3
import time

import pytest
import requests
from botocore.exceptions import ClientError
from cryptography import x509
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding
from cryptography.hazmat.primitives.serialization import Encoding

from test_sns import client, messages, queue


def verify(envelope):
    url = envelope.get('SigningCertURL', envelope.get('SigningCertUrl'))
    response = requests.get(url, timeout=5)
    assert response.status_code == 200
    certificate = x509.load_pem_x509_certificate(response.content)
    assert url.endswith(hashlib.sha256(certificate.public_bytes(Encoding.DER)).hexdigest() + '.pem')
    fields = ['Message', 'MessageId', 'Subject', 'Timestamp', 'TopicArn', 'Type']
    if envelope['Type'] != 'Notification':
        fields = ['Message', 'MessageId', 'SubscribeURL', 'Timestamp', 'Token', 'TopicArn', 'Type']
    canonical = ''.join(f'{field}\n{envelope[field]}\n' for field in fields if envelope.get(field) is not None).encode()
    digest = hashes.SHA1() if envelope['SignatureVersion'] == '1' else hashes.SHA256()
    certificate.public_key().verify(base64.b64decode(envelope['Signature']), canonical, padding.PKCS1v15(), digest)
    return response.content


@pytest.mark.parametrize('version', ['1', '2'])
def test_signed_envelopes_versions_unicode_raw_delivery_and_restart(emulator, version):
    binary = os.environ.get('AWS_MOCK_SNS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    sns, sqs = client(endpoint, 'sns'), client(endpoint, 'sqs')
    topic = sns.create_topic(Name='signed', Attributes={'SignatureVersion': version})['TopicArn']
    url, arn = queue(sqs, 'signed')
    raw_url, raw_arn = queue(sqs, 'raw')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn)
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=raw_arn, Attributes={'RawMessageDelivery': 'true'})
    payload = 'Unicode: café 雪\nline 2\r\n"quoted" \\n'
    published = sns.publish(TopicArn=topic, Message=payload, Subject='')
    envelope = json.loads(messages(sqs, url)[0]['Body'])
    assert envelope['Message'] == payload and envelope['MessageId'] == published['MessageId']
    assert envelope['Subject'] == '' and envelope['SignatureVersion'] == version
    certificate = verify(envelope)
    damaged = copy.deepcopy(envelope); damaged['Message'] += 'tampered'
    with pytest.raises(InvalidSignature): verify(damaged)
    assert messages(sqs, raw_url)[0]['Body'] == payload
    cert_url = envelope['SigningCertURL']
    assert requests.head(cert_url, timeout=5).status_code == 200
    assert requests.post(cert_url, timeout=5).status_code == 405
    assert requests.get(cert_url.replace('.pem', '-missing.pem'), timeout=5).status_code == 404
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    assert requests.get(cert_url, timeout=5).content == certificate
    sns.publish(TopicArn=topic, MessageStructure='json', Message=json.dumps({'default': 'fallback', 'sqs': ''}))
    restored = json.loads(messages(sqs, url)[0]['Body'])
    assert restored['Message'] == '' and 'Subject' not in restored
    assert restored['SigningCertURL'] == cert_url and verify(restored) == certificate
    for invalid in ['0', '3', 'SHA256', '']:
        with pytest.raises(ClientError): sns.set_topic_attributes(TopicArn=topic, AttributeName='SignatureVersion', AttributeValue=invalid)
    assert sns.get_topic_attributes(TopicArn=topic)['Attributes']['SignatureVersion'] == version
    sns.delete_topic(TopicArn=topic)
    assert verify(envelope) == certificate  # Old messages remain verifiable after topic deletion.
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM sns_signing_key').fetchone()[0] == 1


def test_signing_version_is_snapshotted_and_dead_letters_remain_verifiable(emulator):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_SNS_BINARY'))
    sns, sqs = client(endpoint, 'sns'), client(endpoint, 'sqs')
    topic = sns.create_topic(Name='pending-signatures')['TopicArn']
    url, arn = queue(sqs, 'deadletters')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint='arn:aws:sqs:us-east-1:000000000000:absent',
                  Attributes={'RedrivePolicy': json.dumps({'deadLetterTargetArn': arn})})
    first = sns.publish(TopicArn=topic, Message='version one')['MessageId']
    sns.set_topic_attributes(TopicArn=topic, AttributeName='SignatureVersion', AttributeValue='2')
    second = sns.publish(TopicArn=topic, Message='version two')['MessageId']
    with sqlite3.connect(database) as db:
        db.execute('UPDATE sns_deliveries SET attempts=4,available=0')
    envelopes = [json.loads(message['Body']) for message in messages(sqs, url, count=2)]
    assert {item['MessageId']: item['SignatureVersion'] for item in envelopes} == {first: '1', second: '2'}
    assert verify(envelopes[0]) == verify(envelopes[1])
    sns.delete_topic(TopicArn=topic)


def test_signing_failure_keeps_pending_publication_for_retry(emulator):
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_SNS_BINARY'))
    sns, sqs = client(endpoint, 'sns'), client(endpoint, 'sqs')
    topic = sns.create_topic(Name='atomic-signatures')['TopicArn']
    url, arn = queue(sqs, 'signed')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn)
    with sqlite3.connect(database) as db:
        db.execute("DELETE FROM sns_signing_key")
        db.execute("CREATE TRIGGER fail_signer BEFORE INSERT ON sns_signing_key BEGIN SELECT RAISE(ABORT,'injected signer failure'); END")
    published = sns.publish(TopicArn=topic, Message='retry signing')['MessageId']
    deadline = time.monotonic() + 15
    while 'injected signer failure' not in (database.parent / 'server.log').read_text():
        assert time.monotonic() < deadline
        time.sleep(.1)
    assert sqs.receive_message(QueueUrl=url).get('Messages', []) == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM sns_signing_key').fetchone()[0] == 0
        assert db.execute('SELECT count(*) FROM sns_deliveries').fetchone()[0] == 1
        db.execute('DROP TRIGGER fail_signer')
    envelope = json.loads(messages(sqs, url, wait=20)[0]['Body'])
    assert envelope['MessageId'] == published
    verify(envelope)
    sns.delete_topic(TopicArn=topic)


def test_cloudwatch_notifications_include_retrievable_signatures(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_SNS_BINARY'))
    if 'cloudwatch' not in requests.get(endpoint + '/health', timeout=5).json()['services']:
        pytest.skip('CloudWatch omitted from this module build')
    from test_cloudwatch_alarms import datapoint, request
    sns, sqs, cw = [client(endpoint, service) for service in ['sns', 'sqs', 'cloudwatch']]
    topic = sns.create_topic(Name='alarm-signatures', Attributes={'SignatureVersion': '2'})['TopicArn']
    url, arn = queue(sqs, 'alarm-signatures')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn)
    cw.put_metric_alarm(**request(AlarmActions=[topic]))
    datapoint(cw, 10)
    envelope = json.loads(messages(sqs, url, wait=10)[0]['Body'])
    assert envelope['SignatureVersion'] == '2'
    assert envelope['SigningCertURL'].startswith(endpoint + '/')
    assert json.loads(envelope['Message'])['NewStateValue'] == 'ALARM'
    verify(envelope)
    cw.delete_alarms(AlarmNames=['requests']); sns.delete_topic(TopicArn=topic)


def test_lambda_admission_keeps_a_verifiable_aws_event_envelope(emulator):
    from test_lambda import create
    _, endpoint, database = emulator(executable=os.environ.get('AWS_MOCK_SNS_BINARY'))
    if 'lambda' not in requests.get(endpoint + '/health', timeout=5).json()['services']:
        pytest.skip('Lambda omitted from this module build')
    functions, sns = client(endpoint, 'lambda'), client(endpoint, 'sns')
    function = create(functions, 'signed-events')['FunctionArn']
    # Hold the event before execution so this checks admission with either runtime.
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER hold_event AFTER INSERT ON lambda_events BEGIN UPDATE lambda_events SET available=available+60 WHERE id=NEW.id; END")
    topic = sns.create_topic(Name='lambda-signatures', Attributes={'SignatureVersion': '2'})['TopicArn']
    subscription = sns.subscribe(TopicArn=topic, Protocol='lambda', Endpoint=function)['SubscriptionArn']
    published = sns.publish(TopicArn=topic, Message='signed Lambda input')['MessageId']
    deadline = time.monotonic() + 10
    while True:
        with sqlite3.connect(database) as db:
            row = db.execute('SELECT payload FROM lambda_events').fetchone()
        if row: break
        assert time.monotonic() < deadline
        time.sleep(.1)
    record = json.loads(row[0])['Records'][0]
    assert record['EventSource'] == 'aws:sns' and record['EventSubscriptionArn'] == subscription
    envelope = record['Sns']
    assert envelope['MessageId'] == published and envelope['Subject'] is None
    assert 'SigningCertUrl' in envelope and 'SigningCertURL' not in envelope
    verify(envelope)
    functions.delete_function(FunctionName='signed-events'); sns.delete_topic(TopicArn=topic)


def test_signing_material_and_pending_messages_survive_destination_module_removal(emulator):
    only = os.environ.get('AWS_MOCK_SNS_ONLY_BINARY')
    if not only: pytest.skip('Set AWS_MOCK_SNS_ONLY_BINARY to test removing destination modules')
    binary = os.environ.get('AWS_MOCK_SNS_BINARY')
    process, endpoint, database = emulator(executable=binary)
    sns, sqs = client(endpoint, 'sns'), client(endpoint, 'sqs')
    topic = sns.create_topic(Name='module-signatures', Attributes={'SignatureVersion': '2'})['TopicArn']
    url, arn = queue(sqs, 'module-signatures')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn)
    sns.publish(TopicArn=topic, Message='before removal')
    first = json.loads(messages(sqs, url)[0]['Body'])
    certificate = verify(first)
    process.kill(); process.wait(timeout=15)
    process, _, _ = emulator(executable=only)
    assert 'sqs' not in requests.get(endpoint + '/health', timeout=5).json()['services']
    sns.publish(TopicArn=topic, Message='while SQS absent')
    deadline = time.monotonic() + 10
    while True:
        with sqlite3.connect(database) as db:
            row = db.execute('SELECT attempts,last_error FROM sns_deliveries').fetchone()
        if row and row[1]: break
        assert time.monotonic() < deadline
        time.sleep(.1)
    assert row[0] == 0 and 'ServiceDisabled' in row[1]
    assert requests.get(first['SigningCertURL'], timeout=5).content == certificate
    process.kill(); process.wait(timeout=15); emulator(executable=binary)
    envelope = json.loads(messages(sqs, url)[0]['Body'])
    assert envelope['Message'] == 'while SQS absent' and envelope['SignatureVersion'] == '2'
    assert verify(envelope) == certificate
    sns.delete_topic(TopicArn=topic)
