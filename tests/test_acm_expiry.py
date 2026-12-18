"""ACM expiration settings and default-bus notifications."""
import json
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_acm import certificate, client, material
from test_sns import client as service, queue, messages


def configure(api, days, token):
    api.put_account_configuration(ExpiryEvents={'DaysBeforeExpiry': days}, IdempotencyToken=token)


def test_expiry_configuration_scoping_idempotency_and_restart(emulator):
    process, endpoint, state = emulator()
    api = client(endpoint)
    assert api.get_account_configuration()['ExpiryEvents'] == {'DaysBeforeExpiry': 45}
    configure(api, 30, 'first')
    configure(api, 15, 'second')
    configure(api, 30, 'first')
    assert api.get_account_configuration()['ExpiryEvents']['DaysBeforeExpiry'] == 15
    with pytest.raises(ClientError, match='ConflictException'):
        configure(api, 31, 'first')
    with pytest.raises(ClientError, match='ValidationException'):
        configure(api, 31, 'has spaces')
    for other in [client(endpoint, 'us-west-2'), client(endpoint, key='123456789012')]:
        assert other.get_account_configuration()['ExpiryEvents']['DaysBeforeExpiry'] == 45
        configure(other, 7, 'first')
    process.terminate()
    process.wait(timeout=20)
    emulator()
    assert api.get_account_configuration()['ExpiryEvents']['DaysBeforeExpiry'] == 15
    with sqlite3.connect(state) as db:
        db.execute("UPDATE acm_expiry_requests SET expires=0 WHERE token='first'")
    configure(api, 60, 'first')
    assert api.get_account_configuration()['ExpiryEvents']['DaysBeforeExpiry'] == 60


def test_expiry_notifications_on_default_bus_and_restart(emulator):
    process, endpoint, state = emulator()
    events, sqs = service(endpoint, 'events'), service(endpoint, 'sqs')
    api = client(endpoint)
    url, target = queue(sqs, 'expiry')
    events.put_rule(Name='expiry', EventPattern=json.dumps({'source': ['aws.acm']}))
    assert events.put_targets(Rule='expiry', Targets=[{'Id': 'notify', 'Arn': target}])['FailedEntryCount'] == 0
    domain = 'expiring.example.com'
    arn = api.request_certificate(DomainName=domain, ValidationMethod='DNS',
                                  KeyAlgorithm='EC_prime256v1')['CertificateArn']
    imported = api.import_certificate(**material(certificate('imported.example.com')))['CertificateArn']
    assert not messages(sqs, url, wait=1)
    configure(api, 500, 'approaching')
    notices = [json.loads(m['Body']) for m in messages(sqs, url, count=2, wait=5)]
    assert {e['resources'][0] for e in notices} == {arn, imported}
    for event in notices:
        assert event['source'] == 'aws.acm'
        assert event['detail-type'] == 'ACM Certificate Approaching Expiration'
        assert event['region'] == 'us-east-1'
        assert event['account'] == '000000000000'
        managed = event['resources'] == [arn]
        detail = event['detail']
        assert detail['CommonName'] == (domain if managed else 'imported.example.com')
        assert detail['FirstSubjectAlternativeName'] == detail['CommonName']
        assert detail['CertificateKeyPairOrigin'] == ('AWS_MANAGED' if managed else 'CUSTOMER_PROVIDED')
        assert 0 < detail['DaysToExpiry'] <= detail['ValidityInDays']
    process.kill()
    process.wait(timeout=10)
    emulator()
    configure(api, 501, 'same_day')
    assert not messages(sqs, url, wait=1)
    # Advance the stored expiry boundary without waiting for real certificates to age.
    with sqlite3.connect(state) as db:
        db.execute("UPDATE acm_certificates SET document=json_set(document,'$.NotAfter',?)", [int(time.time())-1])
        db.execute("UPDATE acm_expiry_schedule SET due=0")
    expired, = messages(sqs, url, wait=5)
    event = json.loads(expired['Body'])
    assert event['resources'] == [arn]
    assert event['detail-type'] == 'ACM Certificate Expired'
    assert event['detail']['CertificateType'] == 'AMAZON_ISSUED'
    configure(api, 502, 'after_expiration')
    assert not messages(sqs, url, wait=1)
