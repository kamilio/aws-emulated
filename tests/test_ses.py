import base64
import json
import os
import sqlite3
from email.message import EmailMessage

import boto3
from botocore.config import Config
import pytest
import requests
from test_rds import error


def client(endpoint, version='ses', region='us-east-1', account='test'):
    return boto3.client(version, endpoint_url=endpoint, region_name=region,
        aws_access_key_id=account, aws_secret_access_key='test', config=Config(retries={'max_attempts': 0}))


def inbox(endpoint, **params):
    response = requests.get(endpoint + '/_aws/ses', params=params, timeout=5)
    response.raise_for_status()
    return response.json()['messages']


def test_identities_are_shared_by_sdk_versions_and_preserved_across_restart(emulator):
    binary = os.environ.get('AWS_MOCK_SES_BINARY')
    process, endpoint, state = emulator(executable=binary)
    api = client(endpoint); v2 = client(endpoint, 'sesv2')
    token = api.verify_domain_identity(Domain='example.test')['VerificationToken']
    assert token and api.verify_domain_identity(Domain='example.test')['VerificationToken'] == token
    tokens = api.verify_domain_dkim(Domain='example.test')['DkimTokens']
    assert len(tokens) == 3 and len(set(tokens)) == 3
    api.verify_email_identity(EmailAddress='sender@example.test')
    assert api.list_verified_email_addresses()['VerifiedEmailAddresses'] == ['sender@example.test']
    assert api.list_identities(IdentityType='Domain')['Identities'] == ['example.test']
    identities = [item for page in api.get_paginator('list_identities').paginate(PaginationConfig={'PageSize': 1}) for item in page['Identities']]
    assert identities == ['example.test', 'sender@example.test']
    assert v2.get_email_identity(EmailIdentity='example.test')['DkimAttributes']['Tokens'] == tokens
    api.set_identity_dkim_enabled(Identity='example.test', DkimEnabled=False)
    assert not v2.get_email_identity(EmailIdentity='example.test')['DkimAttributes']['SigningEnabled']
    v2.put_email_identity_feedback_attributes(EmailIdentity='example.test', EmailForwardingEnabled=False)
    assert not api.get_identity_notification_attributes(Identities=['example.test'])['NotificationAttributes']['example.test']['ForwardingEnabled']
    api.set_identity_mail_from_domain(Identity='example.test', MailFromDomain='bounce.example.test', BehaviorOnMXFailure='RejectMessage')
    attrs = api.get_identity_mail_from_domain_attributes(Identities=['example.test'])['MailFromDomainAttributes']['example.test']
    assert attrs == dict(MailFromDomain='bounce.example.test', MailFromDomainStatus='Success', BehaviorOnMXFailure='RejectMessage')
    arn = 'arn:aws:ses:us-east-1:000000000000:identity/example.test'
    v2.tag_resource(ResourceArn=arn, Tags=[{'Key': 'environment', 'Value': 'local'}])
    assert v2.list_tags_for_resource(ResourceArn=arn)['Tags'] == [{'Key': 'environment', 'Value': 'local'}]
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, account='222222222222')]:
        assert other.list_identities()['Identities'] == []
        assert other.get_identity_verification_attributes(Identities=['example.test'])['VerificationAttributes'] == {}
    process.kill(); process.wait(timeout=10); emulator(executable=binary)
    assert api.verify_domain_identity(Domain='example.test')['VerificationToken'] == token
    assert api.verify_domain_dkim(Domain='example.test')['DkimTokens'] == tokens
    assert v2.get_email_identity(EmailIdentity='example.test')['Tags'] == [{'Key': 'environment', 'Value': 'local'}]
    v2.untag_resource(ResourceArn=arn, TagKeys=['environment'])
    v2.delete_email_identity(EmailIdentity='sender@example.test')
    api.delete_identity(Identity='example.test')
    assert not v2.list_email_identities()['EmailIdentities']
    with sqlite3.connect(state) as db:
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if binary:
        assert 's3_buckets' not in tables and 'msk_clusters' not in tables


def test_simple_raw_and_templated_mail_capture_and_sending_controls(emulator):
    process, endpoint, state = emulator(executable=os.environ.get('AWS_MOCK_SES_BINARY'))
    api = client(endpoint); v2 = client(endpoint, 'sesv2')
    api.verify_domain_identity(Domain='example.test')
    api.create_configuration_set(ConfigurationSet={'Name': 'local'})
    api.create_template(Template={'TemplateName': 'welcome', 'SubjectPart': 'Hello {{name}}', 'TextPart': '{{#each items}}{{this}} {{/each}}', 'HtmlPart': '<b>{{name}}</b>'})
    assert v2.get_email_template(TemplateName='welcome')['TemplateContent']['Subject'] == 'Hello {{name}}'
    assert api.list_templates()['TemplatesMetadata'][0]['Name'] == 'welcome'
    first = api.send_email(Source='Sender <sender@example.test>', Destination={'ToAddresses': ['reader@example.org'], 'BccAddresses': ['hidden@example.org']}, Message={'Subject': {'Data': 'Subject & <tags>'}, 'Body': {'Text': {'Data': 'Hello λ'}, 'Html': {'Data': '<p>Hello λ</p>'}}}, ReplyToAddresses=['reply@example.test'], ConfigurationSetName='local')['MessageId']
    templated = v2.send_email(FromEmailAddress='sender@example.test', Destination={'ToAddresses': ['reader@example.org']}, Content={'Template': {'TemplateName': 'welcome', 'TemplateData': json.dumps({'name': 'Developer', 'items': ['one', 'two']})}})['MessageId']
    raw = EmailMessage(); raw['From'] = 'sender@example.test'; raw['To'] = 'reader@example.org'; raw['Subject'] = 'MIME attachment'
    raw.set_content('Actual MIME body'); raw.add_attachment(b'\x00\xffpayload', maintype='application', subtype='octet-stream', filename='data.bin')
    wire = raw.as_bytes()
    sent = api.send_raw_email(RawMessage={'Data': wire})['MessageId']
    records = inbox(endpoint)
    assert [r['Id'] for r in records] == [first, templated, sent]
    assert records[0]['Subject'] == 'Subject & <tags>' and records[0]['Body']['text_part'] == 'Hello λ'
    assert records[0]['Destination']['BccAddresses'] == ['hidden@example.org']
    assert records[1]['Subject'] == 'Hello Developer' and records[1]['Body']['text_part'] == 'one two '
    assert base64.b64decode(records[2]['RawData']) == wire
    assert inbox(endpoint, id=first) == [records[0]]
    args = dict(Source='sender@example.test', Destination={'ToAddresses': ['reader@example.org']}, Message={'Subject': {'Data': 'blocked'}, 'Body': {'Text': {'Data': 'blocked'}}})
    api.update_configuration_set_sending_enabled(ConfigurationSetName='local', Enabled=False)
    assert 'ReputationOptions' not in api.describe_configuration_set(ConfigurationSetName='local')
    options = api.describe_configuration_set(ConfigurationSetName='local',
                                             ConfigurationSetAttributeNames=['reputationOptions'])
    assert not options['ReputationOptions']['SendingEnabled']
    error('ConfigurationSetSendingPausedException', api.send_email, **args, ConfigurationSetName='local')
    error('SendingPausedException', v2.send_email, FromEmailAddress='sender@example.test', Destination=args['Destination'], Content={'Simple': args['Message']}, ConfigurationSetName='local')
    error('ConfigurationSetDoesNotExist', api.send_email, **args, ConfigurationSetName='missing')
    v2.put_account_sending_attributes(SendingEnabled=False)
    assert not api.get_account_sending_enabled()['Enabled']
    error('AccountSendingPausedException', api.send_email, **args)
    api.update_account_sending_enabled(Enabled=True)
    error('MessageRejected', api.send_email, **dict(args, Source='not-verified@elsewhere.test'))
    assert inbox(endpoint) == records
    process.kill(); process.wait(timeout=10); emulator(executable=os.environ.get('AWS_MOCK_SES_BINARY'))
    assert inbox(endpoint) == records
    assert not v2.get_configuration_set(ConfigurationSetName='local')['SendingOptions']['SendingEnabled']
    assert requests.delete(endpoint+'/_aws/ses', params={'id': first}, timeout=5).status_code == 200
    assert [r['Id'] for r in inbox(endpoint)] == [templated, sent]


def test_rejected_requests_and_failed_capture_do_not_write_mail(emulator):
    _, endpoint, state = emulator(executable=os.environ.get('AWS_MOCK_SES_BINARY'))
    api = client(endpoint); api.verify_email_identity(EmailAddress='sender@example.test')
    args = dict(Source='sender@example.test', Destination={'ToAddresses': ['reader@example.org']}, Message={'Subject': {'Data': 'atomic'}, 'Body': {'Text': {'Data': 'body'}}})
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_mail BEFORE INSERT ON ses_messages BEGIN SELECT RAISE(ABORT,'injected capture failure'); END")
    error('InternalError', api.send_email, **args)
    assert not inbox(endpoint)
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_mail')
    for recipients in [[], ['invalid'], ['a@example.org']*51]:
        error('InvalidParameterValue', api.send_email, **dict(args, Destination={'ToAddresses': recipients}))
    assert not inbox(endpoint)
    msg = api.send_email(**args)['MessageId']
    assert inbox(endpoint)[0]['Id'] == msg
    raw = requests.post(endpoint, data={'Action': 'VerifyDomainIdentity', 'Version': '2010-12-01', 'Domain': 'invalid'}, timeout=5)
    assert raw.status_code == 400 and 'InvalidParameterValue' in raw.text


def test_mail_statistics_commit_with_capture_and_survive_inbox_cleanup(emulator):
    _, endpoint, state = emulator(executable=os.environ.get('AWS_MOCK_SES_BINARY'))
    api = client(endpoint); api.verify_domain_identity(Domain='example.test')
    args = dict(Source='sender@example.test', Destination={'ToAddresses': ['a@example.org', 'b@example.org']}, Message={'Subject': {'Data': ''}, 'Body': {'Text': {'Data': 'body'}}})
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_stats BEFORE INSERT ON ses_send_stats BEGIN SELECT RAISE(ABORT,'injected statistics failure'); END")
    error('InternalError', api.send_email, **args)
    assert not inbox(endpoint) and api.get_send_quota()['SentLast24Hours'] == 0
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_stats')
    api.send_email(**args)
    assert api.get_send_quota()['SentLast24Hours'] == 2
    assert api.get_send_statistics()['SendDataPoints'][0]['DeliveryAttempts'] == 2
    requests.delete(endpoint+'/_aws/ses', timeout=5).raise_for_status()
    assert not inbox(endpoint) and api.get_send_quota()['SentLast24Hours'] == 2
    with sqlite3.connect(state) as db: db.execute('UPDATE ses_send_stats SET period=period-86400')
    assert api.get_send_quota()['SentLast24Hours'] == 0
    assert api.get_send_statistics()['SendDataPoints'][0]['DeliveryAttempts'] == 2


def test_inbox_scope_and_module_removal_preserve_messages(emulator):
    from botocore.awsrequest import AWSRequest
    from botocore.auth import SigV4Auth
    from botocore.credentials import Credentials
    binary = os.environ.get('AWS_MOCK_SES_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    other = client(endpoint, account='222222222222')
    other.verify_email_identity(EmailAddress='sender@example.test')
    sent = other.send_email(Source='sender@example.test', Destination={'ToAddresses': ['reader@example.org']}, Message={'Subject': {'Data': 'private account'}, 'Body': {'Text': {'Data': 'persisted'}}})['MessageId']
    assert not inbox(endpoint)
    def scoped(method='GET', region='us-east-1'):
        request = AWSRequest(method=method, url=endpoint+'/_aws/ses')
        SigV4Auth(Credentials('222222222222', 'test'), 'ses', region).add_auth(request)
        response = requests.request(method, request.url, headers=dict(request.headers), timeout=5)
        response.raise_for_status()
        return response.json()
    assert scoped()['messages'][0]['Id'] == sent
    assert scoped(region='eu-west-1')['messages'] == []
    s3 = os.environ.get('AWS_MOCK_S3_BINARY')
    if s3:
        process.kill(); process.wait(timeout=10); process, _, _ = emulator(executable=s3)
        assert 'ses' not in requests.get(endpoint+'/health', timeout=5).json()['services']
        process.kill(); process.wait(timeout=10); emulator(executable=binary)
        assert scoped()['messages'][0]['Id'] == sent
    scoped('DELETE')
    assert not scoped()['messages']


def test_ses_routes_do_not_capture_signed_or_presigned_s3_objects(emulator):
    _, endpoint, _ = emulator()
    if 's3' not in requests.get(endpoint+'/health', timeout=5).json()['services']:
        pytest.skip('Combined S3 and SES build is required')
    from botocore.awsrequest import AWSRequest
    from botocore.auth import SigV4Auth, SigV4QueryAuth
    from botocore.credentials import Credentials
    s3 = client(endpoint, 's3')
    s3.create_bucket(Bucket='mail-route-test')
    for key in ['v2/email/identities', '_aws/ses']:
        s3.put_object(Bucket='mail-route-test', Key=key, Body=b'ordinary S3 payload')
        assert s3.get_object(Bucket='mail-route-test', Key=key)['Body'].read() == b'ordinary S3 payload'
        url = s3.generate_presigned_url('get_object', Params={'Bucket': 'mail-route-test', 'Key': key})
        assert requests.get(url, timeout=5).content == b'ordinary S3 payload'
        host = 'mail-route-test.s3.localhost'
        for signer in [SigV4Auth, SigV4QueryAuth]:
            request = AWSRequest(method='GET', url=endpoint+'/'+key, headers={'Host': host})
            signer(Credentials('test', 'test'), 's3', 'us-east-1').add_auth(request)
            response = requests.get(request.url, headers=dict(request.headers), timeout=5)
            assert response.status_code == 200 and response.content == b'ordinary S3 payload', response.text
        assert requests.get(endpoint+'/'+key, headers={'Host': host}, timeout=5).content == b'ordinary S3 payload'
    assert inbox(endpoint) == []


def test_mail_from_behavior_is_version_specific(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_SES_BINARY'))
    classic = client(endpoint)
    modern = client(endpoint, 'sesv2')
    identity = 'sender@example.test'
    host = 'bounce.example.test'
    classic.verify_email_address(EmailAddress=identity)
    modern.put_email_identity_mail_from_attributes(
        EmailIdentity=identity, MailFromDomain=host, BehaviorOnMxFailure='REJECT_MESSAGE')
    error('InvalidParameterValue', classic.set_identity_mail_from_domain,
          Identity=identity, MailFromDomain=host, BehaviorOnMXFailure='USE_DEFAULT_VALUE')
    error('BadRequestException', modern.put_email_identity_mail_from_attributes,
          EmailIdentity=identity, MailFromDomain=host, BehaviorOnMxFailure='UseDefaultValue')
    attrs = classic.get_identity_mail_from_domain_attributes(Identities=[identity])
    assert attrs['MailFromDomainAttributes'][identity]['BehaviorOnMXFailure'] == 'RejectMessage'
    classic.set_identity_mail_from_domain(Identity=identity, MailFromDomain=host)
    assert modern.get_email_identity(EmailIdentity=identity)['MailFromAttributes'] == dict(
        MailFromDomain=host, MailFromDomainStatus='SUCCESS', BehaviorOnMxFailure='USE_DEFAULT_VALUE')
    modern.put_email_identity_mail_from_attributes(EmailIdentity=identity)
    assert 'MailFromAttributes' not in modern.get_email_identity(EmailIdentity=identity)
    classic.delete_verified_email_address(EmailAddress=identity)
    assert classic.list_verified_email_addresses()['VerifiedEmailAddresses'] == []
