from datetime import datetime
from email.message import EmailMessage

from test_rds import error
from test_ses import inbox
from test_ses_tenants import client, send, start


def test_per_recipient_insights_persist_after_suppression_changes(emulator):
    _, endpoint, _, api = start(emulator)
    api.create_email_identity(EmailIdentity='example.test')
    api.put_account_suppression_attributes(SuppressedReasons=['BOUNCE'])
    api.put_suppressed_destination(EmailAddress='blocked@example.test', Reason='BOUNCE')
    tags = [{'Name': 'job', 'Value': 'cleanup'}]
    mid = send(api, EmailTags=tags, Destination={
        'ToAddresses': ['reader@example.test'], 'CcAddresses': ['blocked@example.test'],
        'BccAddresses': ['archive@example.test']})['MessageId']
    api.delete_suppressed_destination(EmailAddress='blocked@example.test')
    when = datetime.fromisoformat(inbox(endpoint, id=mid)[0]['Timestamp'])
    emulator.stop()
    start(emulator)
    result = api.get_message_insights(MessageId=mid)
    assert result['MessageId'] == mid
    assert result['FromEmailAddress'] == 'sender@example.test'
    assert result['Subject'] == 'local' and result['EmailTags'] == tags
    sent = {'Timestamp': when, 'Type': 'SEND'}
    bounce = {'Timestamp': when, 'Type': 'BOUNCE', 'Details': {'Bounce': {
        'BounceType': 'PERMANENT', 'BounceSubType': 'OnAccountSuppressionList'}}}
    assert {r['Destination']: r['Events'] for r in result['Insights']} == {
        'reader@example.test': [sent], 'archive@example.test': [sent],
        'blocked@example.test': [sent, bounce]}
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, account='222222222222')]:
        error('NotFoundException', other.get_message_insights, MessageId=mid)
    error('NotFoundException', api.get_message_insights, MessageId='missing')


def test_classic_raw_message_insights_use_envelope_recipients(emulator):
    _, endpoint, _, api = start(emulator)
    classic = client(endpoint, 'ses')
    classic.verify_email_identity(EmailAddress='sender@example.test')
    raw = EmailMessage()
    raw['From'] = 'sender@example.test'
    raw['To'] = 'header@example.test'
    raw['Subject'] = 'Résumé'
    raw.set_content('captured only')
    mid = classic.send_raw_email(Destinations=['recipient@example.test'],
                                 RawMessage={'Data': raw.as_bytes()})['MessageId']
    result = api.get_message_insights(MessageId=mid)
    assert result['Subject'] == 'Résumé'
    assert [row['Destination'] for row in result['Insights']] == ['recipient@example.test']
    assert [e['Type'] for e in result['Insights'][0]['Events']] == ['SEND']
