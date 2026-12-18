import os

import pytest

from test_rds import error
from test_ses import client, inbox


def template(name):
    return dict(
        TemplateName=name, FromEmailAddress='sender@example.test',
        TemplateSubject='Verify locally & safely',
        TemplateContent='<p>Local verification content λ</p>',
        SuccessRedirectionURL='https://example.test/success',
        FailureRedirectionURL='https://example.test/failure')


def test_custom_verification_templates_cross_version_lifecycle_and_restart(emulator):
    binary = os.environ.get('AWS_MOCK_SES_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    classic, modern = client(endpoint), client(endpoint, 'sesv2')
    classic.verify_email_identity(EmailAddress='sender@example.test')
    expected = template('local')
    classic.create_custom_verification_email_template(**expected)
    result = modern.get_custom_verification_email_template(TemplateName='local')
    assert {k: result[k] for k in expected} == expected
    classic.update_custom_verification_email_template(
        TemplateName='local', TemplateSubject='Updated subject')
    expected['TemplateSubject'] = 'Updated subject'
    result = modern.get_custom_verification_email_template(TemplateName='local')
    assert {k: result[k] for k in expected} == expected
    expected['TemplateContent'] = '<p>Replacement content</p>'
    modern.update_custom_verification_email_template(**expected)
    process.kill()
    process.wait(timeout=10)
    emulator(executable=binary)
    result = classic.get_custom_verification_email_template(TemplateName='local')
    assert {k: result[k] for k in expected} == expected
    modern.delete_custom_verification_email_template(TemplateName='local')
    assert classic.list_custom_verification_email_templates()['CustomVerificationEmailTemplates'] == []
    modern.create_custom_verification_email_template(**expected)
    classic.delete_custom_verification_email_template(TemplateName='local')
    assert modern.list_custom_verification_email_templates()['CustomVerificationEmailTemplates'] == []


@pytest.mark.parametrize('version,page_size,missing', [
    ('ses', 'MaxResults', 'CustomVerificationEmailTemplateDoesNotExist'),
    ('sesv2', 'PageSize', 'NotFoundException'),
])
def test_custom_verification_template_pagination_and_scope(emulator, version, page_size, missing):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_SES_BINARY'))
    api = client(endpoint, version)
    client(endpoint).verify_email_identity(EmailAddress='sender@example.test')
    for name in ['alpha', 'bravo', 'charlie']:
        api.create_custom_verification_email_template(**template(name))
    rows = []
    tokens = set()
    request = {page_size: 1}
    while True:
        page = api.list_custom_verification_email_templates(**request)
        assert len(page['CustomVerificationEmailTemplates']) == 1
        rows.extend(page['CustomVerificationEmailTemplates'])
        token = page.get('NextToken')
        if not token:
            break
        assert token not in tokens
        tokens.add(token)
        request['NextToken'] = token
    assert sorted(row['TemplateName'] for row in rows) == ['alpha', 'bravo', 'charlie']
    for row in rows:
        assert row == {k: v for k, v in template(row['TemplateName']).items()
                       if k != 'TemplateContent'}
    for other in [client(endpoint, version, region='eu-west-1'),
                  client(endpoint, version, account='222222222222')]:
        assert other.list_custom_verification_email_templates()['CustomVerificationEmailTemplates'] == []
        error(missing, other.get_custom_verification_email_template, TemplateName='alpha')


@pytest.mark.parametrize('version,duplicate,missing', [
    ('ses', 'CustomVerificationEmailTemplateAlreadyExists',
     'CustomVerificationEmailTemplateDoesNotExist'),
    ('sesv2', 'AlreadyExistsException', 'NotFoundException'),
])
def test_custom_verification_template_errors_and_local_capture(emulator, version, duplicate, missing):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_SES_BINARY'))
    api = client(endpoint, version)
    client(endpoint).verify_email_identity(EmailAddress='sender@example.test')
    expected = template('local')
    api.create_custom_verification_email_template(**expected)
    error(duplicate, api.create_custom_verification_email_template, **expected)
    error(missing, api.get_custom_verification_email_template, TemplateName='missing')
    error(missing, api.update_custom_verification_email_template, **template('missing'))
    error(missing, api.send_custom_verification_email,
          TemplateName='missing', EmailAddress='recipient@example.test')
    assert inbox(endpoint) == []
    sent = api.send_custom_verification_email(
        TemplateName='local', EmailAddress='recipient@example.test')['MessageId']
    records = inbox(endpoint)
    assert len(records) == 1
    assert records[0]['Id'] == sent
    assert records[0]['Subject'] == expected['TemplateSubject']
    assert records[0]['Body']['html_part'] == expected['TemplateContent']
    assert records[0]['Destination']['ToAddresses'] == ['recipient@example.test']


def test_custom_send_pending_identity_and_failed_send_rollback(emulator):
    process, endpoint, _ = emulator()
    classic, modern = client(endpoint), client(endpoint, 'sesv2')
    target = 'reader@example.test'
    sender = 'sender@example.test'
    error('FromEmailAddressNotVerified', classic.create_custom_verification_email_template, **template('custom'))
    classic.verify_email_identity(EmailAddress=sender)
    classic.create_custom_verification_email_template(**template('custom'))
    args = dict(TemplateName='custom', EmailAddress=target)
    error('ConfigurationSetDoesNotExist', classic.send_custom_verification_email,
          **args, ConfigurationSetName='missing')
    error('NotFoundException', modern.send_custom_verification_email,
          **args, ConfigurationSetName='missing')
    assert classic.list_identities()['Identities'] == [sender]
    assert not inbox(endpoint)
    modern.send_custom_verification_email(**args)
    process.terminate()
    process.wait(timeout=30)
    emulator()
    assert classic.list_verified_email_addresses()['VerifiedEmailAddresses'] == [sender]
    assert classic.get_identity_verification_attributes(Identities=[target])['VerificationAttributes'][target] == {
        'VerificationStatus': 'Pending'}
    pending = modern.get_email_identity(EmailIdentity=target)
    assert pending['VerificationStatus'] == 'PENDING' and not pending['VerifiedForSendingStatus']
    listed = {row['IdentityName']: row for row in modern.list_email_identities()['EmailIdentities']}
    assert listed[target]['VerificationStatus'] == 'PENDING' and not listed[target]['SendingEnabled']
    error('FromEmailAddressNotVerified', classic.update_custom_verification_email_template,
          TemplateName='custom', FromEmailAddress=target)
    classic.verify_email_identity(EmailAddress=target)
    classic.send_custom_verification_email(**args)
    assert modern.get_email_identity(EmailIdentity=target)['VerificationStatus'] == 'SUCCESS'
    assert set(classic.list_verified_email_addresses()['VerifiedEmailAddresses']) == {target, sender}


def test_custom_verification_tags_and_content_validation(emulator):
    _, endpoint, _ = emulator()
    classic, modern = client(endpoint), client(endpoint, 'sesv2')
    classic.verify_email_identity(EmailAddress='sender@example.test')
    tags = [{'Key': 'app', 'Value': 'local'}]
    modern.create_custom_verification_email_template(**template('tagged'), Tags=tags)
    arn = 'arn:aws:ses:us-east-1:000000000000:custom-verification-email-template/tagged'
    assert modern.list_tags_for_resource(ResourceArn=arn)['Tags'] == tags
    modern.tag_resource(ResourceArn=arn, Tags=[{'Key': 'app', 'Value': 'updated'}])
    classic.update_custom_verification_email_template(TemplateName='tagged', TemplateSubject='Updated')
    assert modern.get_custom_verification_email_template(TemplateName='tagged')['Tags'] == [
        {'Key': 'app', 'Value': 'updated'}]
    modern.untag_resource(ResourceArn=arn, TagKeys=['app'])
    assert modern.get_custom_verification_email_template(TemplateName='tagged')['Tags'] == []
    error('BadRequestException', modern.update_custom_verification_email_template,
          **dict(template('tagged'), SuccessRedirectionURL='invalid'))
    assert classic.get_custom_verification_email_template(TemplateName='tagged')['TemplateSubject'] == 'Updated'
