import os
from email import policy
from email.parser import Parser
import pytest
from botocore.exceptions import ClientError
from test_ses import client, inbox


def setup(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_SES_BINARY'))
    api = client(endpoint); v2 = client(endpoint, 'sesv2')
    api.verify_email_identity(EmailAddress='sender@example.test')
    api.create_template(Template={'TemplateName': 'bulk', 'SubjectPart': 'Hello {{name}}', 'TextPart': '{{name}} λ', 'HtmlPart': '<p>{{name}}</p>'})
    return endpoint, api, v2


def test_render_both_versions_returns_mime_without_sending(emulator):
    endpoint, api, v2 = setup(emulator)
    for method in [api.test_render_template, v2.test_render_email_template]:
        result = method(TemplateName='bulk', TemplateData='{"name":"Reader"}')
        mail = Parser(policy=policy.default).parsestr(result['RenderedTemplate'])
        assert str(mail['Subject']) == 'Hello Reader'
        assert mail.get_body(preferencelist=('plain',)).get_content() == 'Reader λ'
        assert mail.get_body(preferencelist=('html',)).get_content() == '<p>Reader</p>'
        with pytest.raises(ClientError) as missing: method(TemplateName='bulk', TemplateData='{}')
        assert missing.value.response['Error']['Code'] in ['MissingRenderingAttribute', 'BadRequestException']
        with pytest.raises(ClientError) as invalid: method(TemplateName='bulk', TemplateData='[]')
        assert invalid.value.response['Error']['Code'] in ['InvalidRenderingParameter', 'BadRequestException']
    assert inbox(endpoint) == []
    assert api.get_send_quota()['SentLast24Hours'] == 0


@pytest.mark.parametrize('version', ['ses', 'sesv2'])
def test_bulk_defaults_replacements_partial_failure_tags_and_stats(emulator, version):
    endpoint, api, v2 = setup(emulator)
    entries = [dict(Destination={'ToAddresses': ['a@example.test']}), dict(Destination={'ToAddresses': ['b@example.test'], 'CcAddresses': ['c@example.test']}, ReplacementTags=[{'Name': 'group', 'Value': 'override'}]), dict(Destination={'ToAddresses': ['d@example.test']})]
    if version == 'ses':
        entries[1]['ReplacementTemplateData'] = '{"name":"Override"}'
        entries[2]['ReplacementTemplateData'] = '{}'
        call = api.send_bulk_templated_email
        kwargs = dict(Source='sender@example.test', Template='bulk', DefaultTemplateData='{"name":"Default"}', DefaultTags=[{'Name': 'group', 'Value': 'default'}], Destinations=entries)
        field, success, failure = 'Status', 'Success', 'InvalidParameterValue'
    else:
        entries[1]['ReplacementEmailContent'] = {'ReplacementTemplate': {'ReplacementTemplateData': '{"name":"Override"}'}}
        entries[2]['ReplacementEmailContent'] = {'ReplacementTemplate': {'ReplacementTemplateData': '{}'}}
        call = v2.send_bulk_email
        kwargs = dict(FromEmailAddress='sender@example.test', DefaultContent={'Template': {'TemplateName': 'bulk', 'TemplateData': '{"name":"Default"}'}}, DefaultEmailTags=[{'Name': 'group', 'Value': 'default'}], BulkEmailEntries=entries)
        field, success, failure = 'BulkEmailEntryResults', 'SUCCESS', 'INVALID_PARAMETER_VALUE'
    result = call(**kwargs)[field]
    assert [r['Status'] for r in result] == [success, success, failure]
    assert result[0]['MessageId'] != result[1]['MessageId']
    assert 'MessageId' not in result[2] and result[2]['Error']
    captured = {m['Subject']: m for m in inbox(endpoint)}
    assert set(captured) == {'Hello Default', 'Hello Override'}
    assert captured['Hello Default']['Tags'] == [{'Name': 'group', 'Value': 'default'}]
    assert captured['Hello Override']['Tags'] == [{'Name': 'group', 'Value': 'override'}]
    assert api.get_send_quota()['SentLast24Hours'] == 3
    entry_key = 'Destinations' if version == 'ses' else 'BulkEmailEntries'
    kwargs[entry_key] = [entries[0]] * 51
    with pytest.raises(ClientError): call(**kwargs)
    assert len(inbox(endpoint)) == 2
    kwargs[entry_key] = [entries[0]] * 50
    assert len(call(**kwargs)[field]) == 50
    assert api.get_send_quota()['SentLast24Hours'] == 53
    api.update_account_sending_enabled(Enabled=False)
    kwargs[entry_key] = [entries[0]]
    assert call(**kwargs)[field][0]['Status'] == ('AccountSendingPaused' if version == 'ses' else 'ACCOUNT_SENDING_PAUSED')
    assert api.get_send_quota()['SentLast24Hours'] == 53


def test_bulk_failed_stat_write_rolls_back_only_its_message(emulator):
    import sqlite3
    _, endpoint, state = emulator(executable=os.environ.get('AWS_MOCK_SES_BINARY'))
    api = client(endpoint)
    api.verify_email_identity(EmailAddress='sender@example.test')
    api.create_template(Template={'TemplateName': 'bulk', 'SubjectPart': 'subject', 'TextPart': 'body'})
    request = dict(Source='sender@example.test', Template='bulk', DefaultTemplateData='{}', Destinations=[{'Destination': {'ToAddresses': ['a@example.test']}}])
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_bulk_stats BEFORE INSERT ON ses_send_stats BEGIN SELECT RAISE(FAIL, 'fixture failure'); END")
    assert api.send_bulk_templated_email(**request)['Status'][0]['Status'] == 'Failed'
    assert inbox(endpoint) == []
    assert api.get_send_quota()['SentLast24Hours'] == 0
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_bulk_stats')
    assert api.send_bulk_templated_email(**request)['Status'][0]['Status'] == 'Success'
    assert len(inbox(endpoint)) == 1
    assert api.get_send_quota()['SentLast24Hours'] == 1
