"""SES account and configuration settings against the native loopback server."""
import os

import pytest

from test_rds import error
from test_ses_tenants import client, start


DETAILS = {
    'MailType': 'TRANSACTIONAL',
    'WebsiteURL': 'https://example.test',
    'UseCaseDescription': 'Synthetic order confirmations for local tests',
}
VDM = {
    'VdmEnabled': 'ENABLED',
    'DashboardAttributes': {'EngagementMetrics': 'ENABLED'},
    'GuardianAttributes': {'OptimizedSharedDelivery': 'DISABLED'},
}
VDM_OPTIONS = {
    'DashboardOptions': {'EngagementMetrics': 'DISABLED'},
    'GuardianOptions': {'OptimizedSharedDelivery': 'ENABLED'},
}
ARCHIVE = 'arn:aws:ses:us-east-1:000000000000:mailmanager-archive/a-0123456789abcdef0123456789abcdef'


def test_account_settings_roundtrip_restart_and_scope(emulator):
    process, endpoint, _, api = start(emulator)
    defaults = api.get_account()
    api.put_account_details(**DETAILS, ContactLanguage='EN',
        AdditionalContactEmailAddresses=['operator@example.test'], ProductionAccessEnabled=False)
    api.put_account_pricing_attributes(Plan='PRO')
    api.put_account_vdm_attributes(VdmAttributes=VDM)
    api.put_account_dedicated_ip_warmup_attributes(AutoWarmupEnabled=False)
    account = api.get_account()
    assert account['Details'] == dict(DETAILS, ContactLanguage='EN',
        AdditionalContactEmailAddresses=['operator@example.test'])
    assert account['ProductionAccessEnabled'] is False
    assert account['PricingAttributes'] == {'CurrentPlan': 'PRO'}
    assert account['VdmAttributes'] == VDM
    assert account['DedicatedIpAutoWarmupEnabled'] is False
    assert account['SendQuota'] == defaults['SendQuota']
    assert account['SendingEnabled'] == defaults['SendingEnabled']
    for scoped in [client(endpoint, region='eu-west-1'), client(endpoint, account='222222222222')]:
        other = scoped.get_account()
        for key in ['Details', 'PricingAttributes', 'VdmAttributes', 'DedicatedIpAutoWarmupEnabled', 'ProductionAccessEnabled']:
            assert other.get(key) == defaults.get(key)
    process.kill()
    process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_SES_BINARY'))
    restored = api.get_account()
    for key in ['Details', 'PricingAttributes', 'VdmAttributes', 'DedicatedIpAutoWarmupEnabled', 'ProductionAccessEnabled']:
        assert restored[key] == account[key]
    api.put_account_details(**dict(DETAILS, MailType='MARKETING'), ProductionAccessEnabled=True)
    details = api.get_account()['Details']
    assert details['MailType'] == 'MARKETING'
    assert details['ContactLanguage'] == 'EN'
    assert details['AdditionalContactEmailAddresses'] == ['operator@example.test']
    api.put_account_details(**DETAILS, AdditionalContactEmailAddresses=['replacement@example.test'])
    assert api.get_account()['Details']['AdditionalContactEmailAddresses'] == ['replacement@example.test']
    assert api.get_account()['ProductionAccessEnabled'] is True
    api.put_account_dedicated_ip_warmup_attributes()
    assert api.get_account()['DedicatedIpAutoWarmupEnabled'] is False
    api.put_account_dedicated_ip_warmup_attributes(AutoWarmupEnabled=True)
    assert api.get_account()['DedicatedIpAutoWarmupEnabled'] is True
    api.put_account_vdm_attributes(VdmAttributes={'VdmEnabled': 'DISABLED'})
    assert api.get_account()['VdmAttributes']['VdmEnabled'] == 'DISABLED'
    for plan in ['ESSENTIALS', 'ENTERPRISE', 'NONE']:
        api.put_account_pricing_attributes(Plan=plan)
        assert api.get_account()['PricingAttributes'] == {'CurrentPlan': plan}


def test_account_invalid_updates_are_atomic(emulator):
    _, _, _, api = start(emulator)
    api.put_account_details(**DETAILS, ContactLanguage='EN')
    api.put_account_pricing_attributes(Plan='PRO')
    api.put_account_vdm_attributes(VdmAttributes=VDM)
    before = api.get_account()
    for changes in [{'MailType': 'INVALID'}, {'ContactLanguage': 'INVALID'},
                    {'AdditionalContactEmailAddresses': ['not-an-address']}]:
        error('BadRequestException', api.put_account_details, **(DETAILS | changes))
    error('BadRequestException', api.put_account_pricing_attributes, Plan='INVALID')
    for attributes in [
        {'VdmEnabled': 'INVALID'},
        {'VdmEnabled': 'DISABLED', 'DashboardAttributes': {'EngagementMetrics': 'INVALID'}},
        {'VdmEnabled': 'DISABLED', 'GuardianAttributes': {'OptimizedSharedDelivery': 'INVALID'}},
    ]:
        error('BadRequestException', api.put_account_vdm_attributes, VdmAttributes=attributes)
    after = api.get_account()
    for key in ['Details', 'PricingAttributes', 'VdmAttributes', 'ProductionAccessEnabled']:
        assert after.get(key) == before.get(key)


def test_configuration_vdm_archive_create_update_clear_restart_and_scope(emulator):
    process, endpoint, _, api = start(emulator)
    api.create_configuration_set(ConfigurationSetName='settings', VdmOptions=VDM_OPTIONS,
        ArchivingOptions={'ArchiveArn': ARCHIVE})
    config = api.get_configuration_set(ConfigurationSetName='settings')
    assert config['VdmOptions'] == VDM_OPTIONS
    assert config['ArchivingOptions'] == {'ArchiveArn': ARCHIVE}
    for scoped in [client(endpoint, region='eu-west-1'), client(endpoint, account='222222222222')]:
        scoped.create_configuration_set(ConfigurationSetName='settings')
        other = scoped.get_configuration_set(ConfigurationSetName='settings')
        assert not other.get('VdmOptions')
        assert not other.get('ArchivingOptions')
    options = {'DashboardOptions': {'EngagementMetrics': 'ENABLED'}}
    api.put_configuration_set_vdm_options(ConfigurationSetName='settings', VdmOptions=options)
    api.put_configuration_set_archiving_options(ConfigurationSetName='settings', ArchiveArn=ARCHIVE)
    process.kill()
    process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_SES_BINARY'))
    config = api.get_configuration_set(ConfigurationSetName='settings')
    assert config['VdmOptions'] == options
    assert config['ArchivingOptions'] == {'ArchiveArn': ARCHIVE}
    api.put_configuration_set_vdm_options(ConfigurationSetName='settings')
    api.put_configuration_set_archiving_options(ConfigurationSetName='settings')
    config = api.get_configuration_set(ConfigurationSetName='settings')
    assert not config.get('VdmOptions')
    assert not config.get('ArchivingOptions')
    assert config['SendingOptions']['SendingEnabled'] is True
    api.delete_configuration_set(ConfigurationSetName='settings')
    api.create_configuration_set(ConfigurationSetName='settings')
    config = api.get_configuration_set(ConfigurationSetName='settings')
    assert not config.get('VdmOptions')
    assert not config.get('ArchivingOptions')


@pytest.mark.parametrize('operation,parameters', [
    ('put_configuration_set_vdm_options', {'VdmOptions': VDM_OPTIONS}),
    ('put_configuration_set_archiving_options', {'ArchiveArn': ARCHIVE}),
])
def test_configuration_settings_missing_resource(emulator, operation, parameters):
    _, _, _, api = start(emulator)
    error('NotFoundException', getattr(api, operation), ConfigurationSetName='missing', **parameters)
    error('NotFoundException', getattr(api, operation), ConfigurationSetName='missing')


def test_configuration_invalid_options_do_not_create_or_modify(emulator):
    _, _, _, api = start(emulator)
    invalid_vdm = {'DashboardOptions': {'EngagementMetrics': 'INVALID'}}
    error('BadRequestException', api.create_configuration_set,
        ConfigurationSetName='invalid', VdmOptions=invalid_vdm)
    error('NotFoundException', api.get_configuration_set, ConfigurationSetName='invalid')
    error('BadRequestException', api.create_configuration_set,
        ConfigurationSetName='invalid', ArchivingOptions={'ArchiveArn': 'invalid-archive-identifier'})
    error('NotFoundException', api.get_configuration_set, ConfigurationSetName='invalid')
    api.create_configuration_set(ConfigurationSetName='settings', VdmOptions=VDM_OPTIONS,
        ArchivingOptions={'ArchiveArn': ARCHIVE})
    error('BadRequestException', api.put_configuration_set_vdm_options,
        ConfigurationSetName='settings', VdmOptions=invalid_vdm)
    error('BadRequestException', api.put_configuration_set_vdm_options,
        ConfigurationSetName='settings', VdmOptions={'GuardianOptions': {'OptimizedSharedDelivery': 'INVALID'}})
    for archive in ['invalid-archive-identifier', ARCHIVE.replace('us-east-1', 'eu-west-1'),
                    ARCHIVE.replace('000000000000', '222222222222')]:
        error('BadRequestException', api.put_configuration_set_archiving_options,
            ConfigurationSetName='settings', ArchiveArn=archive)
    config = api.get_configuration_set(ConfigurationSetName='settings')
    assert config['VdmOptions'] == VDM_OPTIONS
    assert config['ArchivingOptions'] == {'ArchiveArn': ARCHIVE}


def test_sandbox_restrictions_apply_across_sdk_versions(emulator):
    from test_ses import inbox
    from test_ses_tenants import send
    from test_ses_verification import template

    _, endpoint, _, api = start(emulator)
    classic = client(endpoint, 'ses')
    classic.verify_email_identity(EmailAddress='sender@example.test')
    classic.create_custom_verification_email_template(**template('sandbox'))
    api.put_account_details(**DETAILS, ProductionAccessEnabled=False)
    classic.update_account_sending_enabled(Enabled=False)
    error('SendingPausedException', send, api=api)
    api.put_account_sending_attributes(SendingEnabled=True)
    assert api.get_account()['ProductionAccessEnabled'] is False
    error('MessageRejected', send, api=api)
    error('ProductionAccessNotGranted', classic.send_custom_verification_email,
          EmailAddress='reader@example.org', TemplateName='sandbox')
    classic.verify_domain_identity(Domain='example.org')
    verified = {'ToAddresses': ['reader@sub.example.org']}
    error('MessageRejected', send, api=api, Destination=dict(verified, BccAddresses=['other@example.test']))
    error('MessageRejected', classic.send_email, Source='sender@example.test',
          Destination=dict(verified, CcAddresses=['other@example.test']),
          Message={'Subject': {'Data': 'order'}, 'Body': {'Text': {'Data': 'local'}}})
    assert not inbox(endpoint)
    send(api, Destination=verified)
    send(api, Destination={'ToAddresses': ['success@simulator.amazonses.com']})
    api.put_account_details(**DETAILS, ProductionAccessEnabled=True)
    send(api)
    assert len(inbox(endpoint)) == 3


def test_vdm_disabled_interval_preserves_delivery_and_historical_metrics(emulator):
    from datetime import datetime, timedelta, timezone
    from test_ses import inbox
    from test_ses_tenants import send

    _, endpoint, _, api = start(emulator)
    api.create_email_identity(EmailIdentity='sender@example.test')
    now = datetime.now(timezone.utc)
    query = dict(Id='sent', Metric='SEND', Namespace='VDM',
                 StartDate=now - timedelta(hours=1), EndDate=now + timedelta(hours=1))
    for status, count in [('ENABLED', 1), ('DISABLED', 1), ('ENABLED', 2)]:
        api.put_account_vdm_attributes(VdmAttributes={'VdmEnabled': status})
        send(api)
        result = api.batch_get_metric_data(Queries=[query])
        assert sum(result['Results'][0]['Values']) == count
    assert len(inbox(endpoint)) == 3
