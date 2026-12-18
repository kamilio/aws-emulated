"""Local deliverability subscriptions persist without external deliverability data."""
import json
import sqlite3
from datetime import datetime, timezone

import boto3
from botocore.config import Config

from test_rds import error
from test_ses_tenants import client, start


def options(api):
    result = api.get_deliverability_dashboard_options()
    result.pop('ResponseMetadata')
    return result


def test_dashboard_lifecycle_persistence_and_scope(emulator):
    _, endpoint, database, api = start(emulator)
    initial = options(api)
    assert initial == dict(DashboardEnabled=False, AccountStatus='DISABLED',
                           ActiveSubscribedDomains=[], PendingExpirationSubscribedDomains=[])
    client(endpoint, 'ses').verify_domain_identity(Domain='example.test')
    tracking = {'Global': True, 'TrackedIsps': ['Gmail', 'Yahoo']}
    api.put_deliverability_dashboard_option(DashboardEnabled=True, SubscribedDomains=[
        {'Domain': 'example.test', 'InboxPlacementTrackingOption': tracking}])
    active = options(api)
    assert active['AccountStatus'] == 'ACTIVE' and active['DashboardEnabled']
    row = active['ActiveSubscribedDomains'][0]
    assert row['Domain'] == 'example.test' and row['InboxPlacementTrackingOption'] == tracking
    assert isinstance(row['SubscriptionStartDate'], datetime)
    assert 'SubscriptionExpiryDate' not in active
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, account='222222222222')]:
        assert options(other) == initial
    emulator.stop()
    start(emulator)
    assert options(api) == active
    api.put_deliverability_dashboard_option(DashboardEnabled=False)
    pending = options(api)
    assert pending['DashboardEnabled'] and pending['AccountStatus'] == 'PENDING_EXPIRATION'
    assert pending['ActiveSubscribedDomains'] == []
    assert pending['PendingExpirationSubscribedDomains'] == [row]
    expiry = pending['SubscriptionExpiryDate']
    assert expiry > datetime.now(timezone.utc)
    assert (expiry.day, expiry.hour, expiry.minute, expiry.second) == (1, 0, 0, 0)
    api.put_deliverability_dashboard_option(DashboardEnabled=False)
    assert options(api) == pending
    api.put_deliverability_dashboard_option(DashboardEnabled=True)
    assert options(api) == active
    api.put_deliverability_dashboard_option(DashboardEnabled=False)
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ses_resources SET document=json_set(document, '$.SubscriptionExpiryDate', 1) WHERE kind='deliverability-dashboard'")
    assert options(api) == initial
    api.put_deliverability_dashboard_option(DashboardEnabled=True)
    assert options(api)['AccountStatus'] == 'ACTIVE'


def test_domain_removal_expiry_and_reactivation(emulator):
    _, _, database, api = start(emulator)
    for domain in ['first.test', 'second.test']:
        api.create_email_identity(EmailIdentity=domain)
    api.put_deliverability_dashboard_option(DashboardEnabled=True, SubscribedDomains=[
        {'Domain': 'first.test'}, {'Domain': 'second.test'}])
    original = options(api)['ActiveSubscribedDomains']
    api.put_deliverability_dashboard_option(DashboardEnabled=True, SubscribedDomains=[{'Domain': 'second.test'}])
    result = options(api)
    assert result['ActiveSubscribedDomains'] == [original[1]]
    assert result['PendingExpirationSubscribedDomains'] == [original[0]]
    api.put_deliverability_dashboard_option(DashboardEnabled=True, SubscribedDomains=[
        {'Domain': 'first.test'}, {'Domain': 'second.test'}])
    assert options(api)['ActiveSubscribedDomains'] == original
    assert options(api)['PendingExpirationSubscribedDomains'] == []
    api.put_deliverability_dashboard_option(DashboardEnabled=True, SubscribedDomains=[])
    with sqlite3.connect(database) as db:
        saved = json.loads(db.execute("SELECT document FROM ses_resources WHERE kind='deliverability-dashboard'").fetchone()[0])
        saved['_DomainExpiryDates'] = {'first.test': 1, 'second.test': 1}
        db.execute("UPDATE ses_resources SET document=? WHERE kind='deliverability-dashboard'", (json.dumps(saved),))
    result = options(api)
    assert result['AccountStatus'] == 'ACTIVE'
    assert result['ActiveSubscribedDomains'] == result['PendingExpirationSubscribedDomains'] == []


def test_dashboard_validation_is_atomic(emulator):
    _, endpoint, database, api = start(emulator)
    api.create_email_identity(EmailIdentity='example.test')
    initial = options(api)
    error('NotFoundException', api.put_deliverability_dashboard_option,
          DashboardEnabled=True, SubscribedDomains=[{'Domain': 'missing.test'}])
    error('AlreadyExistsException', api.put_deliverability_dashboard_option,
          DashboardEnabled=True, SubscribedDomains=[{'Domain': 'example.test'}] * 2)
    error('BadRequestException', api.put_deliverability_dashboard_option,
          DashboardEnabled=False, SubscribedDomains=[{'Domain': 'example.test'}])
    error('BadRequestException', api.put_deliverability_dashboard_option,
          DashboardEnabled=True, SubscribedDomains=[{'Domain': 'sender@example.test'}])
    raw = boto3.client('sesv2', endpoint_url=endpoint, region_name='us-east-1',
                       aws_access_key_id='test', aws_secret_access_key='test',
                       config=Config(parameter_validation=False, retries={'max_attempts': 0}))
    for payload in [{}, {'DashboardEnabled': 'true'},
                    {'DashboardEnabled': True, 'SubscribedDomains': [{'Domain': 'example.test',
                      'InboxPlacementTrackingOption': {'Global': 'true'}}]}]:
        error('BadRequestException', raw.put_deliverability_dashboard_option, **payload)
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ses_resources SET document=json_set(document, '$.VerifiedForSendingStatus', json('false')) WHERE kind='identity'")
    error('BadRequestException', api.put_deliverability_dashboard_option,
          DashboardEnabled=True, SubscribedDomains=[{'Domain': 'example.test'}])
    assert options(api) == initial
