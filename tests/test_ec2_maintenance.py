import json
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from test_ec2_acls import failure
from test_ec2_instance_reservations import instance, seed


@pytest.fixture
def stopped(emulator):
    _, endpoint, database = emulator()
    return seed(endpoint, database)


def scheduled(stopped, **changes):
    _, iid, _, database = stopped
    now = datetime.now(timezone.utc).replace(microsecond=0)
    event = {
        'instanceEventId': 'instance-event-0123456789abcdef0',
        'code': 'system-reboot',
        'description': 'Scheduled maintenance',
        'notBefore': (now + timedelta(hours=3)).isoformat(),
        'notAfter': (now + timedelta(hours=5)).isoformat(),
        'notBeforeDeadline': (now + timedelta(days=7)).isoformat(),
    }
    event.update(changes)
    event = {key: value for key, value in event.items() if value is not None}
    with sqlite3.connect(database) as db:
        db.execute("UPDATE ec2_resources SET attributes=json_set(COALESCE(attributes, '{}'), "
                   "'$.eventsSet', json(?)) WHERE kind='instance' AND id=?",
                   (json.dumps([event]), iid))
    return now, event


def events(api, iid):
    status = api.describe_instance_status(InstanceIds=[iid], IncludeAllInstances=True)['InstanceStatuses']
    assert len(status) == 1
    assert status[0]['InstanceId'] == iid
    assert status[0]['InstanceState'] == {'Code': 80, 'Name': 'stopped'}
    return status[0]['Events']


def test_reschedule_preserves_duration_and_survives_restart(stopped, emulator):
    api, iid, _, _ = stopped
    now, event = scheduled(stopped)
    before = events(api, iid)[0]
    assert before == {
        'InstanceEventId': event['instanceEventId'],
        'Code': event['code'],
        'Description': event['description'],
        'NotBefore': datetime.fromisoformat(event['notBefore']),
        'NotAfter': datetime.fromisoformat(event['notAfter']),
        'NotBeforeDeadline': datetime.fromisoformat(event['notBeforeDeadline']),
    }
    assert api.describe_instance_status(InstanceIds=[iid])['InstanceStatuses'] == []
    start = now + timedelta(days=2)
    result = api.modify_instance_event_start_time(
        InstanceId=iid, InstanceEventId=event['instanceEventId'], NotBefore=start)['Event']
    expected = dict(before, NotBefore=start, NotAfter=start + timedelta(hours=2))
    assert result == expected
    assert events(api, iid) == [expected]
    emulator.stop()
    emulator()
    assert events(api, iid) == [expected]
    assert instance(api, iid)['State']['Name'] == 'stopped'


def test_reschedule_accepts_deadline_and_earlier_start(stopped):
    api, iid, _, _ = stopped
    now, event = scheduled(stopped)
    # The new start can precede the original start if it is at least an hour away.
    for start in [now + timedelta(hours=2), datetime.fromisoformat(event['notBeforeDeadline'])]:
        result = api.modify_instance_event_start_time(
            InstanceId=iid, InstanceEventId=event['instanceEventId'], NotBefore=start)['Event']
        assert result['NotBefore'] == start
        assert result['NotAfter'] - result['NotBefore'] == timedelta(hours=2)
        assert events(api, iid) == [result]


@pytest.mark.parametrize('minutes', [-60, 0, 59, 7 * 24 * 60 + 1])
def test_reschedule_rejects_start_outside_limits_without_mutation(stopped, minutes):
    api, iid, _, _ = stopped
    now, event = scheduled(stopped)
    before = events(api, iid)
    failure('InvalidParameterValue', api.modify_instance_event_start_time,
            InstanceId=iid, InstanceEventId=event['instanceEventId'],
            NotBefore=now + timedelta(minutes=minutes))
    assert events(api, iid) == before


@pytest.mark.parametrize('minutes', [-1, 0, 4])
def test_reschedule_rejects_original_start_less_than_five_minutes_away(stopped, minutes):
    api, iid, _, _ = stopped
    now = datetime.now(timezone.utc).replace(microsecond=0)
    _, event = scheduled(stopped, notBefore=(now + timedelta(minutes=minutes)).isoformat())
    before = events(api, iid)
    failure('InvalidParameterValue', api.modify_instance_event_start_time,
            InstanceId=iid, InstanceEventId=event['instanceEventId'],
            NotBefore=now + timedelta(hours=2))
    assert events(api, iid) == before


def test_reschedule_requires_deadline_and_existing_event(stopped):
    api, iid, _, _ = stopped
    now, event = scheduled(stopped, notBeforeDeadline=None)
    before = events(api, iid)
    failure('InvalidParameterValue', api.modify_instance_event_start_time,
            InstanceId=iid, InstanceEventId=event['instanceEventId'],
            NotBefore=now + timedelta(hours=2))
    failure('InvalidInstanceEventId.NotFound', api.modify_instance_event_start_time,
            InstanceId=iid, InstanceEventId='instance-event-fffffffffffffffff',
            NotBefore=now + timedelta(hours=2))
    assert events(api, iid) == before


def test_maintenance_defaults_partial_updates_and_restart(stopped, emulator):
    api, iid, _, _ = stopped
    expected = {'AutoRecovery': 'default', 'RebootMigration': 'default'}
    assert instance(api, iid)['MaintenanceOptions'] == expected
    for update in [{'AutoRecovery': 'disabled'}, {'RebootMigration': 'disabled'},
                   {'AutoRecovery': 'default'}, {'RebootMigration': 'default'}]:
        result = api.modify_instance_maintenance_options(InstanceId=iid, **update)
        assert result['InstanceId'] == iid
        expected.update(update)
        assert {key: result[key] for key in expected} == expected
        assert instance(api, iid)['MaintenanceOptions'] == expected
        emulator.stop()
        emulator()
        assert instance(api, iid)['MaintenanceOptions'] == expected
        assert instance(api, iid)['State']['Name'] == 'stopped'


@pytest.mark.parametrize('options', [
    {'AutoRecovery': 'invalid'}, {'RebootMigration': 'invalid'},
    {'AutoRecovery': 'disabled', 'RebootMigration': 'invalid'},
    {'AutoRecovery': 'invalid', 'RebootMigration': 'disabled'},
])
def test_invalid_maintenance_options_do_not_partially_update(stopped, options):
    api, iid, _, _ = stopped
    before = instance(api, iid)
    failure('InvalidParameterValue', api.modify_instance_maintenance_options, InstanceId=iid, **options)
    assert instance(api, iid) == before


def test_launch_template_maintenance_options_versions_and_restart(stopped, emulator):
    api, _, _, _ = stopped
    template = api.create_launch_template(
        LaunchTemplateName='maintenance',
        LaunchTemplateData={'InstanceType': 't3.micro', 'MaintenanceOptions': {'AutoRecovery': 'disabled'}},
    )['LaunchTemplate']['LaunchTemplateId']
    api.create_launch_template_version(
        LaunchTemplateId=template, SourceVersion='1',
        LaunchTemplateData={'MaintenanceOptions': {'AutoRecovery': 'default'}})
    api.create_launch_template_version(
        LaunchTemplateId=template, SourceVersion='1', LaunchTemplateData={'InstanceType': 't3.small'})
    for restart in (False, True):
        if restart:
            emulator.stop()
            emulator()
        versions = api.describe_launch_template_versions(LaunchTemplateId=template)['LaunchTemplateVersions']
        assert {version['VersionNumber']: version['LaunchTemplateData']['MaintenanceOptions']
                for version in versions} == {
            1: {'AutoRecovery': 'disabled'}, 2: {'AutoRecovery': 'default'}, 3: {'AutoRecovery': 'disabled'},
        }
    failure('InvalidParameterValue', api.create_launch_template,
            LaunchTemplateName='invalid-maintenance',
            LaunchTemplateData={'MaintenanceOptions': {'AutoRecovery': 'invalid'}})
    failure('InvalidParameterValue', api.create_launch_template_version,
            LaunchTemplateId=template, SourceVersion='1',
            LaunchTemplateData={'MaintenanceOptions': {'AutoRecovery': 'invalid'}})
    assert api.describe_launch_template_versions(LaunchTemplateId=template)['LaunchTemplateVersions'] == versions
    assert len(api.describe_launch_templates()['LaunchTemplates']) == 1


def test_status_filters_follow_rescheduled_times(stopped):
    api, iid, _, _ = stopped
    now, event = scheduled(stopped)

    def statuses(**filters):
        return api.describe_instance_status(IncludeAllInstances=True, Filters=[
            {'Name': name, 'Values': [value]} for name, value in filters.items()
        ])['InstanceStatuses']

    conditions = {'event.instance-event-id': event['instanceEventId'], 'event.code': 'system-reboot',
                  'event.description': 'Scheduled*', 'availability-zone': 'us-east-1a',
                  'instance-state-code': '80', 'system-status.status': 'not-applicable'}
    row, = statuses(**conditions)
    assert row['InstanceId'] == iid
    assert statuses(**{'event.code': 'instance-stop'}) == []
    original = row['Events'][0]['NotBefore']
    start = now + timedelta(days=1)

    def by_time(when):
        return statuses(**{'event.not-before': when.strftime('%Y-%m-%dT%H:%M:%S.000Z')})

    assert by_time(original) == [row]
    api.modify_instance_event_start_time(InstanceId=iid, InstanceEventId=event['instanceEventId'], NotBefore=start)
    assert not by_time(original)
    assert by_time(start)[0]['Events'][0]['NotBefore'] == start


def test_status_pages_include_only_matching_events(stopped):
    api, iid, _, database = stopped
    scheduled(stopped)
    with sqlite3.connect(database) as db:
        for n in range(7):
            key = f'i-{n:017x}'
            db.execute("INSERT INTO ec2_resources(account,region,kind,id,document,attributes) "
                       "SELECT account,region,kind,?,json_set(document,'$.instanceId',?),attributes "
                       "FROM ec2_resources WHERE id=?", (key, key, iid))
    params = dict(IncludeAllInstances=True, MaxResults=5,
                  Filters=[{'Name': 'event.description', 'Values': ['Scheduled*']}])
    first = api.describe_instance_status(**params)
    second = api.describe_instance_status(**params, NextToken=first['NextToken'])
    assert len(first['InstanceStatuses']) == 5
    assert len(second['InstanceStatuses']) == 3 and 'NextToken' not in second
    assert len({v['InstanceId'] for v in first['InstanceStatuses'] + second['InstanceStatuses']}) == 8
    failure('InvalidParameterCombination', api.describe_instance_status, InstanceIds=[iid], **params)
