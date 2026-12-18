import sqlite3
from datetime import datetime, timedelta, timezone

import pytest
from botocore.exceptions import ClientError

from test_launch_templates import error
from test_route53 import change, client, record


def test_history_advanced_create_batches_records_rollback_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    created = api.create_hosted_zone(Name='history.test', CallerReference='history',
        HostedZoneConfig={'HostedZoneTier': 'ADVANCED'})
    zone = created['HostedZone']['Id'].split('/')[-1]
    creation = created['ChangeInfo']['Id'].split('/')[-1]
    hosted = api.get_hosted_zone(Id=zone)['HostedZone']
    assert hosted['Config']['HostedZoneTier'] == 'ADVANCED'
    assert hosted['Features']['ChangeHistory']['Status'] == 'ENABLED'
    assert isinstance(hosted['Features']['ChangeHistory']['RetentionStartsAt'], datetime)
    initial = api.get_hosted_zone_change_batch(HostedZoneId=zone, ChangeId=creation)
    assert initial['ChangeBatchSummary']['Operation'] == 'CreateHostedZone'
    assert initial['ChangeBatchSummary']['ChangeCount'] == 0
    assert initial['ChangeBatch']['Changes'] == []
    entries = [
        {'Action': 'CREATE', 'ResourceRecordSet': record('APP.HISTORY.TEST')},
        {'Action': 'CREATE', 'ResourceRecordSet': {**record('weighted.history.test'), 'Weight': 10, 'SetIdentifier': 'east'}},
        {'Action': 'CREATE', 'ResourceRecordSet': {**record('weighted.history.test'), 'Weight': 20, 'SetIdentifier': 'west'}},
    ]
    submitted = api.change_resource_record_sets(HostedZoneId=zone,
        ChangeBatch={'Comment': 'Review <DNS> & keep history', 'Changes': entries})
    batch_id = submitted['ChangeInfo']['Id'].split('/')[-1]
    batch = api.get_hosted_zone_change_batch(HostedZoneId=zone, ChangeId=batch_id)
    summary = batch['ChangeBatchSummary']
    assert summary['ChangeId'].split('/')[-1] == batch_id
    assert summary['Operation'] == 'ChangeResourceRecordSets'
    assert summary['ChangeCount'] == 3
    assert summary['SubmittedAt'] == submitted['ChangeInfo']['SubmittedAt']
    assert summary['SubmittedBy'] == 'arn:aws:iam::000000000000:root'
    assert summary['RequestId'] == submitted['ResponseMetadata']['RequestId']
    assert summary['Comment'] == batch['ChangeBatch']['Comment'] == 'Review <DNS> & keep history'
    expected = [{'Action': e['Action'], 'ResourceRecordSet': {**e['ResourceRecordSet'],
        'Name': e['ResourceRecordSet']['Name'].lower().rstrip('.') + '.'}} for e in entries]
    assert batch['ChangeBatch']['Changes'] == expected
    updated = record('app.history.test', values=('192.0.2.99',))
    update_id = change(api, zone, ('UPSERT', updated))['ChangeInfo']['Id'].split('/')[-1]
    delete_id = change(api, zone, ('DELETE', updated))['ChangeInfo']['Id'].split('/')[-1]
    for identity, action in [(update_id, 'UPSERT'), (delete_id, 'DELETE')]:
        detail = api.get_hosted_zone_change_batch(HostedZoneId=zone, ChangeId=identity)
        assert detail['ChangeBatch']['Changes'] == [{'Action': action,
            'ResourceRecordSet': {**updated, 'Name': 'app.history.test.'}}]
    before = api.list_hosted_zone_change_batches(HostedZoneId=zone)['ChangeBatchSummaries']
    records = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    error('InvalidChangeBatch', lambda: change(api, zone,
        ('CREATE', record('rollback.history.test')), ('DELETE', record('missing.history.test'))))
    assert api.list_hosted_zone_change_batches(HostedZoneId=zone)['ChangeBatchSummaries'] == before
    assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == records
    changes = api.list_resource_record_set_changes(HostedZoneId=zone, RecordName='APP.HISTORY.TEST', RecordType='A', SortOrder='ASCENDING')['ResourceRecordSetChanges']
    assert [e['Action'] for e in changes] == ['CREATE', 'UPSERT', 'DELETE']
    assert [e['ResourceRecordSet']['ResourceRecords'][0]['Value'] for e in changes] == ['192.0.2.10', '192.0.2.99', '192.0.2.99']
    weighted = api.list_resource_record_set_changes(HostedZoneId=zone, RecordName='weighted.history.test.', RecordType='A')['ResourceRecordSetChanges']
    assert {e['ResourceRecordSet']['SetIdentifier'] for e in weighted} == {'east', 'west'}
    process.terminate()
    process.wait(timeout=10)
    emulator()
    assert api.get_hosted_zone_change_batch(HostedZoneId=zone, ChangeId=batch_id)['ChangeBatch'] == batch['ChangeBatch']
    assert api.list_hosted_zone_change_batches(HostedZoneId=zone)['ChangeBatchSummaries'] == before
    assert client(endpoint, region='eu-west-1').list_hosted_zone_change_batches(HostedZoneId=zone)['ChangeBatchSummaries'] == before


def test_history_tier_upgrade_downgrade_and_account_isolation(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    created = api.create_hosted_zone(Name='upgrade.test', CallerReference='upgrade')
    zone = created['HostedZone']['Id'].split('/')[-1]
    old = change(api, zone, ('CREATE', record('old.upgrade.test')))['ChangeInfo']['Id'].split('/')[-1]
    for method, values in [(api.list_hosted_zone_change_batches, {}),
                           (api.list_resource_record_set_changes, {}),
                           (api.get_hosted_zone_change_batch, {'ChangeId': old})]:
        error('FeatureNotEnabled', method, HostedZoneId=zone, **values)
    api.update_hosted_zone_tier(HostedZoneId=zone, HostedZoneTier='ADVANCED')
    assert api.list_hosted_zone_change_batches(HostedZoneId=zone)['ChangeBatchSummaries'] == []
    error('NoSuchChange', api.get_hosted_zone_change_batch, HostedZoneId=zone, ChangeId=old)
    new = change(api, zone, ('CREATE', record('new.upgrade.test')))['ChangeInfo']['Id'].split('/')[-1]
    foreign = client(endpoint, key='222222222222')
    for method, values in [(foreign.list_hosted_zone_change_batches, {}),
                           (foreign.list_resource_record_set_changes, {}),
                           (foreign.get_hosted_zone_change_batch, {'ChangeId': new})]:
        error('NoSuchHostedZone', method, HostedZoneId=zone, **values)
    other = api.create_hosted_zone(Name='other.test', CallerReference='other', HostedZoneConfig={'HostedZoneTier': 'ADVANCED'})['HostedZone']['Id'].split('/')[-1]
    error('NoSuchChange', api.get_hosted_zone_change_batch, HostedZoneId=other, ChangeId=new)
    api.update_hosted_zone_tier(HostedZoneId=zone, HostedZoneTier='STANDARD')
    hosted = api.get_hosted_zone(Id=zone)['HostedZone']
    assert hosted['Config']['HostedZoneTier'] == 'STANDARD'
    assert hosted['Features']['ChangeHistory']['Status'] == 'DISABLED'
    assert 'RetentionStartsAt' not in hosted['Features']['ChangeHistory']
    error('FeatureNotEnabled', api.get_hosted_zone_change_batch, HostedZoneId=zone, ChangeId=new)
    change(api, zone, ('CREATE', record('disabled.upgrade.test')))
    api.update_hosted_zone_tier(HostedZoneId=zone, HostedZoneTier='ADVANCED')
    assert api.list_hosted_zone_change_batches(HostedZoneId=zone)['ChangeBatchSummaries'] == []
    error('NoSuchChange', api.get_hosted_zone_change_batch, HostedZoneId=zone, ChangeId=new)


@pytest.mark.parametrize('operation,result_key,maximum', [
    ('list_hosted_zone_change_batches', 'ChangeBatchSummaries', 1000),
    ('list_resource_record_set_changes', 'ResourceRecordSetChanges', 100),
])
def test_history_paging_scopes_and_time_validation(emulator, operation, result_key, maximum):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='pages.test', CallerReference='pages', HostedZoneConfig={'HostedZoneTier': 'ADVANCED'})['HostedZone']['Id'].split('/')[-1]
    for index in range(3):
        change(api, zone, ('UPSERT', record('app.pages.test', ttl=60 + index)))
    method = getattr(api, operation)
    params = {'HostedZoneId': zone, 'SortOrder': 'ASCENDING'}
    all_entries = method(**params)[result_key]
    first = method(**params, MaxResults='1')
    assert len(first[result_key]) == 1 and first['NextToken']
    entries = first[result_key][:]
    token = first['NextToken']
    for _ in range(10):
        page = method(**params, MaxResults='1', NextToken=token)
        entries.extend(page[result_key])
        token = page.get('NextToken')
        if not token:
            break
    assert token is None
    assert entries == all_entries
    assert method(HostedZoneId=zone)[result_key] == list(reversed(all_entries))
    error('InvalidInput', method, HostedZoneId=zone, SortOrder='DESCENDING', NextToken=first['NextToken'])
    other = api.create_hosted_zone(Name='scope.test', CallerReference='scope', HostedZoneConfig={'HostedZoneTier': 'ADVANCED'})['HostedZone']['Id'].split('/')[-1]
    with pytest.raises(ClientError) as caught:
        method(HostedZoneId=other, SortOrder='ASCENDING', NextToken=first['NextToken'])
    assert caught.value.response['Error']['Code'] in ('InvalidInput', 'InvalidPaginationToken')
    for values in [{'MaxResults': '0'}, {'MaxResults': str(maximum + 1)}, {'SortOrder': 'wrong'},
                   {'SubmittedAfter': 'not-a-time'}, {'SubmittedAfter': '2000-01-01T00:00:00Z'},
                   {'SubmittedAfter': '2099-01-01T00:00:00Z', 'SubmittedBefore': '2099-01-01T00:00:00Z'}]:
        error('InvalidInput', method, HostedZoneId=zone, **values)
    future = datetime.now(timezone.utc) + timedelta(days=1)
    assert method(HostedZoneId=zone, SubmittedAfter=future.isoformat())[result_key] == []
    start = api.get_hosted_zone(Id=zone)['HostedZone']['Features']['ChangeHistory']['RetentionStartsAt']
    assert method(**params, SubmittedAfter=start.isoformat(), SubmittedBefore=future.isoformat())[result_key] == all_entries
    if operation == 'list_hosted_zone_change_batches':
        anchor = all_entries[0]['ChangeId'].split('/')[-1]
        assert method(**params, StartAfterChangeId=anchor)[result_key] == all_entries[1:]
        error('InvalidInput', method, HostedZoneId=zone, StartAfterChangeId=anchor)
        error('InvalidInput', method, **params, StartAfterChangeId=anchor, SubmittedAfter=start.isoformat())
    else:
        for values in [{'RecordName': 'app.pages.test'}, {'RecordType': 'A'},
                       {'RecordName': 'outside.test', 'RecordType': 'A'}]:
            error('InvalidInput', method, HostedZoneId=zone, **values)
        filtered = method(**params, RecordName='app.pages.test', RecordType='A', MaxResults='1')
        error('InvalidInput', method, **params, NextToken=filtered['NextToken'])
        assert method(**params, RecordName='app.pages.test', RecordType='A', NextToken=filtered['NextToken'])[result_key] == all_entries[1:]


def test_history_in_batch_cursor_restart_and_concurrent_writes(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='cursor.test', CallerReference='cursor',
        HostedZoneConfig={'HostedZoneTier': 'ADVANCED'})['HostedZone']['Id'].split('/')[-1]
    change(api, zone, *(('CREATE', record(f'r{i}.cursor.test')) for i in range(5)))
    params = dict(HostedZoneId=zone, SortOrder='ASCENDING')
    page = api.list_resource_record_set_changes(**params, MaxResults='2')
    seen = page['ResourceRecordSetChanges']
    process.terminate()
    process.wait(timeout=10)
    emulator()
    change(api, zone, ('CREATE', record('later.cursor.test')))
    page = api.list_resource_record_set_changes(**params, NextToken=page['NextToken'])
    seen += page['ResourceRecordSetChanges']
    assert [e['ResourceRecordSet']['Name'] for e in seen] == [f'r{i}.cursor.test.' for i in range(5)]
    assert 'NextToken' not in page
    assert len(api.list_resource_record_set_changes(**params)['ResourceRecordSetChanges']) == 6


def test_history_storage_failure_and_rolling_retention(emulator):
    _, endpoint, state = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='retention.test', CallerReference='retention',
        HostedZoneConfig={'HostedZoneTier': 'ADVANCED'})['HostedZone']['Id'].split('/')[-1]
    entry = record('api.retention.test')
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_history BEFORE INSERT ON route53_history BEGIN SELECT RAISE(ABORT,'history unavailable'); END")
    with pytest.raises(ClientError):
        change(api, zone, ('CREATE', entry))
    with sqlite3.connect(state) as db:
        db.execute('DROP TRIGGER fail_history')
    old = change(api, zone, ('CREATE', entry))['ChangeInfo']['Id'].split('/')[-1]
    # Age the history and enablement dates without waiting a year.
    ago = datetime.now(timezone.utc) - timedelta(days=366)
    with sqlite3.connect(state) as db:
        db.execute("UPDATE route53_zones SET document=json_set(document,'$.Features.ChangeHistory.RetentionStartsAt',?)",
                   [ago.isoformat(timespec='milliseconds').replace('+00:00', 'Z')])
        db.execute('UPDATE route53_history SET submitted=?', [int(ago.timestamp() * 1000)])
    assert api.list_hosted_zone_change_batches(HostedZoneId=zone)['ChangeBatchSummaries'] == []
    assert api.list_resource_record_set_changes(HostedZoneId=zone)['ResourceRecordSetChanges'] == []
    error('NoSuchChange', api.get_hosted_zone_change_batch, HostedZoneId=zone, ChangeId=old)
    error('InvalidInput', api.list_hosted_zone_change_batches, HostedZoneId=zone, SubmittedAfter=ago.isoformat())
    change(api, zone, ('DELETE', entry))
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM route53_history').fetchone()[0] == 1
    api.delete_hosted_zone(Id=zone)
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM route53_history').fetchone()[0] == 0


def test_history_full_batch_pages_and_fractional_time_bounds(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='large.test', CallerReference='large',
        HostedZoneConfig={'HostedZoneTier': 'ADVANCED'})['HostedZone']['Id'].split('/')[-1]
    entries = [('CREATE', record(f'r{i}.large.test')) for i in range(1000)]
    info = change(api, zone, *entries)['ChangeInfo']
    submitted = info['SubmittedAt'].astimezone(timezone(timedelta(hours=5, minutes=30)))
    instant = submitted.isoformat(timespec='milliseconds')
    one_ns_later = instant.replace('+05:30', '000001+05:30')
    params = dict(HostedZoneId=zone, SubmittedAfter=instant, SubmittedBefore=one_ns_later,
                  SortOrder='ASCENDING')
    page = api.list_resource_record_set_changes(**params)
    names = []
    for _ in range(10):
        assert len(page['ResourceRecordSetChanges']) == 100
        names.extend(c['ResourceRecordSet']['Name'] for c in page['ResourceRecordSetChanges'])
        if 'NextToken' not in page:
            break
        page = api.list_resource_record_set_changes(**params, NextToken=page['NextToken'])
    assert 'NextToken' not in page
    assert names == [entry['Name'] + '.' for _, entry in entries]
    assert api.list_resource_record_set_changes(HostedZoneId=zone, SubmittedAfter=one_ns_later)[
        'ResourceRecordSetChanges'] == []
