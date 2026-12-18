"""Native SDK coverage of Route 53 accidental record change protections.

Contract: https://docs.aws.amazon.com/Route53/latest/APIReference/API_CreateResourceRecordSetProtections.html
"""

import pytest
from botocore.exceptions import ClientError

from test_launch_templates import error
from test_route53 import change, client, record


def test_protections_block_existing_and_future_records_atomically_and_survive_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='protected.test', CallerReference='protected')['HostedZone']['Id']
    existing = record('app.protected.test')
    weighted = {**record('weighted.protected.test'), 'SetIdentifier': 'east', 'Weight': 10}
    change(api, zone, ('CREATE', existing), ('CREATE', weighted))
    protections = [
        {'RecordName': 'app.protected.test.', 'RecordType': 'A', 'Comment': 'Keep & review <changes>'},
        {'RecordName': 'future.protected.test.', 'RecordType': 'AAAA'},
        {'RecordName': 'weighted.protected.test.', 'RecordType': 'A'},
    ]
    response = api.create_resource_record_set_protections(HostedZoneId=zone, Protections=protections)
    assert response['ResponseMetadata']['HTTPStatusCode'] == 200
    assert api.list_resource_record_set_protections(HostedZoneId=zone)['ResourceRecordSetProtections'] == protections
    change(api, zone, ('UPSERT', existing), ('UPSERT', weighted))
    # A name/type protection covers every routing identifier, including new ones.
    blocked = [
        ('UPSERT', record('APP.PROTECTED.TEST.', values=('192.0.2.99',))),
        ('DELETE', existing),
        ('CREATE', record('future.protected.test', 'AAAA', ('2001:db8::1',))),
        ('UPSERT', record('future.protected.test', 'AAAA', ('2001:db8::2',))),
        ('UPSERT', {**weighted, 'Weight': 20}),
        ('DELETE', weighted),
        ('CREATE', {**weighted, 'SetIdentifier': 'west'}),
    ]
    marker = record('marker.protected.test')
    before = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    for action, entry in blocked:
        with pytest.raises(ClientError) as caught:
            change(api, zone, ('CREATE', marker), (action, entry))
        assert caught.value.response['Error']['Code'] == 'InvalidChangeBatch'
        if entry['Name'].lower().rstrip('.') == 'app.protected.test':
            assert protections[0]['Comment'] in str(caught.value)
        assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == before
    # Different names and different types at the same name remain writable.
    allowed = [record('app.protected.test', 'TXT', ('"ok"',)), record('future.protected.test')]
    change(api, zone, *(('CREATE', entry) for entry in allowed))
    process.terminate()
    process.wait(timeout=10)
    emulator()
    assert api.list_resource_record_set_protections(HostedZoneId=zone)['ResourceRecordSetProtections'] == protections
    error('InvalidChangeBatch', lambda: change(api, zone, ('DELETE', existing)))
    keys = [{k: v for k, v in protection.items() if k != 'Comment'} for protection in protections]
    response = api.delete_resource_record_set_protections(HostedZoneId=zone, Protections=keys)
    assert response['ResponseMetadata']['HTTPStatusCode'] == 200
    assert api.list_resource_record_set_protections(HostedZoneId=zone)['ResourceRecordSetProtections'] == []
    change(api, zone, ('UPSERT', record(existing['Name'], values=('192.0.2.99',))),
           ('CREATE', blocked[2][1]), ('DELETE', weighted))
    emulator.stop()
    emulator()
    assert api.list_resource_record_set_protections(HostedZoneId=zone)['ResourceRecordSetProtections'] == []
    assert api.test_dns_answer(HostedZoneId=zone, RecordName=existing['Name'], RecordType='A')['RecordData'] == ['192.0.2.99']


def test_protection_batches_validate_entries_before_conflicts_and_never_partially_apply(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='batch.test', CallerReference='batch')['HostedZone']['Id']
    existing = {'RecordName': 'existing.batch.test.', 'RecordType': 'A'}
    fresh = {'RecordName': 'fresh.batch.test.', 'RecordType': 'TXT'}
    api.create_resource_record_set_protections(HostedZoneId=zone, Protections=[existing])

    def rejected(operation, entries, code, failing, status=400):
        with pytest.raises(ClientError) as caught:
            operation(HostedZoneId=zone, Protections=entries)
        response = caught.value.response
        assert response['Error']['Code'] == code
        assert response['ResponseMetadata']['HTTPStatusCode'] == status
        failures = response['Errors']
        assert {(row['RecordName'].lower().rstrip('.'), row['RecordType']) for row in failures} == failing
        assert all(row['Code'] and row['Message'] for row in failures)
        assert api.list_resource_record_set_protections(HostedZoneId=zone)['ResourceRecordSetProtections'] == [existing]

    rejected(api.create_resource_record_set_protections, [existing], 'ProtectionAlreadyExists',
             {('existing.batch.test', 'A')}, 409)
    rejected(api.create_resource_record_set_protections, [fresh, existing], 'InvalidResourceRecordSetProtectionBatch',
             {('existing.batch.test', 'A')})
    outside = {'RecordName': 'outside.test.', 'RecordType': 'A'}
    rejected(api.create_resource_record_set_protections, [fresh, existing, outside],
             'InvalidResourceRecordSetProtectionBatch', {('outside.test', 'A')})
    rejected(api.create_resource_record_set_protections, [existing, outside, {**fresh, 'RecordType': 'DNAME'}],
             'InvalidResourceRecordSetProtectionBatch', {('outside.test', 'A'), ('fresh.batch.test', 'DNAME')})
    for invalid in [outside, {'RecordName': 'invalid.batch.test.', 'RecordType': 'DNAME'},
                    {'RecordName': 'invalid.batch.test.', 'RecordType': 'RRSIG'},
                    {**fresh, 'Comment': 'x' * 257}]:
        rejected(api.create_resource_record_set_protections, [existing, invalid],
                 'InvalidResourceRecordSetProtectionBatch', {(invalid['RecordName'].rstrip('.'), invalid['RecordType'])})
    rejected(api.delete_resource_record_set_protections, [existing, fresh],
             'InvalidResourceRecordSetProtectionBatch', {('fresh.batch.test', 'TXT')})
    error('InvalidResourceRecordSetProtectionBatch', api.create_resource_record_set_protections,
          HostedZoneId=zone, Protections=[fresh, fresh])
    error('InvalidResourceRecordSetProtectionBatch', api.delete_resource_record_set_protections,
          HostedZoneId=zone, Protections=[existing, existing])
    assert api.list_resource_record_set_protections(HostedZoneId=zone)['ResourceRecordSetProtections'] == [existing]
    api.create_resource_record_set_protections(HostedZoneId=zone, Protections=[fresh])
    api.delete_resource_record_set_protections(HostedZoneId=zone, Protections=[existing, fresh])
    assert api.list_resource_record_set_protections(HostedZoneId=zone)['ResourceRecordSetProtections'] == []


def test_protection_pagination_start_keys_and_invalid_tokens(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='pages.test', CallerReference='pages')['HostedZone']['Id']
    entries = [
        {'RecordName': 'a.pages.test.', 'RecordType': 'A'},
        {'RecordName': 'a.pages.test.', 'RecordType': 'AAAA', 'Comment': 'IPv6'},
        {'RecordName': 'b.pages.test.', 'RecordType': 'TXT'},
        {'RecordName': 'c.pages.test.', 'RecordType': 'A'},
    ]
    api.create_resource_record_set_protections(HostedZoneId=zone, Protections=list(reversed(entries)))
    whole = api.list_resource_record_set_protections(HostedZoneId=zone)
    assert whole['ResourceRecordSetProtections'] == entries
    assert 'NextToken' not in whole
    page = api.list_resource_record_set_protections(HostedZoneId=zone, MaxResults='1')
    rows = page['ResourceRecordSetProtections']
    other = api.create_hosted_zone(Name='other.test', CallerReference='other')['HostedZone']['Id']
    error('InvalidPaginationToken', api.list_resource_record_set_protections, HostedZoneId=other, NextToken=page['NextToken'])
    tokens = set()
    while 'NextToken' in page:
        token = page['NextToken']
        assert token and token not in tokens
        tokens.add(token)
        # A continuation token takes precedence over both start fields.
        page = api.list_resource_record_set_protections(HostedZoneId=zone, MaxResults='1', NextToken=token,
                                                       StartRecordName='z.pages.test', StartRecordType='TXT')
        assert len(page['ResourceRecordSetProtections']) == 1
        rows += page['ResourceRecordSetProtections']
    assert rows == entries
    assert api.list_resource_record_set_protections(HostedZoneId=zone, StartRecordName='a.pages.test.',
           StartRecordType='AAAA')['ResourceRecordSetProtections'] == entries[1:]
    assert api.list_resource_record_set_protections(HostedZoneId=zone,
           StartRecordName='b.pages.test')['ResourceRecordSetProtections'] == entries[2:]
    assert api.list_resource_record_set_protections(HostedZoneId=zone,
           StartRecordName='z.pages.test')['ResourceRecordSetProtections'] == []
    error('InvalidInput', api.list_resource_record_set_protections, HostedZoneId=zone, StartRecordType='A')
    error('InvalidPaginationToken', api.list_resource_record_set_protections, HostedZoneId=zone, NextToken='not-a-token')


def test_wildcard_protection_matches_literal_record_and_prevents_zone_deletion(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='wild.test', CallerReference='wild')['HostedZone']['Id']
    key = {'RecordName': '*.wild.test', 'RecordType': 'A'}
    api.create_resource_record_set_protections(HostedZoneId=zone, Protections=[key])
    # Protecting a future record alone prevents deleting an otherwise empty zone.
    error('HostedZoneNotEmpty', api.delete_hosted_zone, Id=zone)
    error('InvalidChangeBatch', lambda: change(api, zone, ('CREATE', record('*.wild.test'))))
    error('InvalidChangeBatch', lambda: change(api, zone, ('CREATE', record(r'\052.wild.test.'))))
    concrete = record('app.wild.test')
    other_type = record('*.wild.test', 'TXT', ('"allowed"',))
    change(api, zone, ('CREATE', concrete), ('CREATE', other_type))
    change(api, zone, ('DELETE', concrete), ('DELETE', other_type))
    api.delete_resource_record_set_protections(HostedZoneId=zone,
        Protections=[{'RecordName': r'\052.WILD.TEST.', 'RecordType': 'A'}])
    change(api, zone, ('CREATE', record('*.wild.test')))
    change(api, zone, ('DELETE', record('*.wild.test')))
    api.delete_hosted_zone(Id=zone)
    for operation, arguments in [
        (api.list_resource_record_set_protections, {}),
        (api.create_resource_record_set_protections, {'Protections': [key]}),
        (api.delete_resource_record_set_protections, {'Protections': [key]}),
    ]:
        error('NoSuchHostedZone', operation, HostedZoneId=zone, **arguments)


def test_accelerated_recovery_status_and_deletion_order(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='recovery.test', CallerReference='recovery')['HostedZone']['Id']
    assert api.get_hosted_zone_count()['HostedZoneCount'] == 1
    other = client(endpoint, key='111122223333')
    assert other.get_hosted_zone_count()['HostedZoneCount'] == 0
    error('NoSuchHostedZone', other.list_resource_record_set_protections, HostedZoneId=zone)
    api.update_hosted_zone_features(HostedZoneId=zone, EnableAcceleratedRecovery=True)
    api.update_hosted_zone_comment(Id=zone, Comment='durable')
    process.kill()
    process.wait(timeout=10)
    emulator()
    west = client(endpoint, region='us-west-2')
    for doc in [west.get_hosted_zone(Id=zone)['HostedZone'], api.list_hosted_zones()['HostedZones'][0],
                api.list_hosted_zones_by_name(DNSName='recovery.test')['HostedZones'][0]]:
        assert doc['Features']['AcceleratedRecoveryStatus'] == 'ENABLED'
        assert doc['Config']['Comment'] == 'durable'
    entry = record('api.recovery.test')
    change(west, zone, ('CREATE', entry))
    change(api, zone, ('DELETE', entry))
    error('InvalidInput', api.delete_hosted_zone, Id=zone)
    west.update_hosted_zone_features(HostedZoneId=zone, EnableAcceleratedRecovery=False)
    assert api.get_hosted_zone(Id=zone)['HostedZone']['Features']['AcceleratedRecoveryStatus'] == 'DISABLED'
    api.delete_hosted_zone(Id=zone)
    assert api.get_hosted_zone_count()['HostedZoneCount'] == 0
    error('NoSuchHostedZone', west.update_hosted_zone_features, HostedZoneId=zone, EnableAcceleratedRecovery=True)


def test_quota_and_page_boundaries(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='limit.test', CallerReference='limit')['HostedZone']['Id']

    def entries(start, count):
        return [{'RecordName': f'r{i:05d}.limit.test.', 'RecordType': 'A'} for i in range(start, start + count)]

    error('InvalidInput', api.create_resource_record_set_protections, HostedZoneId=zone, Protections=entries(0, 101))
    for offset in range(0, 10000, 100):
        api.create_resource_record_set_protections(HostedZoneId=zone, Protections=entries(offset, 100))
    error('LimitsExceeded', api.create_resource_record_set_protections, HostedZoneId=zone, Protections=entries(10000, 1))
    page = api.list_resource_record_set_protections(HostedZoneId=zone, MaxResults='999')
    assert page['ResourceRecordSetProtections'] == entries(0, 300)
    assert api.list_resource_record_set_protections(HostedZoneId=zone, NextToken=page['NextToken'])['ResourceRecordSetProtections'] == entries(300, 300)
    api.delete_resource_record_set_protections(HostedZoneId=zone, Protections=entries(0, 100))
    api.create_resource_record_set_protections(HostedZoneId=zone, Protections=entries(10000, 100))
