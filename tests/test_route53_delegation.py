import sqlite3

from test_route53 import client, change, record
from test_launch_templates import error
from test_route53_dns import start, query, values


def create_zone(api, name, reference, delegation=None):
    kwargs = dict(Name=name, CallerReference=reference)
    if delegation:
        kwargs['DelegationSetId'] = delegation
    return api.create_hosted_zone(**kwargs)


def test_reusable_delegation_sets_zones_restart_and_in_use_delete(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    response = api.create_reusable_delegation_set(CallerReference='shared')
    delegation = response['DelegationSet']
    identifier = delegation['Id']
    assert response['ResponseMetadata']['HTTPStatusCode'] == 201
    assert response['Location'].endswith(identifier)
    assert len(set(delegation['NameServers'])) == 4
    error('DelegationSetAlreadyCreated', api.create_reusable_delegation_set, CallerReference='shared')
    zones = [create_zone(api, domain, domain, identifier)['HostedZone']['Id'] for domain in ['one.test', 'two.test']]
    for zone in zones:
        assert api.get_hosted_zone(Id=zone)['DelegationSet'] == delegation
        ns = next(r for r in api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] if r['Type'] == 'NS')
        assert {r['Value'] for r in ns['ResourceRecords']} == set(delegation['NameServers'])
    assert {z['Id'] for z in api.list_hosted_zones(DelegationSetId=identifier)['HostedZones']} == set(zones)
    error('ConflictingDomainExists', create_zone, api=api, name='one.test', reference='duplicate', delegation=identifier)
    error('ConflictingDomainExists', create_zone, api=api, name='child.one.test', reference='child', delegation=identifier)
    error('ConflictingDomainExists', create_zone, api=api, name='test', reference='parent', delegation=identifier)
    error('DelegationSetInUse', api.delete_reusable_delegation_set, Id=identifier)
    error('NoSuchDelegationSet', client(endpoint, key='222222222222').get_reusable_delegation_set, Id=identifier)
    assert client(endpoint, region='eu-west-1').get_reusable_delegation_set(Id=identifier)['DelegationSet'] == delegation
    process.terminate(); process.wait(timeout=10); emulator()
    assert api.get_reusable_delegation_set(Id=identifier)['DelegationSet'] == delegation
    assert len(api.list_hosted_zones(DelegationSetId=identifier)['HostedZones']) == 2
    for zone in zones:
        api.delete_hosted_zone(Id=zone)
    api.delete_reusable_delegation_set(Id=identifier)
    error('NoSuchDelegationSet', api.get_reusable_delegation_set, Id=identifier)


def test_promote_existing_zone_and_delegation_pagination(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    zone = create_zone(api, 'existing.test', 'existing')
    identifier = zone['HostedZone']['Id']
    promoted = api.create_reusable_delegation_set(CallerReference='promoted', HostedZoneId=identifier)['DelegationSet']
    assert promoted['NameServers'] == zone['DelegationSet']['NameServers']
    assert api.get_hosted_zone(Id=identifier)['DelegationSet'] == promoted
    error('DelegationSetAlreadyReusable', api.create_reusable_delegation_set, CallerReference='again', HostedZoneId=identifier)
    error('HostedZoneNotFound', api.create_reusable_delegation_set, CallerReference='absent', HostedZoneId='ZABSENT')
    sets = [promoted] + [api.create_reusable_delegation_set(CallerReference=str(i))['DelegationSet'] for i in range(3)]
    pages = [api.list_reusable_delegation_sets(MaxItems='1')]
    while pages[-1]['IsTruncated']:
        pages.append(api.list_reusable_delegation_sets(MaxItems='1', Marker=pages[-1]['NextMarker']))
    assert len(pages) == 4
    assert {d['Id'] for p in pages for d in p['DelegationSets']} == {d['Id'] for d in sets}
    assert pages[1]['DelegationSets'][0]['Id'].endswith(pages[0]['NextMarker'])
    assert api.list_reusable_delegation_sets(MaxItems='999')['MaxItems'] == '100'
    error('InvalidInput', api.list_reusable_delegation_sets, MaxItems='0')
    assert client(endpoint, key='222222222222').list_reusable_delegation_sets()['DelegationSets'] == []
    other = create_zone(api, 'existing.test', 'other', sets[1]['Id'])
    assert other['DelegationSet']['NameServers'] != promoted['NameServers']
    error('InvalidInput', api.create_hosted_zone, Name='private.test', CallerReference='private', DelegationSetId=promoted['Id'], HostedZoneConfig={'PrivateZone': True})


def test_route53_limits_track_persisted_resources(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    expected = {'MAX_HOSTED_ZONES_BY_OWNER': 500, 'MAX_HEALTH_CHECKS_BY_OWNER': 200,
                'MAX_REUSABLE_DELEGATION_SETS_BY_OWNER': 100, 'MAX_TRAFFIC_POLICIES_BY_OWNER': 50,
                'MAX_TRAFFIC_POLICY_INSTANCES_BY_OWNER': 5, 'MAX_HEALTH_CHECK_SOURCES_BY_OWNER': 5}
    assert set(expected) == set(api.meta.service_model.operation_model('GetAccountLimit').input_shape.members['Type'].enum)
    for kind, value in expected.items():
        result = api.get_account_limit(Type=kind)
        assert result['Limit'] == {'Type': kind, 'Value': value} and result['Count'] == 0
    delegation = api.create_reusable_delegation_set(CallerReference='quota')['DelegationSet']['Id']
    zone = create_zone(api, 'quota.test', 'quota', delegation)['HostedZone']['Id']
    change(api, zone, ('CREATE', record('www.quota.test')))
    assert api.get_account_limit(Type='MAX_HOSTED_ZONES_BY_OWNER')['Count'] == 1
    assert api.get_account_limit(Type='MAX_REUSABLE_DELEGATION_SETS_BY_OWNER')['Count'] == 1
    assert api.get_hosted_zone_limit(HostedZoneId=zone, Type='MAX_RRSETS_BY_ZONE')['Count'] == 3
    result = api.get_reusable_delegation_set_limit(DelegationSetId=delegation, Type='MAX_ZONES_BY_REUSABLE_DELEGATION_SET')
    assert result['Count'] == 1 and result['Limit']['Value'] == 100
    error('HostedZoneNotPrivate', api.get_hosted_zone_limit, HostedZoneId=zone, Type='MAX_VPCS_ASSOCIATED_BY_ZONE')
    error('InvalidInput', api.get_account_limit, Type='INVALID')
    error('NoSuchHostedZone', api.get_hosted_zone_limit, HostedZoneId='ZABSENT', Type='MAX_RRSETS_BY_ZONE')
    error('NoSuchDelegationSet', api.get_reusable_delegation_set_limit, DelegationSetId='NABSENT', Type='MAX_ZONES_BY_REUSABLE_DELEGATION_SET')


def test_record_set_limit_checks_final_batch_and_rolls_back_overflow(emulator):
    process, endpoint, database = emulator()
    api = client(endpoint)
    zone = create_zone(api, 'records.test', 'records')['HostedZone']['Id']
    assert api.get_hosted_zone_limit(HostedZoneId=zone, Type='MAX_RRSETS_BY_ZONE')['Count'] == 2
    for offset in range(0, 9998, 1000):
        change(api, zone, *(('CREATE', record(f'r{index}.records.test'))
                            for index in range(offset, min(offset + 1000, 9998))))
    limit = api.get_hosted_zone_limit(HostedZoneId=zone, Type='MAX_RRSETS_BY_ZONE')
    assert limit['Limit']['Value'] == limit['Count'] == 10000

    original = record('r0.records.test')
    updated = record('r0.records.test', values=('192.0.2.20',))
    extra = record('extra.records.test')
    for action in ['CREATE', 'UPSERT']:
        error('InvalidChangeBatch', lambda: change(api, zone, ('UPSERT', updated), (action, extra)))
        assert api.get_hosted_zone_limit(HostedZoneId=zone, Type='MAX_RRSETS_BY_ZONE')['Count'] == 10000
        assert api.test_dns_answer(HostedZoneId=zone, RecordName=original['Name'], RecordType='A')['RecordData'] == ['192.0.2.10']
        assert api.test_dns_answer(HostedZoneId=zone, RecordName=extra['Name'], RecordType='A')['ResponseCode'] == 'NXDOMAIN'

    change(api, zone, ('CREATE', extra), ('DELETE', original))
    assert api.get_hosted_zone_limit(HostedZoneId=zone, Type='MAX_RRSETS_BY_ZONE')['Count'] == 10000
    assert api.test_dns_answer(HostedZoneId=zone, RecordName=original['Name'], RecordType='A')['ResponseCode'] == 'NXDOMAIN'
    assert api.test_dns_answer(HostedZoneId=zone, RecordName=extra['Name'], RecordType='A')['RecordData'] == ['192.0.2.10']
    change(api, zone, ('UPSERT', record(extra['Name'], values=('192.0.2.30',))))
    assert api.get_hosted_zone_limit(HostedZoneId=zone, Type='MAX_RRSETS_BY_ZONE')['Count'] == 10000
    assert api.test_dns_answer(HostedZoneId=zone, RecordName=extra['Name'], RecordType='A')['RecordData'] == ['192.0.2.30']

    # Older stores could exceed the quota. They must still allow incremental cleanup.
    process.terminate()
    assert process.wait(timeout=10) == 0
    with sqlite3.connect(database) as db:
        db.executemany("""INSERT INTO route53_records(zone,name,kind,identifier,document)
            SELECT zone,?1,kind,identifier,json_set(document,'$.Name',?1)
            FROM route53_records WHERE zone=?2 AND name='r1.records.test.'""",
            [(f'legacy{i}.records.test.', zone.split('/')[-1]) for i in range(2)])
    emulator()
    change(api, zone, ('DELETE', record('legacy0.records.test')))
    assert api.get_hosted_zone_limit(HostedZoneId=zone, Type='MAX_RRSETS_BY_ZONE')['Count'] == 10001
    error('InvalidChangeBatch', lambda: change(api, zone, ('CREATE', original)))


def test_dns_answer_uses_local_zone_records_cname_alias_and_negative_answers(emulator):
    _, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    zone = create_zone(api, 'answer.test', 'answer')['HostedZone']['Id']
    change(api, zone, ('CREATE', record('www.answer.test', values=('192.0.2.33',))),
           ('CREATE', record('cname.answer.test', 'CNAME', ('www.answer.test.',))),
           ('CREATE', {'Name': 'alias.answer.test', 'Type': 'A', 'AliasTarget': {'HostedZoneId': zone.split('/')[-1], 'DNSName': 'www.answer.test', 'EvaluateTargetHealth': False}}))
    for name in ['www.answer.test', 'alias.answer.test']:
        answer = api.test_dns_answer(HostedZoneId=zone, RecordName=name, RecordType='A')
        assert answer['RecordData'] == ['192.0.2.33'] and answer['ResponseCode'] == 'NOERROR'
        assert answer['Protocol'] == 'UDP'
        assert set(answer['RecordData']) == values(query(host, port, name))
    answer = api.test_dns_answer(HostedZoneId=zone, RecordName='cname.answer.test', RecordType='A')
    assert answer['RecordData'] == ['www.answer.test.', '192.0.2.33']
    assert set(answer['RecordData']) == values(query(host, port, 'cname.answer.test'))
    answer = api.test_dns_answer(HostedZoneId=zone, RecordName='absent.answer.test', RecordType='A')
    assert answer['ResponseCode'] == 'NXDOMAIN' and answer['RecordData'] == []
    answer = api.test_dns_answer(HostedZoneId=zone, RecordName='www.answer.test', RecordType='AAAA')
    assert answer['ResponseCode'] == 'NOERROR' and answer['RecordData'] == []
    # Explicit zone ID avoids ambiguous selection among same-name public zones.
    create_zone(api, 'answer.test', 'duplicate')
    assert api.test_dns_answer(HostedZoneId=zone, RecordName='www.answer.test', RecordType='A')['RecordData'] == ['192.0.2.33']
    error('InvalidInput', api.test_dns_answer, HostedZoneId=zone, RecordName='outside.test', RecordType='A')
    assert api.test_dns_answer(HostedZoneId=zone, RecordName='www.answer.test', RecordType='A', ResolverIP='192.0.2.1')['RecordData'] == ['192.0.2.33']


def test_zone_and_delegation_account_limits_release_on_delete(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    other = client(endpoint, key='222222222222')
    for index in range(100):
        delegation = api.create_reusable_delegation_set(CallerReference=str(index))['DelegationSet']
    error('LimitsExceeded', api.create_reusable_delegation_set, CallerReference='overflow')
    assert other.create_reusable_delegation_set(CallerReference='overflow')
    api.delete_reusable_delegation_set(Id=delegation['Id'])
    assert api.create_reusable_delegation_set(CallerReference='overflow')
    for index in range(500):
        zone = create_zone(api, f'z{index}.test', str(index))['HostedZone']
    error('TooManyHostedZones', api.create_hosted_zone, Name='extra.test', CallerReference='extra')
    assert api.get_account_limit(Type='MAX_HOSTED_ZONES_BY_OWNER')['Count'] == 500
    assert create_zone(other, 'extra.test', 'extra')
    api.delete_hosted_zone(Id=zone['Id'])
    assert create_zone(api, 'extra.test', 'extra')
