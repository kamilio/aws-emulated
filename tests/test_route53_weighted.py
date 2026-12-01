import os
import sqlite3
from collections import Counter

import boto3
import pytest
from botocore.config import Config

from test_launch_templates import error
from test_route53 import change, client, record
from test_route53_dns import query, start, values


def weighted(name, identifier, weight, address):
    return dict(record(name, values=(address,)), SetIdentifier=identifier, Weight=weight)


@pytest.mark.parametrize('standalone', [False, True])
def test_weighted_dns_udp_tcp_zero_weights_aliases_cnames_and_restart(emulator, standalone):
    binary = os.environ.get('AWS_MOCK_ROUTE53_ONLY_BINARY') if standalone else None
    if standalone and not binary:
        pytest.skip('Set AWS_MOCK_ROUTE53_ONLY_BINARY to test independent Route 53')
    process, endpoint, _, host, port = start(emulator, executable=binary)
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='weighted.test', CallerReference='weights')['HostedZone']['Id']
    blue = weighted('app.weighted.test', 'blue', 0, '192.0.2.1')
    green = weighted('app.weighted.test', 'green', 10, '192.0.2.2')
    alias = {'Name':'alias.weighted.test', 'Type':'A', 'SetIdentifier':'green', 'Weight':10, 'AliasTarget':{
        'HostedZoneId':zone.split('/')[-1], 'DNSName':'app.weighted.test', 'EvaluateTargetHealth':False}}
    unavailable_alias = dict(alias, SetIdentifier='blue', Weight=0,
                             AliasTarget=dict(alias['AliasTarget'], DNSName='missing.weighted.test'))
    v6blue = dict(weighted('app.weighted.test', 'blue', 0, '2001:db8::1'), Type='AAAA')
    v6green = dict(weighted('app.weighted.test', 'green', 10, '2001:db8::2'), Type='AAAA')
    cname = dict(record('cname.weighted.test', 'CNAME', ('app.weighted.test.',)), SetIdentifier='green', Weight=10)
    other = dict(record('cname.weighted.test', 'CNAME', ('missing.weighted.test.',)), SetIdentifier='blue', Weight=0)
    change(api, zone, ('CREATE', blue), ('CREATE', green), ('CREATE', alias), ('CREATE', unavailable_alias), ('CREATE', cname), ('CREATE', other), ('CREATE', v6blue), ('CREATE', v6green))
    for tcp in [False, True]:
        for _ in range(8):
            assert values(query(host, port, 'app.weighted.test', tcp=tcp)) == {'192.0.2.2'}
            assert values(query(host, port, 'alias.weighted.test', tcp=tcp)) == {'192.0.2.2'}
            assert values(query(host, port, 'cname.weighted.test', tcp=tcp)) == {'app.weighted.test.', '192.0.2.2'}
    assert values(query(host, port, 'app.weighted.test', 'AAAA')) == {'2001:db8::2'}
    assert values(query(host, port, 'app.weighted.test', 'ANY')) == {'192.0.2.2', '2001:db8::2'}
    # Nonzero weights must affect the actual DNS selection, not just the stored definition.
    blue['Weight'] = 1; green['Weight'] = 9
    change(api, zone, ('UPSERT', blue), ('UPSERT', green))
    counts = Counter()
    for _ in range(512):
        answer = values(query(host, port, 'app.weighted.test'))
        assert len(answer) == 1
        counts.update(answer)
    assert 10 <= counts['192.0.2.1'] <= 130, counts
    assert counts['192.0.2.1'] + counts['192.0.2.2'] == 512
    blue['Weight'] = 0; green['Weight'] = 0
    change(api, zone, ('UPSERT', blue), ('UPSERT', green))
    observed = set()
    for _ in range(64):
        answer = values(query(host, port, 'app.weighted.test'))
        assert len(answer) == 1
        observed.update(answer)
    assert observed == {'192.0.2.1', '192.0.2.2'}
    blue['Weight'] = 255
    change(api, zone, ('UPSERT', blue))
    process.kill(); process.wait(timeout=10)
    _, _, _, host, port = start(emulator, executable=binary)
    assert values(query(host, port, 'app.weighted.test')) == {'192.0.2.1'}
    assert len([r for r in api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] if r['Name']=='app.weighted.test.' and r['Type']=='A']) == 2


def test_weighted_identity_pagination_validation_and_atomic_deletion(emulator):
    _, endpoint, _ = emulator()
    api = boto3.client('route53', endpoint_url=endpoint, region_name='us-east-1',
                       aws_access_key_id='test', aws_secret_access_key='test',
                       config=Config(parameter_validation=False, retries={'max_attempts':0}))
    zone = api.create_hosted_zone(Name='weighted.test', CallerReference='identity')['HostedZone']['Id']
    blue = weighted('app.weighted.test', 'blue', 1, '192.0.2.1')
    green = weighted('app.weighted.test', 'green', 2, '192.0.2.2')
    change(api, zone, ('CREATE', green), ('CREATE', blue))
    pages = list(api.get_paginator('list_resource_record_sets').paginate(HostedZoneId=zone, PaginationConfig={'PageSize':'1'}))
    rows = [r for page in pages for r in page['ResourceRecordSets']]
    assert [r['SetIdentifier'] for r in rows if r['Name']=='app.weighted.test.'] == ['blue', 'green']
    first = api.list_resource_record_sets(HostedZoneId=zone, StartRecordName='app.weighted.test', StartRecordType='A', MaxItems='1')
    assert first['NextRecordIdentifier'] == 'green'
    assert first['ResourceRecordSets'][0]['SetIdentifier'] == 'blue'
    marker = record('marker.weighted.test')
    for invalid in [dict(blue, Weight=256), dict(blue, Weight=-1), dict(blue, SetIdentifier=''),
                    {k:v for k,v in blue.items() if k!='Weight'},
                    dict(blue, ResourceRecords=[{'Value':'192.0.2.1'}, {'Value':'192.0.2.2'}]),
                    record('app.weighted.test')]:
        error('InvalidChangeBatch', lambda:change(api, zone, ('CREATE', marker), ('UPSERT', invalid)))
        assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == rows
    error('InvalidChangeBatch', lambda:change(api, zone, ('CREATE', marker), ('DELETE', dict(blue, Weight=2))))
    assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == rows
    blue['Name'] = 'APP.WEIGHTED.TEST.'
    change(api, zone, ('DELETE', blue))
    remaining = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    assert [r['SetIdentifier'] for r in remaining if r['Name']=='app.weighted.test.'] == ['green']
    change(api, zone, ('DELETE', green))
    full = [weighted('limit.weighted.test', str(i), 1, '192.0.2.1') for i in range(100)]
    change(api, zone, *[('CREATE', r) for r in full])
    error('InvalidChangeBatch', lambda:change(api, zone, ('CREATE', marker),
        ('CREATE', weighted('limit.weighted.test', 'overflow', 1, '192.0.2.2'))))
    assert len(api.list_resource_record_sets(HostedZoneId=zone, MaxItems='200')['ResourceRecordSets']) == 102
    change(api, zone, *[('DELETE', r) for r in full])
    api.delete_hosted_zone(Id=zone)


@pytest.mark.parametrize('unicode_name,ascii_name', [('K','k'), ('ſ','s'), ('İ','i')])
def test_alias_unicode_lookalikes_do_not_match_ascii_on_delete(emulator, unicode_name, ascii_name):
    _, endpoint, _ = emulator(); api = client(endpoint)
    zone = api.create_hosted_zone(Name='unicode.test', CallerReference='unicode')['HostedZone']['Id']
    alias = {'Name':'alias.unicode.test', 'Type':'A', 'SetIdentifier':'blue', 'Weight':1,
             'AliasTarget':{'HostedZoneId':zone.split('/')[-1], 'DNSName':unicode_name+'.unicode.test', 'EvaluateTargetHealth':False}}
    change(api, zone, ('CREATE', alias))
    before = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    different = dict(alias, AliasTarget=dict(alias['AliasTarget'], DNSName=ascii_name+'.unicode.test'))
    error('InvalidChangeBatch', lambda:change(api, zone, ('CREATE', record('marker.unicode.test')), ('DELETE', different)))
    assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == before
    # The canonical spelling returned by ListResourceRecordSets remains deletable.
    stored = next(r for r in before if r['Name']=='alias.unicode.test.')
    change(api, zone, ('DELETE', stored))
    api.delete_hosted_zone(Id=zone)


def test_weighted_schema_upgrade_preserves_existing_records_and_foreign_keys(emulator):
    process, endpoint, database, host, port = start(emulator); api = client(endpoint)
    zone = api.create_hosted_zone(Name='upgrade.test', CallerReference='upgrade')['HostedZone']['Id']
    change(api, zone, ('CREATE', record('app.upgrade.test')))
    before = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    process.terminate(); process.wait(timeout=15)
    # Recreate the exact pre-weighted table layout around persisted API-created data.
    with sqlite3.connect(database) as db:
        db.executescript('''BEGIN;
            ALTER TABLE route53_records RENAME TO route53_records_new;
            CREATE TABLE route53_records (zone TEXT NOT NULL REFERENCES route53_zones(id) ON DELETE CASCADE,
                name TEXT NOT NULL,kind TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(zone,name,kind));
            INSERT INTO route53_records(zone,name,kind,document) SELECT zone,name,kind,document FROM route53_records_new;
            DROP TABLE route53_records_new;
            COMMIT;''')
    _, _, _, host, port = start(emulator)
    assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == before
    assert values(query(host, port, 'app.upgrade.test')) == {'192.0.2.10'}
    blue = weighted('weighted.upgrade.test', 'blue', 1, '192.0.2.1')
    change(api, zone, ('CREATE', blue), ('DELETE', record('app.upgrade.test')))
    assert values(query(host, port, 'weighted.upgrade.test')) == {'192.0.2.1'}
    change(api, zone, ('DELETE', blue))
    api.delete_hosted_zone(Id=zone)
    with sqlite3.connect(database) as db:
        assert db.execute('PRAGMA foreign_key_check').fetchall() == []
        assert db.execute('SELECT count(*) FROM route53_records').fetchone()[0] == 0
