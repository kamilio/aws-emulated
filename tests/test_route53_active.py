import sqlite3
import time

import dns.rdatatype
import pytest
from botocore.exceptions import ClientError

from test_route53 import change, client, record
from test_route53_dns import query, start, values


def zone(api):
    return api.create_hosted_zone(Name='active.test', CallerReference='active',
        HostedZoneConfig={'HostedZoneTier': 'ADVANCED'}, ChangeGuardrails=[
            {'Name': name, 'Status': 'ENABLED'} for name in
            ['ACTIVE_RECORD_CHECK', 'ACTIVE_DELEGATION_CHECK']])['HostedZone']['Id']


def test_active_query_ttl_restart_and_rollback(emulator):
    process, endpoint, state, host, port = start(emulator)
    api = client(endpoint)
    zid = zone(api)
    short = record('short.active.test', ttl=60)
    long = record('long.active.test', ttl=86400)
    idle = record('idle.active.test')
    change(api, zid, ('CREATE', short), ('CREATE', long), ('CREATE', idle))
    before = int(time.time())
    for item, tcp in [(short, False), (long, True)]:
        assert values(query(host, port, item['Name'], tcp=tcp)) == {'192.0.2.10'}
    assert not values(query(host, port, idle['Name'], 'AAAA'))
    with sqlite3.connect(state) as db:
        seen = dict(db.execute('SELECT name,expires FROM route53_activity'))
    for name, window in [('short.active.test.', 960), ('long.active.test.', 3600)]:
        assert before + window <= seen[name] <= int(time.time()) + window
    assert 'idle.active.test.' not in seen
    process.terminate()
    process.wait(timeout=10)
    start(emulator)
    history = api.list_hosted_zone_change_batches(HostedZoneId=zid)['ChangeBatchSummaries']
    with pytest.raises(ClientError, match='ACTIVE_RECORD_CHECK'):
        change(api, zid, ('DELETE', idle), ('DELETE', short))
    assert api.list_hosted_zone_change_batches(HostedZoneId=zid)['ChangeBatchSummaries'] == history
    change(api, zid, ('DELETE', idle))
    replacement = record(short['Name'], values=('192.0.2.11',))
    change(api, zid, ('DELETE', short), ('CREATE', replacement))
    with pytest.raises(ClientError, match='ACTIVE_RECORD_CHECK'):
        change(api, zid, ('DELETE', replacement))
    with sqlite3.connect(state) as db:
        db.execute('UPDATE route53_activity SET expires=0')
    change(api, zid, ('DELETE', replacement), ('DELETE', long))


def test_active_cname_alias_and_weighted_survivor(emulator):
    _, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    zid = zone(api)
    target = record('target.active.test')
    cname = record('cname.active.test', 'CNAME', ('target.active.test.',))
    alias = dict(Name='alias.active.test', Type='A', AliasTarget=dict(HostedZoneId=zid.split('/')[-1],
                 DNSName=target['Name'], EvaluateTargetHealth=False))
    first = dict(record('group.active.test'), SetIdentifier='first', Weight=100)
    second = dict(first, SetIdentifier='second', Weight=0)
    change(api, zid, *(('CREATE', item) for item in [target, cname, alias, first, second]))
    for item in [cname, alias, first]:
        assert '192.0.2.10' in values(query(host, port, item['Name']))
    for item in [cname, alias]:
        with pytest.raises(ClientError, match='ACTIVE_RECORD_CHECK'):
            change(api, zid, ('DELETE', item))
    change(api, zid, ('DELETE', target), ('DELETE', first))
    assert values(query(host, port, second['Name'])) == {'192.0.2.10'}
    with pytest.raises(ClientError, match='ACTIVE_RECORD_CHECK'):
        change(api, zid, ('DELETE', second))


def test_active_referral_child_zone_and_ds_answer(emulator):
    _, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    zid = zone(api)
    ns = record('outside.active.test', 'NS', ('ns.provider.test.',))
    ds = record(ns['Name'], 'DS', ('12345 13 2 ' + 'AB' * 32,))
    change(api, zid, ('CREATE', ns), ('CREATE', ds))
    answer = query(host, port, ns['Name'], 'DS')
    assert answer.answer[0].rdtype == dns.rdatatype.DS
    referral = query(host, port, 'www.outside.active.test')
    assert referral.authority[0].rdtype == dns.rdatatype.NS
    with pytest.raises(ClientError, match='ACTIVE_DELEGATION_CHECK'):
        change(api, zid, ('DELETE', ns))
    child = api.create_hosted_zone(Name='child.active.test', CallerReference='child')
    local = record('child.active.test', 'NS', child['DelegationSet']['NameServers'])
    child_ds = dict(ds, Name=local['Name'])
    change(api, zid, ('CREATE', local), ('CREATE', child_ds))
    assert query(host, port, local['Name'], 'DS').answer[0].rdtype == dns.rdatatype.DS
    change(api, child['HostedZone']['Id'], ('CREATE', record('app.child.active.test')))
    assert values(query(host, port, 'app.child.active.test')) == {'192.0.2.10'}
    with pytest.raises(ClientError, match='ACTIVE_DELEGATION_CHECK'):
        change(api, zid, ('DELETE', local))
    api.update_hosted_zone_features(HostedZoneId=zid, ChangeGuardrails=[
        {'Name': 'ACTIVE_DELEGATION_CHECK', 'Status': 'DISABLED'}])
    change(api, zid, ('DELETE', local), ('DELETE', ns))
