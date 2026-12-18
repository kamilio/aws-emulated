import json

import dns.rcode
import pytest
import requests

from test_cloudfront import origin

from test_route53 import change, client, error, record
from test_route53_dns import query, start, values


def document(value='192.0.2.1', kind='A'):
    return json.dumps({'AWSPolicyFormatVersion': '2015-10-01', 'RecordType': kind,
                      'Endpoints': {'primary': {'Type': 'value', 'Value': value}},
                      'StartEndpoint': 'primary'})


def policy(api, name='policy', **kwargs):
    return api.create_traffic_policy(Name=name, Document=document(**kwargs))['TrafficPolicy']


def instance(api, zone, p, name='app.traffic.test', version=1):
    return api.create_traffic_policy_instance(HostedZoneId=zone, Name=name, TTL=47,
                                            TrafficPolicyId=p['Id'], TrafficPolicyVersion=version)


def test_traffic_policy_account_limit_and_slot_reuse(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    kind = 'MAX_TRAFFIC_POLICIES_BY_OWNER'
    limit = api.get_account_limit(Type=kind)
    assert limit['Limit'] == {'Type': kind, 'Value': 50} and limit['Count'] == 0
    policies = [policy(api, f'policy-{i}') for i in range(50)]
    assert api.get_account_limit(Type=kind)['Count'] == 50
    error('TooManyTrafficPolicies', policy, api=api, name='overflow')
    assert {p['Id'] for p in api.list_traffic_policies()['TrafficPolicySummaries']} == {p['Id'] for p in policies}
    other = client(endpoint, key='222222222222')
    policy(other)
    assert other.get_account_limit(Type=kind)['Count'] == 1
    pid = policies[0]['Id']
    api.create_traffic_policy_version(Id=pid, Document=document('192.0.2.2'))
    assert api.get_account_limit(Type=kind)['Count'] == 50
    api.delete_traffic_policy(Id=pid, Version=1)
    error('TooManyTrafficPolicies', policy, api=api, name='overflow')
    api.delete_traffic_policy(Id=pid, Version=2)
    assert api.get_account_limit(Type=kind)['Count'] == 49
    policy(api, 'overflow')
    assert api.get_account_limit(Type=kind)['Count'] == 50


def test_traffic_instance_account_limit_and_slot_reuse(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    kind = 'MAX_TRAFFIC_POLICY_INSTANCES_BY_OWNER'
    limit = api.get_account_limit(Type=kind)
    assert limit['Limit'] == {'Type': kind, 'Value': 5} and limit['Count'] == 0
    zones = [api.create_hosted_zone(Name='traffic.test', CallerReference=str(i))['HostedZone']['Id'] for i in range(2)]
    p = policy(api)
    items = [instance(api, zones[i % 2], p, name=f'app{i}.traffic.test')['TrafficPolicyInstance'] for i in range(5)]
    assert api.get_account_limit(Type=kind)['Count'] == 5
    rows = [api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] for zone in zones]
    error('TooManyTrafficPolicyInstances', instance, api=api, zone=zones[1], p=p, name='overflow.traffic.test')
    assert [api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] for zone in zones] == rows
    assert {i['Id'] for i in api.list_traffic_policy_instances()['TrafficPolicyInstances']} == {i['Id'] for i in items}
    assert api.get_traffic_policy_instance_count()['TrafficPolicyInstanceCount'] == 5
    other = client(endpoint, key='222222222222')
    other_zone = other.create_hosted_zone(Name='traffic.test', CallerReference='other')['HostedZone']['Id']
    instance(other, other_zone, policy(other))
    assert other.get_account_limit(Type=kind)['Count'] == 1
    api.delete_traffic_policy_instance(Id=items[0]['Id'])
    assert api.get_account_limit(Type=kind)['Count'] == 4
    assert all(r['Name'] != 'app0.traffic.test.' for r in api.list_resource_record_sets(HostedZoneId=zones[0])['ResourceRecordSets'])
    replacement = instance(api, zones[1], p, name='overflow.traffic.test')['TrafficPolicyInstance']
    assert api.get_account_limit(Type=kind)['Count'] == 5
    assert any(r.get('TrafficPolicyInstanceId') == replacement['Id'] for r in api.list_resource_record_sets(HostedZoneId=zones[1])['ResourceRecordSets'])


def test_traffic_policy_versions_comments_pagination_scope_and_restart(emulator):
    process, endpoint, _ = emulator(); api = client(endpoint)
    response = api.create_traffic_policy(Name='first', Document=document(), Comment='one & <two>')
    p = response['TrafficPolicy']; pid = p['Id']
    assert response['ResponseMetadata']['HTTPStatusCode'] == 201
    assert response['Location'].endswith('/trafficpolicy/' + pid + '/1')
    assert p['Comment'] == 'one & <two>' and p['Type'] == 'A'
    error('TrafficPolicyAlreadyExists', api.create_traffic_policy, Name='first', Document=document())
    p2 = policy(api, 'second')
    page = api.list_traffic_policies(MaxItems='1')
    assert page['IsTruncated'] and page['TrafficPolicySummaries'][0]['Id'] == pid
    assert api.list_traffic_policies(TrafficPolicyIdMarker=page['TrafficPolicyIdMarker'])['TrafficPolicySummaries'][0]['Id'] == p2['Id']
    response = api.create_traffic_policy_version(Id=pid, Document=document('192.0.2.2'), Comment='v2')
    assert response['TrafficPolicy']['Version'] == 2 and response['Location'].endswith('/2')
    api.update_traffic_policy_comment(Id=pid, Version=1, Comment='updated & persisted')
    page = api.list_traffic_policy_versions(Id=pid, MaxItems='1')
    assert page['IsTruncated'] and page['TrafficPolicies'][0]['Version'] == 1
    assert api.list_traffic_policy_versions(Id=pid, TrafficPolicyVersionMarker=page['TrafficPolicyVersionMarker'])['TrafficPolicies'][0]['Version'] == 2
    summary = api.list_traffic_policies()['TrafficPolicySummaries'][0]
    assert summary['LatestVersion'] == 2 and summary['TrafficPolicyCount'] == 2
    api.delete_traffic_policy(Id=pid, Version=2)
    assert api.create_traffic_policy_version(Id=pid, Document=document())['TrafficPolicy']['Version'] == 3
    assert client(endpoint, region='eu-west-1').get_traffic_policy(Id=pid, Version=1)['TrafficPolicy']['Comment'] == 'updated & persisted'
    other = client(endpoint, key='222222222222')
    assert other.list_traffic_policies()['TrafficPolicySummaries'] == []
    error('NoSuchTrafficPolicy', other.get_traffic_policy, Id=pid, Version=1)
    process.kill(); process.wait(timeout=10); emulator()
    assert api.get_traffic_policy(Id=pid, Version=1)['TrafficPolicy']['Comment'] == 'updated & persisted'
    api.delete_traffic_policy(Id=pid, Version=1); api.delete_traffic_policy(Id=pid, Version=3)
    error('NoSuchTrafficPolicy', api.get_traffic_policy, Id=pid, Version=1)
    assert policy(api, 'first')['Id'] != pid


def test_traffic_instances_dns_version_pinning_ownership_rollback_and_delete(emulator):
    process, endpoint, _, host, port = start(emulator); api = client(endpoint)
    zone = api.create_hosted_zone(Name='traffic.test', CallerReference='traffic')['HostedZone']['Id']
    p = policy(api)
    response = instance(api, zone, p); item = response['TrafficPolicyInstance']; iid = item['Id']
    assert response['Location'].endswith('/trafficpolicyinstance/' + iid)
    assert item['State'] == 'Applied' and item['TTL'] == 47
    assert api.get_traffic_policy_instance(Id=iid)['TrafficPolicyInstance'] == item
    assert api.get_traffic_policy_instance_count()['TrafficPolicyInstanceCount'] == 1
    error('TrafficPolicyInUse', api.delete_traffic_policy, Id=p['Id'], Version=1)
    error('TrafficPolicyInstanceAlreadyExists', instance, api=api, zone=zone, p=p)
    for tcp in [False, True]:
        answer = query(host, port, 'app.traffic.test', tcp=tcp)
        assert values(answer) == {'192.0.2.1'} and answer.answer[0].ttl == 47
    rows = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    managed = next(r for r in rows if r['Name'] == 'app.traffic.test.')
    assert managed['TrafficPolicyInstanceId'] == iid
    manual = record('app.traffic.test')
    error('InvalidChangeBatch', api.change_resource_record_sets, HostedZoneId=zone,
          ChangeBatch={'Changes': [{'Action': 'UPSERT', 'ResourceRecordSet': manual}]})
    change(api, zone, ('CREATE', record('unrelated.traffic.test')))
    api.create_traffic_policy_version(Id=p['Id'], Document=document('192.0.2.2'))
    assert values(query(host, port, 'app.traffic.test')) == {'192.0.2.1'}
    api.update_traffic_policy_instance(Id=iid, TTL=123, TrafficPolicyId=p['Id'], TrafficPolicyVersion=2)
    assert values(query(host, port, 'app.traffic.test')) == {'192.0.2.2'}
    assert query(host, port, 'app.traffic.test').answer[0].ttl == 123
    other = policy(api, 'cname', value='unrelated.traffic.test.', kind='CNAME')
    error('InvalidInput', api.update_traffic_policy_instance, Id=iid, TTL=90,
          TrafficPolicyId=other['Id'], TrafficPolicyVersion=1)
    assert values(query(host, port, 'app.traffic.test')) == {'192.0.2.2'}
    process.kill(); process.wait(timeout=10); _, _, _, host, port = start(emulator)
    assert values(query(host, port, 'app.traffic.test')) == {'192.0.2.2'}
    api.delete_traffic_policy_instance(Id=iid)
    assert query(host, port, 'app.traffic.test').rcode() == dns.rcode.NXDOMAIN
    assert values(query(host, port, 'unrelated.traffic.test')) == {'192.0.2.10'}
    assert api.get_traffic_policy_instance_count()['TrafficPolicyInstanceCount'] == 0
    error('NoSuchTrafficPolicyInstance', api.get_traffic_policy_instance, Id=iid)
    api.delete_traffic_policy(Id=p['Id'], Version=1); api.delete_traffic_policy(Id=p['Id'], Version=2)


def test_traffic_instance_all_listing_variants_and_account_scope(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    zones = [api.create_hosted_zone(Name='traffic.test', CallerReference=str(i))['HostedZone']['Id'] for i in range(2)]
    p = policy(api)
    api.create_traffic_policy_version(Id=p['Id'], Document=document('192.0.2.2'))
    expected = []
    for index, zone in enumerate(zones):
        for i in range(3 - index):
            expected.append(instance(api, zone, p, name=f'app{i}.traffic.test', version=1+i%2)['TrafficPolicyInstance'])
    for method, args, rows in [
        (api.list_traffic_policy_instances, {}, expected),
        (api.list_traffic_policy_instances_by_hosted_zone, {'HostedZoneId': zones[0]}, [r for r in expected if r['HostedZoneId'] == zones[0].split('/')[-1]]),
        (api.list_traffic_policy_instances_by_policy, {'TrafficPolicyId': p['Id'], 'TrafficPolicyVersion': 1}, [r for r in expected if r['TrafficPolicyVersion'] == 1]),
    ]:
        found = []; markers = {}
        for _ in range(10):
            page = method(**args, **markers, MaxItems='1'); found += page['TrafficPolicyInstances']
            if not page['IsTruncated']: break
            markers = {k: page[k] for k in ['HostedZoneIdMarker', 'TrafficPolicyInstanceNameMarker', 'TrafficPolicyInstanceTypeMarker'] if k in page}
        assert {r['Id'] for r in found} == {r['Id'] for r in rows} and len(found) == len(rows)
    other = client(endpoint, key='222222222222')
    assert other.list_traffic_policy_instances()['TrafficPolicyInstances'] == []
    error('NoSuchTrafficPolicyInstance', other.get_traffic_policy_instance, Id=expected[0]['Id'])


def test_traffic_weighted_aaaa_cname_and_collision_rollback(emulator):
    _, endpoint, _, host, port = start(emulator); api = client(endpoint)
    zone = api.create_hosted_zone(Name='traffic.test', CallerReference='weighted')['HostedZone']['Id']
    doc = json.loads(document()); doc.pop('StartEndpoint')
    doc['Endpoints']['secondary'] = {'Type': 'value', 'Value': '192.0.2.2'}
    doc['Rules'] = {'weighted': {'RuleType': 'weighted', 'Items': [
        {'EndpointReference': 'primary', 'Weight': 0}, {'EndpointReference': 'secondary', 'Weight': 10}]}}
    doc['StartRule'] = 'weighted'
    p = api.create_traffic_policy(Name='weighted', Document=json.dumps(doc))['TrafficPolicy']
    item = instance(api, zone, p)['TrafficPolicyInstance']
    for _ in range(12): assert values(query(host, port, 'app.traffic.test')) == {'192.0.2.2'}
    v6 = policy(api, 'v6', value='2001:db8::1', kind='AAAA')
    instance(api, zone, v6, name='v6.traffic.test')
    assert values(query(host, port, 'v6.traffic.test', 'AAAA')) == {'2001:db8::1'}
    alias = policy(api, 'alias', value='app.traffic.test.', kind='CNAME')
    instance(api, zone, alias, name='alias.traffic.test')
    assert values(query(host, port, 'alias.traffic.test')) == {'app.traffic.test.', '192.0.2.2'}
    change(api, zone, ('CREATE', record('occupied.traffic.test')))
    error('InvalidChangeBatch', instance, api=api, zone=zone, p=p, name='occupied.traffic.test')
    assert api.get_traffic_policy_instance_count()['TrafficPolicyInstanceCount'] == 3
    assert values(query(host, port, 'occupied.traffic.test')) == {'192.0.2.10'}
    api.delete_traffic_policy_instance(Id=item['Id'])
    assert not values(query(host, port, 'app.traffic.test'))


@pytest.mark.parametrize('kind', ['A', 'AAAA'])
@pytest.mark.parametrize('nested', [False, True])
def test_cloudfront_traffic_alias_materialization_and_delete(emulator, kind, nested):
    _, endpoint, _ = emulator(); api = client(endpoint)
    zone = api.create_hosted_zone(Name='traffic.test', CallerReference='cloudfront')['HostedZone']['Id']
    doc = json.loads(document(kind=kind))
    doc['Endpoints']['primary'] = {'Type': 'cloudfront', 'Value': 'd123abcd.cloudfront.net'}
    if nested:
        del doc['StartEndpoint']
        doc['StartRule'] = 'root'
        doc['Rules'] = {
            'root': {'RuleType': 'weighted', 'Items': [{'RuleReference': 'child', 'Weight': 10}]},
            'child': {'RuleType': 'weighted', 'Items': [{'EndpointReference': 'primary', 'Weight': 20}]},
        }
    p = api.create_traffic_policy(Name='cloudfront', Document=json.dumps(doc))['TrafficPolicy']
    item = instance(api, zone, p)['TrafficPolicyInstance']
    rows = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    owned = [r for r in rows if r.get('TrafficPolicyInstanceId') == item['Id']]
    assert len(owned) == (2 if nested else 1)
    leaf = next(r for r in owned if r['AliasTarget']['HostedZoneId'] == 'Z2FDTNDATAQYW2')
    assert leaf['AliasTarget'] == {'HostedZoneId': 'Z2FDTNDATAQYW2',
                                   'DNSName': 'd123abcd.cloudfront.net.', 'EvaluateTargetHealth': False}
    assert all(r['Type'] == kind and 'TTL' not in r and 'ResourceRecords' not in r for r in owned)
    if nested:
        root = next(r for r in owned if r['Name'] == 'app.traffic.test.')
        assert root['AliasTarget'] == {'HostedZoneId': zone.split('/')[-1],
                                       'DNSName': leaf['Name'], 'EvaluateTargetHealth': False}
        assert root['Weight'] == 10 and leaf['Weight'] == 20
    else:
        assert leaf['Name'] == 'app.traffic.test.'
    api.delete_traffic_policy_instance(Id=item['Id'])
    remaining = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    assert remaining == [r for r in rows if r not in owned]
    api.delete_traffic_policy(Id=p['Id'], Version=1)


@pytest.mark.parametrize('hostname', ['192.0.2.1', 'd123abcd.example.com', 'https://d123abcd.cloudfront.net'])
def test_cloudfront_traffic_rejects_malformed_hostname(emulator, hostname):
    _, endpoint, _ = emulator(); api = client(endpoint)
    doc = json.loads(document())
    doc['Endpoints']['primary'] = {'Type': 'cloudfront', 'Value': hostname}
    error('InvalidTrafficPolicyDocument', api.create_traffic_policy, Name='bad', Document=json.dumps(doc))
    assert api.list_traffic_policies()['TrafficPolicySummaries'] == []


def test_cloudfront_traffic_rejects_evaluate_target_health(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    doc = json.loads(document())
    doc['Endpoints']['primary'] = {'Type': 'cloudfront', 'Value': 'd123abcd.cloudfront.net'}
    del doc['StartEndpoint']
    doc['StartRule'] = 'weighted'
    doc['Rules'] = {'weighted': {'RuleType': 'weighted', 'Items': [
        {'EndpointReference': 'primary', 'Weight': 1, 'EvaluateTargetHealth': True}]}}
    error('InvalidTrafficPolicyDocument', api.create_traffic_policy, Name='bad', Document=json.dumps(doc))
    assert api.list_traffic_policies()['TrafficPolicySummaries'] == []


@pytest.mark.parametrize('patch', [
    {'StartEndpoint': 'missing'}, {'StartRule': 'missing'}, {'AWSPolicyFormatVersion': 'unknown'},
    {'Endpoints': {}}, {'Endpoints': {'primary': {'Type': 'value', 'Value': 'invalid-ip'}}},
])
def test_invalid_traffic_documents_leave_no_policy(emulator, patch):
    _, endpoint, _ = emulator(); api = client(endpoint)
    doc = json.loads(document()); doc.update(patch)
    error('InvalidTrafficPolicyDocument', api.create_traffic_policy, Name='bad', Document=json.dumps(doc))
    assert api.list_traffic_policies()['TrafficPolicySummaries'] == []


def test_weighted_update_rollback_preserves_manual_record_and_instance(emulator):
    _, endpoint, _, host, port = start(emulator); api = client(endpoint)
    zone = api.create_hosted_zone(Name='traffic.test', CallerReference='rollback')['HostedZone']['Id']
    doc = json.loads(document()); doc.pop('StartEndpoint'); doc['StartRule'] = 'weighted'
    doc['Rules'] = {'weighted': {'RuleType': 'weighted', 'Items': [{'EndpointReference': 'primary', 'Weight': 1}]}}
    p = api.create_traffic_policy(Name='weighted', Document=json.dumps(doc))['TrafficPolicy']
    manual = {**record('app.traffic.test', values=('192.0.2.99',)), 'SetIdentifier': 'traffic-1', 'Weight': 0}
    # A preexisting manual weighted record may share the name; it must never become owned.
    change(api, zone, ('CREATE', manual))
    owned = instance(api, zone, p)['TrafficPolicyInstance']
    doc['Rules']['weighted']['Items'].append({'EndpointReference': 'primary', 'Weight': 1})
    api.create_traffic_policy_version(Id=p['Id'], Document=json.dumps(doc))
    error('InvalidChangeBatch', api.update_traffic_policy_instance, Id=owned['Id'], TTL=100,
          TrafficPolicyId=p['Id'], TrafficPolicyVersion=2)
    assert api.get_traffic_policy_instance(Id=owned['Id'])['TrafficPolicyInstance'] == owned
    assert values(query(host, port, 'app.traffic.test')) == {'192.0.2.1'}
    rows = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    assert 'TrafficPolicyInstanceId' not in next(r for r in rows if r.get('SetIdentifier') == 'traffic-1')
    api.delete_traffic_policy_instance(Id=owned['Id'])
    assert values(query(host, port, 'app.traffic.test')) == {'192.0.2.99'}


@pytest.mark.parametrize('change_doc', [
    lambda d: d['Endpoints']['primary'].update(Type='cloudfront'),
    lambda d: d.update(StartRule='r', Rules={'r': {'RuleType': 'latency', 'Items': []}}),
    lambda d: d.update(StartRule='r', Rules={'r': {'RuleType': 'weighted', 'Items': [{'RuleReference': 'r', 'Weight': 1}]}}),
])
def test_unsupported_traffic_features_fail_explicitly(emulator, change_doc):
    from botocore.exceptions import ClientError
    _, endpoint, _ = emulator(); api = client(endpoint)
    doc = json.loads(document()); change_doc(doc)
    with pytest.raises(ClientError) as caught:
        api.create_traffic_policy(Name='unsupported', Document=json.dumps(doc))
    assert caught.value.response['ResponseMetadata']['HTTPStatusCode'] >= 400
    assert api.list_traffic_policies()['TrafficPolicySummaries'] == []


def test_traffic_invalid_pagination(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint); p = policy(api)
    for method, args in [(api.list_traffic_policies, {}), (api.list_traffic_policy_versions, {'Id': p['Id']}), (api.list_traffic_policy_instances, {})]:
        error('InvalidInput', method, **args, MaxItems='0')
    for marker in ['0', '-1', '1001', 'no-version']:
        error('InvalidInput', api.list_traffic_policy_versions, Id=p['Id'], TrafficPolicyVersionMarker=marker)
    error('InvalidInput', api.list_traffic_policies, TrafficPolicyIdMarker='missing-policy')


def test_policy_rule_validation_and_current_document_version(emulator):
    _, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='traffic.test', CallerReference='current')['HostedZone']['Id']
    doc = json.loads(document())
    del doc['StartEndpoint']
    doc['AWSPolicyFormatVersion'] = '2023-05-09'
    doc['Endpoints']['other'] = {'Type': 'value', 'Value': '192.0.2.2'}
    doc['StartRule'] = 'main'
    primary = {'EndpointReference': 'primary'}
    secondary = {'EndpointReference': 'other'}
    rule = {'RuleType': 'failover', 'Primary': primary, 'Secondary': secondary}
    doc['Rules'] = {'main': rule}
    p = api.create_traffic_policy(Name='current', Document=json.dumps(doc))['TrafficPolicy']
    instance(api, zone, p)
    for invalid in [
        {'RuleType': 'failover', 'Primary': primary},
        dict(rule, Secondary={'EndpointReference': 'missing'}),
        dict(rule, Primary=dict(primary, Weight=5)),
        dict(rule, Primary=dict(primary, HealthCheck='')),
        dict(rule, Secondary=dict(secondary, EvaluateTargetHealth='no')),
        {'RuleType': 'multivalue', 'Items': []},
        {'RuleType': 'multivalue', 'Items': [dict(primary, Weight=2)]},
        {'RuleType': 'weighted', 'Items': [dict(primary, Weight=3, HealthCheck=42)]},
    ]:
        doc['Rules']['main'] = invalid
        error('InvalidTrafficPolicyDocument', api.create_traffic_policy_version,
              Id=p['Id'], Document=json.dumps(doc))
    assert api.get_traffic_policy(Id=p['Id'], Version=1)['TrafficPolicy'] == p
    assert len(api.list_traffic_policy_versions(Id=p['Id'])['TrafficPolicies']) == 1
    assert values(query(host, port, 'app.traffic.test')) == {'192.0.2.1'}


def test_cloudfront_traffic_dns_tracks_distribution_updates(emulator, origin):
    from urllib.parse import urlsplit
    from test_cloudfront import client as cloudfront, config

    _, endpoint, _, host, port = start(emulator)
    api, edge = client(endpoint), cloudfront(endpoint)
    zone = api.create_hosted_zone(Name='traffic.test', CallerReference='edge')['HostedZone']['Id']
    owner = 'app.traffic.test'
    settings = config(port=origin[0])
    settings.update(Aliases={'Quantity': 1, 'Items': [owner]}, IsIPV6Enabled=True)
    created = edge.create_distribution(DistributionConfig=settings)
    distribution = created['Distribution']
    for kind in ['A', 'AAAA']:
        doc = json.loads(document(kind=kind))
        doc['Endpoints']['primary'] = {'Type': 'cloudfront', 'Value': distribution['DomainName']}
        p = api.create_traffic_policy(Name='edge-' + kind, Document=json.dumps(doc))['TrafficPolicy']
        instance(api, zone, p)
    for tcp in [False, True]:
        assert values(query(host, port, owner, tcp=tcp)) == {'127.0.0.1'}
        assert values(query(host, port, owner, 'AAAA', tcp=tcp)) == {'::1'}
    address, = values(query(host, port, owner))
    response = requests.get(f'http://{address}:{urlsplit(endpoint).port}/edge',
                            headers={'Host': owner}, timeout=5)
    assert response.content == b'origin\x00\xff/edge'
    settings['IsIPV6Enabled'] = False
    updated = edge.update_distribution(Id=distribution['Id'], IfMatch=created['ETag'], DistributionConfig=settings)
    response = query(host, port, owner, 'AAAA')
    assert response.rcode() == dns.rcode.NOERROR and not response.answer
    assert values(query(host, port, owner)) == {'127.0.0.1'}
    settings['Enabled'] = False
    edge.update_distribution(Id=distribution['Id'], IfMatch=updated['ETag'], DistributionConfig=settings)
    assert query(host, port, owner).rcode() == dns.rcode.SERVFAIL
