import json

import dns.rcode
import pytest

from test_route53 import change, client, error, record
from test_route53_dns import query, start, values
from test_route53_traffic import instance


@pytest.mark.parametrize('nested', [False, True])
def test_latency_regions_selection_materialization_and_lifecycle(emulator, nested):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='traffic.test', CallerReference='latency')['HostedZone']['Id']
    before = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    doc = dict(AWSPolicyFormatVersion='2015-10-01', RecordType='A', StartRule='latency',
               Endpoints={'east': {'Type': 'value', 'Value': '192.0.2.1'},
                          'west': {'Type': 'value', 'Value': '192.0.2.2'}},
               Rules={'latency': {'RuleType': 'latency', 'Regions': [
                   {'Region': 'eu-west-1', 'EndpointReference': 'west'},
                   {'Region': 'us-east-1', 'EndpointReference': 'east'}]}})
    if nested:
        doc['Rules']['latency']['Regions'][1] = {'Region': 'us-east-1', 'RuleReference': 'child'}
        doc['Rules']['child'] = {'RuleType': 'weighted', 'Items': [
            {'EndpointReference': 'east', 'Weight': 1}]}
    policy = api.create_traffic_policy(Name='latency', Document=json.dumps(doc))['TrafficPolicy']
    item = instance(api, zone, policy)['TrafficPolicyInstance']
    rows = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    managed = [row for row in rows if row.get('TrafficPolicyInstanceId') == item['Id']]
    assert len(managed) == (3 if nested else 2)
    parents = [row for row in managed if row['Name'] == 'app.traffic.test.']
    assert {row['Region'] for row in parents} == {'us-east-1', 'eu-west-1'}
    assert len({row['SetIdentifier'] for row in parents}) == 2
    east = next(row for row in parents if row['Region'] == 'us-east-1')
    if nested:
        child = next(row for row in managed if row['Name'] == east['AliasTarget']['DNSName'])
        assert child['ResourceRecords'] == [{'Value': '192.0.2.1'}]
        assert child['Weight'] == 1
        assert east['AliasTarget']['HostedZoneId'] == zone.split('/')[-1]
    else:
        assert east['ResourceRecords'] == [{'Value': '192.0.2.1'}]
    answer = api.test_dns_answer(HostedZoneId=zone, RecordName='app.traffic.test', RecordType='A')
    assert answer['ResponseCode'] == 'NOERROR' and answer['RecordData'] == ['192.0.2.1']
    doc['Endpoints']['east']['Value'] = '192.0.2.3'
    api.create_traffic_policy_version(Id=policy['Id'], Document=json.dumps(doc))
    assert api.test_dns_answer(HostedZoneId=zone, RecordName='app.traffic.test',
                               RecordType='A')['RecordData'] == ['192.0.2.1']
    api.update_traffic_policy_instance(Id=item['Id'], TTL=91,
                                      TrafficPolicyId=policy['Id'], TrafficPolicyVersion=2)
    assert api.test_dns_answer(HostedZoneId=zone, RecordName='app.traffic.test',
                               RecordType='A')['RecordData'] == ['192.0.2.3']
    rows = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    managed = [row for row in rows if row.get('TrafficPolicyInstanceId') == item['Id']]
    assert len(managed) == (3 if nested else 2)
    assert all(row['TTL'] == 91 for row in managed if 'AliasTarget' not in row)
    api.delete_traffic_policy_instance(Id=item['Id'])
    assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == before
    assert api.get_traffic_policy_instance_count()['TrafficPolicyInstanceCount'] == 0
    assert api.test_dns_answer(HostedZoneId=zone, RecordName='app.traffic.test',
                               RecordType='A')['ResponseCode'] == 'NXDOMAIN'
    for version in [1, 2]:
        api.delete_traffic_policy(Id=policy['Id'], Version=version)
    assert api.list_traffic_policies()['TrafficPolicySummaries'] == []


@pytest.mark.parametrize('regions', [
    [],
    [{'EndpointReference': 'east'}],
    [{'Region': 'invalid-region', 'EndpointReference': 'east'}],
    [{'Region': 1, 'EndpointReference': 'east'}],
    [{'Region': 'us-east-1', 'EndpointReference': 'east'},
     {'Region': 'us-east-1', 'EndpointReference': 'west'}],
], ids=['empty', 'missing-region', 'unknown-region', 'non-string-region', 'duplicate-region'])
def test_invalid_latency_regions_leave_no_policy(emulator, regions):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    doc = dict(AWSPolicyFormatVersion='2015-10-01', RecordType='A', StartRule='latency',
               Endpoints={'east': {'Type': 'value', 'Value': '192.0.2.1'},
                          'west': {'Type': 'value', 'Value': '192.0.2.2'}},
               Rules={'latency': {'RuleType': 'latency', 'Regions': regions}})
    error('InvalidTrafficPolicyDocument', api.create_traffic_policy,
          Name='invalid-latency', Document=json.dumps(doc))
    assert api.list_traffic_policies()['TrafficPolicySummaries'] == []
    assert api.get_traffic_policy_instance_count()['TrafficPolicyInstanceCount'] == 0


@pytest.mark.parametrize('rules', [
    {'root': {'RuleType': 'weighted', 'Items': [
        {'RuleReference': 'missing', 'Weight': 1}]}},
    {'root': {'RuleType': 'weighted', 'Items': [
        {'RuleReference': 'root', 'Weight': 1}]}},
    {'root': {'RuleType': 'weighted', 'Items': [
        {'RuleReference': 'child', 'Weight': 1}]},
     'child': {'RuleType': 'weighted', 'Items': [
         {'RuleReference': 'root', 'Weight': 1}]}},
    {'root': {'RuleType': 'weighted', 'Items': [
        {'RuleReference': 'child', 'EndpointReference': 'primary', 'Weight': 1}]},
     'child': {'RuleType': 'multivalue', 'Items': [{'EndpointReference': 'primary'}]}},
    {'root': {'RuleType': 'multivalue', 'Items': [{'RuleReference': 'child'}]},
     'child': {'RuleType': 'multivalue', 'Items': [{'EndpointReference': 'primary'}]}},
], ids=['missing-rule', 'self-cycle', 'indirect-cycle', 'ambiguous-reference', 'nested-multivalue-item'])
def test_invalid_traffic_rule_graph_leaves_no_policy(emulator, rules):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    doc = dict(AWSPolicyFormatVersion='2015-10-01', RecordType='AAAA', StartRule='root',
               Endpoints={'primary': {'Type': 'value', 'Value': '2001:db8::1'}}, Rules=rules)
    error('InvalidTrafficPolicyDocument', api.create_traffic_policy,
          Name='invalid-graph', Document=json.dumps(doc))
    assert api.list_traffic_policies()['TrafficPolicySummaries'] == []
    assert api.get_traffic_policy_instance_count()['TrafficPolicyInstanceCount'] == 0


def test_weighted_shared_multivalue_child_aaaa_and_unreachable_rules(emulator):
    _, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='traffic.test', CallerReference='graph')['HostedZone']['Id']
    before = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    doc = dict(AWSPolicyFormatVersion='2015-10-01', RecordType='AAAA', StartRule='root',
               Endpoints={'first': {'Type': 'value', 'Value': '2001:db8::1'},
                          'second': {'Type': 'value', 'Value': '2001:db8::2'},
                          'unused': {'Type': 'value', 'Value': '2001:db8::99'}},
               Rules={
                   'root': {'RuleType': 'weighted', 'Items': [
                       {'RuleReference': 'shared', 'Weight': 1, 'EvaluateTargetHealth': True},
                       {'RuleReference': 'shared', 'Weight': 1, 'EvaluateTargetHealth': False}]},
                   'shared': {'RuleType': 'multivalue', 'Items': [
                       {'EndpointReference': 'first'}, {'EndpointReference': 'second'}]},
                   'unused': {'RuleType': 'weighted', 'Items': [
                       {'EndpointReference': 'unused', 'Weight': 1}]}})
    policy = api.create_traffic_policy(Name='shared-graph', Document=json.dumps(doc))['TrafficPolicy']
    item = instance(api, zone, policy)['TrafficPolicyInstance']
    rows = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    managed = [row for row in rows if row.get('TrafficPolicyInstanceId') == item['Id']]
    assert len(rows) == len(before) + 4
    assert len(managed) == 4
    parents = [row for row in managed if row['Name'] == 'app.traffic.test.']
    assert len(parents) == 2
    assert all(row['Type'] == 'AAAA' and row['Weight'] == 1 for row in parents)
    assert {row['AliasTarget']['EvaluateTargetHealth'] for row in parents} == {True, False}
    assert {row['AliasTarget']['HostedZoneId'] for row in parents} == {zone.split('/')[-1]}
    targets = {row['AliasTarget']['DNSName'] for row in parents}
    assert len(targets) == 1
    children = [row for row in managed if row['Name'] in targets]
    assert len(children) == 2
    assert all(row['Type'] == 'AAAA' and row['MultiValueAnswer'] and row['TTL'] == 47
               for row in children)
    expected = {'2001:db8::1', '2001:db8::2'}
    assert {record['Value'] for row in children for record in row['ResourceRecords']} == expected
    for tcp in [False, True]:
        answer = query(host, port, 'app.traffic.test', 'AAAA', tcp=tcp)
        assert answer.rcode() == dns.rcode.NOERROR
        assert values(answer) == expected
        assert all(rrset.ttl == 47 for rrset in answer.answer)
    answer = api.test_dns_answer(HostedZoneId=zone, RecordName='app.traffic.test', RecordType='AAAA')
    assert answer['ResponseCode'] == 'NOERROR' and set(answer['RecordData']) == expected
    api.delete_traffic_policy_instance(Id=item['Id'])
    assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == before
    for tcp in [False, True]:
        assert query(host, port, 'app.traffic.test', 'AAAA', tcp=tcp).rcode() == dns.rcode.NXDOMAIN


def test_nested_cname_chain_resolves_without_exposing_intermediate_names(emulator):
    _, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='traffic.test', CallerReference='chain')['HostedZone']['Id']
    change(api, zone, ('CREATE', record('destination.traffic.test')))
    rules = {'leaf': {'RuleType': 'weighted', 'Items': [{'EndpointReference': 'target', 'Weight': 1}]}}
    child = 'leaf'
    for i in range(16):
        parent = f'chain-{i}'
        rules[parent] = {'RuleType': 'weighted', 'Items': [{'RuleReference': child, 'Weight': 1}]}
        child = parent
    doc = dict(AWSPolicyFormatVersion='2023-05-09', RecordType='CNAME', StartRule=child,
               Endpoints={'target': {'Type': 'value', 'Value': 'destination.traffic.test.'}}, Rules=rules)
    policy = api.create_traffic_policy(Name='chain', Document=json.dumps(doc))['TrafficPolicy']
    item = instance(api, zone, policy)['TrafficPolicyInstance']
    for tcp in [False, True]:
        answer = query(host, port, 'app.traffic.test', tcp=tcp)
        assert values(answer) == {'destination.traffic.test.', '192.0.2.10'}
        assert [str(rr.name) for rr in answer.answer] == ['app.traffic.test.', 'destination.traffic.test.']
        assert values(query(host, port, 'app.traffic.test', 'CNAME', tcp=tcp)) == {'destination.traffic.test.'}
    rules['extra'] = {'RuleType': 'weighted', 'Items': [{'RuleReference': child, 'Weight': 1}]}
    doc['StartRule'] = 'extra'
    error('InvalidTrafficPolicyDocument', api.create_traffic_policy_version,
          Id=policy['Id'], Document=json.dumps(doc))
    api.delete_traffic_policy_instance(Id=item['Id'])
    assert values(query(host, port, 'destination.traffic.test')) == {'192.0.2.10'}


def test_nested_policy_at_record_batch_limit_and_oversized_update_rollback(emulator):
    _, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='traffic.test', CallerReference='wide')['HostedZone']['Id']
    branches = [{'RuleReference': f'pool{i}', 'Weight': 1} for i in range(10)]
    rules = {'root': {'RuleType': 'weighted', 'Items': branches}}
    endpoints = {str(i): {'Type': 'value', 'Value': f'192.0.2.{i}'} for i in range(1, 101)}
    for branch in branches:
        rules[branch['RuleReference']] = {'RuleType': 'weighted', 'Items': [
            {'EndpointReference': str(i), 'Weight': int(i == 1)} for i in range(1, 100)]}
    doc = dict(AWSPolicyFormatVersion='2015-10-01', RecordType='A', StartRule='root',
               Endpoints=endpoints, Rules=rules)
    policy = api.create_traffic_policy(Name='wide', Document=json.dumps(doc))['TrafficPolicy']
    item = instance(api, zone, policy)['TrafficPolicyInstance']
    assert api.get_hosted_zone(Id=zone)['HostedZone']['ResourceRecordSetCount'] == 1002
    assert values(query(host, port, 'app.traffic.test')) == {'192.0.2.1'}
    rules['pool0']['Items'].append({'EndpointReference': '100', 'Weight': 1})
    api.create_traffic_policy_version(Id=policy['Id'], Document=json.dumps(doc))
    error('InvalidChangeBatch', api.update_traffic_policy_instance, Id=item['Id'], TTL=55,
          TrafficPolicyId=policy['Id'], TrafficPolicyVersion=2)
    assert api.get_traffic_policy_instance(Id=item['Id'])['TrafficPolicyInstance'] == item
    assert api.get_hosted_zone(Id=zone)['HostedZone']['ResourceRecordSetCount'] == 1002
    assert values(query(host, port, 'app.traffic.test')) == {'192.0.2.1'}
    api.delete_traffic_policy_instance(Id=item['Id'])
    assert api.get_hosted_zone(Id=zone)['HostedZone']['ResourceRecordSetCount'] == 2
