import json

import dns.rcode
import pytest

from test_route53 import client, error
from test_route53_dns import query, start, values
from test_route53_traffic import instance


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
