import datetime as dt
import json
import time

import dns.rcode

from test_launch_templates import error
from test_route53 import change, client, record
from test_route53_dns import query, start, values
from test_route53_health import alarm, cloudwatch, create, healthy
from test_route53_traffic import instance


def test_nested_traffic_health_versions_ownership_rollback_restart_and_delete(emulator):
    process, endpoint, _, host, port = start(emulator)
    api, cw = client(endpoint), cloudwatch(endpoint)
    zone = api.create_hosted_zone(Name='traffic.test', CallerReference='nested')['HostedZone']['Id']
    name = 'app.traffic.test'
    timestamp = dt.datetime.fromtimestamp(int(time.time() // 3600) * 3600 - 30, dt.timezone.utc)
    for alarm_name, value in [('available', 0), ('unavailable', 10)]:
        alarm(cw, name=alarm_name, Period=3600)
        cw.put_metric_data(Namespace='HealthTests', MetricData=[
            dict(MetricName=alarm_name, Timestamp=timestamp, Value=value)])
    first_check = create(api, reference='first', name='unavailable')['Id']
    second_check = create(api, reference='second', name='available')['Id']
    doc = dict(
        AWSPolicyFormatVersion='2015-10-01', RecordType='A', StartRule='route',
        Endpoints={'first': {'Type': 'value', 'Value': '192.0.2.1'},
                   'second': {'Type': 'value', 'Value': '192.0.2.2'},
                   'fallback': {'Type': 'value', 'Value': '192.0.2.3'}},
        Rules={'route': dict(RuleType='failover',
                             Primary=dict(RuleReference='pool', EvaluateTargetHealth=True),
                             Secondary=dict(EndpointReference='fallback')),
               'pool': dict(RuleType='weighted', Items=[
                   dict(EndpointReference='first', Weight=10, HealthCheck=first_check),
                   dict(EndpointReference='second', Weight=0, HealthCheck=second_check)])})
    nested_document = json.dumps(doc)
    policy = api.create_traffic_policy(Name='nested', Document=nested_document)['TrafficPolicy']
    item = instance(api, zone, policy)['TrafficPolicyInstance']
    iid = item['Id']
    change(api, zone, ('CREATE', record('unrelated.traffic.test')))

    def answers(address, ttl=47):
        for _ in range(4):
            for tcp in [False, True]:
                response = query(host, port, name, tcp=tcp)
                assert response.rcode() == dns.rcode.NOERROR
                assert values(response) == {address}
                assert response.answer[0].ttl == ttl
            response = api.test_dns_answer(HostedZoneId=zone, RecordName=name, RecordType='A')
            assert response['ResponseCode'] == 'NOERROR'
            assert response['RecordData'] == [address]

    rows = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    managed = [row for row in rows if row.get('TrafficPolicyInstanceId') == iid]
    roots = [row for row in managed if row['Name'] == name + '.']
    assert len(roots) == 2 and len(managed) == 4
    primary = next(row for row in roots if row['Failover'] == 'PRIMARY')
    secondary = next(row for row in roots if row['Failover'] == 'SECONDARY')
    target = primary['AliasTarget']
    assert target['HostedZoneId'].split('/')[-1] == zone.split('/')[-1]
    assert target['EvaluateTargetHealth'] is True
    assert target['DNSName'] != name + '.' and target['DNSName'].endswith('.traffic.test.')
    assert secondary['ResourceRecords'] == [{'Value': '192.0.2.3'}]
    children = [row for row in managed if row['Name'] == target['DNSName']]
    assert len(children) == 2
    assert {row['HealthCheckId']: row['Weight'] for row in children} == {
        first_check: 10, second_check: 0}
    assert all(row['TTL'] == 47 for row in children)
    assert not healthy(api, first_check) and healthy(api, second_check)
    answers('192.0.2.2')

    # Both pool members unhealthy must make the parent choose its literal
    # secondary, even though a direct weighted query would fail open.
    api.update_health_check(HealthCheckId=second_check, Inverted=True)
    assert not healthy(api, second_check)
    answers('192.0.2.3')
    api.update_health_check(HealthCheckId=first_check, Inverted=True)
    assert healthy(api, first_check)
    answers('192.0.2.1')
    api.update_health_check(HealthCheckId=first_check, Inverted=False)
    api.update_health_check(HealthCheckId=second_check, Inverted=False, Disabled=True,
                            AlarmIdentifier=dict(Name='unavailable', Region='us-east-1'))
    assert not healthy(api, first_check) and healthy(api, second_check)
    answers('192.0.2.2')
    api.update_health_check(HealthCheckId=second_check, Disabled=False)
    assert not healthy(api, second_check)
    answers('192.0.2.3')

    # Generated child names are managed just like the public entry point.
    for action in ['DELETE', 'UPSERT']:
        child = {key: value for key, value in children[0].items()
                 if key != 'TrafficPolicyInstanceId'}
        if action == 'UPSERT':
            child['ResourceRecords'] = [{'Value': '192.0.2.99'}]
        error('InvalidChangeBatch', api.change_resource_record_sets, HostedZoneId=zone,
              ChangeBatch={'Changes': [{'Action': action, 'ResourceRecordSet': child}]})
        assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == rows
    answers('192.0.2.3')

    flat = dict(AWSPolicyFormatVersion='2015-10-01', RecordType='A', StartEndpoint='flat',
                Endpoints={'flat': {'Type': 'value', 'Value': '192.0.2.4'}})
    flat_document = json.dumps(flat)
    assert api.create_traffic_policy_version(
        Id=policy['Id'], Document=flat_document)['TrafficPolicy']['Version'] == 2
    assert api.get_traffic_policy_instance(Id=iid)['TrafficPolicyInstance'] == item
    assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == rows
    answers('192.0.2.3')
    updated = api.update_traffic_policy_instance(
        Id=iid, TTL=123, TrafficPolicyId=policy['Id'], TrafficPolicyVersion=2)['TrafficPolicyInstance']
    assert updated['State'] == 'Applied' and updated['TrafficPolicyVersion'] == 2
    flat_rows = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    flat_managed = [row for row in flat_rows if row.get('TrafficPolicyInstanceId') == iid]
    assert len(flat_managed) == 1 and flat_managed[0]['Name'] == name + '.'
    assert not any(row['Name'] == target['DNSName'] for row in flat_rows)
    answers('192.0.2.4', 123)
    updated = api.update_traffic_policy_instance(
        Id=iid, TTL=123, TrafficPolicyId=policy['Id'], TrafficPolicyVersion=1)['TrafficPolicyInstance']
    assert updated['State'] == 'Applied' and updated['TrafficPolicyVersion'] == 1
    restored_rows = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    restored_managed = [row for row in restored_rows if row.get('TrafficPolicyInstanceId') == iid]
    assert len(restored_managed) == 4
    answers('192.0.2.3', 123)

    doc['Rules']['pool']['Items'][1]['HealthCheck'] = 'missing-child-health-check'
    assert api.create_traffic_policy_version(
        Id=policy['Id'], Document=json.dumps(doc))['TrafficPolicy']['Version'] == 3
    error('InvalidChangeBatch', api.update_traffic_policy_instance,
          Id=iid, TTL=999, TrafficPolicyId=policy['Id'], TrafficPolicyVersion=3)
    assert api.get_traffic_policy_instance(Id=iid)['TrafficPolicyInstance'] == updated
    assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == restored_rows
    answers('192.0.2.3', 123)

    checks = [api.get_health_check(HealthCheckId=identifier)['HealthCheck']
              for identifier in [first_check, second_check]]
    process.terminate()
    process.wait(timeout=10)
    _, _, _, host, port = start(emulator)
    assert api.get_traffic_policy_instance(Id=iid)['TrafficPolicyInstance'] == updated
    assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == restored_rows
    for version, document in [(1, nested_document), (2, flat_document)]:
        assert api.get_traffic_policy(Id=policy['Id'], Version=version)['TrafficPolicy']['Document'] == document
    assert [api.get_health_check(HealthCheckId=identifier)['HealthCheck']
            for identifier in [first_check, second_check]] == checks
    answers('192.0.2.3', 123)
    api.update_health_check(HealthCheckId=first_check, Disabled=True)
    assert healthy(api, first_check)
    answers('192.0.2.1', 123)

    api.delete_traffic_policy_instance(Id=iid)
    assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == [
        row for row in restored_rows if row.get('TrafficPolicyInstanceId') != iid]
    for removed_name in {row['Name'] for row in restored_managed}:
        for tcp in [False, True]:
            assert query(host, port, removed_name, tcp=tcp).rcode() == dns.rcode.NXDOMAIN
        response = api.test_dns_answer(HostedZoneId=zone, RecordName=removed_name, RecordType='A')
        assert response['ResponseCode'] == 'NXDOMAIN' and response['RecordData'] == []
    for tcp in [False, True]:
        assert values(query(host, port, 'unrelated.traffic.test', tcp=tcp)) == {'192.0.2.10'}
    assert api.get_traffic_policy_instance_count()['TrafficPolicyInstanceCount'] == 0
    error('NoSuchTrafficPolicyInstance', api.get_traffic_policy_instance, Id=iid)
    for version in [1, 2, 3]:
        api.delete_traffic_policy(Id=policy['Id'], Version=version)
    for identifier in [first_check, second_check]:
        api.delete_health_check(HealthCheckId=identifier)
