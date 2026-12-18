import datetime as dt
import json
import time

import dns.rcode

from test_launch_templates import error
from test_route53 import change, client, record
from test_route53_dns import query, start, values
from test_route53_health import alarm, cloudwatch, create, healthy
from test_route53_traffic import instance


def test_traffic_failover_to_weighted_health_versions_rollback_restart_and_delete(emulator):
    process, endpoint, _, host, port = start(emulator)
    api, cw = client(endpoint), cloudwatch(endpoint)
    zone = api.create_hosted_zone(Name='traffic.test', CallerReference='health')['HostedZone']['Id']
    name = 'app.traffic.test'
    timestamp = dt.datetime.fromtimestamp(int(time.time() // 3600) * 3600 - 30, dt.timezone.utc)
    for alarm_name, value in [('available', 0), ('unavailable', 10)]:
        alarm(cw, name=alarm_name, Period=3600)
        cw.put_metric_data(Namespace='HealthTests', MetricData=[
            dict(MetricName=alarm_name, Timestamp=timestamp, Value=value)])
    primary_check = create(api, reference='primary', name='available')['Id']
    secondary_check = create(api, reference='secondary', name='available')['Id']
    # AWS failover branches use HealthCheck (not HealthCheckId) alongside the
    # EndpointReference and boolean EvaluateTargetHealth in Primary/Secondary.
    primary = dict(EndpointReference='primary', HealthCheck=primary_check, EvaluateTargetHealth=False)
    secondary = dict(EndpointReference='secondary', HealthCheck=secondary_check, EvaluateTargetHealth=False)
    doc = dict(AWSPolicyFormatVersion='2015-10-01', RecordType='A', StartRule='route',
               Endpoints={'primary': {'Type': 'value', 'Value': '192.0.2.1'},
                          'secondary': {'Type': 'value', 'Value': '192.0.2.2'}},
               Rules={'route': dict(RuleType='failover', Primary=primary, Secondary=secondary)})
    first_document = json.dumps(doc)
    policy = api.create_traffic_policy(Name='health', Document=first_document)['TrafficPolicy']
    item = instance(api, zone, policy)['TrafficPolicyInstance']
    iid = item['Id']
    change(api, zone, ('CREATE', record('unrelated.traffic.test')))

    def answers(address, ttl=47):
        for _ in range(4):
            for tcp in [False, True]:
                response = query(host, port, name, tcp=tcp)
                assert values(response) == {address}
                assert response.answer[0].ttl == ttl
            response = api.test_dns_answer(HostedZoneId=zone, RecordName=name, RecordType='A')
            assert response['ResponseCode'] == 'NOERROR'
            assert response['RecordData'] == [address]

    def availability(primary_ok, secondary_ok):
        for identifier, available in [(primary_check, primary_ok), (secondary_check, secondary_ok)]:
            api.update_health_check(HealthCheckId=identifier, AlarmIdentifier=dict(
                Name='available' if available else 'unavailable', Region='us-east-1'))
            assert healthy(api, identifier) is available

    rows = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    managed = [row for row in rows if row['Name'] == name + '.']
    assert len(managed) == 2
    assert {row['Failover']: row['HealthCheckId'] for row in managed} == {
        'PRIMARY': primary_check, 'SECONDARY': secondary_check}
    assert all(row['TrafficPolicyInstanceId'] == iid for row in managed)
    for primary_ok, secondary_ok, address in [
            (True, True, '192.0.2.1'), (True, False, '192.0.2.1'),
            (False, False, '192.0.2.1'), (False, True, '192.0.2.2')]:
        availability(primary_ok, secondary_ok)
        answers(address)

    # Weighted Items use the same branch fields with an additional Weight.
    doc['Rules']['route'] = dict(RuleType='weighted', Items=[
        dict(primary, Weight=10), dict(secondary, Weight=0)])
    weighted_document = json.dumps(doc)
    second = api.create_traffic_policy_version(Id=policy['Id'], Document=weighted_document)['TrafficPolicy']
    assert second['Version'] == 2
    assert api.get_traffic_policy_instance(Id=iid)['TrafficPolicyInstance'] == item
    assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == rows
    answers('192.0.2.2')
    updated = api.update_traffic_policy_instance(
        Id=iid, TTL=123, TrafficPolicyId=policy['Id'], TrafficPolicyVersion=2)['TrafficPolicyInstance']
    assert updated['TrafficPolicyVersion'] == 2 and updated['TTL'] == 123
    assert updated['State'] == 'Applied'
    weighted_rows = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    managed = [row for row in weighted_rows if row['Name'] == name + '.']
    assert len(managed) == 2
    assert {row['HealthCheckId']: row['Weight'] for row in managed} == {
        primary_check: 10, secondary_check: 0}
    assert all(row['TrafficPolicyInstanceId'] == iid and 'Failover' not in row for row in managed)
    answers('192.0.2.2', 123)
    availability(False, False)
    answers('192.0.2.1', 123)
    availability(True, True)
    answers('192.0.2.1', 123)
    availability(False, True)
    answers('192.0.2.2', 123)

    # Document storage accepts the ID; materializing a missing check must roll
    # back both instance metadata and all previously managed record sets.
    doc['Rules']['route']['Items'][1]['HealthCheck'] = 'missing'
    third = api.create_traffic_policy_version(Id=policy['Id'], Document=json.dumps(doc))['TrafficPolicy']
    assert third['Version'] == 3
    error('InvalidChangeBatch', api.update_traffic_policy_instance,
          Id=iid, TTL=999, TrafficPolicyId=policy['Id'], TrafficPolicyVersion=3)
    assert api.get_traffic_policy_instance(Id=iid)['TrafficPolicyInstance'] == updated
    assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == weighted_rows
    answers('192.0.2.2', 123)

    checks = [api.get_health_check(HealthCheckId=identifier)['HealthCheck']
              for identifier in [primary_check, secondary_check]]
    process.terminate()
    process.wait(timeout=10)
    _, _, _, host, port = start(emulator)
    assert api.get_traffic_policy_instance(Id=iid)['TrafficPolicyInstance'] == updated
    assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == weighted_rows
    for version, document in [(1, first_document), (2, weighted_document)]:
        assert api.get_traffic_policy(Id=policy['Id'], Version=version)['TrafficPolicy']['Document'] == document
    assert [api.get_health_check(HealthCheckId=identifier)['HealthCheck']
            for identifier in [primary_check, secondary_check]] == checks
    assert not healthy(api, primary_check) and healthy(api, secondary_check)
    answers('192.0.2.2', 123)
    availability(True, True)
    answers('192.0.2.1', 123)

    api.delete_traffic_policy_instance(Id=iid)
    assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == [
        row for row in weighted_rows if row['Name'] != name + '.']
    for tcp in [False, True]:
        assert query(host, port, name, tcp=tcp).rcode() == dns.rcode.NXDOMAIN
        assert values(query(host, port, 'unrelated.traffic.test', tcp=tcp)) == {'192.0.2.10'}
    response = api.test_dns_answer(HostedZoneId=zone, RecordName=name, RecordType='A')
    assert response['ResponseCode'] == 'NXDOMAIN' and response['RecordData'] == []
    assert api.get_traffic_policy_instance_count()['TrafficPolicyInstanceCount'] == 0
    error('NoSuchTrafficPolicyInstance', api.get_traffic_policy_instance, Id=iid)
    for version in [1, 2, 3]:
        api.delete_traffic_policy(Id=policy['Id'], Version=version)
    for identifier in [primary_check, secondary_check]:
        api.delete_health_check(HealthCheckId=identifier)


def test_latency_health_prefers_nearest_available_region_on_udp_tcp_and_api(emulator):
    _, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='traffic.test', CallerReference='regional')['HostedZone']['Id']
    alarm(cloudwatch(endpoint))
    check = create(api, Disabled=True)['Id']
    doc = dict(AWSPolicyFormatVersion='2015-10-01', RecordType='A', StartRule='route',
               Endpoints={key: {'Type': 'value', 'Value': address} for key, address in
                          [('far', '192.0.2.3'), ('near', '192.0.2.2'), ('local', '192.0.2.1')]},
               Rules={'route': {'RuleType': 'latency', 'Regions': [
                   {'Region': 'ap-southeast-2', 'EndpointReference': 'far'},
                   {'Region': 'us-east-2', 'EndpointReference': 'near'},
                   {'Region': 'us-east-1', 'EndpointReference': 'local', 'HealthCheck': check}]}})
    policy = api.create_traffic_policy(Name='regional', Document=json.dumps(doc))['TrafficPolicy']
    instance(api, zone, policy)
    name = 'app.traffic.test'
    for inverted, expected in [(False, '192.0.2.1'), (True, '192.0.2.2'), (False, '192.0.2.1')]:
        api.update_health_check(HealthCheckId=check, Inverted=inverted)
        for tcp in (False, True):
            assert values(query(host, port, name, tcp=tcp)) == {expected}
        assert api.test_dns_answer(HostedZoneId=zone, RecordName=name, RecordType='A')['RecordData'] == [expected]


def test_geo_health_falls_back_through_matching_locations_on_udp_tcp_and_api(emulator):
    _, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='traffic.test', CallerReference='geo')['HostedZone']['Id']
    alarm(cloudwatch(endpoint))
    checks = {key: create(api, reference=key, Disabled=True)['Id']
              for key in ['state', 'country', 'continent', 'default']}
    addresses = dict(state='192.0.2.1', country='192.0.2.2',
                     continent='192.0.2.3', default='192.0.2.4')
    # Local queries originate in Virginia. Input order must not choose the match.
    locations = [dict(Country='*', EndpointReference='default'),
                 dict(Continent='NA', EndpointReference='continent'),
                 dict(Country='US', EndpointReference='country'),
                 dict(Country='US', Subdivision='VA', EndpointReference='state')]
    for location in locations:
        location['HealthCheck'] = checks[location['EndpointReference']]
    doc = dict(AWSPolicyFormatVersion='2015-10-01', RecordType='A', StartRule='geo',
               Endpoints={key: dict(Type='value', Value=address)
                          for key, address in addresses.items()},
               Rules={'geo': dict(RuleType='geo', Locations=locations)})
    policy = api.create_traffic_policy(Name='geo', Document=json.dumps(doc))['TrafficPolicy']
    instance(api, zone, policy)
    # Fail through state -> country -> continent -> default; if all are unhealthy,
    # Route 53 returns the most specific matching location anyway.
    for unavailable, expected in [([], 'state'), (['state'], 'country'),
                                  (['state', 'country'], 'continent'),
                                  (['state', 'country', 'continent'], 'default'),
                                  (list(checks), 'state'), ([], 'state')]:
        for key, check in checks.items():
            api.update_health_check(HealthCheckId=check, Inverted=key in unavailable)
            assert healthy(api, check) is (key not in unavailable)
        for tcp in (False, True):
            response = query(host, port, 'app.traffic.test', tcp=tcp)
            assert response.rcode() == dns.rcode.NOERROR
            assert values(response) == {addresses[expected]}
        response = api.test_dns_answer(
            HostedZoneId=zone, RecordName='app.traffic.test', RecordType='A')
        assert response['ResponseCode'] == 'NOERROR'
        assert response['RecordData'] == [addresses[expected]]


def test_geoproximity_local_zone_groups_health_and_bias(emulator):
    _, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='traffic.test', CallerReference='groups')['HostedZone']['Id']
    alarm(cloudwatch(endpoint))
    check = create(api, Disabled=True)['Id']
    # The two Atlanta groups share a city. Bias selects the second while healthy.
    locations = [
        dict(EndpointReference='first', Location=dict(Type='LocalZone',
             LocationName='aws:route53:us-east-1-atl-1a')),
        dict(EndpointReference='second', Location=dict(Type='LocalZone',
             LocationName='aws:route53:us-east-1-atl-2b'), Bias=50, HealthCheck=check)]
    doc = dict(AWSPolicyFormatVersion='2023-05-09', RecordType='A', StartRule='geo',
               Endpoints={'first': {'Type': 'value', 'Value': '192.0.2.1'},
                          'second': {'Type': 'value', 'Value': '192.0.2.2'}},
               Rules={'geo': {'RuleType': 'geoproximity', 'GeoproximityLocations': locations}})
    policy = api.create_traffic_policy(Name='groups', Document=json.dumps(doc))['TrafficPolicy']
    instance(api, zone, policy)
    rows = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    assert {row['GeoProximityLocation']['LocalZoneGroup'] for row in rows
            if 'GeoProximityLocation' in row} == {'us-east-1-atl-1', 'us-east-1-atl-2'}
    for inverted, expected in [(False, '192.0.2.2'), (True, '192.0.2.1'), (False, '192.0.2.2')]:
        api.update_health_check(HealthCheckId=check, Inverted=inverted)
        for tcp in (False, True):
            assert values(query(host, port, 'app.traffic.test', tcp=tcp)) == {expected}
    locations[1]['Location']['LocationName'] = 'aws:route53:us-east-1-atl-1a'
    error('InvalidTrafficPolicyDocument', api.create_traffic_policy_version,
          Id=policy['Id'], Document=json.dumps(doc))
