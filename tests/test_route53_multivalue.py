import json

from test_route53 import change, client, error, record
from test_route53_dns import query, start, values
from test_route53_health import alarm, cloudwatch, create, healthy
from test_route53_traffic import instance


def multivalue(name, identifier, address):
    return dict(record(name, values=(address,)), SetIdentifier=identifier, MultiValueAnswer=True)


def test_multivalue_healthy_selection_limit_randomness_fallback_and_restart(emulator):
    process, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='multivalue.test', CallerReference='pool')['HostedZone']['Id']
    name = 'app.multivalue.test'
    alarm(cloudwatch(endpoint))
    check = create(api, Disabled=True)['Id']
    failed = create(api, reference='failed', Disabled=True, Inverted=True)['Id']
    assert healthy(api, check) and not healthy(api, failed)
    records = [dict(multivalue(name, f'node-{i:02}', f'192.0.2.{i}'), HealthCheckId=check)
               for i in range(1, 11)]
    records.append(dict(multivalue(name, 'failed', '192.0.2.11'), HealthCheckId=failed))
    records.append(multivalue(name, 'unchecked', '192.0.2.12'))
    change(api, zone, *[('CREATE', row) for row in records])
    stored = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    pool = [row for row in stored if row['Name'] == name + '.']
    assert len(pool) == 12
    assert all(row['MultiValueAnswer'] for row in pool)
    assert {row['SetIdentifier'] for row in pool} == {row['SetIdentifier'] for row in records}

    def answers(eligible):
        for transport in ['udp', 'tcp', 'api']:
            observed = set()
            selections = set()
            for _ in range(32):
                if transport == 'api':
                    answer = api.test_dns_answer(HostedZoneId=zone, RecordName=name, RecordType='A')
                    assert answer['ResponseCode'] == 'NOERROR'
                    selected = set(answer['RecordData'])
                    assert len(answer['RecordData']) == len(selected)
                else:
                    answer = query(host, port, name, tcp=transport == 'tcp')
                    selected = values(answer)
                    assert answer.answer[0].ttl == 60
                assert len(selected) == min(8, len(eligible))
                assert selected <= eligible
                observed.update(selected)
                selections.add(frozenset(selected))
            assert observed == eligible
            if len(eligible) > 8:
                assert len(selections) > 1

    answers({f'192.0.2.{i}' for i in range(1, 11)} | {'192.0.2.12'})
    api.update_health_check(HealthCheckId=check, Inverted=True)
    assert not healthy(api, check)
    # Records without a health check remain eligible while checked records fail.
    answers({'192.0.2.12'})
    unchecked = records.pop()
    change(api, zone, ('DELETE', unchecked))
    # With no healthy records, Route 53 returns up to eight unhealthy records.
    answers({f'192.0.2.{i}' for i in range(1, 12)})
    stored = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    process.terminate()
    process.wait(timeout=10)
    _, _, _, host, port = start(emulator)
    assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == stored
    assert not healthy(api, check) and not healthy(api, failed)
    answers({f'192.0.2.{i}' for i in range(1, 12)})
    api.update_health_check(HealthCheckId=failed, Inverted=False)
    answers({'192.0.2.11'})
    api.update_health_check(HealthCheckId=check, Inverted=False)
    answers({f'192.0.2.{i}' for i in range(1, 12)})


def test_multivalue_validation_atomic_batches_identity_and_exact_delete(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='multivalue.test', CallerReference='validation')['HostedZone']['Id']
    name = 'app.multivalue.test'
    first = multivalue(name, 'first', '192.0.2.1')
    second = multivalue(name, 'second', '192.0.2.2')
    change(api, zone, ('CREATE', first), ('CREATE', second))
    stored = api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
    marker = record('marker.multivalue.test')
    alias = dict(Name=name, Type='A', SetIdentifier='alias', MultiValueAnswer=True,
                 AliasTarget=dict(HostedZoneId=zone.split('/')[-1], DNSName='target.multivalue.test',
                                  EvaluateTargetHealth=False))
    for invalid in [
        {key: value for key, value in first.items() if key != 'SetIdentifier'},
        dict(first, Weight=1), dict(first, Failover='PRIMARY'), dict(first, Region='us-east-1'),
        dict(first, GeoLocation={'CountryCode': 'US'}),
        dict(first, ResourceRecords=[{'Value': '192.0.2.1'}, {'Value': '192.0.2.2'}]),
        dict(first, HealthCheckId='missing'), alias, record(name),
    ]:
        error('InvalidChangeBatch', lambda: change(api, zone, ('CREATE', marker), ('UPSERT', invalid)))
        assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == stored
    error('InvalidChangeBatch', lambda: change(api, zone, ('CREATE', first)))
    for invalid in [dict(first, MultiValueAnswer=False), dict(first, TTL=99),
                    dict(first, ResourceRecords=[{'Value': '192.0.2.99'}])]:
        error('InvalidChangeBatch', lambda: change(api, zone, ('CREATE', marker), ('DELETE', invalid)))
        assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == stored
    listed = [row for row in stored if row['Name'] == name + '.']
    change(api, zone, *[('DELETE', row) for row in listed])
    change(api, zone, *[('CREATE', row) for row in listed])
    assert api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'] == stored


def test_traffic_multivalue_health_version_update_restart_and_delete(emulator):
    process, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='traffic.test', CallerReference='multivalue')['HostedZone']['Id']
    alarm(cloudwatch(endpoint))
    check = create(api, Disabled=True, Inverted=True)['Id']
    doc = {'AWSPolicyFormatVersion': '2015-10-01', 'RecordType': 'A',
           'Endpoints': {'first': {'Type': 'value', 'Value': '192.0.2.1'},
                         'second': {'Type': 'value', 'Value': '192.0.2.2'}},
           'StartRule': 'pool', 'Rules': {'pool': {'RuleType': 'multivalue', 'Items': [
               {'EndpointReference': 'first', 'HealthCheck': check},
               {'EndpointReference': 'second'}]}}}
    policy = api.create_traffic_policy(Name='multivalue', Document=json.dumps(doc))['TrafficPolicy']
    owned = instance(api, zone, policy)['TrafficPolicyInstance']
    name = owned['Name']

    def answers(expected):
        for tcp in [False, True]:
            assert values(query(host, port, name, tcp=tcp)) == expected
        result = api.test_dns_answer(HostedZoneId=zone, RecordName=name, RecordType='A')
        assert result['ResponseCode'] == 'NOERROR'
        assert set(result['RecordData']) == expected

    rows = [row for row in api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets']
            if row['Name'] == name]
    assert len(rows) == 2
    assert all(row['MultiValueAnswer'] and row['TrafficPolicyInstanceId'] == owned['Id'] for row in rows)
    assert next(row for row in rows if row['ResourceRecords'] == [{'Value': '192.0.2.1'}])['HealthCheckId'] == check
    answers({'192.0.2.2'})
    api.update_health_check(HealthCheckId=check, Inverted=False)
    answers({'192.0.2.1', '192.0.2.2'})
    doc['Endpoints']['second']['Value'] = '192.0.2.3'
    api.create_traffic_policy_version(Id=policy['Id'], Document=json.dumps(doc))
    answers({'192.0.2.1', '192.0.2.2'})
    api.update_traffic_policy_instance(Id=owned['Id'], TTL=47,
                                       TrafficPolicyId=policy['Id'], TrafficPolicyVersion=2)
    answers({'192.0.2.1', '192.0.2.3'})
    process.terminate()
    process.wait(timeout=10)
    _, _, _, host, port = start(emulator)
    answers({'192.0.2.1', '192.0.2.3'})
    api.delete_traffic_policy_instance(Id=owned['Id'])
    assert not values(query(host, port, name))
    assert not any(row['Name'] == name for row in
                   api.list_resource_record_sets(HostedZoneId=zone)['ResourceRecordSets'])
