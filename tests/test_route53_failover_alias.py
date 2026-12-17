from test_launch_templates import error
from test_route53 import change, client, record
from test_route53_dns import query, start, values
from test_route53_health import alarm, cloudwatch, create
from test_route53_weighted import weighted


def test_failover_alias_checks_target_group_before_fail_open(emulator):
    _, endpoint, _, host, port = start(emulator)
    api = client(endpoint)
    zone = api.create_hosted_zone(Name='alias-ha.test', CallerReference='ha')['HostedZone']['Id']
    alarm(cloudwatch(endpoint))
    child = create(api, reference='child', Disabled=True, Inverted=True)['Id']
    parent = create(api, reference='parent', Disabled=True)['Id']
    pool = 'pool.alias-ha.test'
    target = dict(HostedZoneId=zone.split('/')[-1], EvaluateTargetHealth=True)
    app = 'app.alias-ha.test'
    first = dict(weighted(pool, 'first', 5, '192.0.2.1'), HealthCheckId=child)
    second = dict(weighted(pool, 'second', 0, '192.0.2.2'), HealthCheckId=child)
    backup = dict(record('backup.alias-ha.test', values=['192.0.2.3']), HealthCheckId=parent)
    middle = dict(Name='middle.alias-ha.test', Type='A', AliasTarget=dict(target, DNSName=pool))
    primary = dict(Name=app, Type='A', SetIdentifier='z', Failover='PRIMARY',
                   HealthCheckId=parent, AliasTarget=dict(target, DNSName=middle['Name']))
    secondary = dict(Name=app, Type='A', SetIdentifier='a', Failover='SECONDARY',
                     AliasTarget=dict(target, DNSName=backup['Name']))
    change(api, zone, *(('CREATE', row) for row in [first, second, backup, middle, primary, secondary]))

    def answer(address):
        for tcp in [True, False]:
            assert values(query(host, port, app, tcp=tcp)) == {address}
        assert api.test_dns_answer(HostedZoneId=zone, RecordName=app, RecordType='A')['RecordData'] == [address]

    # The pool itself fails open, but its parent must choose the healthy secondary.
    assert values(query(host, port, pool)) == {'192.0.2.1'}
    answer('192.0.2.3')
    api.update_health_check(HealthCheckId=child, Inverted=False)
    answer('192.0.2.1')
    api.update_health_check(HealthCheckId=child, Inverted=True)
    change(api, zone, ('UPSERT', weighted(pool, 'second', 0, '192.0.2.2')))
    answer('192.0.2.2')
    change(api, zone, ('UPSERT', dict(primary, HealthCheckId=child)))
    answer('192.0.2.3')
    api.update_health_check(HealthCheckId=parent, Inverted=True)
    answer('192.0.2.2')
    invalid = dict(primary, AliasTarget=dict(primary['AliasTarget'], EvaluateTargetHealth=False))
    error('InvalidChangeBatch', lambda: change(api, zone, ('UPSERT', invalid)))
    answer('192.0.2.2')
