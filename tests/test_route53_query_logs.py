"""Public hosted zone query logging through the native DNS listener."""
from test_launch_templates import error
from test_route53 import client, change, record
from test_route53_dns import start, query, values
from test_sns import client as sdk

GROUP = '/aws/route53/local'
ARN = 'arn:aws:logs:us-east-1:000000000000:log-group:' + GROUP


def zone(api, name):
    return api.create_hosted_zone(Name=name, CallerReference=name)['HostedZone']['Id'].split('/')[-1]


def test_log_delivery_restart_and_delete(emulator):
    process, endpoint, _, host, port = start(emulator)
    api, logs = client(endpoint), sdk(endpoint, 'logs')
    zid = zone(api, 'logging.test')
    change(api, zid, ('CREATE', record('app.logging.test')))
    args = dict(HostedZoneId=zid, CloudWatchLogsLogGroupArn=ARN)
    error('NoSuchCloudWatchLogsLogGroup', api.create_query_logging_config, **args)
    logs.create_log_group(logGroupName=GROUP)
    result = api.create_query_logging_config(**args)
    key = result['QueryLoggingConfig']['Id']
    assert result['Location'].endswith('/queryloggingconfig/' + key)
    assert result['QueryLoggingConfig'] == dict(args, Id=key)
    error('QueryLoggingConfigAlreadyExists', api.create_query_logging_config, **args)
    assert values(query(host, port, 'app.logging.test')) == {'192.0.2.10'}
    process.kill()
    process.wait(timeout=10)
    _, endpoint, _, host, port = start(emulator)
    api, logs = client(endpoint), sdk(endpoint, 'logs')
    assert api.get_query_logging_config(Id=key)['QueryLoggingConfig'] == dict(args, Id=key)
    query(host, port, 'missing.logging.test', 'AAAA', tcp=True)

    def events():
        return [e['message'].split() for e in logs.get_log_events(
            logGroupName=GROUP, logStreamName=zid + '/LOC1')['events']]

    rows = events()
    assert [r[2:7] for r in rows] == [
        [zid, 'app.logging.test', 'A', 'NOERROR', 'UDP'],
        [zid, 'missing.logging.test', 'AAAA', 'NXDOMAIN', 'TCP']]
    assert all(row[0] == '1.0' and row[7:] == ['LOC1', '127.0.0.1', '-'] for row in rows)
    api.delete_query_logging_config(Id=key)
    error('NoSuchQueryLoggingConfig', api.get_query_logging_config, Id=key)
    error('NoSuchQueryLoggingConfig', api.delete_query_logging_config, Id=key)
    query(host, port, 'app.logging.test')
    assert events() == rows


def test_log_paging_scope_and_zone_removal(emulator):
    _, endpoint, _, host, port = start(emulator)
    api, logs = client(endpoint), sdk(endpoint, 'logs')
    logs.create_log_group(logGroupName=GROUP)
    zones = [zone(api, name) for name in ('one.test', 'two.test')]
    configs = [api.create_query_logging_config(HostedZoneId=z, CloudWatchLogsLogGroupArn=ARN + ':*')['QueryLoggingConfig'] for z in zones]
    first = api.list_query_logging_configs(MaxResults='1')
    token = first['NextToken']
    last = api.list_query_logging_configs(NextToken=token)
    assert 'NextToken' not in last
    assert first['QueryLoggingConfigs'] + last['QueryLoggingConfigs'] == sorted(configs, key=lambda c: c['Id'])
    assert api.list_query_logging_configs(HostedZoneId=zones[0])['QueryLoggingConfigs'] == configs[:1]
    other = client(endpoint, key='222222222222')
    assert other.list_query_logging_configs()['QueryLoggingConfigs'] == []
    error('InvalidPaginationToken', other.list_query_logging_configs, NextToken=token)
    error('NoSuchQueryLoggingConfig', other.get_query_logging_config, Id=configs[0]['Id'])
    error('InvalidInput', api.list_query_logging_configs, MaxResults='0')
    error('InvalidInput', api.create_query_logging_config, HostedZoneId=zones[0],
          CloudWatchLogsLogGroupArn=ARN.replace('us-east-1', 'us-west-2'))
    api.delete_hosted_zone(Id=zones[0])
    assert api.list_query_logging_configs()['QueryLoggingConfigs'] == configs[1:]
    error('NoSuchHostedZone', api.list_query_logging_configs, HostedZoneId=zones[0])
    logs.delete_log_group(logGroupName=GROUP)
    assert values(query(host, port, 'two.test', 'NS'))
    assert not logs.describe_log_groups(logGroupNamePrefix=GROUP)['logGroups']


def test_private_zone_rejected_and_public_subnet_logged(emulator):
    import dns.edns
    import dns.message
    import dns.query

    _, endpoint, _, host, port = start(emulator)
    api, logs = client(endpoint), sdk(endpoint, 'logs')
    logs.create_log_group(logGroupName=GROUP)
    vpc = sdk(endpoint, 'ec2').create_vpc(CidrBlock='10.85.0.0/16')['Vpc']['VpcId']
    private = api.create_hosted_zone(Name='private.test', CallerReference='private',
        VPC={'VPCId': vpc, 'VPCRegion': 'us-east-1'})['HostedZone']['Id']
    error('InvalidInput', api.create_query_logging_config, HostedZoneId=private, CloudWatchLogsLogGroupArn=ARN)
    public = zone(api, 'public.test')
    api.create_query_logging_config(HostedZoneId=public, CloudWatchLogsLogGroupArn=ARN)
    request = dns.message.make_query('public.test', 'NS', options=[dns.edns.ECSOption('192.0.2.34', 24)])
    assert values(dns.query.udp(request, host, port=port, timeout=5))
    events = logs.get_log_events(logGroupName=GROUP, logStreamName=public + '/LOC1')['events']
    assert len(events) == 1 and events[0]['message'].endswith(' 192.0.2.0/24')


def test_public_query_log_only_receives_retried_names(emulator):
    from test_route53_fallback import resolve

    _, endpoint, _ = emulator()
    api, logs = client(endpoint), sdk(endpoint, 'logs')
    logs.create_log_group(logGroupName=GROUP)
    vpc = {'VPCId': sdk(endpoint, 'ec2').create_vpc(CidrBlock='10.88.0.0/16')['Vpc']['VpcId'],
           'VPCRegion': 'us-east-1'}
    public = zone(api, 'split.test')
    api.create_query_logging_config(HostedZoneId=public, CloudWatchLogsLogGroupArn=ARN)
    private = api.create_hosted_zone(Name='split.test', CallerReference='internal', VPC=vpc,
        HostedZoneConfig={'HostedZoneTier': 'ADVANCED'}, EnablePublicDNSFallback=True)['HostedZone']['Id']
    change(api, private, ('CREATE', record('internal.split.test')),
           ('CREATE', record('alias.split.test', 'CNAME', ('target.split.test.',))))
    change(api, public, ('CREATE', record('target.split.test')))
    assert values(resolve(endpoint, vpc, 'internal.split.test')) == {'192.0.2.10'}
    assert not values(resolve(endpoint, vpc, 'internal.split.test', 'AAAA'))
    assert values(resolve(endpoint, vpc, 'alias.split.test')) == {'target.split.test.', '192.0.2.10'}
    assert not values(resolve(endpoint, vpc, 'missing.split.test'))
    rows = logs.get_log_events(logGroupName=GROUP, logStreamName=public + '/LOC1')['events']
    assert [row['message'].split()[3:6] for row in rows] == [
        ['target.split.test', 'A', 'NOERROR'], ['missing.split.test', 'A', 'NXDOMAIN']]
