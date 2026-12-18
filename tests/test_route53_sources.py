import os
import time

import pytest
from botocore.exceptions import ClientError

from test_eks import client as aws_client
from test_launch_templates import error
from test_route53 import change, client, record
from test_route53_local_health import local_http, wait_health


@pytest.fixture
def sources(emulator):
    _, endpoint, _ = emulator()
    return client(endpoint), network(endpoint, 71)


def network(endpoint, prefix, region='us-east-1'):
    ec2 = aws_client(endpoint, 'ec2', region=region)
    vpc = ec2.create_vpc(CidrBlock=f'10.{prefix}.0.0/16')['Vpc']['VpcId']
    group = ec2.create_security_group(VpcId=vpc, GroupName='health-source',
                                      Description='Private health probes')['GroupId']
    subnets = [ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.{prefix}.{i}.0/24',
                                AvailabilityZone=region + zone)['Subnet']
               for i, zone in enumerate(['a', 'b'])]
    assert len({subnet['AvailabilityZoneId'] for subnet in subnets}) == 2
    config = dict(VpcId=vpc, SubnetConfigurationList=[dict(
        SubnetId=subnet['SubnetId'], AvailabilityZoneId=subnet['AvailabilityZoneId'],
        SecurityGroupIdList=[group]) for subnet in subnets])
    return config


def wait_source(api, identifier, expected='CREATE_COMPLETED'):
    deadline = time.monotonic() + 10
    while True:
        try:
            source = api.get_health_check_source(HealthCheckSourceId=identifier)['HealthCheckSource']
        except ClientError as caught:
            if expected == 'DELETE_COMPLETED' and caught.response['Error']['Code'] == 'NoSuchHealthCheckSource':
                return
            raise
        status = source['HealthCheckSourceStatus']
        if status == expected:
            return source
        assert status in ('CREATE_PENDING', 'CREATE_IN_PROGRESS', 'DELETE_PENDING', 'DELETE_IN_PROGRESS'), source
        assert time.monotonic() < deadline, source
        time.sleep(0.05)


def create_source(api, config, reference):
    response = api.create_health_check_source(CallerReference=reference,
                                              HealthCheckSourceConfig=config)
    identifier = response['HealthCheckSourceId']
    assert response['HealthCheckSourceStatus'] in ('CREATE_PENDING', 'CREATE_IN_PROGRESS', 'CREATE_COMPLETED')
    source = wait_source(api, identifier)
    assert source['HealthCheckSourceConfig'] == config
    return identifier


def test_source_lifecycle_tags_and_pagination(sources):
    api, config = sources
    response = api.create_health_check_source(CallerReference='tagged',
        HealthCheckSourceConfig=config, Tags=[{'Key': 'Owner', 'Value': 'health'}])
    first = response['HealthCheckSourceId']
    wait_source(api, first)
    assert api.list_tags_for_resource(ResourceType='healthchecksource', ResourceId=first)[
        'ResourceTagSet']['Tags'] == [{'Key': 'Owner', 'Value': 'health'}]
    api.change_tags_for_resource(ResourceType='healthchecksource', ResourceId=first,
        RemoveTagKeys=['Owner'], AddTags=[{'Key': 'Environment', 'Value': 'local'}])
    assert api.list_tags_for_resource(ResourceType='healthchecksource', ResourceId=first)[
        'ResourceTagSet']['Tags'] == [{'Key': 'Environment', 'Value': 'local'}]
    second = create_source(api, config, 'second')
    page = api.list_health_check_sources(MaxResults='1')
    assert len(page['HealthCheckSources']) == 1
    following = api.list_health_check_sources(MaxResults='1', NextToken=page['NextToken'])
    assert len(following['HealthCheckSources']) == 1
    assert not following.get('NextToken')
    assert {row['HealthCheckSourceId'] for row in page['HealthCheckSources'] + following['HealthCheckSources']} == {first, second}
    for identifier in (first, second):
        deleted = api.delete_health_check_source(HealthCheckSourceId=identifier)
        assert deleted['HealthCheckSourceId'] == identifier
        assert deleted['HealthCheckSourceStatus'] in ('DELETE_PENDING', 'DELETE_IN_PROGRESS', 'DELETE_COMPLETED')
        wait_source(api, identifier, 'DELETE_COMPLETED')
        error('NoSuchHealthCheckSource', api.get_health_check_source, HealthCheckSourceId=identifier)
    assert api.list_health_check_sources()['HealthCheckSources'] == []


def test_private_http_health_reassignment_and_source_deletion_protection(sources, local_http):
    api, config = sources
    first, second = [create_source(api, config, name) for name in ('first', 'second')]
    health_config = dict(Type='HTTP', IPAddress='127.0.0.1', Port=local_http.server_port,
                        ResourcePath='/private-health', FailureThreshold=1,
                        EndpointType='PRIVATE', HealthCheckSourceId=first)
    error('InvalidInput', api.create_health_check, CallerReference='missing-source',
          HealthCheckConfig=dict(health_config, HealthCheckSourceId='hcs-missing'))
    checks = [api.create_health_check(CallerReference=f'private-{i}',
              HealthCheckConfig=health_config)['HealthCheck']['Id'] for i in range(3)]
    for identifier in checks:
        saved = api.get_health_check(HealthCheckId=identifier)['HealthCheck']['HealthCheckConfig']
        assert saved['EndpointType'] == 'PRIVATE' and saved['HealthCheckSourceId'] == first
        wait_health(api, identifier, True)
    assert '/private-health' in local_http.paths
    listed = []
    args = dict(HealthCheckSourceId=first, MaxItems='1')
    while True:
        page = api.list_health_checks_by_source(**args)
        assert len(page['HealthChecks']) == 1
        listed.extend(row['Id'] for row in page['HealthChecks'])
        if not page['IsTruncated']:
            break
        args['Marker'] = page['NextMarker']
    assert len(listed) == 3 and set(listed) == set(checks)
    assert api.list_health_checks_by_source(HealthCheckSourceId=second)['HealthChecks'] == []
    error('InvalidInput', api.delete_health_check_source, HealthCheckSourceId=first)
    local_http.status = 503
    api.update_health_check(HealthCheckId=checks[0], Inverted=False)
    wait_health(api, checks[0], False)
    local_http.status = 200
    api.update_health_check(HealthCheckId=checks[0], HealthCheckSourceId=second)
    wait_health(api, checks[0], True)
    assert {row['Id'] for row in api.list_health_checks_by_source(HealthCheckSourceId=first)['HealthChecks']} == set(checks[1:])
    assert [row['Id'] for row in api.list_health_checks_by_source(HealthCheckSourceId=second)['HealthChecks']] == checks[:1]
    error('InvalidInput', api.delete_health_check_source, HealthCheckSourceId=second)
    error('InvalidInput', api.update_health_check, HealthCheckId=checks[0], HealthCheckSourceId='hcs-missing')
    assert api.get_health_check(HealthCheckId=checks[0])['HealthCheck']['HealthCheckConfig']['HealthCheckSourceId'] == second
    for identifier in checks:
        api.delete_health_check(HealthCheckId=identifier)
    for identifier in (first, second):
        api.delete_health_check_source(HealthCheckSourceId=identifier)
        wait_source(api, identifier, 'DELETE_COMPLETED')


def test_invalid_source_vpc(sources):
    api, config = sources
    error('InvalidVPCId', api.create_health_check_source, CallerReference='invalid-vpc',
          HealthCheckSourceConfig=dict(config, VpcId='vpc-00000000000000000'))
    assert api.list_health_check_sources()['HealthCheckSources'] == []


def test_source_account_limit_replay_and_release(sources):
    api, config = sources
    kind = 'MAX_HEALTH_CHECK_SOURCES_BY_OWNER'
    result = api.get_account_limit(Type=kind)
    assert result['Limit'] == {'Type': kind, 'Value': 5}
    assert result['Count'] == 0
    identifiers = []
    for index in range(5):
        identifiers.append(create_source(api, config, f'quota-{index}'))
        assert api.get_account_limit(Type=kind)['Count'] == index + 1
    error('TooManyHealthCheckSources', api.create_health_check_source,
          CallerReference='overflow', HealthCheckSourceConfig=config)
    assert api.get_account_limit(Type=kind)['Count'] == 5
    assert create_source(api, config, 'quota-0') == identifiers[0]
    assert api.get_account_limit(Type=kind)['Count'] == 5
    assert {source['HealthCheckSourceId'] for source in
            api.list_health_check_sources()['HealthCheckSources']} == set(identifiers)
    api.delete_health_check_source(HealthCheckSourceId=identifiers[0])
    deadline = time.monotonic() + 10
    while api.get_account_limit(Type=kind)['Count'] != 4:
        assert time.monotonic() < deadline
        time.sleep(0.05)
    replacement = create_source(api, config, 'overflow')
    assert replacement not in identifiers
    assert api.get_account_limit(Type=kind)['Count'] == 5


@pytest.mark.parametrize('field,value,reason', [
    ('SubnetId', 'subnet-00000000000000000', 'INVALID_SUBNET'),
    ('AvailabilityZoneId', 'use1-az999', 'INVALID_SUBNET'),
    ('SecurityGroupIdList', ['sg-00000000000000000'], 'INVALID_SECURITY_GROUP'),
])
def test_source_network_configuration_failure(sources, field, value, reason):
    api, config = sources
    config['SubnetConfigurationList'][0][field] = value
    identifier = api.create_health_check_source(CallerReference='invalid-network',
        HealthCheckSourceConfig=config)['HealthCheckSourceId']
    failed = wait_source(api, identifier, 'CREATE_FAILED')
    assert failed['StatusReasonCode'] == reason
    assert failed['StatusReason']
    api.delete_health_check_source(HealthCheckSourceId=identifier)
    wait_source(api, identifier, 'DELETE_COMPLETED')


def test_source_vpc_dns_isolation_restart_and_reassignment(emulator, local_http):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    first, second = network(endpoint, 71), network(endpoint, 72)
    sources = [create_source(api, cfg, cfg['VpcId']) for cfg in (first, second)]
    for cfg, address in [(first, '127.0.0.1'), (second, '192.0.2.7')]:
        zone = api.create_hosted_zone(Name='internal.test', CallerReference=cfg['VpcId'],
            VPC=dict(VPCId=cfg['VpcId'], VPCRegion='us-east-1'))['HostedZone']['Id']
        change(api, zone, ('CREATE', record('api.internal.test', values=(address,))))
    check = dict(Type='HTTP', EndpointType='PRIVATE', FullyQualifiedDomainName='api.internal.test',
                 HealthCheckSourceId=sources[0], Port=local_http.server_port, FailureThreshold=1)
    identifier = api.create_health_check(CallerReference='private-dns',
                                          HealthCheckConfig=check)['HealthCheck']['Id']
    wait_health(api, identifier, True)
    assert local_http.host == f'api.internal.test:{local_http.server_port}'
    process.terminate()
    process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_ROUTE53_ONLY_BINARY'))
    foreign = client(endpoint, key='222222222222')
    error('NoSuchHealthCheckSource', foreign.get_health_check_source, HealthCheckSourceId=sources[0])
    error('InvalidInput', foreign.create_health_check, CallerReference='foreign', HealthCheckConfig=check)
    api.update_health_check(HealthCheckId=identifier, HealthCheckSourceId=sources[1])
    wait_health(api, identifier, False)
    assert local_http.paths == ['/'] * 8
    api.update_health_check(HealthCheckId=identifier, HealthCheckSourceId=sources[0])
    wait_health(api, identifier, True)
    assert local_http.paths == ['/'] * 16


def test_source_idempotency_validation_and_reuse_after_delete(sources):
    api, config = sources
    args = dict(CallerReference='replay', HealthCheckSourceConfig=config)
    response = api.create_health_check_source(**args)
    identifier = response['HealthCheckSourceId']
    assert response['HealthCheckSourceStatus'] == 'CREATE_PENDING'
    assert response['Location'].endswith('/healthchecksource/' + identifier)
    assert api.create_health_check_source(**args)['HealthCheckSourceId'] == identifier
    wait_source(api, identifier)
    assert api.create_health_check_source(**args)['HealthCheckSourceStatus'] == 'CREATE_COMPLETED'
    subnets = config['SubnetConfigurationList']
    changed = dict(subnets[0], SecurityGroupIdList=['sg-different'])
    error('HealthCheckSourceAlreadyExists', api.create_health_check_source, CallerReference='replay',
          HealthCheckSourceConfig=dict(config, SubnetConfigurationList=[changed, subnets[1]]))
    error('InvalidInput', api.create_health_check_source, CallerReference='duplicate',
          HealthCheckSourceConfig=dict(config, SubnetConfigurationList=[subnets[0]] * 2))
    error('InvalidInput', api.create_health_check, CallerReference='public',
          HealthCheckConfig=dict(Type='HTTP', IPAddress='127.0.0.1',
                                 EndpointType='PUBLIC', HealthCheckSourceId=identifier))
    api.delete_health_check_source(HealthCheckSourceId=identifier)
    wait_source(api, identifier, 'DELETE_COMPLETED')
    assert create_source(api, config, 'replay') != identifier


def test_retry_failed_source_reuses_id(sources):
    api, config = sources
    config['SubnetConfigurationList'][0]['SecurityGroupIdList'] = ['sg-missing']
    args = dict(CallerReference='retry', HealthCheckSourceConfig=config)
    identifier = api.create_health_check_source(**args)['HealthCheckSourceId']
    wait_source(api, identifier, 'CREATE_FAILED')
    retry = api.create_health_check_source(**args)
    assert retry['HealthCheckSourceId'] == identifier
    assert retry['HealthCheckSourceStatus'] == 'CREATE_PENDING'
    wait_source(api, identifier, 'CREATE_FAILED')
