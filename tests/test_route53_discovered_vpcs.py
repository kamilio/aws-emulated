"""Private DNS zones validate VPCs through an independent EC2 API."""
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests
from test_discovered_logs import services
from test_eks import client as aws_client
from test_launch_templates import error
from test_route53 import client, change, record
from test_route53_dns import query, values
from test_route53_local_health import local_http, wait_health
from test_route53_sources import create_source, network, wait_source
from test_service_discovery import publish


@pytest.fixture
def independent(services):
    target, endpoint, _ = services('ec2')
    source, source_endpoint, database = services('route53', '--dns-bind', '127.0.0.1:0')
    address = requests.get(source_endpoint+'/health', timeout=5).json()['dns_address']
    host, port = address.rsplit(':',1)
    return client(source_endpoint), aws_client(endpoint,'ec2'), source, target, database, host, int(port)


def vpc(ec2):
    return {'VPCId':ec2.create_vpc(CidrBlock='10.90.0.0/16')['Vpc']['VpcId'], 'VPCRegion':ec2.meta.region_name}


def create(api, reference, network):
    return api.create_hosted_zone(Name=reference+'.test', CallerReference=reference,
        HostedZoneConfig={'PrivateZone':True}, VPC=network)['HostedZone']['Id']


def test_private_dns_associations_and_independent_restarts(independent, services):
    api, ec2, source, target, database, host, port = independent
    first = vpc(ec2)
    second = vpc(aws_client(services.endpoints['ec2'],'ec2',region='eu-west-1'))
    zone = create(api, 'independent', first)
    api.associate_vpc_with_hosted_zone(HostedZoneId=zone, VPC=second)
    api.associate_vpc_with_hosted_zone(HostedZoneId=zone, VPC=second)
    assert api.get_hosted_zone(Id=zone)['VPCs'] == [first, second]
    row = record('app.independent.test', values=('192.0.2.42',))
    change(api, zone, ('CREATE',row))
    assert values(query(host,port,'app.independent.test',tcp=True)) == {'192.0.2.42'}
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='ec2_resources'").fetchall()
    for name, process in [('ec2',target),('route53',source)]:
        process.kill(); process.wait(timeout=15)
        services(name, *(['--dns-bind',f'{host}:{port}'] if name=='route53' else []))
    assert api.get_hosted_zone(Id=zone)['VPCs'] == [first, second]
    assert values(query(host,port,'app.independent.test')) == {'192.0.2.42'}
    api.disassociate_vpc_from_hosted_zone(HostedZoneId=zone,VPC=first)
    error('LastVPCAssociation',api.disassociate_vpc_from_hosted_zone,HostedZoneId=zone,VPC=second)
    change(api,zone,('DELETE',row));api.delete_hosted_zone(Id=zone)


def test_missing_vpcs_scope_outages_and_removal(independent, services, tmp_path):
    api, ec2, _, target, _, host, port = independent
    first, second = vpc(ec2), vpc(ec2)
    zone = create(api,'outage',first)
    api.associate_vpc_with_hosted_zone(HostedZoneId=zone,VPC=second)
    for network in [dict(first,VPCRegion='eu-west-1'), {'VPCId':'vpc-00000000000000000','VPCRegion':'us-east-1'}]:
        error('InvalidVPCId',lambda:create(api,'invalid',network))
    other = client(services.endpoints['route53'],key='111111111111')
    error('InvalidVPCId',lambda:create(other,'wrong-account',first))
    assert len(api.list_hosted_zones()['HostedZones']) == 1
    target.kill(); target.wait(timeout=15)
    error('InternalError',lambda:create(api,'unavailable',first))
    assert api.get_hosted_zone(Id=zone)['VPCs'] == [first,second]
    # Reads and removing existing associations do not require live EC2 validation.
    api.disassociate_vpc_from_hosted_zone(HostedZoneId=zone,VPC=first)
    api.delete_hosted_zone(Id=zone)
    public = api.create_hosted_zone(Name='public.test',CallerReference='public')['HostedZone']['Id']
    api.delete_hosted_zone(Id=public)
    publish(tmp_path, {'route53':services.endpoints['route53']})
    error('ServiceDisabled',lambda:create(api,'missing-discovery',first))
    services('ec2')
    zone=create(api,'recovered',first);api.delete_hosted_zone(Id=zone)


def test_remote_validation_preserves_atomic_writes_and_conflicts(independent):
    api, ec2, _, _, database, _, _ = independent
    first, second = vpc(ec2), vpc(ec2)
    zone=create(api,'conflict',first)
    error('ConflictingDomainExists',lambda:api.create_hosted_zone(Name='conflict.test',CallerReference='duplicate',VPC=first))
    other=api.create_hosted_zone(Name='conflict.test',CallerReference='other-vpc',VPC=second)['HostedZone']['Id']
    error('ConflictingDomainExists',api.associate_vpc_with_hosted_zone,HostedZoneId=other,VPC=first)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_zone BEFORE INSERT ON route53_records BEGIN SELECT RAISE(ABORT,'injected record failure'); END")
    error('InternalError',lambda:create(api,'failed-write',first))
    assert len(api.list_hosted_zones()['HostedZones']) == 2
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER fail_zone')
        assert not db.execute('PRAGMA foreign_key_check').fetchall()
    recovered=create(api,'failed-write',first)
    for value in [zone,other,recovered]: api.delete_hosted_zone(Id=value)


@contextmanager
def delayed_vpcs(services, tmp_path):
    accepted, release = threading.Event(), threading.Event()
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args): pass
        def do_POST(self):
            body = self.rfile.read(int(self.headers['content-length']))
            with requests.Session() as http:
                http.trust_env = False
                response = http.post(services.endpoints['ec2'], data=body,
                    headers={k:v for k,v in self.headers.items() if k.lower()!='host'}, timeout=5)
            if not accepted.is_set():
                accepted.set(); release.wait(8)
            try:
                self.send_response(response.status_code)
                self.send_header('content-length',str(len(response.content)))
                self.end_headers();self.wfile.write(response.content)
            except (BrokenPipeError, ConnectionResetError): pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    publish(tmp_path,dict(services.endpoints,ec2=f'http://127.0.0.1:{server.server_port}'))
    try: yield accepted, release
    finally:
        release.set();server.shutdown();server.server_close();thread.join(timeout=5)
        publish(tmp_path,services.endpoints)


def test_remote_validation_releases_database_and_rechecks_zone(independent, services, tmp_path):
    api, ec2, _, _, _, _, _ = independent
    first, second = vpc(ec2), vpc(ec2)
    zone=create(api,'concurrent',first)
    with delayed_vpcs(services,tmp_path) as (accepted,release), ThreadPoolExecutor() as pool:
        future=pool.submit(api.associate_vpc_with_hosted_zone,HostedZoneId=zone,VPC=second)
        assert accepted.wait(5)
        try:
            api.change_tags_for_resource(ResourceType='hostedzone',ResourceId=zone,AddTags=[{'Key':'concurrent','Value':'preserved'}])
            api.update_hosted_zone_comment(Id=zone,Comment='concurrent comment')
        finally: release.set()
        future.result(timeout=10)
    assert api.get_hosted_zone(Id=zone)['HostedZone']['Config']['Comment']=='concurrent comment'
    assert api.list_tags_for_resource(ResourceType='hostedzone',ResourceId=zone)['ResourceTagSet']['Tags']==[{'Key':'concurrent','Value':'preserved'}]
    third=vpc(ec2)
    with delayed_vpcs(services,tmp_path) as (accepted,release), ThreadPoolExecutor() as pool:
        future=pool.submit(api.associate_vpc_with_hosted_zone,HostedZoneId=zone,VPC=third)
        assert accepted.wait(5)
        try: api.delete_hosted_zone(Id=zone)
        finally: release.set()
        error('NoSuchHostedZone',lambda:future.result(timeout=10))
    assert api.list_hosted_zones()['HostedZones']==[]


def test_legacy_local_vpcs_survive_module_removal_and_local_authority(emulator, services, tmp_path):
    import os
    full=os.environ.get('AWS_MOCK_ROUTE53_FULL_BINARY')
    legacy=os.environ.get('AWS_MOCK_ROUTE53_LEGACY_BINARY',full)
    reduced=os.environ.get('AWS_MOCK_ROUTE53_BINARY')
    if not all([full,legacy,reduced]):pytest.skip('Set full, legacy and Route 53-only executables')
    _,remote_endpoint,_=services('ec2')
    remote=vpc(aws_client(remote_endpoint,'ec2'))
    process,endpoint,_=emulator(executable=legacy)
    local=vpc(aws_client(endpoint,'ec2'));api=client(endpoint)
    zone=create(api,'legacy',local)
    process.kill();process.wait(timeout=15)
    publish(tmp_path,{'ec2':'http://127.0.0.1:9'})
    process,_,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=reduced)
    assert api.get_hosted_zone(Id=zone)['VPCs']==[local]
    extra=create(api,'preserved-local',local)
    api.delete_hosted_zone(Id=extra)
    process.kill();process.wait(timeout=15)
    publish(tmp_path,services.endpoints)
    emulator(executable=full)
    error('InvalidVPCId',lambda:create(api,'remote-must-not-override-local',remote))
    assert api.get_hosted_zone(Id=zone)['VPCs']==[local]
    api.delete_hosted_zone(Id=zone)


def test_list_zones_by_vpc_scope_pagination_restart_and_outage(independent, services):
    api, ec2, source, target, _, host, port = independent
    first, second = vpc(ec2), vpc(ec2)
    zones = {create(api, f'page-{i}', first).split('/')[-1] for i in range(4)}
    excluded = create(api, 'other-network', second)
    public = api.create_hosted_zone(Name='public.test', CallerReference='public')['HostedZone']['Id']
    args = dict(first, MaxItems="2")
    page = api.list_hosted_zones_by_vpc(**args)
    assert page['MaxItems'] == '2'
    assert [z['HostedZoneId'] for z in page['HostedZoneSummaries']] == sorted(zones)[:2]
    for zone in page['HostedZoneSummaries']:
        assert zone['Owner'] == {'OwningAccount':'000000000000'}
        assert zone['Name'].startswith('page-') and zone['Name'].endswith('.test.')
    token = page['NextToken']
    for request in [dict(args, VPCId=second['VPCId']), dict(args, VPCRegion='eu-west-1')]:
        error('InvalidPaginationToken', api.list_hosted_zones_by_vpc, **request, NextToken=token)
    other = client(services.endpoints['route53'], key='111111111111')
    assert other.list_hosted_zones_by_vpc(**args)['HostedZoneSummaries'] == []
    error('InvalidPaginationToken', other.list_hosted_zones_by_vpc, **args, NextToken=token)
    assert api.list_hosted_zones_by_vpc(**dict(first,VPCRegion='eu-west-1'))['HostedZoneSummaries'] == []
    for token_value in ['invalid', '[]', '[1,2,3,4]', 'x'*1025]:
        error('InvalidPaginationToken',api.list_hosted_zones_by_vpc,**args,NextToken=token_value)
    # A cursor is an ordering boundary, not a row offset or a live-zone reference.
    for zone in page['HostedZoneSummaries']:
        api.delete_hosted_zone(Id=zone['HostedZoneId'])
    target.kill();target.wait(timeout=15)
    source.kill();source.wait(timeout=15)
    services('route53','--dns-bind',f'{host}:{port}')
    page = api.list_hosted_zones_by_vpc(**args,NextToken=token)
    assert [z['HostedZoneId'] for z in page['HostedZoneSummaries']] == sorted(zones)[2:]
    assert 'NextToken' not in page
    for zone in page['HostedZoneSummaries']:
        api.delete_hosted_zone(Id=zone['HostedZoneId'])
    assert api.list_hosted_zones_by_vpc(**first)['HostedZoneSummaries'] == []
    assert api.list_hosted_zones_by_vpc(**first,NextToken=token)['HostedZoneSummaries'] == []
    for zone in [excluded,public]: api.delete_hosted_zone(Id=zone)


def test_list_zones_by_vpc_page_limits(independent):
    api, ec2, _, _, _, _, _ = independent
    network = vpc(ec2)
    for i in range(101): create(api,f'limit-{i}',network)
    for max_items in ["0","-1","not-a-number"]:
        error('InvalidInput',api.list_hosted_zones_by_vpc,**network,MaxItems=max_items)
    for request in [network, dict(network,MaxItems="1000")]:
        page=api.list_hosted_zones_by_vpc(**request)
        assert len(page['HostedZoneSummaries'])==100
        assert page['MaxItems']==request.get('MaxItems','100')
        last=api.list_hosted_zones_by_vpc(**network,NextToken=page['NextToken'])
        assert len(last['HostedZoneSummaries'])==1 and 'NextToken' not in last
        assert last['HostedZoneSummaries'][0] not in page['HostedZoneSummaries']


def test_shared_zone_answers_follow_the_vpc_owner_across_restarts(services, tmp_path):
    import boto3
    import dns.message
    from test_ecs_discovered_dns import rpc

    ec2, endpoint, _ = services('ec2')
    dns_server, address, _ = services('route53')
    accounts = ['111111111111', '222222222222']
    owner, guest = [client(address, key=account) for account in accounts]
    home, remote = [vpc(boto3.client('ec2', endpoint_url=endpoint, region_name='us-east-1',
                        aws_access_key_id=account, aws_secret_access_key='test')) for account in accounts]
    zone = owner.create_hosted_zone(Name='tasks.internal', CallerReference='tasks', VPC=home)['HostedZone']['Id']
    target = record('api.tasks.internal', values=('192.0.2.99',))
    alias = {'Name': 'worker.tasks.internal', 'Type': 'A', 'AliasTarget': {
        'DNSName': target['Name'], 'HostedZoneId': zone.split('/')[-1], 'EvaluateTargetHealth': False}}
    change(owner, zone, ('CREATE', target), ('CREATE', alias))

    def resolve(account=accounts[1], network=remote, name=alias['Name']):
        result = rpc(address, 'ResolveVpcDns', network['VPCId'], name, account=account).json()
        return values(dns.message.from_wire(bytes(result['Packet'])))

    owner.create_vpc_association_authorization(HostedZoneId=zone, VPC=remote)
    assert not resolve()
    # The zone owner withdraws the grant while EC2 is confirming the VPC.
    with delayed_vpcs(services, tmp_path) as (accepted, release), ThreadPoolExecutor() as pool:
        future = pool.submit(guest.associate_vpc_with_hosted_zone, HostedZoneId=zone, VPC=remote)
        assert accepted.wait(5)
        try:
            owner.delete_vpc_association_authorization(HostedZoneId=zone, VPC=remote)
        finally:
            release.set()
        error('NotAuthorizedException', lambda: future.result(timeout=10))
    assert owner.get_hosted_zone(Id=zone)['VPCs'] == [home]
    assert not resolve()
    owner.create_vpc_association_authorization(HostedZoneId=zone, VPC=remote)
    guest.associate_vpc_with_hosted_zone(HostedZoneId=zone, VPC=remote)
    assert resolve() == resolve(name=target['Name']) == {'192.0.2.99'}
    assert resolve(accounts[0], home) == {'192.0.2.99'}
    assert not resolve(accounts[0], remote)
    assert not resolve(accounts[1], home)
    owner.delete_vpc_association_authorization(HostedZoneId=zone, VPC=remote)
    for process in (ec2, dns_server):
        process.terminate()
        process.wait(timeout=10)
    _, address, _ = services('route53')
    guest = client(address, key=accounts[1])
    assert resolve() == {'192.0.2.99'}
    guest.disassociate_vpc_from_hosted_zone(HostedZoneId=zone, VPC=remote)
    assert not resolve()
    assert resolve(accounts[0], home) == {'192.0.2.99'}


def test_private_fallback_applies_to_later_vpc_associations(independent, services):
    import dns.message
    import dns.rcode
    from test_ecs_discovered_dns import rpc

    api, ec2, source, target, _, _, _ = independent
    home, other = vpc(ec2), vpc(ec2)
    zone = api.create_hosted_zone(Name='split.test', CallerReference='private', VPC=home,
        HostedZoneConfig={'HostedZoneTier': 'ADVANCED'}, EnablePublicDNSFallback=True)['HostedZone']
    assert zone['Features']['PublicDNSFallbackStatus'] == 'ENABLED'
    public = api.create_hosted_zone(Name='split.test', CallerReference='public')['HostedZone']['Id']
    change(api, public, ('CREATE', record('www.split.test')))
    api.associate_vpc_with_hosted_zone(HostedZoneId=zone['Id'], VPC=other)
    target.terminate()
    target.wait(timeout=10)
    source.terminate()
    source.wait(timeout=10)
    _, address, _ = services('route53')

    def lookup(network):
        response = rpc(address, 'ResolveVpcDns', network['VPCId'], 'www.split.test').json()
        assert response['Zone'] == {'Name': 'split.test.', 'PrivateZone': True}
        return dns.message.from_wire(bytes(response['Packet']))

    assert values(lookup(home)) == values(lookup(other)) == {'192.0.2.10'}
    client(address).update_hosted_zone_features(HostedZoneId=zone['Id'], EnablePublicDNSFallback=False)
    assert lookup(home).rcode() == lookup(other).rcode() == dns.rcode.NXDOMAIN


def test_private_health_source_uses_independent_ec2_and_survives_outage(independent, services, local_http):
    api, _, source, target, database, host, port = independent
    config = network(services.endpoints['ec2'], 73, region='eu-west-1')
    identifier = create_source(api, config, 'independent-source')
    zone = create(api, 'independent-health', dict(VPCId=config['VpcId'], VPCRegion='eu-west-1'))
    change(api, zone, ('CREATE', record('api.independent-health.test', values=('127.0.0.1',))))
    health_config = dict(Type='HTTP', EndpointType='PRIVATE',
        FullyQualifiedDomainName='api.independent-health.test', HealthCheckSourceId=identifier,
        Port=local_http.server_port, ResourcePath='/private-health', FailureThreshold=1)
    check = api.create_health_check(CallerReference='independent-health',
        HealthCheckConfig=health_config)['HealthCheck']['Id']
    saved = api.get_health_check(HealthCheckId=check)['HealthCheck']['HealthCheckConfig']
    wait_health(api, check, True)
    assert local_http.host == f'api.independent-health.test:{local_http.server_port}'
    assert '/private-health' in local_http.paths
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='ec2_resources'").fetchall()
    target.terminate()
    target.wait(timeout=10)
    source.terminate()
    source.wait(timeout=10)
    services('route53', '--dns-bind', f'{host}:{port}')
    assert create_source(api, config, 'independent-source') == identifier
    assert api.get_health_check(HealthCheckId=check)['HealthCheck']['HealthCheckConfig'] == saved
    error('InternalError', api.create_health_check_source, CallerReference='unavailable-source',
        HealthCheckSourceConfig=config)
    assert [row['HealthCheckSourceId'] for row in api.list_health_check_sources()['HealthCheckSources']] == [identifier]
    # Force new probes so a persisted successful observation cannot mask DNS failure.
    for status, expected in [(503, False), (200, True)]:
        local_http.status = status
        local_http.paths.clear()
        api.update_health_check(HealthCheckId=check, Inverted=False)
        wait_health(api, check, expected)
        assert '/private-health' in local_http.paths
        assert local_http.host == f'api.independent-health.test:{local_http.server_port}'
    api.delete_health_check(HealthCheckId=check)
    api.delete_health_check_source(HealthCheckSourceId=identifier)
    wait_source(api, identifier, 'DELETE_COMPLETED')


@pytest.mark.parametrize('field,value,reason', [
    ('SubnetId', 'subnet-00000000000000000', 'INVALID_SUBNET'),
    ('AvailabilityZoneId', 'use1-az999', 'INVALID_SUBNET'),
    ('SecurityGroupIdList', ['sg-00000000000000000'], 'INVALID_SECURITY_GROUP'),
])
def test_independent_health_source_rejects_invalid_network(independent, services, field, value, reason):
    api, _, _, _, _, _, _ = independent
    config = network(services.endpoints['ec2'], 74)
    config['SubnetConfigurationList'][0][field] = value
    identifier = api.create_health_check_source(CallerReference='invalid-network',
        HealthCheckSourceConfig=config)['HealthCheckSourceId']
    failed = wait_source(api, identifier, 'CREATE_FAILED')
    assert failed['StatusReasonCode'] == reason
    assert failed['StatusReason']
    api.delete_health_check_source(HealthCheckSourceId=identifier)
    wait_source(api, identifier, 'DELETE_COMPLETED')


def test_independent_health_source_rejects_foreign_vpc(independent, services):
    api, _, _, _, _, _, _ = independent
    config = network(services.endpoints['ec2'], 75)
    foreign = client(services.endpoints['route53'], key='111111111111')
    error('InvalidVPCId', foreign.create_health_check_source, CallerReference='foreign-vpc',
        HealthCheckSourceConfig=config)
    assert foreign.list_health_check_sources()['HealthCheckSources'] == []
    assert api.list_health_check_sources()['HealthCheckSources'] == []


def test_source_concurrent_creation_rechecks_reference_after_ec2(independent, services, tmp_path):
    api = independent[0]
    config = network(services.endpoints['ec2'], 76)
    args = dict(CallerReference='concurrent', HealthCheckSourceConfig=config)
    with delayed_vpcs(services, tmp_path) as (accepted, release), ThreadPoolExecutor() as pool:
        delayed = pool.submit(api.create_health_check_source, **args)
        try:
            assert accepted.wait(5)
            first = api.create_health_check_source(**args)['HealthCheckSourceId']
            api.change_tags_for_resource(ResourceType='healthchecksource', ResourceId=first,
                AddTags=[dict(Key='owner', Value='preserved')])
            assert not delayed.done()
        finally:
            release.set()
        assert delayed.result(timeout=10)['HealthCheckSourceId'] == first
    assert [s['HealthCheckSourceId'] for s in api.list_health_check_sources()['HealthCheckSources']] == [first]
    assert api.list_tags_for_resource(ResourceType='healthchecksource', ResourceId=first)[
        'ResourceTagSet']['Tags'] == [dict(Key='owner', Value='preserved')]
