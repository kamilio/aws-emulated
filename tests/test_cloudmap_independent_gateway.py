"""Private HTTP integrations check live associations in a separate Route 53 process."""
import json
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor

import pytest
import requests
from botocore.exceptions import ClientError

from test_apigatewayv2_discovery import gateway
from test_apigatewayv2_vpc_links import create_link
from test_cloudmap_independent import namespace, operation, proxy, register, services
from test_cloudmap_route53_ownership import binary
from test_elbv2 import backend, network
from test_instances import ec2_client
from test_route53 import client as route53
from test_service_discovery import publish
from test_servicediscovery import client as cloud_client
from test_sns import client


@pytest.fixture(params=[False, True, "remote-network"], ids=["local-cloudmap", "remote-cloudmap", "remote-network"])
def independent_gateway(emulator, services, tmp_path, request):
    rp, re, rd = services('route53')
    args = ('--service-endpoints', str(tmp_path / 'endpoints.json'))
    services.cloudmap = services('servicediscovery') if request.param else None
    services.ec2 = services('ec2') if request.param == 'remote-network' else None
    if services.ec2: services('sts')
    source = binary('AWS_MOCK_GATEWAY_INDEPENDENT_BINARY' if services.ec2 else 'AWS_MOCK_GATEWAY_REMOTE_CLOUDMAP_BINARY' if request.param else 'AWS_MOCK_GATEWAY_DISCOVERY_BINARY')
    process, endpoint, database = emulator(*args, executable=source)
    services.endpoints['apigatewayv2'] = endpoint
    if not services.ec2: services.endpoints.update(ec2=endpoint, sts=endpoint)
    if not request.param: services.endpoints["servicediscovery"] = endpoint
    publish(tmp_path, services.endpoints)
    return process, endpoint, database, rp, route53(re), rd, source, args


def registry(cloud, vpc, name='application.internal'):
    ns = namespace(cloud, name, 'private', Vpc=vpc)
    service = cloud.create_service(Name='api', NamespaceId=ns['Id'], DnsConfig={'DnsRecords':[{'Type':'SRV','TTL':5}]}, HealthCheckCustomConfig={'FailureThreshold':1})['Service']
    return ns, service


def association(r53, ns, vpc, present=True):
    method = r53.associate_vpc_with_hosted_zone if present else r53.disassociate_vpc_from_hosted_zone
    method(HostedZoneId=ns['Properties']['DnsProperties']['HostedZoneId'], VPC={'VPCId':vpc,'VPCRegion':'us-east-1'})


def test_live_associations_traffic_import_scope_and_restart(independent_gateway, emulator, services, tmp_path):
    process, endpoint, database, rp, r53, rd, source, args = independent_gateway
    ec2, cloud, api = ec2_client(services.endpoints['ec2']), cloud_client(services.endpoints['servicediscovery']), client(endpoint, 'apigatewayv2')
    vpc, subnets = network(ec2)
    original = ec2.create_vpc(CidrBlock='10.97.0.0/16')['Vpc']['VpcId']
    ns, service = registry(cloud, original)
    link = create_link(api, subnets)['VpcLinkId']
    created = api.create_api(Name='remote-private', ProtocolType='HTTP'); aid = created['ApiId']; url = created['ApiEndpoint']
    arguments = dict(ApiId=aid, IntegrationType='HTTP_PROXY', IntegrationMethod='ANY', IntegrationUri=service['Arn'], ConnectionType='VPC_LINK', ConnectionId=link)
    with pytest.raises(ClientError, match='share a VPC'): api.create_integration(**arguments)
    assert api.get_integrations(ApiId=aid)['Items'] == []
    association(r53, ns, vpc)
    integration = api.create_integration(**arguments)['IntegrationId']
    api.create_route(ApiId=aid, RouteKey='$default', Target='integrations/'+integration)
    api.create_stage(ApiId=aid, StageName='$default', AutoDeploy=True)
    deployment = api.create_deployment(ApiId=aid)['DeploymentId']
    api.create_stage(ApiId=aid, StageName='pinned', DeploymentId=deployment)
    with backend('remote-private') as (port, _):
        register(cloud, service, address='127.0.0.1', AWS_INSTANCE_PORT=str(port))
        def check():
            for path in ['/echo', '/pinned/echo']:
                response = requests.get(url+path, timeout=10)
                assert response.status_code == 200, response.text
                assert response.json()['backend'] == 'remote-private'
        check()
        for arn in [service['Arn'].replace('000000000000','111111111111'), service['Arn'].replace('us-east-1','eu-west-1')]:
            with pytest.raises(ClientError): api.update_integration(ApiId=aid, IntegrationId=integration, IntegrationUri=arn)
        exported = api.export_api(ApiId=aid, Specification='OAS30', OutputType='JSON', IncludeExtensions=True)['body'].read().decode()
        imported = api.import_api(Body=exported)
        api.create_stage(ApiId=imported['ApiId'], StageName='$default', AutoDeploy=True)
        assert requests.get(imported['ApiEndpoint']+'/imported', timeout=5).json()['backend'] == 'remote-private'
        # Reimport must check associations and roll back the whole definition on failure.
        association(r53, ns, vpc, False)
        for path in ['/echo','/pinned/echo']:
            assert requests.get(url+path, timeout=5).status_code == 502
        before = api.get_integrations(ApiId=aid)['Items']
        stages = api.get_stages(ApiId=aid)['Items']
        rejected = json.loads(exported); rejected['info']['title'] = 'must-rollback'
        with pytest.raises(ClientError, match='share a VPC'): api.reimport_api(ApiId=aid, Body=json.dumps(rejected))
        assert api.get_api(ApiId=aid)['Name'] == 'remote-private'
        assert api.get_stages(ApiId=aid)['Items'] == stages
        with pytest.raises(ClientError, match='share a VPC'): api.update_integration(ApiId=aid, IntegrationId=integration, Description='rejected')
        assert api.get_integrations(ApiId=aid)['Items'] == before
        association(r53, ns, vpc); check()
        api.reimport_api(ApiId=imported['ApiId'], Body=exported)
        assert requests.get(imported['ApiEndpoint']+'/reimported', timeout=5).status_code == 200
        # Namespace ownership, account and region are checked by the destination.
        request = {'NamespaceArn':ns['Arn'], 'HostedZoneId':ns['Properties']['DnsProperties']['HostedZoneId']}
        def internal(payload=request, account='000000000000', region='us-east-1'):
            return requests.post(r53.meta.endpoint_url, json=payload, headers={'x-amz-target':'AwsEmulatedRoute53.GetCloudMapZone','authorization':f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/route53/aws4_request, SignedHeaders=host, Signature=local'}, timeout=5)
        assert {v['VPCId'] for v in internal().json()['VPCs']} == {original,vpc}
        assert internal(account='111111111111').status_code == 400
        assert internal(region='eu-west-1').status_code == 400
        assert internal(dict(request, NamespaceArn=ns['Arn'][:-16]+'0'*16)).status_code == 400
        zone = r53.create_hosted_zone(Name='foreign.test', CallerReference='foreign')['HostedZone']['Id']
        assert internal(dict(request, HostedZoneId=zone)).status_code == 400
        r53.delete_hosted_zone(Id=zone)
        # Missing endpoints and destination outages never use stale associations.
        publish(tmp_path, {k:v for k,v in services.endpoints.items() if k != 'route53'})
        assert requests.get(url, timeout=8).status_code == 502
        with pytest.raises(ClientError): api.update_integration(ApiId=aid, IntegrationId=integration, Description='missing-endpoint')
        publish(tmp_path, services.endpoints)
        rp.kill(); rp.wait(timeout=15)
        assert requests.get(url, timeout=8).status_code == 502
        with pytest.raises(ClientError): api.import_api(Body=exported)
        assert len(api.get_apis()['Items']) == 2
        rp, re, _ = services('route53'); r53 = route53(re); check()
        process.kill(); process.wait(timeout=15); process, _, _ = emulator(*args, executable=source); check()
        # Adding Route 53 locally cannot replace the remote binding.
        if combined := os.environ.get('AWS_MOCK_GATEWAY_DISCOVERY_COMBINED_BINARY'):
            process.kill(); process.wait(timeout=15); process, _, _ = emulator(*args, executable=combined); check()
            rp.kill(); rp.wait(timeout=15)
            assert requests.get(url, timeout=8).status_code == 502
            rp, re, _ = services('route53'); r53 = route53(re); check()
        process.kill(); process.wait(timeout=15)
        process, _, _ = emulator('--endpoint', endpoint, executable=source)
        assert requests.get(url, timeout=8).status_code == 502
        with pytest.raises(ClientError): api.update_integration(ApiId=aid, IntegrationId=integration, Description='discovery-disabled')
        process.kill(); process.wait(timeout=15); process, _, _ = emulator(*args, executable=source); check()
        # Feature removal preserves definitions, but cannot bypass catalog checks.
        if reduced := os.environ.get('AWS_MOCK_GATEWAY_DISCOVERY_NO_CLOUDMAP_BINARY'):
            process.kill(); process.wait(timeout=15); process, _, _ = emulator(*args, executable=reduced)
            assert api.get_integrations(ApiId=aid)['Items'] == before
            if services.cloudmap: check()
            else: assert requests.get(url, timeout=8).status_code == 502
        process.kill(); process.wait(timeout=15); emulator(*args, executable=source); check()
        api.delete_api(ApiId=imported['ApiId']); api.delete_api(ApiId=aid); api.delete_vpc_link(VpcLinkId=link)
        operation(cloud, cloud.deregister_instance(ServiceId=service['Id'], InstanceId='one'))
    cloud.delete_service(Id=service['Id']); operation(cloud, cloud.delete_namespace(Id=ns['Id']))
    assert r53.list_hosted_zones()['HostedZones'] == []
    for path in [database, rd]:
        with sqlite3.connect(path) as db: assert db.execute('PRAGMA foreign_key_check').fetchall() == []
    if not os.environ.get('AWS_MOCK_GATEWAY_DISCOVERY_COMBINED_BINARY'):
        with sqlite3.connect(database) as db: assert not db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'route53_%'").fetchall()


@pytest.mark.parametrize('change', ['description','target','delete','failed_write'])
def test_concurrent_mutations_and_failed_commit(independent_gateway, services, tmp_path, change):
    _, endpoint, database, _, _, _, _, _ = independent_gateway
    ec2, cloud = ec2_client(services.endpoints['ec2']), cloud_client(services.endpoints['servicediscovery'])
    vpc, subnets = network(ec2)
    ns, service = registry(cloud, vpc)
    _, other = registry(cloud, vpc, 'other.internal')
    api, aid, integration, _, _ = gateway(endpoint, subnets, service['Arn'])
    before = api.get_integrations(ApiId=aid)['Items']
    with proxy(services, tmp_path, delay=True) as (accepted, release, calls), ThreadPoolExecutor() as pool:
        pending = pool.submit(api.update_integration, ApiId=aid, IntegrationId=integration, TimeoutInMillis=12345)
        assert accepted.wait(5)
        # This operation must not wait for the network check's database lock.
        api.update_api(ApiId=aid, Description='available during network I/O')
        if change == 'description':
            api.update_integration(ApiId=aid, IntegrationId=integration, Description='concurrent')
        elif change == 'target':
            api.update_integration(ApiId=aid, IntegrationId=integration, IntegrationUri=other['Arn'])
        elif change == 'delete':
            for route in api.get_routes(ApiId=aid)['Items']:
                api.delete_route(ApiId=aid, RouteId=route['RouteId'])
            api.delete_integration(ApiId=aid, IntegrationId=integration)
        else:
            with sqlite3.connect(database) as db:
                db.execute("CREATE TRIGGER fail_gateway BEFORE UPDATE ON apigateway_resources WHEN NEW.kind='integrations' BEGIN SELECT RAISE(ABORT,'injected write failure'); END")
        release.set()
        if change == 'description':
            result = pending.result(timeout=8)
            assert result['Description'] == 'concurrent' and result['TimeoutInMillis'] == 12345
        else:
            with pytest.raises(ClientError): pending.result(timeout=8)
        assert calls[0]['NamespaceArn'] == ns['Arn']
    current = api.get_integrations(ApiId=aid)['Items']
    if change == 'target':
        assert current[0]['IntegrationUri'] == other['Arn'] and current[0]['TimeoutInMillis'] == 30000
    elif change == 'delete': assert current == []
    elif change == 'failed_write':
        assert current == before
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_gateway')
        assert api.update_integration(ApiId=aid, IntegrationId=integration, TimeoutInMillis=12345)['TimeoutInMillis'] == 12345


def test_legacy_local_namespace_stays_local(independent_gateway, emulator, services):
    process, endpoint, _, rp, _, _, source, args = independent_gateway
    if services.cloudmap: pytest.skip('Legacy check requires a local catalog')
    legacy = binary('AWS_MOCK_GATEWAY_DISCOVERY_LEGACY_BINARY')
    process.kill(); process.wait(timeout=15)
    process, _, _ = emulator('--endpoint', endpoint, executable=legacy)
    ec2, cloud = ec2_client(services.endpoints['ec2']), cloud_client(services.endpoints['servicediscovery'])
    vpc, subnets = network(ec2)
    ns, service = registry(cloud, vpc, 'legacy.internal')
    with backend('preserved') as (port, _):
        register(cloud, service, address='127.0.0.1', AWS_INSTANCE_PORT=str(port))
        api, aid, integration, _, url = gateway(endpoint, subnets, service['Arn'])
        assert requests.get(url, timeout=5).json()['backend'] == 'preserved'
        process.kill(); process.wait(timeout=15)
        emulator(*args, executable=source)
        rp.kill(); rp.wait(timeout=15)
        # Saved local associations still work with Route 53 omitted and a failed remote endpoint.
        assert requests.get(url, timeout=5).json()['backend'] == 'preserved'
        api.update_integration(ApiId=aid, IntegrationId=integration, Description='still local')
        assert requests.get(url, timeout=5).json()['backend'] == 'preserved'
