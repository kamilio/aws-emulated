"""API Gateway consumes Cloud Map live across process and database boundaries."""
import json
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
import requests
from botocore.exceptions import ClientError

from test_apigatewayv2_discovery import gateway
from test_autoscaling import wait_for
from test_cloudmap_independent import operation, proxy, register
from test_cloudmap_independent_gateway import independent_gateway, registry, services
from test_elbv2 import backend, network
from test_instances import AMI, ec2_client, vm_tools
from test_service_discovery import publish
from test_servicediscovery import client as cloud_client, namespace
from test_sns import client

pytestmark = pytest.mark.parametrize('independent_gateway', [True], indirect=True)


def test_live_health_filters_remote_outage_bindings_and_scope(independent_gateway, services, emulator, tmp_path):
    process, endpoint, database, rp, _, _, source, args = independent_gateway
    cp, ce, cd = services.cloudmap
    ec2, cloud = ec2_client(endpoint), cloud_client(ce)
    _, subnets = network(ec2)
    ns = namespace(cloud, 'remote-http')
    service = cloud.create_service(Name='app', NamespaceId=ns['Id'], HealthCheckCustomConfig={'FailureThreshold':1})['Service']
    target = service['Arn']+'?stage=prod&release=green+release'
    api, aid, integration, _, url = gateway(endpoint, subnets, target)
    deployment = api.create_deployment(ApiId=aid)['DeploymentId']
    api.create_stage(ApiId=aid, StageName='pinned', DeploymentId=deployment)
    with backend('one') as (one, _), backend('two') as (two, _):
        attrs = {'AWS_INSTANCE_IPV4':'127.0.0.1','AWS_INSTANCE_PORT':str(one),'stage':'prod','release':'green release'}
        operation(cloud, cloud.register_instance(ServiceId=service['Id'], InstanceId='one', Attributes=attrs))
        operation(cloud, cloud.register_instance(ServiceId=service['Id'], InstanceId='two', Attributes=dict(attrs, AWS_INSTANCE_PORT=str(two), AWS_INIT_HEALTH_STATUS='UNHEALTHY')))
        operation(cloud, cloud.register_instance(ServiceId=service['Id'], InstanceId='filtered', Attributes=dict(attrs, stage='other', AWS_INSTANCE_PORT='9')))
        operation(cloud, cloud.register_instance(ServiceId=service['Id'], InstanceId='no-port', Attributes={'AWS_INSTANCE_IPV4':'127.0.0.1','stage':'prod','release':'green release'}))
        def check(label):
            for path in ['/request', '/pinned/request']:
                result = requests.get(url+path, timeout=8)
                assert result.status_code == 200, result.text
                assert result.json()['backend'] == label
        check('one')
        cloud.update_instance_custom_health_status(ServiceId=service['Id'], InstanceId='one', Status='UNHEALTHY')
        cloud.update_instance_custom_health_status(ServiceId=service['Id'], InstanceId='two', Status='HEALTHY')
        check('two')
        cloud.update_instance_custom_health_status(ServiceId=service['Id'], InstanceId='two', Status='UNHEALTHY')
        assert requests.get(url, timeout=8).status_code == 502
        cloud.update_instance_custom_health_status(ServiceId=service['Id'], InstanceId='one', Status='HEALTHY')
        # HTTP namespaces need no DNS endpoint, including while Route 53 is down.
        rp.kill(); rp.wait(timeout=15); check('one')
        internal = {'ServiceArn':service['Arn'], 'QueryParameters':{'stage':'prod','release':'green release'}}
        def read(payload=internal, account='000000000000', region='us-east-1'):
            return requests.post(ce, json=payload, headers={'x-amz-target':'AwsEmulatedCloudMap.DiscoverGatewayInstances','authorization':f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/servicediscovery/aws4_request, SignedHeaders=host, Signature=local'}, timeout=8)
        response = read(); assert response.status_code == 200, response.text
        assert response.json()['VPCs'] is None
        assert {v['InstanceId'] for v in response.json()['Instances']} == {'one','no-port'}
        assert read(account='111111111111').status_code == 400
        assert read(region='eu-west-1').status_code == 400
        assert read(dict(internal, ServiceArn=service['Id'])).status_code == 400
        with pytest.raises(ClientError, match='Duplicate discovery'): api.update_integration(ApiId=aid, IntegrationId=integration, IntegrationUri=target+'&stage=other')
        cp.kill(); cp.wait(timeout=15)
        for path in ['', '/pinned/failed']: assert requests.get(url+path, timeout=8).status_code == 502
        saved = api.get_integrations(ApiId=aid)['Items']
        with pytest.raises(ClientError): api.update_integration(ApiId=aid, IntegrationId=integration, Description='cannot-save')
        assert api.get_integrations(ApiId=aid)['Items'] == saved
        cp, ce, _ = services('servicediscovery'); check('one')
        process.kill(); process.wait(timeout=15); process, _, _ = emulator(*args, executable=source); check('one')
        publish(tmp_path, {k:v for k,v in services.endpoints.items() if k != 'servicediscovery'})
        assert requests.get(url, timeout=8).status_code == 502
        publish(tmp_path, services.endpoints); check('one')
        with sqlite3.connect(database) as db:
            assert not db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'discovery_%'").fetchall()
            assert db.execute('SELECT arn FROM apigateway_remote_cloudmap').fetchall() == [(service['Arn'],)]
        with sqlite3.connect(cd) as db:
            assert not db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'apigateway_%'").fetchall()
        # Adding a local Cloud Map module cannot replace already accepted ownership.
        if combined := os.environ.get('AWS_MOCK_GATEWAY_DISCOVERY_COMBINED_BINARY'):
            process.kill(); process.wait(timeout=15); process, _, _ = emulator(*args, executable=combined); check('one')
            assert cloud_client(endpoint).list_namespaces()['Namespaces'] == []
            cp.kill(); cp.wait(timeout=15)
            assert requests.get(url, timeout=8).status_code == 502
            cp, _, _ = services('servicediscovery'); check('one')
        process.kill(); process.wait(timeout=15); process, _, _ = emulator('--endpoint',endpoint,executable=source)
        assert requests.get(url, timeout=8).status_code == 502
        process.kill(); process.wait(timeout=15); emulator(*args,executable=source); check('one')
        for ident in ['one','two','filtered','no-port']: operation(cloud,cloud.deregister_instance(ServiceId=service['Id'],InstanceId=ident))
        cloud.delete_service(Id=service['Id'])
        assert requests.get(url+'/pinned/deleted',timeout=8).status_code == 502


def test_failed_create_and_import_do_not_save_remote_ownership(independent_gateway, services):
    _, endpoint, database, _, _, _, _, _ = independent_gateway
    cloud = cloud_client(services.endpoints['servicediscovery'])
    _, subnets = network(ec2_client(endpoint))
    ns = namespace(cloud,'atomic')
    svc = cloud.create_service(Name='app', NamespaceId=ns['Id'])['Service']
    api = client(endpoint,'apigatewayv2')
    from test_apigatewayv2_vpc_links import create_link
    link = create_link(api,subnets)['VpcLinkId']
    aid = api.create_api(Name='atomic', ProtocolType='HTTP')['ApiId']
    args = dict(ApiId=aid,IntegrationType='HTTP_PROXY',IntegrationMethod='ANY',IntegrationUri=svc['Arn'],ConnectionType='VPC_LINK',ConnectionId=link)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_integration BEFORE INSERT ON apigateway_resources WHEN NEW.kind='integrations' BEGIN SELECT RAISE(ABORT,'injected write failure'); END")
    with pytest.raises(ClientError): api.create_integration(**args)
    assert api.get_integrations(ApiId=aid)['Items'] == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT * FROM apigateway_remote_cloudmap').fetchall() == []
        db.execute('DROP TRIGGER fail_integration')
        db.execute("CREATE TRIGGER fail_binding BEFORE INSERT ON apigateway_remote_cloudmap BEGIN SELECT RAISE(ABORT,'injected binding failure'); END")
    with pytest.raises(ClientError): api.create_integration(**args)
    assert api.get_integrations(ApiId=aid)['Items'] == []
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_binding')
    iid = api.create_integration(**args)['IntegrationId']
    api.create_route(ApiId=aid, RouteKey='$default',Target='integrations/'+iid)
    api.create_stage(ApiId=aid,StageName='$default',AutoDeploy=True)
    exported = json.loads(api.export_api(ApiId=aid,Specification='OAS30',OutputType='JSON',IncludeExtensions=True)['body'].read())
    other = cloud.create_service(Name='other',NamespaceId=ns['Id'])['Service']
    body = json.dumps(exported).replace(svc['Arn'],other['Arn'])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_import BEFORE INSERT ON apigateway_resources WHEN NEW.kind='routes' BEGIN SELECT RAISE(ABORT,'injected route failure'); END")
    with pytest.raises(ClientError): api.import_api(Body=body)
    assert len(api.get_apis()['Items']) == 1
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT arn FROM apigateway_remote_cloudmap').fetchall() == [(svc['Arn'],)]
        db.execute('DROP TRIGGER fail_import')
    imported = api.import_api(Body=body)['ApiId']
    assert api.get_integrations(ApiId=imported)['Items'][0]['IntegrationUri'] == other['Arn']


def test_remote_private_read_rechecks_instances_after_dns_call(independent_gateway, services, tmp_path):
    _, endpoint, _, _, _, _, _, _ = independent_gateway
    cloud = cloud_client(services.endpoints['servicediscovery'])
    vpc, subnets = network(ec2_client(endpoint))
    ns, svc = registry(cloud,vpc)
    with backend('one') as (one,_), backend('two') as (two,_):
        register(cloud,svc,address='127.0.0.1',AWS_INSTANCE_PORT=str(one))
        _, _, _, _, url = gateway(endpoint,subnets,svc['Arn'])
        with proxy(services,tmp_path,delay=True) as (accepted,release,_), ThreadPoolExecutor() as pool:
            pending = pool.submit(requests.get,url,timeout=10)
            assert accepted.wait(5)
            # The destination must also release its database lock during DNS I/O.
            register(cloud,svc,address='127.0.0.1',AWS_INSTANCE_PORT=str(two))
            release.set()
            response = pending.result(timeout=10)
            assert response.status_code == 200 and response.json()['backend'] == 'two', response.text


def test_real_vm_forwarding_with_remote_catalog_and_restart(independent_gateway, services, emulator, vm_tools):
    process, endpoint, _, _, _, _, source, args = independent_gateway
    qemu, qemu_img, image = vm_tools
    process.terminate(); process.wait(timeout=20)
    args = (*args,'--qemu',qemu,'--qemu-img',qemu_img,'--ec2-image',f'{AMI}={image}')
    process, _, _ = emulator(*args,executable=source)
    ec2, cloud = ec2_client(endpoint), cloud_client(services.endpoints['servicediscovery'])
    vpc, subnets = network(ec2)
    user_data = Path('tests/terraform/instance/user-data.sh').read_text().replace('echo AWS_MOCK_USER_DATA_COMPLETED','sync\necho AWS_MOCK_USER_DATA_COMPLETED')
    instance = ec2.run_instances(ImageId=AMI,MinCount=1,MaxCount=1,InstanceType='t3.micro',SubnetId=subnets[0],UserData=user_data)['Instances'][0]
    ns, svc = registry(cloud,vpc)
    register(cloud,svc,address=instance['PrivateIpAddress'],AWS_INSTANCE_PORT='8080')
    api, aid, _, link, url = gateway(endpoint,subnets,svc['Arn'])
    try:
        def check():
            try: return requests.get(url,timeout=3).text
            except requests.RequestException: return ''
        wait_for(check,lambda v:'Terraform launched a real Linux application' in v,timeout=180)
        cp, _, _ = services.cloudmap
        cp.kill();cp.wait(timeout=15)
        assert requests.get(url,timeout=8).status_code == 502
        services('servicediscovery')
        wait_for(check,lambda v:'Terraform launched a real Linux application' in v,timeout=20)
        process.kill();process.wait(timeout=15);emulator(*args,executable=source)
        wait_for(check,lambda v:'Terraform launched a real Linux application' in v,timeout=180)
        assert ec2.describe_instances(InstanceIds=[instance['InstanceId']])['Reservations'][0]['Instances'][0]['InstanceId'] == instance['InstanceId']
    finally:
        api.delete_api(ApiId=aid);api.delete_vpc_link(VpcLinkId=link)
        operation(cloud,cloud.deregister_instance(ServiceId=svc['Id'],InstanceId='one'))
        cloud.delete_service(Id=svc['Id']);operation(cloud,cloud.delete_namespace(Id=ns['Id']))
        ec2.terminate_instances(InstanceIds=[instance['InstanceId']])


@pytest.mark.parametrize('account,region,partition',[('111111111111','cn-north-1','aws-cn'),('222222222222','us-gov-west-1','aws-us-gov')])
def test_scoped_remote_catalog_across_partitions(independent_gateway, services, account, region, partition):
    _, endpoint, _, _, _, _, _, _ = independent_gateway
    ec2 = client(endpoint,'ec2',account,region)
    cloud = client(services.endpoints['servicediscovery'],'servicediscovery',account,region)
    api = client(endpoint,'apigatewayv2',account,region)
    vpc = ec2.create_vpc(CidrBlock='10.92.0.0/16')['Vpc']['VpcId']
    subnet = ec2.create_subnet(VpcId=vpc,CidrBlock='10.92.0.0/24',AvailabilityZone=region+'a')['Subnet']['SubnetId']
    ns = namespace(cloud,'scoped')
    svc = cloud.create_service(Name='app',NamespaceId=ns['Id'])['Service']
    assert svc['Arn'].startswith(f'arn:{partition}:servicediscovery:{region}:{account}:')
    link = api.create_vpc_link(Name='scoped',SubnetIds=[subnet])['VpcLinkId']
    created = api.create_api(Name='scoped',ProtocolType='HTTP');aid = created['ApiId']
    args = dict(ApiId=aid,IntegrationType='HTTP_PROXY',IntegrationMethod='ANY',IntegrationUri=svc['Arn'],ConnectionType='VPC_LINK',ConnectionId=link)
    iid = api.create_integration(**args)['IntegrationId']
    api.create_route(ApiId=aid,RouteKey='$default',Target='integrations/'+iid)
    api.create_stage(ApiId=aid,StageName='$default',AutoDeploy=True)
    with backend('scoped') as (port,_):
        operation(cloud,cloud.register_instance(ServiceId=svc['Id'],InstanceId='one',Attributes={'AWS_INSTANCE_IPV4':'127.0.0.1','AWS_INSTANCE_PORT':str(port)}))
        response = requests.get(created['ApiEndpoint'],timeout=8)
        assert response.status_code == 200 and response.json()['backend'] == 'scoped',response.text
        for arn in [svc['Arn'].replace(account,'000000000000'),svc['Arn'].replace(partition,'aws')]:
            with pytest.raises(ClientError):api.update_integration(ApiId=aid,IntegrationId=iid,IntegrationUri=arn)
        assert client(endpoint,'apigatewayv2').get_apis()['Items'] == []
        assert cloud_client(services.endpoints['servicediscovery']).list_namespaces()['Namespaces'] == []


def test_cloudmap_private_discovery_reads_its_local_zone(independent_gateway, services, emulator):
    process, endpoint, _, rp, _, _, _, _ = independent_gateway
    combined = os.environ.get('AWS_MOCK_GATEWAY_DISCOVERY_COMBINED_BINARY')
    if not combined: pytest.skip('Set AWS_MOCK_GATEWAY_DISCOVERY_COMBINED_BINARY for the local DNS owner')
    process.kill();process.wait(timeout=15)
    emulator('--endpoint',endpoint,executable=combined)
    ec2, cloud = ec2_client(endpoint), cloud_client(endpoint)
    vpc, _ = network(ec2)
    ns, svc = registry(cloud,vpc)
    register(cloud,svc,address='127.0.0.1',AWS_INSTANCE_PORT='8080')
    # No request may consult independent Route 53 for locally owned zones.
    rp.kill();rp.wait(timeout=15)
    def read():
        result = requests.post(endpoint,json={'ServiceArn':svc['Arn']},headers={'x-amz-target':'AwsEmulatedCloudMap.DiscoverGatewayInstances'},timeout=5)
        assert result.status_code == 200,result.text
        return result.json()
    assert read()['VPCs'] == [{'VPCId':vpc,'VPCRegion':'us-east-1'}]
    other = ec2.create_vpc(CidrBlock='10.93.0.0/16')['Vpc']['VpcId']
    r53 = client(endpoint,'route53')
    zone = ns['Properties']['DnsProperties']['HostedZoneId']
    r53.associate_vpc_with_hosted_zone(HostedZoneId=zone,VPC={'VPCId':other,'VPCRegion':'us-east-1'})
    r53.disassociate_vpc_from_hosted_zone(HostedZoneId=zone,VPC={'VPCId':vpc,'VPCRegion':'us-east-1'})
    result = read()
    assert result['VPCs'] == [{'VPCId':other,'VPCRegion':'us-east-1'}]
    assert result['Instances'][0]['Attributes']['AWS_INSTANCE_PORT'] == '8080'
