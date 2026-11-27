import base64
import os
from pathlib import Path
import socket
import sqlite3

import pytest
import requests
from botocore.exceptions import ClientError

from test_apigatewayv2 import error
from test_apigatewayv2_vpc_links import create_link
from test_autoscaling import wait_for
from test_elbv2 import backend, network
from test_instances import AMI, ec2_client, vm_tools
from test_servicediscovery import client as cloud_client, namespace
from test_sns import client


def gateway(endpoint, subnets, target):
    api = client(endpoint, 'apigatewayv2')
    link = create_link(api, subnets)['VpcLinkId']
    created = api.create_api(Name='discovered', ProtocolType='HTTP'); aid = created['ApiId']
    integration = api.create_integration(ApiId=aid, IntegrationType='HTTP_PROXY', IntegrationMethod='ANY', IntegrationUri=target, ConnectionType='VPC_LINK', ConnectionId=link)['IntegrationId']
    api.create_route(ApiId=aid, RouteKey='$default', Target='integrations/'+integration)
    api.create_stage(ApiId=aid, StageName='$default', AutoDeploy=True)
    return api, aid, integration, link, created['ApiEndpoint']


def test_discovery_filters_health_live_registration_scope_and_restart(emulator):
    binary = os.environ.get('AWS_MOCK_GATEWAY_DISCOVERY_BINARY')
    process, endpoint, _ = emulator(executable=binary)
    ec2, cloud = ec2_client(endpoint), cloud_client(endpoint)
    vpc, subnets = network(ec2)
    ns = namespace(cloud, 'application')
    service = cloud.create_service(Name='api', NamespaceId=ns['Id'], HealthCheckCustomConfig={'FailureThreshold':1})['Service']
    target = service['Arn'] + '?stage=prod&deployment=green+release'
    api, aid, integration, link, url = gateway(endpoint, subnets, target)
    assert requests.get(url, timeout=5).status_code == 502
    with backend('first') as (first, _), backend('second') as (second, _):
        attrs = {'AWS_INSTANCE_IPV4':'127.0.0.1', 'AWS_INSTANCE_PORT':str(first), 'stage':'prod', 'deployment':'green release'}
        cloud.register_instance(ServiceId=service['Id'], InstanceId='first', Attributes=attrs)
        cloud.register_instance(ServiceId=service['Id'], InstanceId='second', Attributes=dict(attrs, AWS_INSTANCE_PORT=str(second), AWS_INIT_HEALTH_STATUS='UNHEALTHY'))
        cloud.register_instance(ServiceId=service['Id'], InstanceId='filtered', Attributes=dict(attrs, stage='staging', AWS_INSTANCE_PORT='9'))
        cloud.register_instance(ServiceId=service['Id'], InstanceId='no-port', Attributes={'AWS_INSTANCE_IPV4':'127.0.0.1','stage':'prod','deployment':'green release'})
        def check(label, path='/echo'):
            payload = b'\x00discovered\xff'
            response = requests.post(url + path + '?client=value&client=two', data=payload, timeout=5)
            assert response.status_code == 200, response.text
            data = response.json()
            assert data['backend'] == label and data['path'] == path + '?client=value&client=two'
            assert base64.b64decode(data['body']) == payload
        check('first')
        deployment = api.create_deployment(ApiId=aid)['DeploymentId']
        api.create_stage(ApiId=aid, StageName='pinned', DeploymentId=deployment)
        cloud.update_instance_custom_health_status(ServiceId=service['Id'], InstanceId='first', Status='UNHEALTHY')
        cloud.update_instance_custom_health_status(ServiceId=service['Id'], InstanceId='second', Status='HEALTHY')
        check('second'); check('second', '/pinned/live-discovery')
        cloud.update_instance_custom_health_status(ServiceId=service['Id'], InstanceId='second', Status='UNHEALTHY')
        assert requests.get(url, timeout=5).status_code == 502
        cloud.update_instance_custom_health_status(ServiceId=service['Id'], InstanceId='first', Status='HEALTHY')
        for uri in [service['Arn'].replace('000000000000','111111111111'), service['Arn'].replace('us-east-1','eu-west-1'), target+'&stage=other']:
            error('BadRequestException', api.update_integration, ApiId=aid, IntegrationId=integration, IntegrationType='HTTP_PROXY', IntegrationUri=uri)
            assert api.get_integration(ApiId=aid, IntegrationId=integration)['IntegrationUri'] == target
        exported = api.export_api(ApiId=aid, Specification='OAS30', OutputType='JSON', IncludeExtensions=True)['body'].read().decode()
        clone = api.import_api(Body=exported)['ApiId']
        assert api.get_integrations(ApiId=clone)['Items'][0]['IntegrationUri'] == target
        api.delete_api(ApiId=clone)
        process.kill(); process.wait(timeout=15); process, _, _ = emulator(executable=binary)
        check('first')
        if reduced := os.environ.get('AWS_MOCK_GATEWAY_DISCOVERY_NO_EC2_BINARY'):
            process.kill(); process.wait(timeout=15); process, _, _ = emulator(executable=reduced)
            check('first')
        if reduced := os.environ.get('AWS_MOCK_APIGATEWAY_ONLY_BINARY'):
            process.kill(); process.wait(timeout=15); process, _, _ = emulator(executable=reduced)
            assert api.get_integration(ApiId=aid, IntegrationId=integration)['IntegrationUri'] == target
            assert requests.get(url, timeout=5).status_code == 502
        process.kill(); process.wait(timeout=15); emulator(executable=binary); check('first')
        api.update_integration(ApiId=aid, IntegrationId=integration, IntegrationType='HTTP_PROXY', IntegrationUri=service['Arn']+'?stage=absent')
        assert requests.get(url, timeout=5).status_code == 502
        check('first', '/pinned/unchanged-filter')
        for ident in ['first','second','filtered','no-port']: cloud.deregister_instance(ServiceId=service['Id'], InstanceId=ident)
        cloud.delete_service(Id=service['Id'])
        assert requests.get(url+'/pinned/deleted', timeout=5).status_code == 502
    api.delete_api(ApiId=aid); api.delete_vpc_link(VpcLinkId=link); cloud.delete_namespace(Id=ns['Id'])
    for subnet in subnets: ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=vpc)


def test_discovery_private_namespace_must_match_link_vpc(emulator):
    _, endpoint, _ = emulator(executable=os.environ.get('AWS_MOCK_GATEWAY_DISCOVERY_BINARY'))
    ec2, cloud = ec2_client(endpoint), cloud_client(endpoint)
    vpc, subnets = network(ec2)
    other = ec2.create_vpc(CidrBlock='10.84.0.0/16')['Vpc']['VpcId']
    ns = namespace(cloud, 'other.internal', 'DNS_PRIVATE', Vpc=other)
    service = cloud.create_service(Name='api', NamespaceId=ns['Id'], DnsConfig={'DnsRecords':[{'Type':'SRV','TTL':5}]})['Service']
    with pytest.raises(ClientError, match='share a VPC'): gateway(endpoint, subnets, service['Arn'])


def test_discovery_private_vm_forwarding_rolls_back_and_survives_restart(emulator, vm_tools):
    qemu, qemu_img, image = vm_tools
    binary = os.environ.get('AWS_MOCK_GATEWAY_DISCOVERY_BINARY')
    process, endpoint, database = emulator('--qemu', qemu, '--qemu-img', qemu_img, '--ec2-image', f'{AMI}={image}', executable=binary)
    ec2, cloud = ec2_client(endpoint), cloud_client(endpoint)
    vpc, subnets = network(ec2)
    instance = ec2.run_instances(ImageId=AMI, MinCount=1, MaxCount=1, InstanceType='t3.micro', SubnetId=subnets[0], UserData=Path('tests/terraform/instance/user-data.sh').read_text().replace('echo AWS_MOCK_USER_DATA_COMPLETED', 'sync\necho AWS_MOCK_USER_DATA_COMPLETED'))['Instances'][0]
    ns = namespace(cloud, 'virtual-machines')
    service = cloud.create_service(Name='app', NamespaceId=ns['Id'])['Service']
    cloud.register_instance(ServiceId=service['Id'], InstanceId='vm', Attributes={'AWS_INSTANCE_IPV4':instance['PrivateIpAddress'], 'AWS_INSTANCE_PORT':'8080'})
    api, aid, _, link, url = gateway(endpoint, subnets, service['Arn'])
    try:
        wait_for(lambda: ec2.get_console_output(InstanceId=instance['InstanceId']).get('Output',''), lambda text: 'AWS_MOCK_USER_DATA_COMPLETED' in text, timeout=150)
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER fail_guest_forward BEFORE UPDATE ON ec2_resources WHEN NEW.kind='instance' AND json_array_length(NEW.attributes,'$.ports')>json_array_length(OLD.attributes,'$.ports') BEGIN SELECT RAISE(ABORT,'injected port persistence failure'); END")
        assert requests.get(url, timeout=5).status_code == 502
        with sqlite3.connect(database) as db:
            address, count = db.execute("SELECT json_extract(attributes,'$.localAddress'),json_array_length(attributes,'$.ports') FROM ec2_resources WHERE kind='instance'").fetchone()
            assert count == 0
            db.execute('DROP TRIGGER fail_guest_forward')
        with socket.socket() as listener: listener.bind((address, 8080))
        def application():
            try: return requests.get(url, timeout=3).text
            except requests.RequestException: return ''
        wait_for(application, lambda body: 'Terraform launched a real Linux application' in body, timeout=60)
        process.kill(); process.wait(timeout=15); emulator(executable=binary)
        wait_for(application, lambda body: 'Terraform launched a real Linux application' in body, timeout=150)
    finally:
        api.delete_api(ApiId=aid); api.delete_vpc_link(VpcLinkId=link)
        cloud.deregister_instance(ServiceId=service['Id'], InstanceId='vm'); cloud.delete_service(Id=service['Id']); cloud.delete_namespace(Id=ns['Id'])
        ec2.terminate_instances(InstanceIds=[instance['InstanceId']])
        for subnet in subnets: ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)


@pytest.mark.parametrize('address', ['127.0.0.1', '::1'])
@pytest.mark.parametrize('encrypted', [False, True])
def test_discovery_ip_families_and_verified_tls_without_runtime_modules(emulator, tmp_path, address, encrypted):
    import ssl
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from test_acm import client as acm_client

    process, endpoint, _ = emulator()
    ec2, cloud = ec2_client(endpoint), cloud_client(endpoint)
    vpc, subnets = network(ec2)
    ns = namespace(cloud, 'direct')
    service = cloud.create_service(Name='app', NamespaceId=ns['Id'])['Service']
    hostname = 'discovered.example.com'
    names = []
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            data = self.headers['Host'].encode()
            self.send_response(200); self.send_header('Content-Length', str(len(data))); self.end_headers(); self.wfile.write(data)
        def log_message(self, *args): pass
    class Server(ThreadingHTTPServer):
        address_family = socket.AF_INET6 if ':' in address else socket.AF_INET
    server = Server((address, 0), Handler)
    if encrypted:
        acm = acm_client(endpoint)
        arn = acm.request_certificate(DomainName=hostname, KeyAlgorithm='EC_prime256v1', ValidationMethod='DNS', Options={'Export':'ENABLED'})['CertificateArn']
        exported = acm.export_certificate(CertificateArn=arn, Passphrase=b'backend-password')
        certfile, keyfile = tmp_path/'certificate.pem', tmp_path/'key.pem'
        certfile.write_text(exported['Certificate'] + exported['CertificateChain'])
        keyfile.write_text(exported['PrivateKey']); keyfile.chmod(0o600)
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(certfile, keyfile, password=b'backend-password')
        tls.set_servername_callback(lambda _, name, __: names.append(name))
        server.socket = tls.wrap_socket(server.socket, server_side=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
    try:
        field = 'AWS_INSTANCE_IPV6' if ':' in address else 'AWS_INSTANCE_IPV4'
        cloud.register_instance(ServiceId=service['Id'], InstanceId='direct', Attributes={field:address,'AWS_INSTANCE_PORT':str(server.server_port)})
        api, aid, integration, link, url = gateway(endpoint, subnets, service['Arn'])
        if encrypted: api.update_integration(ApiId=aid, IntegrationId=integration, TlsConfig={'ServerNameToVerify':hostname})
        def check():
            response = requests.get(url, timeout=5)
            host = hostname if encrypted else f'[{address}]' if ':' in address else address
            assert response.status_code == 200 and response.text == f'{host}:{server.server_port}', response.text
            if encrypted: assert names[-1] == hostname
        check()
        # Stored networking and CA roots work without EC2/ACM/ELB/ECS runtimes.
        if reduced := os.environ.get('AWS_MOCK_GATEWAY_DISCOVERY_NO_EC2_BINARY'):
            process.kill(); process.wait(timeout=15); process, _, _ = emulator(executable=reduced); check()
        if encrypted:
            api.update_integration(ApiId=aid, IntegrationId=integration, TlsConfig={'ServerNameToVerify':'wrong.example.com'})
            assert requests.get(url, timeout=5).status_code == 502
            api.update_integration(ApiId=aid, IntegrationId=integration, TlsConfig={'ServerNameToVerify':hostname}); check()
        process.kill(); process.wait(timeout=15); emulator(); check()
        api.delete_api(ApiId=aid); api.delete_vpc_link(VpcLinkId=link)
        cloud.deregister_instance(ServiceId=service['Id'], InstanceId='direct'); cloud.delete_service(Id=service['Id']); cloud.delete_namespace(Id=ns['Id'])
        if encrypted: acm.delete_certificate(CertificateArn=arn)
        for subnet in subnets: ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
    finally:
        server.shutdown(); server.server_close(); thread.join(timeout=5)
        if encrypted: certfile.unlink(); keyfile.unlink()
