import base64
import os
import sqlite3

import pytest
import requests

from test_acm import certificate, client as acm_client, material
from test_apigatewayv2 import error
from test_apigatewayv2_vpc_links import create_link
from test_ecs_network import ec2_client
from test_elbv2 import backend, client as elb_client, free_port, network
from test_sns import client
from test_gateway_discovered_elb import services, private_gateway, count
from test_discovered_logs import until
from test_service_discovery import publish


@pytest.mark.parametrize('network_balancer', [False, True])
def test_private_tls_sni_verification_updates_snapshots_and_recovery(emulator, network_balancer, private_gateway, tmp_path):
    binary = private_gateway.binary
    process, endpoint, database = private_gateway.source
    destination = private_gateway.endpoints['elasticloadbalancing']
    api, elb, acm = client(endpoint, 'apigatewayv2'), elb_client(destination), acm_client(private_gateway.endpoints['acm'])
    ec2 = ec2_client(private_gateway.endpoints['ec2'])
    vpc, subnets = network(ec2)
    link = create_link(api, subnets)['VpcLinkId']
    lb = elb.create_load_balancer(Name='private-tls', Type='network' if network_balancer else 'application', Subnets=subnets)['LoadBalancers'][0]['LoadBalancerArn']
    issued = [acm.request_certificate(DomainName=name, ValidationMethod='DNS', KeyAlgorithm='EC_prime256v1')['CertificateArn'] for name in ['default.example.com', 'secure.example.com']]
    foreign = acm.import_certificate(**material(certificate('secure.example.com', algorithm='ec')))['CertificateArn']
    with backend('verified-tls') as (port, _):
        group = elb.create_target_group(Name='private-tls', VpcId=vpc, TargetType='ip', Protocol='TCP' if network_balancer else 'HTTP', Port=port)['TargetGroups'][0]['TargetGroupArn']
        elb.register_targets(TargetGroupArn=group, Targets=[{'Id':'127.0.0.1'}])
        common = dict(LoadBalancerArn=lb, DefaultActions=[{'Type':'forward', 'TargetGroupArn':group}])
        listener = elb.create_listener(**common, Protocol='TLS' if network_balancer else 'HTTPS', Port=free_port(), Certificates=[{'CertificateArn':issued[0]}])['Listeners'][0]['ListenerArn']
        plain = elb.create_listener(**common, Protocol='TCP' if network_balancer else 'HTTP', Port=free_port())['Listeners'][0]['ListenerArn']
        elb.add_listener_certificates(ListenerArn=listener, Certificates=[{'CertificateArn':issued[1]}])
        created = api.create_api(Name='private-tls', ProtocolType='HTTP'); aid = created['ApiId']; url = created['ApiEndpoint']
        error('BadRequestException', api.create_integration, ApiId=aid, IntegrationType='HTTP_PROXY', IntegrationMethod='ANY', IntegrationUri=listener)
        config = {'ServerNameToVerify':'secure.example.com'}
        integration = api.create_integration(ApiId=aid, IntegrationType='HTTP_PROXY', IntegrationMethod='ANY', IntegrationUri=listener, ConnectionType='VPC_LINK', ConnectionId=link, TlsConfig=config)['IntegrationId']
        api.create_route(ApiId=aid, RouteKey='$default', Target='integrations/'+integration)
        api.create_stage(ApiId=aid, StageName='$default', AutoDeploy=True)
        deployed = api.create_deployment(ApiId=aid)['DeploymentId']
        api.create_stage(ApiId=aid, StageName='pinned', DeploymentId=deployed)
        def check(path='/payload'):
            payload = b'\x00verified TLS\xff'
            response = requests.post(url + path + '?a=1&a=2', data=payload, timeout=5)
            assert response.status_code == 200, response.text
            value = response.json()
            assert value['path'] == path + '?a=1&a=2' and base64.b64decode(value['body']) == payload
            assert value['backend'] == 'verified-tls'
        check()
        current = api.get_integration(ApiId=aid, IntegrationId=integration); current.pop('ResponseMetadata')
        for name in ['*.example.com', 'https://secure.example.com', 'secure.example.com:443', 'secure.example.com/path', 'user@secure.example.com', '127.0.0.1', '127.1', '2130706433', '0x7f000001', 'bad\r\nheader', '-invalid.example.com']:
            error('BadRequestException', api.update_integration, ApiId=aid, IntegrationId=integration, TlsConfig={'ServerNameToVerify':name})
            actual = api.get_integration(ApiId=aid, IntegrationId=integration); actual.pop('ResponseMetadata')
            assert actual == current
        with sqlite3.connect(database) as db:
            db.execute("CREATE TRIGGER fail_tls_update BEFORE UPDATE ON apigateway_resources WHEN NEW.kind='integrations' BEGIN SELECT RAISE(ABORT,'injected failure'); END")
        error('InternalError', api.update_integration, ApiId=aid, IntegrationId=integration, TlsConfig={'ServerNameToVerify':'wrong.example.com'})
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER fail_tls_update')
        check()
        api.update_integration(ApiId=aid, IntegrationId=integration, TlsConfig={'ServerNameToVerify':'wrong.example.com'})
        assert requests.get(url, timeout=5).status_code == 502
        check('/pinned/snapshot')
        api.update_integration(ApiId=aid, IntegrationId=integration, TlsConfig=config)
        elb.remove_listener_certificates(ListenerArn=listener, Certificates=[{'CertificateArn':issued[1]}])
        assert requests.get(url, timeout=5).status_code == 502
        elb.modify_listener(ListenerArn=listener, Certificates=[{'CertificateArn':foreign}])
        assert requests.get(url, timeout=5).status_code == 502  # Correct name, untrusted certificate.
        elb.modify_listener(ListenerArn=listener, Certificates=[{'CertificateArn':issued[0]}])
        elb.add_listener_certificates(ListenerArn=listener, Certificates=[{'CertificateArn':issued[1]}])
        check()
        elb.modify_listener(ListenerArn=listener, Port=free_port())
        check(); check('/pinned/new-port')
        exported = api.export_api(ApiId=aid, Specification='OAS30', OutputType='JSON', IncludeExtensions=True)['body'].read().decode()
        clone = api.import_api(Body=exported)['ApiId']
        assert api.get_integrations(ApiId=clone)['Items'][0]['TlsConfig'] == config
        api.create_stage(ApiId=clone, StageName='$default', AutoDeploy=True)
        assert requests.get(api.get_api(ApiId=clone)['ApiEndpoint'], timeout=5).status_code == 200
        api.reimport_api(ApiId=clone, Body=exported)
        assert requests.get(api.get_api(ApiId=clone)['ApiEndpoint'], timeout=5).status_code == 200
        api.delete_api(ApiId=clone)
        process.kill(); process.wait(timeout=15); process, _, _ = emulator(executable=binary)
        check()
        if private_gateway.independent:
            remote, _, _ = private_gateway.destination
            remote.kill(); remote.wait(timeout=15)
            assert requests.get(url, timeout=5).status_code == 502
            assert requests.get(url + '/pinned/outage', timeout=5).status_code == 502
            private_gateway.start_destination(); check(); check('/pinned/recovered')
            publish(tmp_path, {'ec2':destination})
            assert requests.get(url, timeout=5).status_code == 502
            publish(tmp_path, private_gateway.endpoints); check()
        elif gateway_binary := os.environ.get('AWS_MOCK_APIGATEWAY_ONLY_BINARY'):
            process.kill(); process.wait(timeout=15); process, _, _ = emulator(executable=gateway_binary)
            assert api.get_integration(ApiId=aid, IntegrationId=integration)['TlsConfig'] == config
            assert requests.get(url, timeout=5).status_code == 502
            process.kill(); process.wait(timeout=15); emulator(executable=binary)
            check()
        if private_gateway.acm:
            remote, _, _ = private_gateway.acm
            remote.kill(); remote.wait(timeout=15)
            assert requests.get(url, timeout=5).status_code == 502
            private_gateway.start_acm(); check()
        api.update_integration(ApiId=aid, IntegrationId=integration, IntegrationType='HTTP_PROXY', IntegrationUri=plain, TlsConfig={})
        assert 'TlsConfig' not in api.get_integration(ApiId=aid, IntegrationId=integration)
        check(); check('/pinned/still-tls')
        api.update_integration(ApiId=aid, IntegrationId=integration, IntegrationType='HTTP_PROXY', IntegrationUri=listener, TlsConfig=config)
        check()
        if private_gateway.independent and (combined := os.environ.get('AWS_MOCK_GATEWAY_TLS_BINARY')):
            process.kill(); process.wait(timeout=15); process, _, _ = emulator(executable=combined)
            assert elb_client(endpoint).describe_load_balancers()['LoadBalancers'] == []
            check(); check('/pinned/upgraded')
            api.update_integration(ApiId=aid, IntegrationId=integration, IntegrationUri=plain, TlsConfig={})
            check(); check('/pinned/still-remote')
        api.delete_api(ApiId=aid)
        api.delete_vpc_link(VpcLinkId=link)
        if private_gateway.independent: until(lambda: count(database, 'apigateway_networks') == 0)
        elb.delete_load_balancer(LoadBalancerArn=lb); elb.delete_target_group(TargetGroupArn=group)
    if private_gateway.ec2:
        until(lambda: count(private_gateway.destination[2], 'elbv2_networks') == 0)
    if private_gateway.acm:
        until(lambda: count(private_gateway.destination[2], 'elbv2_certificates') == 0)
    for arn in [*issued, foreign]: acm.delete_certificate(CertificateArn=arn)
    for subnet in subnets: ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=vpc)


def test_private_tls_passes_through_tcp_listener_to_application(emulator, tmp_path, private_gateway):
    import ssl
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    binary = private_gateway.binary
    process, endpoint, database = private_gateway.source
    destination = private_gateway.endpoints['elasticloadbalancing']
    acm, elb, api = acm_client(private_gateway.endpoints['acm']), elb_client(destination), client(endpoint, 'apigatewayv2')
    hostname = 'passthrough.example.com'
    arn = acm.request_certificate(DomainName=hostname, KeyAlgorithm='EC_prime256v1', ValidationMethod='DNS', Options={'Export':'ENABLED'})['CertificateArn']
    exported = acm.export_certificate(CertificateArn=arn, Passphrase=b'backend-password')
    certfile, keyfile = tmp_path/'certificate.pem', tmp_path/'key.pem'
    certfile.write_text(exported['Certificate'] + exported['CertificateChain'])
    keyfile.write_text(exported['PrivateKey']); keyfile.chmod(0o600)
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(certfile, keyfile, password=b'backend-password')
    names = []
    tls.set_servername_callback(lambda _, name, __: names.append(name))
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            data = b'encrypted application'
            self.send_response(200); self.send_header('Content-Length', str(len(data))); self.end_headers(); self.wfile.write(data)
        def log_message(self, *args): pass
    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    server.socket = tls.wrap_socket(server.socket, server_side=True)
    thread = threading.Thread(target=server.serve_forever, daemon=True); thread.start()
    try:
        vpc, subnets = network(ec2_client(private_gateway.endpoints['ec2']))
        link = create_link(api, subnets)['VpcLinkId']
        lb = elb.create_load_balancer(Name='passthrough', Type='network', Subnets=subnets)['LoadBalancers'][0]['LoadBalancerArn']
        group = elb.create_target_group(Name='passthrough', VpcId=vpc, TargetType='ip', Protocol='TCP', Port=server.server_port)['TargetGroups'][0]['TargetGroupArn']
        elb.register_targets(TargetGroupArn=group, Targets=[{'Id':'127.0.0.1'}])
        listener = elb.create_listener(LoadBalancerArn=lb, Protocol='TCP', Port=free_port(), DefaultActions=[{'Type':'forward','TargetGroupArn':group}])['Listeners'][0]['ListenerArn']
        created = api.create_api(Name='passthrough', ProtocolType='HTTP'); aid = created['ApiId']
        integration = api.create_integration(ApiId=aid, IntegrationType='HTTP_PROXY', IntegrationMethod='ANY', IntegrationUri=listener, ConnectionType='VPC_LINK', ConnectionId=link, TlsConfig={'ServerNameToVerify':hostname})['IntegrationId']
        api.create_route(ApiId=aid, RouteKey='$default', Target='integrations/'+integration)
        api.create_stage(ApiId=aid, StageName='$default', AutoDeploy=True)
        assert requests.get(created['ApiEndpoint'], timeout=5).text == 'encrypted application'
        assert names == [hostname]
        process.kill(); process.wait(timeout=15); emulator(executable=binary)
        assert requests.get(created['ApiEndpoint'], timeout=5).text == 'encrypted application'
        assert names == [hostname, hostname]
        api.delete_api(ApiId=aid); api.delete_vpc_link(VpcLinkId=link)
        if private_gateway.independent: until(lambda: count(database, 'apigateway_networks') == 0)
        elb.delete_load_balancer(LoadBalancerArn=lb); elb.delete_target_group(TargetGroupArn=group)
        acm.delete_certificate(CertificateArn=arn)
        if private_gateway.ec2: until(lambda: count(private_gateway.destination[2], 'elbv2_networks') == 0)
        ec2 = ec2_client(private_gateway.endpoints['ec2'])
        for subnet in subnets: ec2.delete_subnet(SubnetId=subnet)
        ec2.delete_vpc(VpcId=vpc)
    finally:
        server.shutdown(); server.server_close(); thread.join(timeout=5)
        certfile.unlink(); keyfile.unlink()
