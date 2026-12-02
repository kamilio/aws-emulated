"""Private gateway listeners resolved through independent ELBv2 discovery."""
import json
import os
import sqlite3
import subprocess
from types import SimpleNamespace

import pytest
import requests
from botocore.exceptions import ClientError

from test_apigatewayv2_vpc_links import create_link
from test_discovered_logs import until, services
from test_elbv2 import backend, free_port, network
from test_service_discovery import publish
from test_sns import client


@pytest.fixture(params=['combined', 'independent', 'independent-network', 'independent-certificates'])
def private_gateway(request, emulator, tmp_path, services):
    remote_certificates = request.param == 'independent-certificates'
    remote_network = remote_certificates or request.param == 'independent-network'
    independent = request.param != 'combined'
    source = os.environ.get('AWS_MOCK_GATEWAY_ELB_SOURCE_BINARY') if independent else os.environ.get('AWS_MOCK_GATEWAY_TLS_BINARY')
    destination = os.environ.get('AWS_MOCK_GATEWAY_ELB_CERTIFICATE_BINARY' if remote_certificates else 'AWS_MOCK_GATEWAY_ELB_REMOTE_NETWORK_BINARY' if remote_network else 'AWS_MOCK_GATEWAY_ELB_DESTINATION_BINARY')
    if independent and not (source and destination):
        pytest.skip('Set AWS_MOCK_GATEWAY_ELB_SOURCE_BINARY and AWS_MOCK_GATEWAY_ELB_DESTINATION_BINARY')
    state = SimpleNamespace(independent=independent, binary=source, destination=None, endpoints={})
    processes = []
    state.ec2 = None
    state.acm = None

    def start_ec2(*arguments):
        state.ec2 = services('ec2', *arguments)
        state.endpoints.update(services.endpoints)
        publish(tmp_path, state.endpoints)
        return state.ec2

    state.start_ec2 = start_ec2

    def start_acm():
        state.acm = services('acm')
        state.endpoints.update(services.endpoints)
        publish(tmp_path, state.endpoints)
        return state.acm

    state.start_acm = start_acm

    def start_destination():
        directory = tmp_path / 'elb'
        directory.mkdir(exist_ok=True)
        announcement = directory / 'endpoint.json'
        database = directory / 'state.sqlite'
        arguments = ['--service-endpoints', str(tmp_path / 'endpoints.json')] if remote_network else []
        with (directory / 'server.log').open('a') as output:
            process = subprocess.Popen([destination, '--bind', '127.0.0.1:0', '--data', str(database), '--endpoint-file', str(announcement), *arguments], stdout=output, stderr=output)
        processes.append(process)
        def ready():
            assert process.poll() is None, (directory / 'server.log').read_text()
            if announcement.exists():
                document = json.loads(announcement.read_text())
                if document['pid'] == process.pid: return document['services']
        found = until(ready)
        assert set(found) == ({'elasticloadbalancing'} if remote_certificates else {'elasticloadbalancing', 'acm'} if remote_network else {'elasticloadbalancing', 'acm', 'ec2'}), found
        state.endpoints.update(found)
        publish(tmp_path, state.endpoints)
        state.destination = process, found['elasticloadbalancing'], database
        return state.destination

    state.start_destination = start_destination
    try:
        if independent:
            if remote_network: start_ec2()
            if remote_certificates: start_acm()
            start_destination()
            state.source = emulator('--service-endpoints', str(tmp_path / 'endpoints.json'), executable=source)
        else:
            state.source = emulator(executable=source)
            state.endpoints.update({key:state.source[1] for key in ['ec2', 'acm', 'elasticloadbalancing']})
        state.endpoints['apigatewayv2'] = state.source[1]
        if independent: publish(tmp_path, state.endpoints)
        yield state
    finally:
        for process in reversed(processes):
            if process.poll() is None:
                process.terminate()
                try: process.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    process.kill(); process.wait(timeout=5)
                    raise


def internal(endpoint, arn, account='000000000000', region='us-east-1'):
    return requests.post(endpoint, json={'ListenerArn':arn}, headers={'x-amz-target':'AwsEmulatedElbv2.GetGatewayListener', 'authorization':f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/elasticloadbalancing/aws4_request, SignedHeaders=host, Signature=local'}, timeout=8)


def count(path, table):
    with sqlite3.connect(path) as db: return db.execute(f'SELECT count(*) FROM {table}').fetchone()[0]


@pytest.mark.parametrize('private_gateway', ['independent'], indirect=True)
def test_listener_scope_validation_rollback_and_public_metadata(private_gateway):
    _, endpoint, database = private_gateway.source
    _, destination, destination_db = private_gateway.destination
    ec2, elb, acm = [client(destination, name) for name in ['ec2', 'elbv2', 'acm']]
    api = client(endpoint, 'apigatewayv2')
    vpc, subnets = network(ec2)
    link = create_link(api, subnets)['VpcLinkId']
    lb = elb.create_load_balancer(Name='scoped', Subnets=subnets)['LoadBalancers'][0]['LoadBalancerArn']
    cert = acm.request_certificate(DomainName='private.example.com', KeyAlgorithm='EC_prime256v1')['CertificateArn']
    listener = elb.create_listener(LoadBalancerArn=lb, Port=free_port(), Protocol='HTTPS', Certificates=[{'CertificateArn':cert}], DefaultActions=[{'Type':'fixed-response','FixedResponseConfig':{'StatusCode':'200'}}])['Listeners'][0]['ListenerArn']
    metadata = internal(destination, listener)
    assert metadata.status_code == 200, metadata.text
    assert set(metadata.json()) == {'ListenerArn','VpcId','Address','Port','Protocol','CertificateAuthority'}
    assert 'BEGIN CERTIFICATE' in metadata.json()['CertificateAuthority'] and 'PRIVATE KEY' not in metadata.text
    assert metadata.json()['VpcId'] == vpc
    for account, region, arn in [('111111111111','us-east-1',listener),('000000000000','eu-west-1',listener),('000000000000','us-east-1',listener.replace('arn:aws:', 'arn:aws-cn:')),('000000000000','us-east-1',listener+'missing')]:
        assert internal(destination, arn, account, region).status_code == 400
    aid = api.create_api(Name='scope', ProtocolType='HTTP')['ApiId']
    config = dict(ApiId=aid, IntegrationType='HTTP_PROXY', IntegrationMethod='ANY', ConnectionType='VPC_LINK', ConnectionId=link, IntegrationUri=listener, TlsConfig={'ServerNameToVerify':'private.example.com'})
    for uri in [listener.replace(':000000000000:', ':111111111111:'),listener.replace(':us-east-1:', ':eu-west-1:'),listener.replace('arn:aws:', 'arn:aws-cn:'),listener+'missing',lb]:
        with pytest.raises(ClientError): api.create_integration(**dict(config,IntegrationUri=uri))
    other_vpc = ec2.create_vpc(CidrBlock='10.90.0.0/16')['Vpc']['VpcId']
    other_subnet = ec2.create_subnet(VpcId=other_vpc,CidrBlock='10.90.0.0/24')['Subnet']['SubnetId']
    other_link = create_link(api,[other_subnet])['VpcLinkId']
    with pytest.raises(ClientError,match='same VPC'): api.create_integration(**dict(config,ConnectionId=other_link))
    assert count(database,'apigateway_remote_listeners') == 0
    for table in ['apigateway_remote_listeners','apigateway_resources']:
        with sqlite3.connect(database) as db: db.execute(f"CREATE TRIGGER injected BEFORE INSERT ON {table} BEGIN SELECT RAISE(ABORT,'failed binding'); END")
        with pytest.raises(ClientError): api.create_integration(**config)
        assert api.get_integrations(ApiId=aid)['Items'] == [] and count(database,'apigateway_remote_listeners') == 0
        with sqlite3.connect(database) as db: db.execute('DROP TRIGGER injected')
    api.create_integration(**config)
    with sqlite3.connect(database) as db:
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert not tables.intersection({'elbv2_resources','ec2_resources','acm_authority','acm_resources'})
        assert db.execute('SELECT arn FROM apigateway_remote_listeners').fetchall() == [(listener,)]
        dump = '\n'.join(db.iterdump())
        assert 'BEGIN CERTIFICATE' not in dump and 'PRIVATE KEY' not in dump
    with sqlite3.connect(destination_db) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'apigateway_%'").fetchall()
    api.delete_api(ApiId=aid)
    api.delete_vpc_link(VpcLinkId=link); api.delete_vpc_link(VpcLinkId=other_link)
    until(lambda:count(database,'apigateway_networks') == 0)


@pytest.mark.parametrize('private_gateway', ['independent'], indirect=True)
def test_import_rollback_and_concurrent_integration_changes(private_gateway, tmp_path):
    import threading
    from concurrent.futures import ThreadPoolExecutor
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    _, endpoint, database = private_gateway.source
    _, destination, _ = private_gateway.destination
    ec2, elb = client(destination, 'ec2'), client(destination, 'elbv2')
    api = client(endpoint, 'apigatewayv2')
    _, subnets = network(ec2)
    link = create_link(api, subnets)['VpcLinkId']
    lb = elb.create_load_balancer(Name='changes', Subnets=subnets)['LoadBalancers'][0]['LoadBalancerArn']
    listeners = [elb.create_listener(LoadBalancerArn=lb, Port=free_port(), Protocol='HTTP', DefaultActions=[{'Type':'fixed-response','FixedResponseConfig':{'StatusCode':'200','ContentType':'text/plain','MessageBody':label}}])['Listeners'][0]['ListenerArn'] for label in ['one','two','three']]
    created = api.create_api(Name='changes', ProtocolType='HTTP'); aid, url = created['ApiId'], created['ApiEndpoint']
    integration = api.create_integration(ApiId=aid, IntegrationType='HTTP_PROXY', IntegrationMethod='ANY', ConnectionType='VPC_LINK', ConnectionId=link, IntegrationUri=listeners[0])['IntegrationId']
    api.create_route(ApiId=aid, RouteKey='$default', Target='integrations/'+integration)
    api.create_stage(ApiId=aid, StageName='$default', AutoDeploy=True)
    body = api.export_api(ApiId=aid, Specification='OAS30', OutputType='JSON', IncludeExtensions=True)['body'].read().decode().replace(listeners[0], listeners[1])
    with sqlite3.connect(database) as db: db.execute("CREATE TRIGGER injected BEFORE INSERT ON apigateway_resources WHEN NEW.kind='routes' BEGIN SELECT RAISE(ABORT,'failed import'); END")
    for action in [lambda:api.import_api(Body=body),lambda:api.reimport_api(ApiId=aid,Body=body)]:
        with pytest.raises(ClientError): action()
        assert count(database,'apigateway_remote_listeners') == 1
        assert len(api.get_apis()['Items']) == 1
        assert api.get_integration(ApiId=aid,IntegrationId=integration)['IntegrationUri'] == listeners[0]
        assert requests.get(url,timeout=5).text == 'one'
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER injected')
    accepted, release = threading.Event(), threading.Event()
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args): pass
        def do_POST(self):
            data = self.rfile.read(int(self.headers['content-length']))
            response = requests.post(destination, data=data, headers={k:v for k,v in self.headers.items() if k.lower() not in ['host','content-length']},timeout=5)
            if json.loads(data).get('ListenerArn') == listeners[0]:
                accepted.set(); release.wait(4)
            self.send_response(response.status_code); self.send_header('Content-Length',str(len(response.content)))
            self.end_headers(); self.wfile.write(response.content)
    proxy = ThreadingHTTPServer(('127.0.0.1',0),Handler)
    worker = threading.Thread(target=proxy.serve_forever,daemon=True); worker.start()
    publish(tmp_path,dict(private_gateway.endpoints,elasticloadbalancing=f'http://127.0.0.1:{proxy.server_port}'))
    try:
        with ThreadPoolExecutor() as pool:
            # The PATCH reads listener one, then must recheck the current integration.
            pending = pool.submit(api.update_integration,ApiId=aid,IntegrationId=integration,Description='stale')
            assert accepted.wait(3)
            api.update_integration(ApiId=aid,IntegrationId=integration,IntegrationUri=listeners[1],Description='current')
            release.set()
            with pytest.raises(ClientError,match='current discovery'): pending.result(timeout=6)
        value = api.get_integration(ApiId=aid,IntegrationId=integration)
        assert value['IntegrationUri'] == listeners[1] and value['Description'] == 'current'
        assert requests.get(url,timeout=5).text == 'two'
        # Unrelated changes must survive a delayed response for the same listener.
        publish(tmp_path,private_gateway.endpoints)
        api.update_integration(ApiId=aid,IntegrationId=integration,IntegrationUri=listeners[0])
        accepted.clear(); release.clear()
        publish(tmp_path,dict(private_gateway.endpoints,elasticloadbalancing=f'http://127.0.0.1:{proxy.server_port}'))
        with ThreadPoolExecutor() as pool:
            pending = pool.submit(api.update_integration,ApiId=aid,IntegrationId=integration,Description='accepted')
            assert accepted.wait(3)
            publish(tmp_path,private_gateway.endpoints)
            api.update_integration(ApiId=aid,IntegrationId=integration,TimeoutInMillis=9000)
            release.set(); pending.result(timeout=6)
        value = api.get_integration(ApiId=aid,IntegrationId=integration)
        assert value['TimeoutInMillis'] == 9000 and value['Description'] == 'accepted'
    finally:
        release.set(); proxy.shutdown(); proxy.server_close(); worker.join(timeout=5)
        publish(tmp_path,private_gateway.endpoints)
    # A failed update must not claim another listener or change active routing.
    with sqlite3.connect(database) as db: db.execute("CREATE TRIGGER injected BEFORE UPDATE ON apigateway_resources WHEN NEW.kind='integrations' BEGIN SELECT RAISE(ABORT,'failed update'); END")
    with pytest.raises(ClientError): api.update_integration(ApiId=aid,IntegrationId=integration,IntegrationUri=listeners[2])
    assert count(database,'apigateway_remote_listeners') == 2
    assert requests.get(url,timeout=5).text == 'one'
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER injected')
    api.reimport_api(ApiId=aid,Body=body)
    assert requests.get(url,timeout=5).text == 'two'
    deployment = api.create_deployment(ApiId=aid)['DeploymentId']
    api.create_stage(ApiId=aid,StageName='pinned',DeploymentId=deployment)
    elb.delete_listener(ListenerArn=listeners[1])
    for path in ['', '/pinned/deleted']:
        assert requests.get(url+path,timeout=5).status_code == 502


@pytest.mark.parametrize('private_gateway', ['independent'], indirect=True)
@pytest.mark.parametrize('account,region,partition', [('111111111111','cn-north-1','aws-cn'),('222222222222','us-gov-west-1','aws-us-gov')])
def test_listener_partition_scope_and_plain_http(private_gateway, account, region, partition):
    _, endpoint, _ = private_gateway.source
    _, destination, _ = private_gateway.destination
    ec2, elb = [client(destination,name,account,region) for name in ['ec2','elbv2']]
    api = client(endpoint,'apigatewayv2',account,region)
    vpc = ec2.create_vpc(CidrBlock='10.92.0.0/16')['Vpc']['VpcId']
    subnets = [ec2.create_subnet(VpcId=vpc,CidrBlock=f'10.92.{i}.0/24',AvailabilityZone=region+zone)['Subnet']['SubnetId'] for i,zone in enumerate(['a','b'])]
    link = create_link(api,subnets)['VpcLinkId']
    lb = elb.create_load_balancer(Name='scoped',Subnets=subnets)['LoadBalancers'][0]['LoadBalancerArn']
    with backend('scoped') as (port,_):
        group = elb.create_target_group(Name='scoped',VpcId=vpc,TargetType='ip',Protocol='HTTP',Port=port)['TargetGroups'][0]['TargetGroupArn']
        elb.register_targets(TargetGroupArn=group,Targets=[{'Id':'127.0.0.1'}])
        listener = elb.create_listener(LoadBalancerArn=lb,Protocol='HTTP',Port=free_port(),DefaultActions=[{'Type':'forward','TargetGroupArn':group}])['Listeners'][0]['ListenerArn']
        assert listener.startswith(f'arn:{partition}:elasticloadbalancing:{region}:{account}:')
        assert internal(destination,listener,account,region).status_code == 200
        assert internal(destination,listener).status_code == 400
        created = api.create_api(Name='scoped',ProtocolType='HTTP'); aid = created['ApiId']
        iid = api.create_integration(ApiId=aid,IntegrationType='HTTP_PROXY',IntegrationMethod='ANY',ConnectionType='VPC_LINK',ConnectionId=link,IntegrationUri=listener)['IntegrationId']
        api.create_route(ApiId=aid,RouteKey='$default',Target='integrations/'+iid)
        api.create_stage(ApiId=aid,StageName='$default',AutoDeploy=True)
        response = requests.get(created['ApiEndpoint'],timeout=5)
        assert response.status_code == 200 and response.json()['backend'] == 'scoped', response.text
        assert client(endpoint,'apigatewayv2').get_apis()['Items'] == []


@pytest.mark.parametrize('private_gateway', ['independent'], indirect=True)
def test_saved_local_catalog_cannot_switch_to_discovered_listener(private_gateway, emulator, tmp_path):
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    combined = os.environ.get('AWS_MOCK_GATEWAY_TLS_BINARY')
    if not combined: pytest.skip('Set AWS_MOCK_GATEWAY_TLS_BINARY for local catalog upgrade checks')
    process, endpoint, database = private_gateway.source
    process.kill(); process.wait(timeout=15)
    process, _, _ = emulator(executable=combined)
    ec2, elb, api = [client(endpoint,name) for name in ['ec2','elbv2','apigatewayv2']]
    vpc, subnets = network(ec2)
    link = create_link(api,subnets)['VpcLinkId']
    lb = elb.create_load_balancer(Name='owned',Subnets=subnets)['LoadBalancers'][0]['LoadBalancerArn']
    listener = elb.create_listener(LoadBalancerArn=lb,Protocol='HTTP',Port=free_port(),DefaultActions=[{'Type':'fixed-response','FixedResponseConfig':{'StatusCode':'200','MessageBody':'local'}}])['Listeners'][0]['ListenerArn']
    created = api.create_api(Name='owned',ProtocolType='HTTP'); aid, url = created['ApiId'], created['ApiEndpoint']
    iid = api.create_integration(ApiId=aid,IntegrationType='HTTP_PROXY',IntegrationMethod='ANY',ConnectionType='VPC_LINK',ConnectionId=link,IntegrationUri=listener)['IntegrationId']
    api.create_route(ApiId=aid,RouteKey='$default',Target='integrations/'+iid)
    api.create_stage(ApiId=aid,StageName='$default',AutoDeploy=True)
    assert requests.get(url,timeout=5).text == 'local'
    calls = []
    with backend('remote') as (port,_):
        class Handler(BaseHTTPRequestHandler):
            def log_message(self,*args): pass
            def do_POST(self):
                calls.append(self.rfile.read(int(self.headers['content-length'])))
                value = json.dumps({'ListenerArn':listener,'VpcId':vpc,'Address':'127.0.0.1','Port':port,'Protocol':'HTTP'}).encode()
                self.send_response(200); self.send_header('Content-Length',str(len(value)))
                self.end_headers(); self.wfile.write(value)
        remote = ThreadingHTTPServer(('127.0.0.1',0),Handler)
        worker = threading.Thread(target=remote.serve_forever,daemon=True); worker.start()
        publish(tmp_path,dict(private_gateway.endpoints,elasticloadbalancing=f'http://127.0.0.1:{remote.server_port}'))
        try:
            process.kill(); process.wait(timeout=15)
            process, _, _ = emulator(executable=private_gateway.binary)
            assert requests.get(url,timeout=5).status_code == 502
            with pytest.raises(ClientError,match='Restore ELBv2'):
                api.update_integration(ApiId=aid,IntegrationId=iid,Description='cannot-move')
            assert calls == [] and count(database,'apigateway_remote_listeners') == 0
            process.kill(); process.wait(timeout=15); emulator(executable=combined)
            assert requests.get(url,timeout=5).text == 'local'
            assert calls == []
        finally:
            remote.shutdown(); remote.server_close(); worker.join(timeout=5)
            publish(tmp_path,private_gateway.endpoints)
