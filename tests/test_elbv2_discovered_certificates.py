"""Independent ACM owns TLS identities and durable listener references."""
import json
import os
import sqlite3
import ssl
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

import pytest
import requests
from botocore.exceptions import ClientError

from test_acm import certificate, material
from test_discovered_logs import services, until
from test_elbv2 import backend, free_port
from test_elbv2_tls import request, POLICY
from test_elbv2_discovered_network import count
from test_service_discovery import publish
from test_sns import client


@pytest.fixture
def independent(services, emulator, tmp_path):
    binary=os.environ.get('AWS_MOCK_ELBV2_CERTIFICATE_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_ELBV2_CERTIFICATE_BINARY to cli,elbv2')
    ep,ee,ed=services('ec2')
    ap,ae,ad=services('acm')
    args=('--service-endpoints',str(tmp_path/'endpoints.json'))
    process,endpoint,database=emulator(*args,executable=binary)
    services.endpoints['elasticloadbalancing']=endpoint
    publish(tmp_path,services.endpoints)
    return SimpleNamespace(process=process,endpoint=endpoint,database=database,ap=ap,ae=ae,ad=ad,ee=ee,ed=ed,binary=binary,args=args,root=tmp_path)


def create(state,kind='application',account='000000000000',region='us-east-1'):
    elb,acm,ec2=(client(ep,service,account=account,region=region) for ep,service in [(state.endpoint,'elbv2'),(state.ae,'acm'),(state.ee,'ec2')])
    vpc=ec2.create_vpc(CidrBlock='10.83.0.0/16')['Vpc']['VpcId']
    subnets=[ec2.create_subnet(VpcId=vpc,CidrBlock=f'10.83.{i}.0/24',AvailabilityZone=region+zone)['Subnet']['SubnetId'] for i,zone in enumerate(['a','b'])]
    lb=elb.create_load_balancer(Name='certificates',Type=kind,Subnets=subnets)['LoadBalancers'][0]
    root=certificate('Independent TLS root',ca=True)
    pair=certificate(issuer=root)
    arn=acm.import_certificate(**material(pair,[root]))['CertificateArn']
    return elb,acm,vpc,lb,root,pair,arn


def listener(elb,lb,arn,**changes):
    args=dict(LoadBalancerArn=lb['LoadBalancerArn'],Protocol='HTTPS',Port=free_port(),SslPolicy=POLICY,Certificates=[{'CertificateArn':arn}],DefaultActions=[{'Type':'fixed-response','FixedResponseConfig':{'StatusCode':'200','MessageBody':'independent TLS'}}])
    args.update(changes)
    return elb.create_listener(**args)['Listeners'][0],args


def settled(s,expected):
    until(lambda:count(s.database,'elbv2_certificates')==expected)
    assert count(s.ad,'acm_elbv2_references','released=0')==expected


def internal(endpoint,action,payload,account='000000000000',region='us-east-1'):
    return requests.post(endpoint,json=payload,headers={'x-amz-target':'AwsEmulatedAcm.'+action,'authorization':f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/acm/aws4_request, SignedHeaders=host, Signature=local'},timeout=8)


def test_real_tls_reimport_sni_policy_restarts_and_no_private_key_copies(independent,services,emulator):
    s=independent
    elb,acm,_,lb,root,pair,arn=create(s)
    li,args=listener(elb,lb,arn); lid=li['ListenerArn']; address=lb['DNSName']; port=li['Port']
    assert elb.create_listener(**args)['Listeners']==[li]
    settled(s,1)
    for version in [ssl.TLSVersion.TLSv1_2,ssl.TLSVersion.TLSv1_3]:
        assert request(address,port,root,version=version)[2].serial_number==pair[0].serial_number
    assert acm.describe_certificate(CertificateArn=arn)['Certificate']['InUseBy']==[lb['LoadBalancerArn']]
    with pytest.raises(ClientError,match='ResourceInUseException'):acm.delete_certificate(CertificateArn=arn)
    other=certificate('secure.local',issuer=root,algorithm='ec')
    oid=acm.import_certificate(**material(other,[root]))['CertificateArn']
    elb.add_listener_certificates(ListenerArn=lid,Certificates=[{'CertificateArn':oid}]);settled(s,1)
    assert request(address,port,root,name='secure.local')[2].serial_number==other[0].serial_number
    replacement=certificate(issuer=root)
    acm.import_certificate(CertificateArn=arn,**material(replacement,[root]))
    assert request(address,port,root)[2].serial_number==replacement[0].serial_number
    elb.modify_listener(ListenerArn=lid,SslPolicy='ELBSecurityPolicy-TLS13-1-3-2021-06')
    with pytest.raises(ssl.SSLError):request(address,port,root,version=ssl.TLSVersion.TLSv1_2)
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=s.binary)
    s.ap.kill();s.ap.wait(timeout=15)
    assert elb.describe_listeners(ListenerArns=[lid])['Listeners'][0]['ListenerArn']==lid
    with pytest.raises((OSError,ssl.SSLError)):request(address,port,root)
    s.ap,_,_=services('acm')
    assert request(address,port,root)[2].serial_number==replacement[0].serial_number
    assert request(address,port,root,name='secure.local')[2].serial_number==other[0].serial_number
    issued=acm.request_certificate(DomainName='passthrough.example.com',KeyAlgorithm='EC_prime256v1')['CertificateArn']
    ca=acm.get_certificate(CertificateArn=issued)['CertificateChain']
    plain=elb.create_listener(LoadBalancerArn=lb['LoadBalancerArn'],Protocol='HTTP',Port=free_port(),DefaultActions=args['DefaultActions'])['Listeners'][0]['ListenerArn']
    full=os.environ.get('AWS_MOCK_ELBV2_CERTIFICATE_FULL_BINARY')
    if full:
        s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=full)
        assert client(s.endpoint,'acm').list_certificates()['CertificateSummaryList']==[]
        public=requests.post(s.endpoint,json={'ListenerArn':plain,'VerifyTls':True},headers={'x-amz-target':'AwsEmulatedElbv2.GetGatewayListener'},timeout=5)
        assert public.status_code==200 and public.json()['CertificateAuthority']==ca
        assert 'PRIVATE KEY' not in public.text
        assert elb.create_listener(**dict(args,SslPolicy='ELBSecurityPolicy-TLS13-1-3-2021-06'))['Listeners'][0]['ListenerArn']==lid
        elb.modify_listener(ListenerArn=lid,Port=port)
        assert request(address,port,root)[2].serial_number==replacement[0].serial_number
    elb.remove_listener_certificates(ListenerArn=lid,Certificates=[{'CertificateArn':oid}]);settled(s,1)
    acm.delete_certificate(CertificateArn=oid)
    for path in [s.database,*s.database.parent.glob(s.database.name+'-*')]:
        assert b'PRIVATE KEY' not in path.read_bytes()
    assert 'PRIVATE KEY' not in (s.root/'server.log').read_text()
    elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn']);settled(s,0)
    acm.delete_certificate(CertificateArn=arn)


def test_failed_acquisition_commit_and_cleanup_keep_references(independent):
    s=independent
    elb,acm,_,lb,root,pair,arn=create(s)
    for dbpath,table in [(s.ad,'acm_elbv2_references'),(s.database,'elbv2_resources')]:
        with sqlite3.connect(dbpath) as db:db.execute(f"CREATE TRIGGER fail_cert BEFORE INSERT ON {table} BEGIN SELECT RAISE(ABORT,'certificate write failure'); END")
        with pytest.raises(ClientError):listener(elb,lb,arn)
        with sqlite3.connect(dbpath) as db:db.execute('DROP TRIGGER fail_cert')
        settled(s,0)
        assert acm.describe_certificate(CertificateArn=arn)['Certificate']['InUseBy']==[]
    li,_=listener(elb,lb,arn);lid=li['ListenerArn']
    other=acm.import_certificate(**material(certificate(issuer=root),[root]))['CertificateArn']
    with sqlite3.connect(s.database) as db:db.execute("CREATE TRIGGER fail_cert BEFORE UPDATE ON elbv2_resources WHEN NEW.kind='listener' BEGIN SELECT RAISE(ABORT,'certificate update failure'); END")
    with pytest.raises(ClientError):elb.modify_listener(ListenerArn=lid,Certificates=[{'CertificateArn':other}])
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER fail_cert')
    settled(s,1)
    assert request(lb['DNSName'],li['Port'],root)[2].serial_number==pair[0].serial_number
    acm.delete_certificate(CertificateArn=other)
    with sqlite3.connect(s.database) as db:db.execute("CREATE TRIGGER fail_ack BEFORE DELETE ON elbv2_certificates BEGIN SELECT RAISE(ABORT,'lost release acknowledgement'); END")
    elb.delete_listener(ListenerArn=lid)
    until(lambda:count(s.ad,'acm_elbv2_references','released=0')==0)
    assert count(s.database,'elbv2_certificates')==1
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER fail_ack')
    settled(s,0);acm.delete_certificate(CertificateArn=arn)


def test_outage_delete_restart_late_acquire_and_release_replay(independent,services,emulator):
    s=independent
    elb,acm,_,lb,_,_,arn=create(s)
    li,_=listener(elb,lb,arn);settled(s,1)
    with sqlite3.connect(s.ad) as db:
        payload=json.loads(db.execute('SELECT request FROM acm_elbv2_references WHERE released=0').fetchone()[0])
    assert internal(s.ae,'AcquireListenerCertificates',payload).status_code==200
    changed=dict(payload,certificates=[arn,arn])
    assert internal(s.ae,'AcquireListenerCertificates',changed).json()['__type'].endswith('IdempotentParameterMismatch')
    for account,region in [('111111111111','us-east-1'),('000000000000','eu-west-1')]:
        assert internal(s.ae,'GetListenerCertificates',payload,account,region).status_code>=400
    s.ap.kill();s.ap.wait(timeout=15)
    elb.delete_listener(ListenerArn=li['ListenerArn'])
    assert count(s.ad,'acm_elbv2_references','released=0')==1
    s.process.kill();s.process.wait(timeout=15);emulator(*s.args,executable=s.binary)
    services('acm');settled(s,0)
    assert internal(s.ae,'AcquireListenerCertificates',payload).status_code>=400
    assert internal(s.ae,'GetListenerCertificates',payload).status_code>=400
    assert internal(s.ae,'ReleaseListenerCertificates',payload).status_code==200
    payload['token']='a'*32
    assert internal(s.ae,'ReleaseListenerCertificates',payload).status_code==200
    assert internal(s.ae,'AcquireListenerCertificates',payload).status_code>=400
    acm.delete_certificate(CertificateArn=arn)


def test_plaintext_conversion_releases_certificates_during_acm_outage(independent,services):
    s=independent
    elb,acm,_,lb,root,_,arn=create(s)
    li,_=listener(elb,lb,arn)
    s.ap.kill();s.ap.wait(timeout=15)
    elb.modify_listener(ListenerArn=li['ListenerArn'],Protocol='HTTP')
    assert requests.get(f'http://{lb["DNSName"]}:{li["Port"]}',timeout=5).text=='independent TLS'
    services('acm');settled(s,0)
    elb.modify_listener(ListenerArn=li['ListenerArn'],Protocol='HTTPS',Certificates=[{'CertificateArn':arn}])
    assert request(lb['DNSName'],li['Port'],root)[1]==b'independent TLS'
    publish(s.root,{'ec2':s.ee})
    with pytest.raises((OSError,ssl.SSLError)):request(lb['DNSName'],li['Port'],root)
    assert elb.describe_listeners(ListenerArns=[li['ListenerArn']])['Listeners']
    publish(s.root,services.endpoints)
    assert request(lb['DNSName'],li['Port'],root)[1]==b'independent TLS'


@pytest.mark.parametrize('account,region,partition',[('111111111111','cn-north-1','aws-cn'),('222222222222','us-gov-west-1','aws-us-gov')])
def test_partition_scope_and_expired_certificates(independent,account,region,partition):
    s=independent
    elb,acm,_,lb,root,_,arn=create(s,account=account,region=region)
    li,_=listener(elb,lb,arn)
    assert li['ListenerArn'].startswith('arn:'+partition+':')
    assert request(lb['DNSName'],li['Port'],root)[1]==b'independent TLS'
    with sqlite3.connect(s.ad) as db:db.execute("UPDATE acm_certificates SET document=json_set(document,'$.NotAfter',0) WHERE arn=?",[arn])
    with pytest.raises((OSError,ssl.SSLError)):request(lb['DNSName'],li['Port'],root)
    with pytest.raises(ClientError,match='UnsupportedCertificate'):elb.modify_listener(ListenerArn=li['ListenerArn'],Port=li['Port'])
    elb.delete_listener(ListenerArn=li['ListenerArn']);settled(s,0)
    acm.delete_certificate(CertificateArn=arn)


def test_nlb_tls_alpn_and_actual_forwarding(independent):
    s=independent
    elb,acm,vpc,lb,root,pair,arn=create(s,kind='network')
    with backend('independent certificate') as (port,_):
        group=elb.create_target_group(Name='certificate-target',TargetType='ip',VpcId=vpc,Protocol='TCP',Port=port)['TargetGroups'][0]['TargetGroupArn']
        elb.register_targets(TargetGroupArn=group,Targets=[{'Id':'127.0.0.1'}])
        li,_=listener(elb,lb,arn,Protocol='TLS',AlpnPolicy=['HTTP1Only'],DefaultActions=[{'Type':'forward','TargetGroupArn':group}])
        headers,body,peer,_=request(lb['DNSName'],li['Port'],root)
        assert peer.serial_number==pair[0].serial_number and b'independent certificate' in body
        elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn']);settled(s,0)
        acm.delete_certificate(CertificateArn=arn)


def test_saved_local_certificate_catalog_never_rebinds(independent,emulator):
    from test_elbv2_tls import setup
    s=independent
    full=os.environ.get('AWS_MOCK_ELBV2_CERTIFICATE_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_ELBV2_CERTIFICATE_FULL_BINARY')
    s.process.kill();s.process.wait(timeout=15)
    process,endpoint,_=emulator(*s.args,executable=full)
    elb,acm,lb,root,arn,_,port,li,_=setup(endpoint)
    process.kill();process.wait(timeout=15);process,_,_=emulator(*s.args,executable=s.binary)
    with pytest.raises((OSError,ssl.SSLError)):request(lb['DNSName'],port,root)
    with pytest.raises(ClientError):elb.modify_listener(ListenerArn=li['ListenerArn'],Port=port)
    assert count(s.ad,'acm_elbv2_references')==0
    process.kill();process.wait(timeout=15);emulator(*s.args,executable=full)
    assert request(lb['DNSName'],port,root)[1]==b'real TLS'


@contextmanager
def delayed_acquisition(services,tmp_path,service='acm'):
    accepted,release=threading.Event(),threading.Event()
    calls=[];destination=services.endpoints[service]
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            data=self.rfile.read(int(self.headers['content-length']))
            response=requests.post(destination,data=data,headers={k:v for k,v in self.headers.items() if k.lower() not in ['host','content-length']},timeout=8)
            if self.headers.get('x-amz-target','').endswith('AcquireListenerCertificates'):
                calls.append(json.loads(data));accepted.set();release.wait(8)
                self.close_connection=True;return
            self.send_response(response.status_code);self.send_header('content-length',str(len(response.content)))
            self.end_headers();self.wfile.write(response.content)
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    publish(tmp_path,dict(services.endpoints,**{service:f'http://127.0.0.1:{server.server_port}'}))
    try:yield accepted,release,calls
    finally:
        release.set();server.shutdown();server.server_close();thread.join(timeout=5)
        publish(tmp_path,services.endpoints)


@pytest.mark.parametrize('crash',[False,True])
def test_lost_acquisition_reply_and_crash_do_not_leak_references(independent,services,emulator,crash):
    s=independent
    elb,acm,_,lb,_,_,arn=create(s)
    with delayed_acquisition(services,s.root) as (accepted,release,calls),ThreadPoolExecutor() as pool:
        pending=pool.submit(listener,elb,lb,arn)
        assert accepted.wait(4)
        assert elb.describe_listeners(LoadBalancerArn=lb['LoadBalancerArn'])['Listeners']==[]
        with pytest.raises(ClientError,match='ResourceInUseException'):acm.delete_certificate(CertificateArn=arn)
        if crash:
            s.process.kill();s.process.wait(timeout=15);emulator(*s.args,executable=s.binary)
            until(lambda:count(s.ad,'acm_elbv2_references','released=0')==0)
        release.set()
        with pytest.raises(Exception):pending.result(timeout=10)
        settled(s,0)
        assert len(calls)==1 and internal(s.ae,'AcquireListenerCertificates',calls[0]).status_code==400
    acm.delete_certificate(CertificateArn=arn)


def test_stack_launcher_wires_ec2_acm_and_elb_with_stable_tls(tmp_path):
    import subprocess
    binaries={name:os.environ.get(env) for name,env in [('elasticloadbalancing','AWS_MOCK_ELBV2_CERTIFICATE_BINARY'),('ec2','AWS_MOCK_EC2_BINARY'),('acm','AWS_MOCK_ACM_BINARY')]}
    if not all(binaries.values()):pytest.skip('Standalone ELB, EC2 and ACM binaries are required')
    command=[binaries['elasticloadbalancing'],'stack','--data-dir',str(tmp_path/'stack')]
    for name,binary in binaries.items():command+=['--service',name+'='+binary]
    announcement=tmp_path/'stack'/'endpoints.json'
    with (tmp_path/'launcher.log').open('w') as output:
        process=subprocess.Popen(command,stdout=output,stderr=output)
        try:
            def ready():
                assert process.poll() is None,(tmp_path/'launcher.log').read_text()
                return json.loads(announcement.read_text())['services'] if announcement.exists() else None
            endpoints=until(ready)
            assert set(endpoints)==set(binaries)
            assert len(set(endpoints.values()))==3
            state=SimpleNamespace(endpoint=endpoints['elasticloadbalancing'],ae=endpoints['acm'],ee=endpoints['ec2'])
            elb,acm,_,lb,root,_,arn=create(state)
            li,_=listener(elb,lb,arn)
            assert request(lb['DNSName'],li['Port'],root)[1]==b'independent TLS'
            process.terminate();assert process.wait(timeout=20)==0
            assert not announcement.exists()
            process=subprocess.Popen(command,stdout=output,stderr=output)
            assert until(ready)==endpoints
            assert request(lb['DNSName'],li['Port'],root)[1]==b'independent TLS'
            elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
            until(lambda:acm.describe_certificate(CertificateArn=arn)['Certificate']['InUseBy']==[])
            acm.delete_certificate(CertificateArn=arn)
        finally:
            if process.poll() is None:
                process.terminate()
                try:process.wait(timeout=20)
                except subprocess.TimeoutExpired:process.kill();process.wait(timeout=5)


def test_colocated_gateway_and_elb_use_independent_acm(independent,emulator):
    from test_apigatewayv2_vpc_links import create_link
    s=independent
    binary=os.environ.get('AWS_MOCK_ELBV2_GATEWAY_CERTIFICATE_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_ELBV2_GATEWAY_CERTIFICATE_BINARY to cli,elbv2,apigatewayv2')
    elb,acm,vpc,lb,_,_,_=create(s)
    subnets=[zone['SubnetId'] for zone in lb['AvailabilityZones']]
    arn=acm.request_certificate(DomainName='gateway.example.com',KeyAlgorithm='EC_prime256v1')['CertificateArn']
    li,_=listener(elb,lb,arn)
    s.process.kill();s.process.wait(timeout=15);emulator(*s.args,executable=binary)
    api=client(s.endpoint,'apigatewayv2')
    link=create_link(api,subnets)['VpcLinkId']
    gateway=api.create_api(Name='colocated-gateway',ProtocolType='HTTP');aid=gateway['ApiId']
    integration=api.create_integration(ApiId=aid,IntegrationType='HTTP_PROXY',IntegrationMethod='ANY',IntegrationUri=li['ListenerArn'],ConnectionType='VPC_LINK',ConnectionId=link,TlsConfig={'ServerNameToVerify':'gateway.example.com'})['IntegrationId']
    api.create_route(ApiId=aid,RouteKey='$default',Target='integrations/'+integration)
    api.create_stage(ApiId=aid,StageName='$default',AutoDeploy=True)
    response=requests.get(gateway['ApiEndpoint'],timeout=5)
    assert response.status_code==200 and response.text=='independent TLS'
    with sqlite3.connect(s.database) as db:
        assert db.execute('SELECT count(*) FROM apigateway_remote_listeners').fetchone()[0]==0
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='acm_certificates'").fetchall()
    api.delete_api(ApiId=aid);api.delete_vpc_link(VpcLinkId=link)
    elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn']);settled(s,0)
    acm.delete_certificate(CertificateArn=arn)
