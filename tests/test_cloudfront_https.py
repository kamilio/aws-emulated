"""Real CloudFront TLS with persistent listeners and independently owned certificates."""
import http.client
import json
import os
import socket
import sqlite3
import ssl
import subprocess
import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

import pytest
import requests
from cryptography import x509
from cryptography.hazmat.primitives import serialization, hashes

from test_acm import certificate, material
from test_cloudfront import client, config, origin
from test_cloudfront_certificates import viewer, update
from test_discovered_logs import services, until
from test_iam_certificates import upload
from test_sns import client as aws


def details(endpoint):
    response=requests.get(endpoint+'/_aws/cloudfront/viewer',timeout=5);assert response.status_code==200,response.text
    port=response.json()['https_port']
    root=requests.get(endpoint+'/_aws/cloudfront/ca.pem',timeout=5).text
    assert 'PRIVATE KEY' not in root and 'PRIVATE KEY' not in response.text
    assert requests.get(endpoint+'/health',timeout=5).json()['cloudfront_https_address'].endswith(':'+str(port))
    return port,root


def connect(port,name,root,version=None,alpn=('http/1.1',),context=None):
    ctx=context or ssl.create_default_context(cadata=root)
    ctx.set_alpn_protocols(list(alpn))
    if version:ctx.minimum_version=ctx.maximum_version=version
    plain=socket.create_connection(('127.0.0.1',port),timeout=8)
    try:return ctx.wrap_socket(plain,server_hostname=name)
    except Exception:plain.close();raise


def send(sock,name,path='/asset?repeat=1&repeat=2',method='GET',body=b'',close=True,headers=None):
    extra=''.join(f'{key}: {value}\r\n' for key,value in (headers or {}).items())
    sock.sendall((f'{method} {path} HTTP/1.1\r\nHost: {name}\r\nContent-Length: {len(body)}\r\nConnection: '+('close' if close else 'keep-alive')+'\r\n'+extra+'\r\n').encode()+body)
    response=http.client.HTTPResponse(sock);response.begin()
    return response.status,dict(response.getheaders()),response.read()


def fetch(port,name,root,path='/asset?repeat=1&repeat=2',version=None):
    with connect(port,name,root,version=version) as sock:
        cert=x509.load_der_x509_certificate(sock.getpeercert(binary_form=True));status,headers,body=send(sock,name,path)
        return status,headers,body,cert


def test_default_https_protocols_redirects_hosts_and_restart(services,origin):
    process,endpoint,database=services('cloudfront');api=client(endpoint);origin_port,seen=origin
    cfg=config(port=origin_port);cfg['DefaultCacheBehavior']['ViewerProtocolPolicy']='redirect-to-https'
    cfg['DefaultCacheBehavior']['AllowedMethods']={'Quantity':7,'Items':['GET','HEAD','OPTIONS','PUT','POST','PATCH','DELETE']}
    created=api.create_distribution(DistributionConfig=cfg);doc=created['Distribution'];identifier=doc['Id'];name=identifier.lower()+'.cloudfront.localhost'
    port,root=details(endpoint)
    assert port!=urlparse(endpoint).port
    previous_cert=None
    for version in [ssl.TLSVersion.TLSv1_2,ssl.TLSVersion.TLSv1_3]:
        status,_,body,peer=fetch(port,name,root,version=version)
        assert status==200 and body==b'origin\x00\xff/asset?repeat=1&repeat=2'
        previous_cert=peer.serial_number
    assert fetch(port,doc['DomainName'],root)[0]==200
    target=endpoint+'/_cloudfront/'+identifier+'/asset?repeat=1&repeat=2'
    response=requests.get(target,allow_redirects=False,timeout=5)
    assert response.status_code==301 and response.headers['Location']==f'https://{name}:{port}/asset?repeat=1&repeat=2'
    response=requests.post(target,data=b'redirect',allow_redirects=False,timeout=5)
    assert response.status_code==307
    with connect(port,name,root) as sock:
        assert send(sock,name,'/upload',method='POST',body=b'\x00\xff')[2]==b'origin\x00\xff/upload\x00\xff'
    with connect(port,name,root) as sock:
        assert send(sock,'wrong.example.test')[0]==421
    other=api.create_distribution(DistributionConfig=config(reference='other',port=origin_port))['Distribution']['Id']
    with connect(port,name,root) as sock:
        assert send(sock,name,'/_cloudfront/'+other+'/asset')[0]==421
    update(api,identifier,DefaultCacheBehavior={**cfg['DefaultCacheBehavior'],'ViewerProtocolPolicy':'https-only'})
    assert requests.get(target,headers={'X-Forwarded-Proto':'https'},timeout=5).status_code==403
    assert fetch(port,name,root)[0]==200
    process.kill();process.wait(timeout=10);services('cloudfront')
    assert details(endpoint)==(port,root)
    assert fetch(port,name,root)[3].serial_number==previous_cert
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('acm_certificates','iam_resources')").fetchall()
    changed=update(api,identifier,Enabled=False)
    with pytest.raises((ssl.SSLError,OSError)):connect(port,name,root)
    api.delete_distribution(Id=identifier,IfMatch=changed['ETag'])
    with pytest.raises((ssl.SSLError,OSError)):connect(port,name,root)


@pytest.mark.parametrize('service',['acm','iam'])
def test_named_tls_rotation_rename_outage_and_policy(services,origin,service):
    owner,owner_endpoint,owner_db=services(service);certs=aws(owner_endpoint,service)
    root=certificate('Viewer root',ca=True);pair=certificate(issuer=root);root_pem=material(root)['Certificate'].decode()
    if service=='acm':identity=certs.import_certificate(**material(pair,[root]))['CertificateArn']
    else:identity=upload(certs,pair=pair,chain=[root])['ServerCertificateMetadata']['ServerCertificateId']
    process,endpoint,database=services('cloudfront');api=client(endpoint);origin_port,_=origin
    cfg=config(port=origin_port);cfg['Aliases']={'Quantity':1,'Items':['app.local']};cfg['ViewerCertificate']=viewer(service,identity)
    cfg['DefaultCacheBehavior']['ViewerProtocolPolicy']='https-only'
    created=api.create_distribution(DistributionConfig=cfg);identifier=created['Distribution']['Id'];port,default_root=details(endpoint)
    assert fetch(port,'app.local',root_pem)[3].serial_number==pair[0].serial_number
    # CloudFront's own domain keeps its default identity even with a named certificate.
    assert fetch(port,identifier.lower()+'.cloudfront.localhost',default_root)[0]==200
    if service=='acm':
        pair=certificate(issuer=root);certs.import_certificate(CertificateArn=identity,**material(pair,[root]))
    else:
        certs.update_server_certificate(ServerCertificateName='application',NewServerCertificateName='renamed',NewPath='/changed/')
        upload(certs,name='application')
    assert fetch(port,'app.local',root_pem)[3].serial_number==pair[0].serial_number
    retained=connect(port,'app.local',root_pem)
    try:
        assert send(retained,'app.local',close=False)[0]==200
        owner.kill();owner.wait(timeout=10)
        with pytest.raises((ssl.SSLError,OSError)):connect(port,'app.local',root_pem)
        assert send(retained,'app.local',close=False)[0]==200
    finally:retained.close()
    services(service)
    policy={**viewer(service,identity),'MinimumProtocolVersion':'TLSv1.3_2025'}
    update(api,identifier,ViewerCertificate=policy)
    with pytest.raises((ssl.SSLError,OSError)):connect(port,'app.local',root_pem,version=ssl.TLSVersion.TLSv1_2)
    assert fetch(port,'app.local',root_pem,version=ssl.TLSVersion.TLSv1_3)[0]==200
    process.kill();process.wait(timeout=10);services('cloudfront')
    assert details(endpoint)==(port,default_root)
    assert fetch(port,'app.local',root_pem)[3].serial_number==pair[0].serial_number
    with sqlite3.connect(database) as db:
        private=material(pair)['PrivateKey'].decode()
        assert json.dumps(private)[1:-1] not in '\n'.join(db.iterdump())
        # IAM material reads themselves allow expired keys; the TLS admission must still reject them.
    if service=='acm':
        certs.import_certificate(CertificateArn=identity,**material(certificate('changed.local',issuer=root),[root]))
        with pytest.raises((ssl.SSLError,OSError)):connect(port,'app.local',root_pem)
    changed=update(api,identifier,Enabled=False,ViewerCertificate={'CloudFrontDefaultCertificate':True},Aliases={'Quantity':0})
    api.delete_distribution(Id=identifier,IfMatch=changed['ETag'])


def test_saved_tls_port_collision_does_not_move_endpoints(services,tmp_path):
    process,endpoint,database=services('cloudfront');port,root=details(endpoint)
    process.kill();process.wait(timeout=10)
    with socket.socket() as occupied:
        occupied.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1);occupied.bind(('127.0.0.1',port));occupied.listen()
        result=subprocess.run([os.environ['AWS_MOCK_CLOUDFRONT_BINARY'],'--bind',urlparse(endpoint).netloc,'--data',str(database)],capture_output=True,text=True,timeout=10)
        assert result.returncode!=0 and ('Address already in use' in result.stderr or 'address already in use' in result.stderr)
    services('cloudfront');assert details(endpoint)==(port,root)


@contextmanager
def tls_origin(tmp_path,pair,root):
    values=material(pair,[root]);directory=tmp_path/'tls-origin';directory.mkdir(parents=True)
    (directory/'cert.pem').write_bytes(values['Certificate']+values['CertificateChain']);(directory/'key.pem').write_bytes(values['PrivateKey'])
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_GET(self):
            body=b'tls-origin'+self.path.encode();self.send_response(200);self.send_header('Content-Length',str(len(body)));self.end_headers();self.wfile.write(body)
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler);ctx=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(directory/'cert.pem',directory/'key.pem');server.socket=ctx.wrap_socket(server.socket,server_side=True)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    try:yield server.server_port
    finally:server.shutdown();server.server_close();thread.join(timeout=5)


def test_match_viewer_uses_verified_origin_tls_and_independent_acm_trust(services,origin,tmp_path):
    owner,owner_endpoint,owner_db=services('acm');api_acm=aws(owner_endpoint,'acm')
    api_acm.request_certificate(DomainName='origin.example.test',ValidationMethod='DNS')
    with sqlite3.connect(owner_db) as db:authority=json.loads(db.execute('SELECT material FROM acm_authority WHERE id=1').fetchone()[0])
    root=(x509.load_pem_x509_certificate(authority['Certificate'].encode()),serialization.load_pem_private_key(authority['PrivateKey'].encode(),password=None))
    pair=certificate('localhost',issuer=root)
    _,endpoint,_=services('cloudfront');api=client(endpoint);http_port,_=origin
    with tls_origin(tmp_path,pair,root) as origin_port:
        cfg=config(domain='localhost',port=http_port);cfg['Origins']['Items'][0]['CustomOriginConfig'].update(HTTPSPort=origin_port,OriginProtocolPolicy='match-viewer')
        created=api.create_distribution(DistributionConfig=cfg);identifier=created['Distribution']['Id'];name=identifier.lower()+'.cloudfront.localhost';port,ca=details(endpoint)
        assert requests.get(endpoint+'/_cloudfront/'+identifier+'/plain',timeout=10).content==b'origin\x00\xff/plain'
        assert fetch(port,name,ca,path='/secure')[2]==b'tls-origin/secure'
        owner.kill();owner.wait(timeout=10)
        assert fetch(port,name,ca,path='/secure')[0]==502
        services('acm');assert fetch(port,name,ca,path='/secure')[0]==200
        wrong=certificate('wrong.local',issuer=root)
        old,key=wrong
        builder=(x509.CertificateBuilder().subject_name(old.subject).issuer_name(old.issuer).public_key(key.public_key())
                 .serial_number(old.serial_number).not_valid_before(old.not_valid_before_utc).not_valid_after(old.not_valid_after_utc))
        for extension in old.extensions:
            value=x509.SubjectAlternativeName([x509.DNSName('wrong.local')]) if isinstance(extension.value,x509.SubjectAlternativeName) else extension.value
            builder=builder.add_extension(value,extension.critical)
        wrong=(builder.sign(root[1],hashes.SHA256()),key)
        with tls_origin(tmp_path/'wrong',wrong,root) as wrong_port:
            cfg['Origins']['Items'][0]['CustomOriginConfig']['HTTPSPort']=wrong_port
            update(api,identifier,Origins=cfg['Origins'])
            assert fetch(port,name,ca,path='/secure')[0]==502


def test_http2_alpn_and_live_disabled_distribution(services,origin):
    from h2.config import H2Configuration
    from h2.connection import H2Connection
    from h2.events import DataReceived, ResponseReceived, StreamEnded
    _,endpoint,_=services('cloudfront');api=client(endpoint);origin_port,seen=origin
    cfg=config(port=origin_port);cfg['DefaultCacheBehavior']['ViewerProtocolPolicy']='https-only'
    cfg['DefaultCacheBehavior']['ForwardedValues']['Headers']={'Quantity':1,'Items':['Host']}
    created=api.create_distribution(DistributionConfig=cfg);identifier=created['Distribution']['Id'];name=identifier.lower()+'.cloudfront.localhost';port,root=details(endpoint)
    with connect(port,name,root,alpn=('h2',)) as sock:
        assert sock.selected_alpn_protocol()=='h2'
        conn=H2Connection(config=H2Configuration(client_side=True,header_encoding='utf-8'));conn.initiate_connection();sock.sendall(conn.data_to_send())
        def request(stream,authority,path='/h2'):
            conn.send_headers(stream,[(':method','GET'),(':scheme','https'),(':authority',authority),(':path',path)],end_stream=True)
            sock.sendall(conn.data_to_send());status=None;body=b''
            while True:
                data=sock.recv(65536);assert data
                for event in conn.receive_data(data):
                    if isinstance(event,ResponseReceived):status=dict(event.headers)[':status']
                    if isinstance(event,DataReceived):body+=event.data;conn.acknowledge_received_data(event.flow_controlled_length,event.stream_id)
                    if isinstance(event,StreamEnded):return status,body
                sock.sendall(conn.data_to_send())
        assert request(1,name+':'+str(port))==('200',b'origin\x00\xff/h2')
        assert {k.lower():v for k,v in seen[-1][2].items()}['host']==name+':'+str(port)
        assert request(3,'wrong.example.test')[0]=='421'
        update(api,identifier,Enabled=False)
        assert request(5,name)[0]=='403'
    update(api,identifier,Enabled=True,HttpVersion='http1.1')
    with pytest.raises((ssl.SSLError,OSError)):connect(port,name,root,alpn=('h2',))
    assert fetch(port,name,root)[0]==200


def test_expired_iam_identity_is_not_presented_even_to_unverified_client(services,origin):
    _,endpoint,dbpath=services('iam');iam=aws(endpoint,'iam')
    root=certificate('expiry root',ca=True);pair=certificate(issuer=root)
    identity=upload(iam,pair=pair,chain=[root])['ServerCertificateMetadata']['ServerCertificateId']
    _,front,_=services('cloudfront');api=client(front);origin_port,_=origin
    cfg=config(port=origin_port);cfg['ViewerCertificate']=viewer('iam',identity);cfg['Aliases']={'Quantity':1,'Items':['app.local']}
    api.create_distribution(DistributionConfig=cfg);port,_=details(front)
    assert fetch(port,'app.local',material(root)['Certificate'].decode())[0]==200
    expired={k:v.decode() for k,v in material(certificate(issuer=root,expired=True),[root]).items()}
    with sqlite3.connect(dbpath) as db:
        db.execute("UPDATE iam_resources SET document=json_set(document,'$.Material',json(?)) WHERE kind='ServerCertificate' AND name='application'",(json.dumps(expired),))
    context=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT);context.check_hostname=False;context.verify_mode=ssl.CERT_NONE
    with pytest.raises((ssl.SSLError,OSError)):connect(port,'app.local','',context=context)


def test_https_streams_independent_encrypted_s3_objects_and_ranges(services):
    from test_cloudfront_s3 import s3, oac, distribution, grant, policy
    _,ke,_=services('kms');kms=aws(ke,'kms');key=kms.create_key()['KeyMetadata']['Arn']
    _,se,_=services('s3');objects=s3(se);bucket='https-origin'
    objects.create_bucket(Bucket=bucket)
    body=bytes(range(256))*4096
    objects.put_object(Bucket=bucket,Key='index.html',Body=body,ServerSideEncryption='aws:kms',SSEKMSKeyId=key)
    _,endpoint,_=services('cloudfront');api=client(endpoint)
    access=oac(api)['OriginAccessControl']['Id'];created=distribution(api,bucket,access=access);doc=created['Distribution'];identifier=doc['Id']
    behavior={**doc['DistributionConfig']['DefaultCacheBehavior'],'ViewerProtocolPolicy':'https-only'}
    update(api,identifier,DefaultCacheBehavior=behavior)
    port,root=details(endpoint);name=identifier.lower()+'.cloudfront.localhost'
    assert fetch(port,name,root,path='/')[0]==403
    policy(objects,bucket,grant(bucket,{'Service':'cloudfront.amazonaws.com'},doc['ARN']))
    status,_,data,_=fetch(port,name,root,path='/');assert status==200 and data==body
    with connect(port,name,root) as sock:
        status,headers,data=send(sock,name,'/index.html',headers={'Range':'bytes=2-9'})
        assert status==206 and data==body[2:10]
        assert {k.lower():v for k,v in headers.items()}['content-range']==f'bytes 2-9/{len(body)}'
    with connect(port,name,root) as sock:
        status,_,data=send(sock,name,'/index.html',method='HEAD');assert status==200 and data==b''


@pytest.mark.parametrize('service',['acm','iam'])
@pytest.mark.parametrize('local',[False,True])
def test_live_tls_preserves_owner_across_module_changes(services,emulator,tmp_path,origin,service,local):
    single=os.environ['AWS_MOCK_CLOUDFRONT_BINARY'];full=os.environ.get('AWS_MOCK_CLOUDFRONT_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_CLOUDFRONT_FULL_BINARY to cli,cloudfront,acm,iam')
    owner,owner_endpoint,_=services(service)
    process,endpoint,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=full if local else single)
    certs=aws(endpoint if local else owner_endpoint,service)
    root=certificate('module root',ca=True);pair=certificate(issuer=root);ca=material(root)['Certificate'].decode()
    if service=='acm':identity=certs.import_certificate(**material(pair,[root]))['CertificateArn']
    else:identity=upload(certs,pair=pair,chain=[root])['ServerCertificateMetadata']['ServerCertificateId']
    api=client(endpoint);origin_port,_=origin
    cfg=config(port=origin_port);cfg.update(ViewerCertificate=viewer(service,identity),Aliases={'Quantity':1,'Items':['app.local']})
    api.create_distribution(DistributionConfig=cfg);port,default_ca=details(endpoint)
    assert fetch(port,'app.local',ca)[3].serial_number==pair[0].serial_number
    process.kill();process.wait(timeout=10)
    process,_,_=emulator(executable=single if local else full)
    assert details(endpoint)==(port,default_ca)
    if local:
        with pytest.raises((ssl.SSLError,OSError)):connect(port,'app.local',ca)
        process.kill();process.wait(timeout=10);emulator(executable=full)
        assert fetch(port,'app.local',ca)[3].serial_number==pair[0].serial_number
    else:
        assert fetch(port,'app.local',ca)[3].serial_number==pair[0].serial_number
        owner.kill();owner.wait(timeout=10)
        with pytest.raises((ssl.SSLError,OSError)):connect(port,'app.local',ca)
        services(service)
        assert fetch(port,'app.local',ca)[3].serial_number==pair[0].serial_number


def test_stack_launcher_discovers_certificate_owner_and_preserves_https_port(tmp_path,origin):
    binaries={name:os.environ.get('AWS_MOCK_'+name.upper()+'_BINARY') for name in ['cloudfront','acm']}
    if not all(binaries.values()):pytest.skip('Standalone CloudFront and ACM executables are required')
    command=[binaries['cloudfront'],'stack','--data-dir',str(tmp_path/'stack')]
    for name,binary in binaries.items():command+=['--service',name+'='+binary]
    announcement=tmp_path/'stack'/'endpoints.json';origin_port,_=origin
    root=certificate('stack root',ca=True);pair=certificate(issuer=root);ca=material(root)['Certificate'].decode()
    previous=None
    for restart in [False,True]:
        with (tmp_path/'launcher.log').open('a') as output:
            process=subprocess.Popen(command,stdout=output,stderr=output,env={**os.environ,'AWS_MOCK_DOCKER':'/nonexistent/cloudfront-docker'})
        try:
            def ready():
                assert process.poll() is None,(tmp_path/'launcher.log').read_text()
                if announcement.exists():
                    data=json.loads(announcement.read_text())
                    if data['pid']==process.pid:return data['services']
            endpoints=until(ready)
            assert set(endpoints)==set(binaries)
            port,default_ca=details(endpoints['cloudfront'])
            if restart:assert (endpoints,port,default_ca)==previous
            else:
                previous=endpoints,port,default_ca
                certs=aws(endpoints['acm'],'acm');identity=certs.import_certificate(**material(pair,[root]))['CertificateArn']
                cfg=config(port=origin_port);cfg.update(ViewerCertificate=viewer('acm',identity),Aliases={'Quantity':1,'Items':['app.local']})
                client(endpoints['cloudfront']).create_distribution(DistributionConfig=cfg)
            assert len({port,*(urlparse(endpoint).port for endpoint in endpoints.values())})==3
            assert fetch(port,'app.local',ca)[3].serial_number==pair[0].serial_number
        finally:
            process.terminate();assert process.wait(timeout=20)==0
        assert not announcement.exists()
