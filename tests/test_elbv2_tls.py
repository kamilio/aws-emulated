import json
import socket
import ssl
import sqlite3
from concurrent.futures import ThreadPoolExecutor

import h2.config
import h2.connection
import h2.events
import pytest
from cryptography import x509
from cryptography.hazmat.primitives import serialization

from test_acm import certificate, client as acm_client, material
from test_elbv2 import backend, client, free_port, network
from test_instances import ec2_client
from test_launch_templates import error


POLICY = 'ELBSecurityPolicy-TLS13-1-2-Res-2021-06'


def connect(address, port, root, name='app.local', *, version=None, alpn=('http/1.1',), ciphers=None):
    context = ssl.create_default_context(cadata=root[0].public_bytes(serialization.Encoding.PEM).decode())
    context.set_alpn_protocols(alpn)
    if version:
        context.minimum_version = context.maximum_version = version
    if ciphers:
        context.set_ciphers(ciphers)
    stream = socket.create_connection((address, port), timeout=5)
    try:
        return context.wrap_socket(stream, server_hostname=name)
    except BaseException:
        stream.close()
        raise


def request(address, port, root, name='app.local', path='/', **options):
    with connect(address, port, root, name, **options) as stream:
        peer = x509.load_der_x509_certificate(stream.getpeercert(binary_form=True))
        negotiated = stream.version()
        stream.sendall(f'GET {path} HTTP/1.1\r\nHost: {name}:{port}\r\nConnection: close\r\n\r\n'.encode())
        response = b''
        while chunk := stream.recv(65536):
            response += chunk
    headers, body = response.split(b'\r\n\r\n', 1)
    return headers, body, peer, negotiated


def http2_request(address, port, root):
    with connect(address, port, root, alpn=('h2', 'http/1.1')) as stream:
        assert stream.selected_alpn_protocol() == 'h2'
        h = h2.connection.H2Connection(config=h2.config.H2Configuration(client_side=True, header_encoding='utf-8'))
        h.initiate_connection(); h.send_headers(1, [(':method','GET'),(':scheme','https'),(':authority',f'app.local:{port}'),(':path','/')], end_stream=True)
        stream.sendall(h.data_to_send()); received = b''; done = False
        while not done:
            data = stream.recv(65536); assert data
            for event in h.receive_data(data):
                if isinstance(event,h2.events.ResponseReceived):
                    assert dict(event.headers)[':status'] == '200'
                if isinstance(event,h2.events.DataReceived):
                    received += event.data; h.acknowledge_received_data(event.flow_controlled_length,event.stream_id)
                if isinstance(event,h2.events.StreamEnded): done = True
            stream.sendall(h.data_to_send())
        return received


def setup(endpoint):
    api = client(endpoint); acm = acm_client(endpoint)
    _, subnets = network(ec2_client(endpoint))
    lb = api.create_load_balancer(Name='tls-balancer', Subnets=subnets)['LoadBalancers'][0]
    root = certificate('TLS root', ca=True)
    pair = certificate(issuer=root)
    arn = acm.import_certificate(**material(pair, [root]))['CertificateArn']
    port = free_port()
    args = dict(LoadBalancerArn=lb['LoadBalancerArn'], Port=port, Protocol='HTTPS',
                SslPolicy=POLICY, Certificates=[{'CertificateArn': arn}],
                DefaultActions=[{'Type': 'fixed-response', 'FixedResponseConfig': {'StatusCode': '200', 'MessageBody': 'real TLS'}}])
    listener = api.create_listener(**args)['Listeners'][0]
    return api, acm, lb, root, arn, pair, port, listener, args


def test_tls_certificate_reimport_sni_policy_restart_and_delete(emulator):
    process, endpoint, database = emulator()
    api, acm, lb, root, arn, pair, port, listener, args = setup(endpoint)
    address = lb['DNSName']; lid = listener['ListenerArn']
    assert api.create_listener(**args)['Listeners'] == [listener]
    for version in [ssl.TLSVersion.TLSv1_2, ssl.TLSVersion.TLSv1_3]:
        headers, body, peer, negotiated = request(address, port, root, version=version)
        assert b'200 OK' in headers and body == b'real TLS' and peer.serial_number == pair[0].serial_number
    assert acm.describe_certificate(CertificateArn=arn)['Certificate']['InUseBy'] == [lb['LoadBalancerArn']]
    error('ResourceInUseException', acm.delete_certificate, CertificateArn=arn)
    ec_pair = certificate('secure.local', algorithm='ec', issuer=root)
    ec_arn = acm.import_certificate(**material(ec_pair, [root]))['CertificateArn']
    api.add_listener_certificates(ListenerArn=lid, Certificates=[{'CertificateArn': ec_arn}])
    assert request(address, port, root, name='secure.local')[2].serial_number == ec_pair[0].serial_number
    assert api.describe_listeners(ListenerArns=[lid])['Listeners'][0]['Certificates'] == [{'CertificateArn': arn}]
    listed = list(api.get_paginator('describe_listener_certificates').paginate(ListenerArn=lid, PaginationConfig={'PageSize': 1}))
    assert [c for page in listed for c in page['Certificates']] == [{'CertificateArn': arn, 'IsDefault': True}, {'CertificateArn': ec_arn, 'IsDefault': False}]
    error('OperationNotPermitted', api.remove_listener_certificates, ListenerArn=lid, Certificates=[{'CertificateArn': arn}])
    error('ResourceInUseException', acm.delete_certificate, CertificateArn=ec_arn)
    replacement = certificate(issuer=root)
    acm.import_certificate(CertificateArn=arn, **material(replacement, [root]))
    assert request(address, port, root)[2].serial_number == replacement[0].serial_number
    # A failed database write cannot change the certificate in use.
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_tls BEFORE UPDATE ON acm_certificates BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InternalError', acm.import_certificate, CertificateArn=arn, **material(pair, [root]))
    assert request(address, port, root)[2].serial_number == replacement[0].serial_number
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER fail_tls')
    api.modify_listener(ListenerArn=lid, SslPolicy='ELBSecurityPolicy-TLS13-1-3-2021-06')
    with pytest.raises(ssl.SSLError):
        request(address, port, root, version=ssl.TLSVersion.TLSv1_2)
    assert request(address, port, root, version=ssl.TLSVersion.TLSv1_3)[3] == 'TLSv1.3'
    process.kill(); process.wait(timeout=10); emulator()
    assert request(address, port, root)[2].serial_number == replacement[0].serial_number
    assert request(address, port, root, name='secure.local')[2].serial_number == ec_pair[0].serial_number
    api.remove_listener_certificates(ListenerArn=lid, Certificates=[{'CertificateArn': ec_arn}])
    acm.delete_certificate(CertificateArn=ec_arn)
    api.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
    acm.delete_certificate(CertificateArn=arn)


def test_tls_http2_forwarded_headers_redirects_and_protocol_switch(emulator):
    _, endpoint, _ = emulator()
    api, acm, lb, root, arn, pair, port, listener, args = setup(endpoint)
    address = lb['DNSName']; lid = listener['ListenerArn']
    assert http2_request(address, port, root) == b'real TLS'
    api.modify_load_balancer_attributes(LoadBalancerArn=lb['LoadBalancerArn'], Attributes=[{'Key':'routing.http2.enabled','Value':'false'}])
    with connect(address, port, root, alpn=('h2','http/1.1')) as stream:
        assert stream.selected_alpn_protocol() == 'http/1.1'
    with backend('tls backend') as (backend_port, _):
        tg = api.create_target_group(Name='tls-targets', Protocol='HTTP', Port=backend_port, VpcId=lb['VpcId'], TargetType='ip')['TargetGroups'][0]['TargetGroupArn']
        api.register_targets(TargetGroupArn=tg, Targets=[{'Id':'127.0.0.1'}])
        api.modify_listener(ListenerArn=lid, DefaultActions=[{'Type':'forward','TargetGroupArn':tg}])
        api.modify_load_balancer_attributes(LoadBalancerArn=lb['LoadBalancerArn'], Attributes=[{'Key':'routing.http2.enabled','Value':'true'}])
        h2_doc = json.loads(http2_request(address,port,root))
        assert h2_doc['headers']['host'] == f'app.local:{port}' and h2_doc['headers']['x-forwarded-proto'] == 'https'
        doc = json.loads(request(address, port, root)[1])
        assert doc['headers']['x-forwarded-proto'] == 'https'
        assert doc['headers']['x-forwarded-port'] == str(port)
        api.modify_listener(ListenerArn=lid, DefaultActions=[{'Type':'redirect','RedirectConfig':{'StatusCode':'HTTP_302','Path':'/new/#{path}','Protocol':'#{protocol}'}}])
        headers = request(address, port, root, path='/old?q=1')[0]
        assert f'location: https://app.local:{port}/new/old?q=1'.encode() in headers.lower()
    api.modify_listener(ListenerArn=lid, Protocol='HTTP', Certificates=[{'CertificateArn': arn + '-missing'}], DefaultActions=args['DefaultActions'])
    assert not api.describe_listeners(ListenerArns=[lid])['Listeners'][0].get('Certificates')
    acm.delete_certificate(CertificateArn=arn)
    with socket.create_connection((address,port),timeout=5) as stream:
        stream.sendall(b'GET / HTTP/1.1\r\nHost: app.local\r\nConnection: close\r\n\r\n')
        assert b'200 OK' in stream.recv(65536)
    error('InvalidConfigurationRequest', api.modify_listener, ListenerArn=lid, Protocol='HTTPS')
    assert api.describe_listeners(ListenerArns=[lid])['Listeners'][0]['Protocol'] == 'HTTP'


def test_tls_validation_and_slow_handshakes_do_not_block_clients(emulator):
    _, endpoint, _ = emulator()
    api, acm, lb, root, arn, pair, port, listener, args = setup(endpoint)
    address = lb['DNSName']; lid = listener['ListenerArn']
    error('SSLPolicyNotFound', api.modify_listener, ListenerArn=lid, SslPolicy='unknown-policy')
    error('CertificateNotFound', api.modify_listener, ListenerArn=lid, Certificates=[{'CertificateArn':arn.replace('us-east-1','eu-west-1')}])
    error('ValidationError', api.modify_listener, ListenerArn=lid, Protocol='HTTP', SslPolicy=POLICY)
    assert api.describe_listeners(ListenerArns=[lid])['Listeners'] == [listener]
    policies = list(api.get_paginator('describe_ssl_policies').paginate(PaginationConfig={'PageSize':2}))
    assert len(policies) == 3
    with socket.create_connection((address,port),timeout=5):
        with ThreadPoolExecutor(max_workers=4) as pool:
            assert all(result[1] == b'real TLS' for result in pool.map(lambda _: request(address,port,root), range(8)))
    assert request(address,port,root)[2].serial_number == pair[0].serial_number


def test_tls_default_certificate_and_sni_membership_are_independent(emulator):
    _, endpoint, _ = emulator()
    api, acm, lb, root, arn, pair, port, listener, args = setup(endpoint)
    lid = listener['ListenerArn']; address = lb['DNSName']
    api.add_listener_certificates(ListenerArn=lid, Certificates=[{'CertificateArn':arn}])
    api.add_listener_certificates(ListenerArn=lid, Certificates=[{'CertificateArn':arn}])
    assert api.describe_listener_certificates(ListenerArn=lid)['Certificates'] == [{'CertificateArn':arn,'IsDefault':True},{'CertificateArn':arn,'IsDefault':False}]
    same_name = certificate(issuer=root, algorithm='ec')
    ec_arn = acm.import_certificate(**material(same_name,[root]))['CertificateArn']
    api.add_listener_certificates(ListenerArn=lid, Certificates=[{'CertificateArn':ec_arn}])
    assert request(address,port,root)[2].serial_number == same_name[0].serial_number
    assert request(address,port,root,version=ssl.TLSVersion.TLSv1_2,ciphers='ECDHE-RSA-AES128-GCM-SHA256')[2].serial_number == pair[0].serial_number
    api.modify_listener(ListenerArn=lid, Certificates=[{'CertificateArn':ec_arn}])
    assert api.describe_listeners(ListenerArns=[lid])['Listeners'][0]['Certificates'] == [{'CertificateArn':ec_arn}]
    error('ResourceInUseException',acm.delete_certificate,CertificateArn=arn)
    api.remove_listener_certificates(ListenerArn=lid,Certificates=[{'CertificateArn':ec_arn}])
    assert api.describe_listener_certificates(ListenerArn=lid)['Certificates'] == [{'CertificateArn':ec_arn,'IsDefault':True},{'CertificateArn':arn,'IsDefault':False}]
    api.remove_listener_certificates(ListenerArn=lid,Certificates=[{'CertificateArn':arn}])
    acm.delete_certificate(CertificateArn=arn)
    assert request(address,port,root)[2].serial_number == same_name[0].serial_number


def test_tls_acm_only_switch_preserves_certificate_references(emulator):
    import os
    executable = os.environ.get('AWS_MOCK_ACM_ONLY_BINARY')
    if not executable:
        pytest.skip('Set AWS_MOCK_ACM_ONLY_BINARY to test modular certificate dependencies')
    process, endpoint, _ = emulator()
    api, acm, lb, root, arn, pair, port, listener, args = setup(endpoint)
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator(executable=executable)
    error('ResourceInUseException',acm.delete_certificate,CertificateArn=arn)
    replacement = certificate(issuer=root)
    acm.import_certificate(CertificateArn=arn,**material(replacement,[root]))
    assert acm.describe_certificate(CertificateArn=arn)['Certificate']['InUseBy'] == [lb['LoadBalancerArn']]
    process.kill(); process.wait(timeout=10); emulator()
    assert request(lb['DNSName'],port,root)[2].serial_number == replacement[0].serial_number
    api.delete_listener(ListenerArn=listener['ListenerArn'])
    acm.delete_certificate(CertificateArn=arn)


def test_requested_certificate_serves_trusted_tls_across_restart(emulator):
    process,endpoint,_=emulator();api=client(endpoint);acm=acm_client(endpoint)
    _,subnets=network(ec2_client(endpoint))
    lb=api.create_load_balancer(Name='issued-tls',Subnets=subnets)['LoadBalancers'][0]
    arn=acm.request_certificate(DomainName='issued.local',SubjectAlternativeNames=['*.apps.local'],ValidationMethod='DNS',KeyAlgorithm='EC_secp384r1')['CertificateArn']
    material=acm.get_certificate(CertificateArn=arn)
    root=(x509.load_pem_x509_certificate(material['CertificateChain'].encode()),None)
    leaf=x509.load_pem_x509_certificate(material['Certificate'].encode())
    port=free_port()
    api.create_listener(LoadBalancerArn=lb['LoadBalancerArn'],Port=port,Protocol='HTTPS',SslPolicy=POLICY,Certificates=[{'CertificateArn':arn}],DefaultActions=[{'Type':'fixed-response','FixedResponseConfig':{'StatusCode':'200','MessageBody':'local issuance'}}])
    for host in ['issued.local','one.apps.local']:
        _,body,peer,_=request(lb['DNSName'],port,root,name=host)
        assert body==b'local issuance' and peer.serial_number==leaf.serial_number
    with pytest.raises(ssl.SSLCertVerificationError):request(lb['DNSName'],port,root,name='nested.one.apps.local')
    process.kill();process.wait(timeout=10);emulator()
    assert request(lb['DNSName'],port,root,name='issued.local')[2].serial_number==leaf.serial_number
    second=acm.request_certificate(DomainName='another.local',KeyAlgorithm='EC_prime256v1')['CertificateArn']
    assert acm.get_certificate(CertificateArn=second)['CertificateChain']==material['CertificateChain']
