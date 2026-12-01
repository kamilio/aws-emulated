import os
import sqlite3

import pytest
import requests

from test_acm import certificate, material
from test_elbv2 import client as elb_client, free_port, network
from test_elbv2_tls import request
from test_instances import ec2_client
from test_launch_templates import error
from test_sns import client


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_IAM_CERTIFICATES_BINARY'))


def upload(api, name='application', pair=None, chain=(), **kwargs):
    values = material(pair or certificate(), chain)
    fields = {'CertificateBody' if key == 'Certificate' else key: value.decode() for key, value in values.items()}
    return api.upload_server_certificate(ServerCertificateName=name, **fields, **kwargs)


def test_server_certificate_metadata_tags_rename_scope_and_restart(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint, 'iam')
    root = certificate('root', ca=True)
    leaf = certificate(issuer=root)
    uploaded = upload(api, pair=leaf, chain=[root], Path='/development/', Tags=[{'Key': 'Environment', 'Value': 'local'}])
    meta = uploaded['ServerCertificateMetadata']
    assert meta['Arn'] == 'arn:aws:iam::000000000000:server-certificate/development/application'
    assert meta['ServerCertificateId'].startswith('ASCA') and meta['Expiration'] == leaf[0].not_valid_after_utc
    read = api.get_server_certificate(ServerCertificateName='APPLICATION')['ServerCertificate']
    assert read['ServerCertificateMetadata'] == meta
    assert read['CertificateBody'].encode() == material(leaf)['Certificate'].strip()
    assert read['CertificateChain'].encode() == material(root)['Certificate'].strip()
    assert read['Tags'] == uploaded['Tags']
    for operation in ['GetServerCertificate', 'ListServerCertificates']:
        raw = requests.post(endpoint, data={'Action': operation, 'Version': '2010-05-08', 'ServerCertificateName': 'application'}, timeout=5)
        assert raw.status_code == 200 and 'PRIVATE KEY' not in raw.text and '<PrivateKey>' not in raw.text
    assert client(endpoint, 'iam', region='eu-west-1').get_server_certificate(ServerCertificateName='application')['ServerCertificate'] == read
    for other in [client(endpoint, 'iam', account='111111111111'), client(endpoint, 'iam', region='cn-north-1')]:
        error('NoSuchEntity', other.get_server_certificate, ServerCertificateName='application')
        assert other.list_server_certificates()['ServerCertificateMetadataList'] == []
    api.tag_server_certificate(ServerCertificateName='application', Tags=[{'Key': 'Environment', 'Value': 'test'}, {'Key': 'Owner', 'Value': 'team'}])
    error('LimitExceeded', api.tag_server_certificate, ServerCertificateName='application', Tags=[{'Key': str(index), 'Value': ''} for index in range(51)])
    api.untag_server_certificate(ServerCertificateName='application', TagKeys=['Environment'])
    assert api.list_server_certificate_tags(ServerCertificateName='application')['Tags'] == [{'Key': 'Owner', 'Value': 'team'}]
    api.update_server_certificate(ServerCertificateName='APPLICATION', NewServerCertificateName='renamed', NewPath='/production/')
    error('NoSuchEntity', api.get_server_certificate, ServerCertificateName='application')
    renamed = api.get_server_certificate(ServerCertificateName='renamed')['ServerCertificate']
    assert renamed['ServerCertificateMetadata'] == {**meta, 'ServerCertificateName': 'renamed', 'Path': '/production/', 'Arn': 'arn:aws:iam::000000000000:server-certificate/production/renamed'}
    assert renamed['CertificateBody'] == read['CertificateBody']
    api.update_server_certificate(ServerCertificateName='renamed', NewServerCertificateName='RENAMED')
    process.kill(); process.wait(timeout=10); start(emulator)
    assert api.get_server_certificate(ServerCertificateName='renamed')['ServerCertificate']['ServerCertificateMetadata']['ServerCertificateName'] == 'RENAMED'
    api.delete_server_certificate(ServerCertificateName='renamed')
    error('NoSuchEntity', api.get_server_certificate, ServerCertificateName='renamed')
    assert api.list_server_certificates()['ServerCertificateMetadataList'] == []


def test_server_certificate_validation_quota_pagination_and_atomic_writes(emulator):
    _, endpoint, database = start(emulator)
    api = client(endpoint, 'iam')
    pair = certificate()
    values = material(pair)
    fields = {'CertificateBody': values['Certificate'].decode(), 'PrivateKey': values['PrivateKey'].decode()}
    for changed, code in [({'CertificateBody': 'invalid'}, 'MalformedCertificate'),
                          ({'PrivateKey': 'invalid'}, 'MalformedCertificate'),
                          ({'PrivateKey': material(certificate())['PrivateKey'].decode()}, 'KeyPairMismatch'),
                          ({'CertificateChain': 'invalid'}, 'MalformedCertificate'),
                          ({'CertificateBody': fields['CertificateBody'] * 2}, 'MalformedCertificate'),
                          ({'Path': 'invalid'}, 'ValidationError')]:
        error(code, api.upload_server_certificate, ServerCertificateName='invalid', **{**fields, **changed})
        assert api.list_server_certificates()['ServerCertificateMetadataList'] == []
    expired = certificate(expired=True)
    assert upload(api, name='expired', pair=expired)['ServerCertificateMetadata']['Expiration'] == expired[0].not_valid_after_utc
    api.delete_server_certificate(ServerCertificateName='expired')
    original = upload(api, name='first', pair=pair, Path='/one/')['ServerCertificateMetadata']
    upload(api, name='second', pair=pair, Path='/two/')
    error('EntityAlreadyExists', upload, api=api, name='FIRST', pair=pair)
    error('EntityAlreadyExists', api.update_server_certificate, ServerCertificateName='first', NewServerCertificateName='second')
    assert api.get_server_certificate(ServerCertificateName='first')['ServerCertificate']['ServerCertificateMetadata'] == original
    pages = list(api.get_paginator('list_server_certificates').paginate(PaginationConfig={'PageSize': 1}))
    assert len(pages) == 2 and pages[0]['IsTruncated'] and not pages[1]['IsTruncated']
    assert api.list_server_certificates(PathPrefix='/one/')['ServerCertificateMetadataList'] == [original]
    assert api.list_server_certificates(PathPrefix='/on')['ServerCertificateMetadataList'] == [original]
    assert api.list_server_certificates(PathPrefix='/ONE/')['ServerCertificateMetadataList'] == []
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_certificate BEFORE INSERT ON iam_resources WHEN NEW.kind='ServerCertificate' BEGIN SELECT RAISE(FAIL,'test failure'); END")
    error('InternalError', api.update_server_certificate, ServerCertificateName='first', NewServerCertificateName='rejected')
    assert api.get_server_certificate(ServerCertificateName='first')['ServerCertificate']['ServerCertificateMetadata'] == original
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_certificate')
    for index in range(18):
        upload(api, name=f'extra-{index:02}', pair=pair)
    error('LimitExceeded', upload, api=api, name='over-limit', pair=pair)
    assert len(api.list_server_certificates()['ServerCertificateMetadataList']) == 20
    api.delete_server_certificate(ServerCertificateName='second')
    upload(api, name='available-again', pair=pair)


@pytest.mark.parametrize('remove_iam', [False, True])
def test_iam_certificate_serves_tls_across_rename_restart_and_failed_writes(emulator, remove_iam):
    iam_only = os.environ.get('AWS_MOCK_IAM_CERTIFICATES_BINARY') if remove_iam else None
    elb_only = os.environ.get('AWS_MOCK_IAM_CERTIFICATES_ELBV2_BINARY') if remove_iam else None
    if remove_iam and not (iam_only and elb_only):
        pytest.skip('Requires standalone IAM and ELB executables')
    process, endpoint, database = emulator()
    api = client(endpoint, 'iam')
    elb = elb_client(endpoint)
    _, subnets = network(ec2_client(endpoint))
    lb = elb.create_load_balancer(Name='iam-tls', Subnets=subnets)['LoadBalancers'][0]
    root = certificate('local root', ca=True)
    leaf = certificate(issuer=root)
    arn = upload(api, pair=leaf, chain=[root])['ServerCertificateMetadata']['Arn']
    port = free_port()
    args = {'LoadBalancerArn': lb['LoadBalancerArn'], 'Protocol': 'HTTPS', 'Port': port,
            'Certificates': [{'CertificateArn': arn}],
            'DefaultActions': [{'Type': 'fixed-response', 'FixedResponseConfig': {'StatusCode': '200', 'MessageBody': 'IAM TLS'}}]}
    listener = elb.create_listener(**args)['Listeners'][0]['ListenerArn']
    _, body, peer, _ = request(lb['DNSName'], port, root)
    assert body == b'IAM TLS' and peer.serial_number == leaf[0].serial_number
    error('DeleteConflict', api.delete_server_certificate, ServerCertificateName='application')
    expired = upload(api, name='expired', pair=certificate(expired=True))['ServerCertificateMetadata']['Arn']
    error('UnsupportedCertificate', elb.modify_listener, ListenerArn=listener, Certificates=[{'CertificateArn': expired}])
    api.delete_server_certificate(ServerCertificateName='expired')
    for missing in [arn.replace('application', 'missing'), arn.replace('000000000000', '111111111111'), arn.replace('/application', '/wrong/application')]:
        error('CertificateNotFound', elb.modify_listener, ListenerArn=listener, Certificates=[{'CertificateArn': missing}])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_certificate BEFORE INSERT ON iam_resources WHEN NEW.kind='ServerCertificate' BEGIN SELECT RAISE(FAIL,'test failure'); END")
    error('InternalError', api.update_server_certificate, ServerCertificateName='application', NewServerCertificateName='rejected')
    assert elb.describe_listener_certificates(ListenerArn=listener)['Certificates'][0]['CertificateArn'] == arn
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_certificate')
    if remove_iam:
        process.kill(); process.wait(timeout=10)
        process, _, _ = emulator(executable=iam_only)
        error('DeleteConflict', api.delete_server_certificate, ServerCertificateName='application')
    api.update_server_certificate(ServerCertificateName='application', NewServerCertificateName='renamed', NewPath='/new/')
    new_arn = api.get_server_certificate(ServerCertificateName='renamed')['ServerCertificate']['ServerCertificateMetadata']['Arn']
    # Reusing the old name must never replace the key attached to the existing listener.
    upload(api, pair=certificate(), name='application')
    error('DeleteConflict', client(endpoint, 'iam', region='eu-west-1').delete_server_certificate, ServerCertificateName='renamed')
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator(executable=elb_only)
    assert elb.describe_listener_certificates(ListenerArn=listener)['Certificates'][0]['CertificateArn'] == new_arn
    assert request(lb['DNSName'], port, root)[2].serial_number == leaf[0].serial_number
    elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
    if remove_iam:
        process.kill(); process.wait(timeout=10); emulator(executable=iam_only)
    api.delete_server_certificate(ServerCertificateName='renamed')
    api.delete_server_certificate(ServerCertificateName='application')
