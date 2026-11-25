from datetime import datetime, timedelta, timezone

import boto3
import pytest
from botocore.config import Config
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

from test_launch_templates import error


def client(endpoint, region='us-east-1', key='test'):
    return boto3.client('acm', endpoint_url=endpoint, region_name=region,
                        aws_access_key_id=key, aws_secret_access_key='test',
                        config=Config(retries={'max_attempts': 0}))


def certificate(domain='app.local', *, algorithm='rsa', issuer=None, ca=False, expired=False):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048) if algorithm == 'rsa' else ec.generate_private_key(ec.SECP256R1())
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, domain)])
    now = datetime.now(timezone.utc)
    builder = (x509.CertificateBuilder().subject_name(subject)
               .issuer_name(issuer[0].subject if issuer else subject).public_key(key.public_key())
               .serial_number(x509.random_serial_number()).not_valid_before(now - timedelta(days=2))
               .not_valid_after(now + timedelta(days=-1 if expired else 90))
               .add_extension(x509.SubjectAlternativeName([x509.DNSName(domain), x509.DNSName('localhost')]), critical=False)
               .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
               .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key((issuer[1] if issuer else key).public_key()), critical=False)
               .add_extension(x509.BasicConstraints(ca=ca, path_length=None), critical=True)
               .add_extension(x509.KeyUsage(digital_signature=True, content_commitment=False,
                   key_encipherment=True, data_encipherment=False, key_agreement=False,
                   key_cert_sign=ca, crl_sign=ca, encipher_only=None, decipher_only=None), critical=True)
               .add_extension(x509.ExtendedKeyUsage([ExtendedKeyUsageOID.SERVER_AUTH]), critical=False))
    cert = builder.sign(issuer[1] if issuer else key, hashes.SHA256())
    return cert, key


def material(pair, chain=()):
    cert, key = pair
    result = {'Certificate': cert.public_bytes(serialization.Encoding.PEM),
              'PrivateKey': key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())}
    if chain:
        result['CertificateChain'] = b''.join(c.public_bytes(serialization.Encoding.PEM) for c, _ in chain)
    return result


def test_acm_import_reimport_tags_isolation_restart_delete(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    root = certificate('Local root', ca=True)
    intermediate = certificate('Local intermediate', issuer=root, ca=True)
    first = material(certificate(issuer=intermediate), [intermediate, root])
    arn = api.import_certificate(**first, Tags=[{'Key': 'Environment', 'Value': 'local'}])['CertificateArn']
    doc = api.describe_certificate(CertificateArn=arn)['Certificate']
    assert doc['DomainName'] == 'app.local' and doc['Status'] == 'ISSUED'
    assert doc['Type'] == 'IMPORTED' and doc['KeyAlgorithm'] == 'RSA_2048'
    assert doc['SubjectAlternativeNames'] == ['app.local', 'localhost']
    assert doc['InUseBy'] == [] and doc['KeyUsages'] == [{'Name': 'DIGITAL_SIGNATURE'}, {'Name': 'KEY_ENCIPHERMENT'}]
    assert api.get_certificate(CertificateArn=arn)['CertificateChain'].encode() == first['CertificateChain']
    assert 'PrivateKey' not in api.get_certificate(CertificateArn=arn)
    api.add_tags_to_certificate(CertificateArn=arn, Tags=[{'Key': 'Version', 'Value': 'one'}])
    api.remove_tags_from_certificate(CertificateArn=arn, Tags=[{'Key': 'Environment'}])
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, key='222222222222')]:
        error('ResourceNotFoundException', other.describe_certificate, CertificateArn=arn)
        assert other.list_certificates()['CertificateSummaryList'] == []
    second = material(certificate('replacement.local', issuer=intermediate), [intermediate, root])
    assert api.import_certificate(CertificateArn=arn, **second)['CertificateArn'] == arn
    updated = api.describe_certificate(CertificateArn=arn)['Certificate']
    assert updated['CreatedAt'] == doc['CreatedAt'] and updated['Serial'] != doc['Serial']
    assert updated['DomainName'] == 'replacement.local'
    error('ValidationException', api.import_certificate, CertificateArn=arn, **second, Tags=[{'Key': 'cannot-add'}])
    api.update_certificate_options(CertificateArn=arn, Options={'CertificateTransparencyLoggingPreference': 'DISABLED'})
    process.kill(); process.wait(timeout=10); emulator()
    assert api.get_certificate(CertificateArn=arn)['Certificate'].encode() == second['Certificate']
    assert api.describe_certificate(CertificateArn=arn)['Certificate']['Options']['CertificateTransparencyLoggingPreference'] == 'DISABLED'
    assert api.list_tags_for_certificate(CertificateArn=arn)['Tags'] == [{'Key': 'Version', 'Value': 'one'}]
    api.delete_certificate(CertificateArn=arn)
    error('ResourceNotFoundException', api.get_certificate, CertificateArn=arn)
    assert api.list_certificates()['CertificateSummaryList'] == []


def test_acm_rejects_invalid_material_without_losing_certificate(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    root = certificate('Root', ca=True)
    leaf = certificate(issuer=root)
    original = material(leaf, [root])
    arn = api.import_certificate(**original)['CertificateArn']
    wrong = material(certificate())
    cases = [dict(original, PrivateKey=wrong['PrivateKey']),
             dict(original, Certificate=b'not a certificate'),
             dict(original, Certificate=original['Certificate'] + original['Certificate']),
             dict(original, PrivateKey=b'not a key'),
             dict(original, CertificateChain=wrong['Certificate']),
             material(certificate(expired=True)),
             material(certificate(algorithm='ec'))]
    for case in cases:
        error('ValidationException', api.import_certificate, CertificateArn=arn, **case)
        assert api.get_certificate(CertificateArn=arn)['Certificate'].encode() == original['Certificate']
    error('InvalidTagException', api.add_tags_to_certificate, CertificateArn=arn, Tags=[{'Key': 'same'}, {'Key': 'same'}])
    assert api.list_tags_for_certificate(CertificateArn=arn)['Tags'] == []
    error('TooManyTagsException', api.add_tags_to_certificate, CertificateArn=arn, Tags=[{'Key': str(i)} for i in range(51)])
    assert api.list_tags_for_certificate(CertificateArn=arn)['Tags'] == []


def test_acm_list_filters_pagination_and_tokens(emulator):
    _, endpoint, _ = emulator(); api = client(endpoint)
    arns = [api.import_certificate(**material(certificate(f'app-{i}.local')))['CertificateArn'] for i in range(3)]
    ec_arn = api.import_certificate(**material(certificate('ec.local', algorithm='ec')))['CertificateArn']
    assert {r['CertificateArn'] for r in api.list_certificates()['CertificateSummaryList']} == set(arns)
    all_rows = list(api.get_paginator('list_certificates').paginate(Includes={'keyTypes': ['RSA_2048', 'EC_prime256v1']}, PaginationConfig={'PageSize': 1}))
    assert {r['CertificateArn'] for page in all_rows for r in page['CertificateSummaryList']} == set([*arns, ec_arn])
    assert len(all_rows) == 4
    assert len(api.list_certificates(Includes={'keyUsage': ['DIGITAL_SIGNATURE']})['CertificateSummaryList']) == 3
    assert api.list_certificates(Includes={'extendedKeyUsage': ['CODE_SIGNING']})['CertificateSummaryList'] == []
    assert api.list_certificates(CertificateStatuses=['EXPIRED'])['CertificateSummaryList'] == []
    page = api.list_certificates(MaxItems=1)
    error('InvalidArgsException', api.list_certificates, NextToken=page['NextToken'], SortOrder='DESCENDING')
    error('InvalidArgsException', client(endpoint, region='eu-west-1').list_certificates, NextToken=page['NextToken'])
    error('InvalidArgsException', api.list_certificates, NextToken='invalid-token')
