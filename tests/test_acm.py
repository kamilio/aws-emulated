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


@pytest.mark.parametrize('algorithm', ['RSA_2048','EC_prime256v1','EC_secp384r1'])
def test_acm_requested_certificates_have_real_keys_chain_and_validation(emulator, algorithm):
    _, endpoint, _ = emulator(); api = client(endpoint)
    arn = api.request_certificate(DomainName='App.Example.com', SubjectAlternativeNames=['*.example.com','example.com','app.example.com'], ValidationMethod='DNS', KeyAlgorithm=algorithm, Tags=[{'Key':'Purpose','Value':'local'}])['CertificateArn']
    doc = api.describe_certificate(CertificateArn=arn)['Certificate']
    assert doc['Type'] == 'AMAZON_ISSUED' and doc['Status'] == 'ISSUED' and doc['KeyAlgorithm'] == algorithm
    assert doc['DomainName'] == 'app.example.com'
    assert doc['SubjectAlternativeNames'] == ['app.example.com','*.example.com','example.com']
    assert 'ImportedAt' not in doc and doc['IssuedAt'] >= doc['CreatedAt']
    validation = {v['DomainName']:v for v in doc['DomainValidationOptions']}
    assert validation['*.example.com']['ResourceRecord'] == validation['example.com']['ResourceRecord']
    assert all(v['ValidationStatus'] == 'SUCCESS' and v['ValidationMethod'] == 'DNS' and 'ValidationEmails' not in v for v in validation.values())
    result = api.get_certificate(CertificateArn=arn)
    cert = x509.load_pem_x509_certificate(result['Certificate'].encode())
    root = x509.load_pem_x509_certificate(result['CertificateChain'].encode())
    cert.verify_directly_issued_by(root)
    assert cert.public_key().key_size == {'RSA_2048':2048,'EC_prime256v1':256,'EC_secp384r1':384}[algorithm]
    assert root.subject != cert.subject
    rows = api.list_certificates(Includes={'keyTypes':[algorithm]})['CertificateSummaryList']
    assert rows[0]['CertificateArn'] == arn and 'ImportedAt' not in rows[0] and 'IssuedAt' in rows[0]
    error('ValidationException',api.import_certificate,CertificateArn=arn,**material(certificate(algorithm='ec' if algorithm!='RSA_2048' else 'rsa')))


def test_acm_request_idempotency_ca_persistence_and_expiration(emulator):
    import sqlite3
    from concurrent.futures import ThreadPoolExecutor
    process, endpoint, database = emulator(); api = client(endpoint)
    args = dict(DomainName='retry.example.com',KeyAlgorithm='EC_prime256v1',IdempotencyToken='retry_123',ValidationMethod='DNS')
    with ThreadPoolExecutor(max_workers=6) as pool:
        arns = list(pool.map(lambda _:client(endpoint).request_certificate(**args)['CertificateArn'],range(6)))
    assert len(set(arns)) == 1
    arn = arns[0]; first = api.get_certificate(CertificateArn=arn)
    process.kill();process.wait(timeout=10);emulator()
    assert api.request_certificate(**args)['CertificateArn'] == arn
    assert api.get_certificate(CertificateArn=arn)['Certificate'] == first['Certificate']
    other = api.request_certificate(**{**args,'DomainName':'second.example.com'})['CertificateArn']
    assert other != arn and api.get_certificate(CertificateArn=other)['CertificateChain'] == first['CertificateChain']
    with sqlite3.connect(database) as db:
        db.execute('UPDATE acm_requests SET expires=0')
    later = api.request_certificate(**args)['CertificateArn']
    assert later not in [arn,other]
    api.delete_certificate(CertificateArn=later)
    assert api.request_certificate(**args)['CertificateArn'] != later
    other_region = client(endpoint,region='eu-west-1')
    regional = other_region.request_certificate(**args)['CertificateArn']
    assert other_region.describe_certificate(CertificateArn=regional)['Certificate']['DomainValidationOptions'][0]['ResourceRecord'] == api.describe_certificate(CertificateArn=arn)['Certificate']['DomainValidationOptions'][0]['ResourceRecord']


def test_acm_request_email_metadata_and_rejects_invalid_requests(emulator):
    _, endpoint, database = emulator(); api = client(endpoint)
    for values in [dict(DomainName='not-a-domain'),dict(DomainName='a.*.example.com'),dict(DomainName='127.0.0.1'),dict(DomainName='bad..example.com'),dict(DomainName='app.example.com',KeyAlgorithm='RSA_4096'),dict(DomainName='app.example.com',IdempotencyToken='invalid-token')]:
        error('ValidationException',api.request_certificate,**values)
    error('InvalidDomainValidationOptionsException',api.request_certificate,DomainName='app.example.com',DomainValidationOptions=[{'DomainName':'app.example.com','ValidationDomain':'unrelated.com'}])
    assert api.list_certificates()['CertificateSummaryList'] == []
    arn = api.request_certificate(DomainName='app.example.com',SubjectAlternativeNames=['*.other.example.com'],KeyAlgorithm='EC_prime256v1',ValidationMethod='EMAIL',DomainValidationOptions=[{'DomainName':'app.example.com','ValidationDomain':'example.com'}])['CertificateArn']
    rows = api.describe_certificate(CertificateArn=arn)['Certificate']['DomainValidationOptions']
    assert rows[0]['ValidationEmails'] == [f'{name}@example.com' for name in ['admin','administrator','hostmaster','postmaster','webmaster']]
    assert rows[1]['ValidationEmails'][0] == 'admin@other.example.com'
    assert all('ResourceRecord' not in row and row['ValidationStatus']=='SUCCESS' for row in rows)


def test_acm_self_signed_chain_and_signature_verification(emulator):
    _,endpoint,_=emulator();api=client(endpoint)
    pair=certificate();values=material(pair,[pair])
    arn=api.import_certificate(**values)['CertificateArn']
    assert api.get_certificate(CertificateArn=arn)['CertificateChain'].encode()==values['CertificateChain']
    damaged=bytearray(pair[0].public_bytes(serialization.Encoding.DER));damaged[-1]^=1
    damaged=x509.load_der_x509_certificate(bytes(damaged)).public_bytes(serialization.Encoding.PEM)
    error('ValidationException',api.import_certificate,CertificateArn=arn,Certificate=damaged,PrivateKey=values['PrivateKey'])
    assert api.get_certificate(CertificateArn=arn)['Certificate'].encode()==values['Certificate']
