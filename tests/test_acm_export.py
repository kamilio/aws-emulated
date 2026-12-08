import base64
from concurrent.futures import ThreadPoolExecutor
import os
import socket
import sqlite3
import ssl

import pytest
import requests
from botocore.exceptions import ClientError
from cryptography import x509
from cryptography.hazmat.primitives import serialization
from test_acm import certificate, client, material


def summaries(api, algorithm='EC_prime256v1', export='ENABLED'):
    return api.list_certificates(Includes={'keyTypes': [algorithm], 'exportOption': export})['CertificateSummaryList']


def test_local_task_trust_contains_only_issued_authority_and_survives_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    def bundle():
        response = requests.get(endpoint + '/_aws/ca.pem', timeout=5)
        response.raise_for_status()
        assert 'PRIVATE KEY' not in response.text
        return response.text
    before = bundle()
    imported_root = certificate('Imported root', ca=True)
    api.import_certificate(**material(certificate(issuer=imported_root), [imported_root]))
    assert bundle() == before
    arn = api.request_certificate(DomainName='service.example.test', KeyAlgorithm='EC_prime256v1',
        ValidationMethod='DNS')['CertificateArn']
    issued = api.get_certificate(CertificateArn=arn)
    combined = bundle()
    assert issued['CertificateChain'] in combined
    assert issued['Certificate'] not in combined
    assert material(imported_root)['Certificate'].decode() not in combined
    process.terminate(); process.wait(timeout=20)
    emulator()
    assert bundle() == combined


def tls_connection(exported, passphrase, path, hostname='export.example.com'):
    cert = path / 'certificate.pem'; key = path / 'key.pem'
    cert.write_text(exported['Certificate'] + exported['CertificateChain'])
    key.write_text(exported['PrivateKey']); key.chmod(0o600)
    server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server.load_cert_chain(cert, key, password=passphrase)
    peer = ssl.create_default_context(cadata=exported['CertificateChain'])
    left, right = socket.socketpair()
    left.settimeout(10); right.settimeout(10)
    def serve():
        with server.wrap_socket(left, server_side=True) as connection:
            assert connection.recv(32) == b'local certificate'
            connection.sendall(b'verified TLS')
    try:
        with ThreadPoolExecutor(max_workers=1) as executor:
            result = executor.submit(serve)
            with peer.wrap_socket(right, server_hostname=hostname) as connection:
                connection.sendall(b'local certificate')
                assert connection.recv(32) == b'verified TLS'
            result.result(timeout=10)
    finally:
        left.close(); right.close(); cert.unlink(); key.unlink()


@pytest.mark.parametrize('algorithm', ['RSA_2048', 'EC_prime256v1', 'EC_secp384r1'])
def test_exported_certificate_private_key_decryption_tls_filters_and_restart(emulator, tmp_path, algorithm):
    process, endpoint, _ = emulator(); api = client(endpoint)
    args = {'DomainName': 'export.example.com', 'KeyAlgorithm': algorithm, 'ValidationMethod': 'DNS', 'Options': {'Export': 'ENABLED'}, 'IdempotencyToken': 'export'}
    arn = api.request_certificate(**args)['CertificateArn']
    assert api.request_certificate(**args)['CertificateArn'] == arn
    assert summaries(api, algorithm)[0]['Exported'] is False
    assert summaries(api, algorithm, 'DISABLED') == []
    password = b'local-certificate-password'
    response = api.export_certificate(CertificateArn=arn, Passphrase=password)
    assert response['PrivateKey'].startswith('-----BEGIN ENCRYPTED PRIVATE KEY-----')
    private = serialization.load_pem_private_key(response['PrivateKey'].encode(), password=password)
    cert = x509.load_pem_x509_certificate(response['Certificate'].encode())
    root = x509.load_pem_x509_certificate(response['CertificateChain'].encode())
    cert.verify_directly_issued_by(root)
    assert private.public_key().public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo) == cert.public_key().public_bytes(serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo)
    with pytest.raises((TypeError, ValueError)):
        serialization.load_pem_private_key(response['PrivateKey'].encode(), password=b'wrong password')
    tls_connection(response, password, tmp_path)
    second = api.export_certificate(CertificateArn=arn, Passphrase=password)
    assert second['PrivateKey'] != response['PrivateKey']
    assert second['Certificate'] == response['Certificate']
    api.update_certificate_options(CertificateArn=arn, Options={'Export': 'ENABLED', 'CertificateTransparencyLoggingPreference': 'DISABLED'})
    with pytest.raises(ClientError, match='ValidationException'):
        api.update_certificate_options(CertificateArn=arn, Options={'Export': 'DISABLED', 'CertificateTransparencyLoggingPreference': 'ENABLED'})
    assert api.describe_certificate(CertificateArn=arn)['Certificate']['Options'] == {'Export': 'ENABLED', 'CertificateTransparencyLoggingPreference': 'DISABLED'}
    assert 'PrivateKey' not in api.get_certificate(CertificateArn=arn)
    assert 'Exported' not in requests.post(endpoint, headers={'X-Amz-Target': 'CertificateManager.DescribeCertificate'}, json={'CertificateArn': arn}, timeout=10).json()['Certificate']
    process.kill(); process.wait(timeout=15); emulator()
    assert summaries(api, algorithm)[0]['Exported'] is True
    assert api.request_certificate(**args)['CertificateArn'] == arn
    third = api.export_certificate(CertificateArn=arn, Passphrase=b'new password')
    assert third['Certificate'] == response['Certificate'] and third['CertificateChain'] == response['CertificateChain']
    tls_connection(third, b'new password', tmp_path)
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, key='111222333444')]:
        with pytest.raises(ClientError, match='ResourceNotFoundException'):
            other.export_certificate(CertificateArn=arn, Passphrase=password)


def test_export_requires_creation_opt_in_valid_passphrase_and_issued_certificate(emulator):
    _, endpoint, database = emulator(); api = client(endpoint)
    private = api.request_certificate(DomainName='default.example.com', KeyAlgorithm='EC_prime256v1')['CertificateArn']
    imported = api.import_certificate(**material(certificate(algorithm='ec')))['CertificateArn']
    for arn in [private, imported]:
        with pytest.raises(ClientError, match='ValidationException'):
            api.export_certificate(CertificateArn=arn, Passphrase=b'passphrase')
        with pytest.raises(ClientError, match='ValidationException'):
            api.update_certificate_options(CertificateArn=arn, Options={'Export': 'ENABLED'})
    arn = api.request_certificate(DomainName='export.example.com', KeyAlgorithm='EC_prime256v1', Options={'Export': 'ENABLED'})['CertificateArn']
    for password in [b'abc', b'x' * 129, b'has#hash', b'has$dollar', b'has%percent', b'nonascii\xff']:
        response = requests.post(endpoint, headers={'X-Amz-Target': 'CertificateManager.ExportCertificate'}, json={'CertificateArn': arn, 'Passphrase': base64.b64encode(password).decode()}, timeout=10)
        assert response.status_code == 400 and response.json()['__type'] == 'ValidationException'
    assert summaries(api)[0]['Exported'] is False
    with sqlite3.connect(database) as db:
        db.execute("UPDATE acm_certificates SET document=json_set(document,'$.NotAfter',0) WHERE arn=?", (arn,))
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.export_certificate(CertificateArn=arn, Passphrase=b'passphrase')
    assert summaries(api)[0]['Exported'] is False


def test_failed_export_write_and_service_removal_preserve_private_material(emulator):
    binary = os.environ.get('AWS_MOCK_S3_BINARY')
    if not binary: pytest.skip('Requires S3-only binary')
    process, endpoint, database = emulator(); api = client(endpoint)
    arn = api.request_certificate(DomainName='export.example.com', KeyAlgorithm='EC_prime256v1', Options={'Export': 'ENABLED'})['CertificateArn']
    original = api.get_certificate(CertificateArn=arn)
    with sqlite3.connect(database) as db:
        stored = db.execute('SELECT material FROM acm_certificates WHERE arn=?', (arn,)).fetchone()[0]
        db.execute("CREATE TRIGGER reject_export BEFORE UPDATE ON acm_certificates BEGIN SELECT RAISE(ABORT,'injected export failure'); END")
    with pytest.raises(ClientError): api.export_certificate(CertificateArn=arn, Passphrase=b'passphrase')
    assert summaries(api)[0]['Exported'] is False
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_export')
    process.terminate(); process.wait(timeout=15)
    process, _, _ = emulator(executable=binary)
    process.terminate(); process.wait(timeout=15); emulator()
    response = api.export_certificate(CertificateArn=arn, Passphrase=b'recovered')
    assert response['Certificate'] == original['Certificate']
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT material FROM acm_certificates WHERE arn=?', (arn,)).fetchone()[0] == stored
    assert serialization.load_pem_private_key(response['PrivateKey'].encode(), password=b'recovered')
