"""Synthetic RDS certificate metadata through the boto3 Query protocol."""
import os
from datetime import datetime

import pytest

from test_rds import client, error
from test_rds_instances import create, postgres
from test_rds_mysql import mysql


DEFAULT = 'rds-ca-rsa2048-g1'
RSA4096 = 'rds-ca-rsa4096-g1'
ECC384 = 'rds-ca-ecc384-g1'


def test_certificate_catalog_and_validation(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    response = api.describe_certificates()
    assert response['DefaultCertificateForNewLaunches'] == DEFAULT
    certificates = response['Certificates']
    assert {item['CertificateIdentifier'] for item in certificates} == {DEFAULT, RSA4096, ECC384}
    for certificate in certificates:
        identifier = certificate['CertificateIdentifier']
        assert certificate['CertificateType'] == 'CA'
        assert certificate['Thumbprint']
        assert certificate['CertificateArn'].startswith('arn:aws:rds:us-east-1:')
        assert certificate['CertificateArn'].endswith(':cert:' + identifier)
        assert isinstance(certificate['ValidFrom'], datetime)
        assert isinstance(certificate['ValidTill'], datetime)
        assert certificate['ValidFrom'] < certificate['ValidTill']
        assert not certificate.get('CustomerOverride', False)
        assert api.describe_certificates(CertificateIdentifier=identifier.upper())['Certificates'] == [certificate]
    assert api.describe_certificates(MaxRecords=20)['Certificates'] == certificates
    for operation in [api.describe_certificates, api.modify_certificates]:
        missing = error('CertificateNotFound', operation, CertificateIdentifier='missing')
        assert missing['ResponseMetadata']['HTTPStatusCode'] == 404
    for arguments in [{}, {'RemoveCustomerOverride': False},
                      {'CertificateIdentifier': RSA4096, 'RemoveCustomerOverride': True}]:
        error('InvalidParameterCombination', api.modify_certificates, **arguments)
    error('InvalidParameterValue', api.describe_certificates, MaxRecords=19)
    error('InvalidParameterValue', api.describe_certificates, Marker='invalid')
    error('InvalidParameterValue', api.describe_certificates,
          Filters=[{'Name': 'unknown', 'Values': ['value']}])
    assert api.describe_certificates()['DefaultCertificateForNewLaunches'] == DEFAULT


def test_certificate_override_is_scoped_persistent_and_removable(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    regional = client(endpoint, region='eu-west-1')
    account = client(endpoint, account='123456789012')
    modified = api.modify_certificates(CertificateIdentifier=RSA4096)['Certificate']
    assert modified['CertificateIdentifier'] == RSA4096
    assert modified['CustomerOverride'] is True
    assert isinstance(modified['CustomerOverrideValidTill'], datetime)
    assert api.describe_certificates(CertificateIdentifier=RSA4096)['Certificates'] == [modified]
    for other in [regional, account]:
        assert other.describe_certificates()['DefaultCertificateForNewLaunches'] == DEFAULT
        assert not any(c.get('CustomerOverride', False) for c in other.describe_certificates()['Certificates'])
    regional.modify_certificates(CertificateIdentifier=ECC384)
    account.modify_certificates(CertificateIdentifier=DEFAULT)
    process.terminate()
    process.wait(timeout=30)
    process, _, _ = emulator()
    for scoped, expected in [(api, RSA4096), (regional, ECC384), (account, DEFAULT)]:
        response = scoped.describe_certificates()
        assert response['DefaultCertificateForNewLaunches'] == expected
        assert [c['CertificateIdentifier'] for c in response['Certificates'] if c.get('CustomerOverride')] == [expected]
    assert all(':eu-west-1:' in c['CertificateArn'] for c in regional.describe_certificates()['Certificates'])
    reset = api.modify_certificates(RemoveCustomerOverride=True)['Certificate']
    assert reset['CertificateIdentifier'] == DEFAULT
    assert not reset.get('CustomerOverride', False)
    process.terminate()
    process.wait(timeout=30)
    emulator()
    assert api.describe_certificates()['DefaultCertificateForNewLaunches'] == DEFAULT
    assert not any(c.get('CustomerOverride', False) for c in api.describe_certificates()['Certificates'])
    assert regional.describe_certificates()['DefaultCertificateForNewLaunches'] == ECC384
    assert account.describe_certificates(CertificateIdentifier=DEFAULT)['Certificates'][0]['CustomerOverride'] is True
    api.modify_certificates(RemoveCustomerOverride=True)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')
def test_certificate_default_applies_only_to_new_instances(emulator, postgres):
    process, endpoint, _ = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    original = create(api, 'original')
    assert original['CACertificateIdentifier'] == DEFAULT
    api.modify_certificates(CertificateIdentifier=RSA4096)
    inherited = create(api, 'inherited')
    explicit = create(api, 'explicit', CACertificateIdentifier=ECC384)
    assert inherited['CACertificateIdentifier'] == RSA4096
    assert explicit['CACertificateIdentifier'] == ECC384
    error('CertificateNotFound', create, api=api, name='invalid', CACertificateIdentifier='missing')
    assert {i['DBInstanceIdentifier']: i['CACertificateIdentifier']
            for i in api.describe_db_instances()['DBInstances']} == {
                'original': DEFAULT, 'inherited': RSA4096, 'explicit': ECC384}
    api.modify_certificates(RemoveCustomerOverride=True)
    process.terminate()
    process.wait(timeout=30)
    emulator()
    assert {i['DBInstanceIdentifier']: i['CACertificateIdentifier']
            for i in api.describe_db_instances()['DBInstances']} == {
                'original': DEFAULT, 'inherited': RSA4096, 'explicit': ECC384}
    restored = create(api, 'restored')
    assert restored['CACertificateIdentifier'] == DEFAULT
    for name in ['original', 'inherited', 'explicit', 'restored']:
        api.delete_db_instance(DBInstanceIdentifier=name, SkipFinalSnapshot=True)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL') != '1', reason='Requires native MySQL')
@pytest.mark.parametrize('engine', ['mysql', 'aurora-mysql'])
def test_mysql_certificate_metadata_change_and_restart(emulator, mysql, engine):
    from test_rds_mysql import client as mysql_client, create as create_mysql, PASSWORD, sql
    process, endpoint, state = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1])
    api = mysql_client(endpoint)
    catalog = {c['CertificateIdentifier']: c for c in api.describe_certificates()['Certificates']}
    version = api.describe_db_engine_versions(Engine=engine)['DBEngineVersions'][0]
    assert set(version['SupportedCACertificateIdentifiers']) == set(catalog)
    api.modify_certificates(CertificateIdentifier=ECC384)
    if engine == 'mysql':
        instance = create_mysql(api)
    else:
        api.create_db_cluster(DBClusterIdentifier='jobs', Engine=engine, MasterUsername='developer',
                              MasterUserPassword=PASSWORD, DatabaseName='app', BackupRetentionPeriod=0)
        instance = api.create_db_instance(DBClusterIdentifier='jobs', Engine=engine,
                                          DBInstanceIdentifier='application', DBInstanceClass='db.r6g.large')['DBInstance']
    assert instance['CertificateDetails']['CAIdentifier'] == ECC384
    assert instance['CertificateDetails']['ValidTill'] < catalog[ECC384]['ValidTill']
    change = dict(DBInstanceIdentifier='application', ApplyImmediately=True, CertificateRotationRestart=False)
    error('CertificateNotFound', api.modify_db_instance, **change, CACertificateIdentifier='missing')
    updated = api.modify_db_instance(**change, CACertificateIdentifier=RSA4096)['DBInstance']
    assert updated['CertificateDetails']['CAIdentifier'] == updated['CACertificateIdentifier'] == RSA4096
    assert api.describe_certificates()['DefaultCertificateForNewLaunches'] == ECC384
    process.terminate()
    process.wait(timeout=30)
    emulator()
    saved = api.describe_db_instances(DBInstanceIdentifier='application')['DBInstances'][0]
    assert saved['CertificateDetails'] == updated['CertificateDetails']
    assert sql(mysql, state, saved['Endpoint'], 'SELECT 42') == '42'
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    if engine == 'aurora-mysql':
        api.delete_db_cluster(DBClusterIdentifier='jobs', SkipFinalSnapshot=True)
