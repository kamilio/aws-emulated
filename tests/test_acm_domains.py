import pytest

from test_acm import certificate, client, material
from test_launch_templates import error


@pytest.mark.parametrize('method', ['DNS', 'EMAIL'])
def test_acm_domain_validation_summaries_match_certificate(emulator, method):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    arn = api.request_certificate(
        DomainName='app.example.com',
        SubjectAlternativeNames=['*.example.com', 'example.com', 'app.example.com'],
        KeyAlgorithm='EC_prime256v1', ValidationMethod=method,
        DomainValidationOptions=[{'DomainName': 'app.example.com', 'ValidationDomain': 'example.com'}],
    )['CertificateArn']
    domains = api.describe_certificate(CertificateArn=arn)['Certificate']['DomainValidationOptions']
    expected = []
    for domain in domains:
        challenge = ({'DnsValidationChallenge': {'ResourceRecord': domain['ResourceRecord']}}
                     if method == 'DNS' else {'EmailValidationChallenge': {
                         'ValidationEmails': domain['ValidationEmails'],
                         'ValidationDomain': domain['ValidationDomain']}})
        expected.append({'DomainName': domain['DomainName'], 'ActiveValidationConfiguration': {
            'ValidationMethod': method, 'ValidationStatus': domain['ValidationStatus'],
            'ValidationChallenge': challenge}})
    result = api.list_certificate_domain_validations(CertificateArn=arn)
    assert result['DomainValidationSummaryList'] == expected
    assert 'NextToken' not in result
    first = api.list_certificate_domain_validations(CertificateArn=arn, MaxItems=1)
    assert first['DomainValidationSummaryList'] == expected[:1]
    process.kill()
    process.wait(timeout=10)
    emulator()
    rest = api.list_certificate_domain_validations(CertificateArn=arn, NextToken=first['NextToken'], MaxItems=2)
    assert rest['DomainValidationSummaryList'] == expected[1:]
    assert 'NextToken' not in rest
    assert api.describe_certificate(CertificateArn=arn)['Certificate']['DomainValidationOptions'] == domains
    api.delete_certificate(CertificateArn=arn)
    error('ResourceNotFoundException', api.list_certificate_domain_validations, CertificateArn=arn)


def test_acm_domain_validation_pagination_scope_and_imported_certificate(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    args = dict(DomainName='app.example.com', SubjectAlternativeNames=['other.example.com'],
                KeyAlgorithm='EC_prime256v1', ValidationMethod='DNS')
    arn = api.request_certificate(**args)['CertificateArn']
    other = api.request_certificate(**args)['CertificateArn']
    token = api.list_certificate_domain_validations(CertificateArn=arn, MaxItems=1)['NextToken']
    error('InvalidArgsException', api.list_certificate_domain_validations, CertificateArn=other, NextToken=token)
    error('InvalidArgsException', api.list_certificate_domain_validations, CertificateArn=arn, NextToken='invalid-token')
    for isolated in [client(endpoint, region='eu-west-1'), client(endpoint, key='222222222222')]:
        error('ResourceNotFoundException', isolated.list_certificate_domain_validations, CertificateArn=arn)
        error('InvalidArgsException', isolated.list_certificate_domain_validations, CertificateArn=arn, NextToken=token)
    imported = api.import_certificate(**material(certificate(algorithm='ec')))['CertificateArn']
    result = api.list_certificate_domain_validations(CertificateArn=imported)
    assert result['DomainValidationSummaryList'] == []
    assert 'NextToken' not in result
