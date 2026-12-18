from datetime import timedelta

import pytest

from test_acm import client
from test_launch_templates import error


def test_search_requested_certificate_attributes_and_metadata(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    arn = api.request_certificate(
        DomainName='search.example.com', SubjectAlternativeNames=['alias.example.com'],
        KeyAlgorithm='EC_prime256v1', ValidationMethod='DNS',
        Options={'Export': 'ENABLED'},
    )['CertificateArn']
    doc = api.describe_certificate(CertificateArn=arn)['Certificate']
    response = api.search_certificates(FilterStatement={'Filter': {'CertificateArn': arn}})
    assert 'NextToken' not in response
    assert len(response['Results']) == 1
    result = response['Results'][0]
    assert result['CertificateArn'] == arn
    attrs = result['X509Attributes']
    assert attrs['Subject']['CommonName'] == doc['DomainName']
    assert attrs['SubjectAlternativeNames'] == [{'DnsName': name} for name in doc['SubjectAlternativeNames']]
    assert attrs['KeyAlgorithm'] == doc['KeyAlgorithm']
    assert attrs['SerialNumber'] == doc['Serial']
    assert attrs['KeyUsages'] == [usage['Name'] for usage in doc['KeyUsages']]
    assert attrs['ExtendedKeyUsages'] == [usage['Name'] for usage in doc['ExtendedKeyUsages']]
    for field in ['NotBefore', 'NotAfter']:
        assert attrs[field] == doc[field]
    metadata = result['CertificateMetadata']['AcmCertificateMetadata']
    for field in ['CreatedAt', 'IssuedAt', 'Status', 'Type', 'RenewalEligibility']:
        assert metadata[field] == doc[field]
    assert metadata['InUse'] is False
    assert metadata['Exported'] is False
    assert metadata['ExportOption'] == 'ENABLED'
    assert metadata['ValidationMethod'] == 'DNS'
    assert 'ImportedAt' not in metadata


def test_search_nested_filters_common_name_and_san(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    first = api.request_certificate(DomainName='api.example.com', SubjectAlternativeNames=['shared.example.com'], KeyAlgorithm='EC_prime256v1')['CertificateArn']
    second = api.request_certificate(DomainName='web.example.com', SubjectAlternativeNames=['shared.example.com'], KeyAlgorithm='EC_prime256v1')['CertificateArn']
    third = api.request_certificate(DomainName='other.example.net', KeyAlgorithm='EC_prime256v1')['CertificateArn']
    shared = {'Filter': {'X509AttributeFilter': {'SubjectAlternativeName': {'DnsName': {'Value': 'shared.example.com', 'ComparisonOperator': 'EQUALS'}}}}}
    api_name = {'Filter': {'X509AttributeFilter': {'Subject': {'CommonName': {'Value': 'api.', 'ComparisonOperator': 'CONTAINS'}}}}}
    statement = {'And': [shared, {'Not': api_name}]}
    assert [r['CertificateArn'] for r in api.search_certificates(FilterStatement=statement)['Results']] == [second]
    statement = {'Or': [api_name, {'Filter': {'CertificateArn': third}}]}
    assert {r['CertificateArn'] for r in api.search_certificates(FilterStatement=statement)['Results']} == {first, third}
    statement = {'And': [shared, {'Not': shared}]}
    assert api.search_certificates(FilterStatement=statement)['Results'] == []
    statement = {'Filter': {'X509AttributeFilter': {'Subject': {'CommonName': {'Value': 'shared.example.com', 'ComparisonOperator': 'EQUALS'}}}}}
    assert api.search_certificates(FilterStatement=statement)['Results'] == []
    statement = {'Filter': {'X509AttributeFilter': {'SubjectAlternativeName': {'DnsName': {'Value': 'shared.', 'ComparisonOperator': 'CONTAINS'}}}}}
    assert {r['CertificateArn'] for r in api.search_certificates(FilterStatement=statement)['Results']} == {first, second}


def test_search_x509_filters_and_inclusive_timestamp_bounds(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    arn = api.request_certificate(DomainName='filter.example.com', KeyAlgorithm='EC_prime256v1')['CertificateArn']
    doc = api.describe_certificate(CertificateArn=arn)['Certificate']
    for values in [
        {'KeyAlgorithm': 'EC_prime256v1'}, {'SerialNumber': doc['Serial']},
        {'KeyUsage': doc['KeyUsages'][0]['Name']},
        {'ExtendedKeyUsage': doc['ExtendedKeyUsages'][0]['Name']},
        {'NotBefore': {'Start': doc['NotBefore'], 'End': doc['NotBefore']}},
        {'NotAfter': {'Start': doc['NotAfter'], 'End': doc['NotAfter']}},
        {'NotAfter': {'Start': doc['NotAfter']}},
        {'NotBefore': {'End': doc['NotBefore']}},
    ]:
        result = api.search_certificates(FilterStatement={'Filter': {'X509AttributeFilter': values}})
        assert [row['CertificateArn'] for row in result['Results']] == [arn], values
    for values in [
        {'KeyAlgorithm': 'RSA_2048'}, {'ExtendedKeyUsage': 'CODE_SIGNING'},
        {'NotBefore': {'End': doc['NotBefore'] - timedelta(seconds=1)}},
        {'NotAfter': {'Start': doc['NotAfter'] + timedelta(seconds=1)}},
    ]:
        assert api.search_certificates(FilterStatement={'Filter': {'X509AttributeFilter': values}})['Results'] == [], values
    error('ValidationException', api.search_certificates, FilterStatement={'Filter': {'X509AttributeFilter': {'NotAfter': {'Start': doc['NotAfter'] + timedelta(seconds=1), 'End': doc['NotAfter']}}}})


def test_search_metadata_filters_include_false_and_absent_values(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    dns = api.request_certificate(DomainName='dns.example.com', KeyAlgorithm='EC_prime256v1', ValidationMethod='DNS', Options={'Export': 'ENABLED'})['CertificateArn']
    email = api.request_certificate(DomainName='email.example.com', ValidationMethod='EMAIL')['CertificateArn']
    for values, expected in [
        ({'Status': 'ISSUED'}, {dns, email}),
        ({'Type': 'AMAZON_ISSUED'}, {dns, email}),
        ({'InUse': False}, {dns, email}), ({'InUse': True}, set()),
        ({'Exported': False}, {dns, email}), ({'Exported': True}, set()),
        ({'ExportOption': 'ENABLED'}, {dns}), ({'ExportOption': 'DISABLED'}, {email}),
        ({'ValidationMethod': 'DNS'}, {dns}), ({'ValidationMethod': 'EMAIL'}, {email}),
        ({'Type': 'IMPORTED'}, set()), ({'Status': 'EXPIRED'}, set()),
        ({'RenewalStatus': 'SUCCESS'}, set()), ({'ManagedBy': 'CLOUDFRONT'}, set()),
    ]:
        result = api.search_certificates(FilterStatement={'Filter': {'AcmCertificateMetadataFilter': values}})
        assert {row['CertificateArn'] for row in result['Results']} == expected, values


def test_search_sort_pagination_isolation_restart_and_delete(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    arns = [api.request_certificate(DomainName=name, KeyAlgorithm='EC_prime256v1')['CertificateArn'] for name in ['z.example.com', 'a.example.com', 'm.example.com']]
    args = {'SortBy': 'COMMON_NAME', 'SortOrder': 'ASCENDING', 'MaxResults': 1}
    nested = {'Or': [{'Or': [{'Filter': {'CertificateArn': arn}} for arn in arns * 5]}] * 10}
    token = api.search_certificates(**args, FilterStatement=nested)['NextToken']
    assert len(token) < 10000
    assert api.search_certificates(**args, FilterStatement=nested, NextToken=token)['Results'][0]['CertificateArn'] == arns[2]
    first = api.search_certificates(**args)
    assert first['Results'][0]['CertificateArn'] == arns[1]
    process.terminate(); process.wait(timeout=20); emulator()
    results = first['Results'][:]
    page = first
    while 'NextToken' in page:
        page = api.search_certificates(**args, NextToken=page['NextToken'])
        assert len(page['Results']) == 1
        results.extend(page['Results'])
        assert len(results) <= 3
    assert [row['CertificateArn'] for row in results] == [arns[1], arns[2], arns[0]]
    result = api.search_certificates(SortBy='COMMON_NAME', SortOrder='DESCENDING')
    assert [row['CertificateArn'] for row in result['Results']] == [arns[0], arns[2], arns[1]]
    result = api.search_certificates(SortBy='CERTIFICATE_ARN', SortOrder='ASCENDING')
    assert [row['CertificateArn'] for row in result['Results']] == sorted(arns)
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, key='111222333444')]:
        assert other.search_certificates()['Results'] == []
        assert other.search_certificates(FilterStatement={'Filter': {'CertificateArn': arns[0]}})['Results'] == []
        error('ValidationException', other.search_certificates, **args, NextToken=first['NextToken'])
    for changed in [dict(args, SortOrder='DESCENDING'), dict(args, SortBy='CERTIFICATE_ARN'), dict(args, FilterStatement={'Filter': {'CertificateArn': arns[0]}})]:
        error('ValidationException', api.search_certificates, **changed, NextToken=first['NextToken'])
    api.delete_certificate(CertificateArn=arns[0])
    assert api.search_certificates(FilterStatement={'Filter': {'CertificateArn': arns[0]}})['Results'] == []
    assert {row['CertificateArn'] for row in api.search_certificates()['Results']} == set(arns[1:])


@pytest.mark.parametrize('arguments', [
    {'NextToken': 'invalid-token'},
    {'SortBy': 'INVALID'},
    {'SortOrder': 'INVALID'},
    {'FilterStatement': {'Filter': {'AcmCertificateMetadataFilter': {'Status': 'INVALID'}}}},
    {'FilterStatement': {'Filter': {'X509AttributeFilter': {'Subject': {'CommonName': {'Value': 'example.com', 'ComparisonOperator': 'INVALID'}}}}}},
])
def test_search_rejects_invalid_arguments(emulator, arguments):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    error('ValidationException', api.search_certificates, **arguments)
