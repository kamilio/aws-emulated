import requests

from test_apigateway import deploy, start
from test_apigateway_mock import setup
from test_apigatewayv2 import error
from test_sns import client


DOMAIN = 'rest.example.test'
CERTIFICATE = 'arn:aws:acm:us-east-1:000000000000:certificate/synthetic'
CONFIG = {'types': ['REGIONAL']}


def domain(api, name=DOMAIN):
    return api.create_domain_name(domainName=name, endpointConfiguration=CONFIG,
                                  regionalCertificateArn=CERTIFICATE)


def test_rest_domains_and_base_paths_lifecycle_pagination_restart(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    created = domain(api)
    assert created['ResponseMetadata']['HTTPStatusCode'] == 201
    assert created['domainName'] == DOMAIN
    assert created['endpointConfiguration'] == CONFIG
    assert created['regionalCertificateArn'] == CERTIFICATE
    changed = api.update_domain_name(domainName=DOMAIN, patchOperations=[
        {'op': 'replace', 'path': '/regionalCertificateArn', 'value': CERTIFICATE + '-renewed'},
        {'op': 'replace', 'path': '/securityPolicy', 'value': 'TLS_1_2'},
    ])
    assert changed['regionalCertificateArn'] == CERTIFICATE + '-renewed'
    assert changed['securityPolicy'] == 'TLS_1_2'
    assert api.get_domain_name(domainName=DOMAIN)['regionalCertificateArn'] == CERTIFICATE + '-renewed'
    aid, _ = setup(api)
    other, _ = setup(api)
    deploy(api, aid)
    deploy(api, other, stage='release')
    mapping = api.create_base_path_mapping(domainName=DOMAIN, restApiId=aid, stage='prod')
    assert mapping['ResponseMetadata']['HTTPStatusCode'] == 201
    assert mapping['basePath'] == '(none)'
    assert mapping['restApiId'] == aid and mapping['stage'] == 'prod'
    updated = api.update_base_path_mapping(domainName=DOMAIN, basePath='(none)', patchOperations=[
        {'op': 'replace', 'path': '/basepath', 'value': 'orders'},
        {'op': 'replace', 'path': '/restapiId', 'value': other},
        {'op': 'replace', 'path': '/stage', 'value': 'release'},
    ])
    assert updated['basePath'] == 'orders'
    assert updated['restApiId'] == other and updated['stage'] == 'release'
    error('NotFoundException', api.get_base_path_mapping, domainName=DOMAIN, basePath='(none)')
    for index in range(3):
        api.create_base_path_mapping(domainName=DOMAIN, basePath=f'v{index}', restApiId=aid, stage='prod')
        domain(api, f'other{index}.example.test')
    pages = list(api.get_paginator('get_domain_names').paginate(PaginationConfig={'PageSize': 2}))
    assert [len(page['items']) for page in pages] == [2, 2]
    assert {item['domainName'] for page in pages for item in page['items']} == {
        DOMAIN, 'other0.example.test', 'other1.example.test', 'other2.example.test'}
    first = api.get_base_path_mappings(domainName=DOMAIN, limit=2)
    second = api.get_base_path_mappings(domainName=DOMAIN, limit=2, position=first['position'])
    assert len(first['items']) == len(second['items']) == 2
    assert {item['basePath'] for item in first['items'] + second['items']} == {'orders', 'v0', 'v1', 'v2'}
    assert 'position' not in second
    error('BadRequestException', api.get_base_path_mappings,
          domainName='other0.example.test', position=first['position'])
    error('BadRequestException', api.get_domain_names, position=first['position'])
    process.kill()
    process.wait(timeout=10)
    start(emulator)
    assert api.get_domain_name(domainName=DOMAIN)['regionalCertificateArn'] == CERTIFICATE + '-renewed'
    assert api.get_base_path_mapping(domainName=DOMAIN, basePath='orders')['restApiId'] == other
    assert api.get_base_path_mappings(domainName=DOMAIN, position=first['position'])['items'] == second['items']
    assert api.delete_base_path_mapping(domainName=DOMAIN, basePath='orders')['ResponseMetadata']['HTTPStatusCode'] == 202
    error('NotFoundException', api.get_base_path_mapping, domainName=DOMAIN, basePath='orders')
    assert api.delete_domain_name(domainName=DOMAIN)['ResponseMetadata']['HTTPStatusCode'] == 202
    error('NotFoundException', api.get_domain_name, domainName=DOMAIN)
    domain(api)
    assert api.get_base_path_mappings(domainName=DOMAIN)['items'] == []


def test_rest_domain_mapping_validation_and_atomic_updates(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    domain(api)
    aid, _ = setup(api)
    deploy(api, aid)
    error('ConflictException', domain, api=api)
    api.create_base_path_mapping(domainName=DOMAIN, restApiId=aid, stage='prod')
    api.create_base_path_mapping(domainName=DOMAIN, basePath='taken', restApiId=aid, stage='prod')
    error('ConflictException', api.create_base_path_mapping, domainName=DOMAIN, restApiId=aid, stage='prod')
    error('ConflictException', api.create_base_path_mapping,
          domainName=DOMAIN, basePath='(none)', restApiId=aid, stage='prod')
    for patch, code in [
        ({'op': 'replace', 'path': '/basepath', 'value': 'taken'}, 'ConflictException'),
        ({'op': 'replace', 'path': '/restapiId', 'value': 'missing'}, 'BadRequestException'),
        ({'op': 'replace', 'path': '/stage', 'value': 'missing'}, 'BadRequestException'),
        ({'op': 'replace', 'path': '/unknown', 'value': 'bad'}, 'BadRequestException'),
    ]:
        error(code, api.update_base_path_mapping, domainName=DOMAIN, basePath='(none)',
              patchOperations=[{'op': 'replace', 'path': '/basepath', 'value': 'lost'}, patch])
        fetched = api.get_base_path_mapping(domainName=DOMAIN, basePath='(none)')
        assert fetched['restApiId'] == aid and fetched['stage'] == 'prod'
        error('NotFoundException', api.get_base_path_mapping, domainName=DOMAIN, basePath='lost')
    for fields in [{'restApiId': 'missing', 'stage': 'prod'}, {'restApiId': aid, 'stage': 'missing'}]:
        error('BadRequestException', api.create_base_path_mapping, domainName=DOMAIN, basePath='invalid', **fields)
    error('BadRequestException', api.update_domain_name, domainName=DOMAIN, patchOperations=[
        {'op': 'replace', 'path': '/regionalCertificateArn', 'value': CERTIFICATE + '-lost'},
        {'op': 'replace', 'path': '/securityPolicy', 'value': 'invalid'},
    ])
    assert api.get_domain_name(domainName=DOMAIN)['regionalCertificateArn'] == CERTIFICATE
    for query in [{'limit': 0}, {'limit': 501}, {'position': 'bad'}]:
        error('BadRequestException', api.get_domain_names, **query)
        error('BadRequestException', api.get_base_path_mappings, domainName=DOMAIN, **query)
    for name in ['bad/domain', 'https://rest.example.test', 'has spaces.example.test']:
        error('BadRequestException', domain, api=api, name=name)


def test_rest_domains_and_mappings_account_region_scope(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    domain(api)
    aid, _ = setup(api)
    deploy(api, aid)
    api.create_base_path_mapping(domainName=DOMAIN, basePath='orders', restApiId=aid, stage='prod')
    for other in [client(endpoint, 'apigateway', account='111222333444'),
                  client(endpoint, 'apigateway', region='eu-west-1')]:
        assert other.get_domain_names()['items'] == []
        for operation in [other.get_domain_name, other.delete_domain_name,
                          other.get_base_path_mappings]:
            error('NotFoundException', operation, domainName=DOMAIN)
        error('NotFoundException', other.update_domain_name, domainName=DOMAIN,
              patchOperations=[{'op': 'replace', 'path': '/securityPolicy', 'value': 'TLS_1_2'}])
        domain(other)
        for operation in [other.get_base_path_mapping, other.delete_base_path_mapping]:
            error('NotFoundException', operation, domainName=DOMAIN, basePath='orders')
        error('NotFoundException', other.update_base_path_mapping, domainName=DOMAIN, basePath='orders',
              patchOperations=[{'op': 'replace', 'path': '/stage', 'value': 'prod'}])
        error('BadRequestException', other.create_base_path_mapping,
              domainName=DOMAIN, restApiId=aid, stage='prod')
        assert other.get_base_path_mappings(domainName=DOMAIN)['items'] == []
    assert api.get_base_path_mapping(domainName=DOMAIN, basePath='orders')['restApiId'] == aid


def test_rest_custom_host_base_path_stage_selection_disable_and_restart(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    domain(api)
    aid, root = setup(api, response_template='{"stage":"$context.stage","resource":"$context.resourcePath"}')
    resource = api.create_resource(restApiId=aid, parentId=root, pathPart='pets')['id']
    api.put_method(restApiId=aid, resourceId=resource, httpMethod='GET', authorizationType='NONE')
    api.put_integration(restApiId=aid, resourceId=resource, httpMethod='GET', type='MOCK',
                        requestTemplates={'application/json': '{"statusCode":200}'})
    api.put_method_response(restApiId=aid, resourceId=resource, httpMethod='GET', statusCode='200')
    api.put_integration_response(restApiId=aid, resourceId=resource, httpMethod='GET', statusCode='200',
        responseTemplates={'application/json': '{"stage":"$context.stage","resource":"$context.resourcePath"}'})
    deploy(api, aid)
    deploy(api, aid, stage='beta')
    api.create_base_path_mapping(domainName=DOMAIN, restApiId=aid, stage='prod')
    api.create_base_path_mapping(domainName=DOMAIN, basePath='orders', restApiId=aid, stage='beta')
    dynamic = api.create_base_path_mapping(domainName=DOMAIN, basePath='dynamic', restApiId=aid)
    assert dynamic['stage'] == '(none)'
    api.create_base_path_mapping(domainName=DOMAIN, basePath='explicit', restApiId=aid, stage='(none)')
    for path, stage, resource_path in [
        ('/', 'prod', '/'), ('/pets', 'prod', '/pets'),
        ('/orders', 'beta', '/'), ('/orders/pets', 'beta', '/pets'),
        ('/dynamic/prod/pets', 'prod', '/pets'), ('/dynamic/beta/pets', 'beta', '/pets'),
        ('/explicit/beta/pets', 'beta', '/pets'),
    ]:
        response = requests.get(endpoint + path, headers={'Host': 'REST.EXAMPLE.TEST:443'}, timeout=5)
        assert response.status_code == 200, (path, response.text)
        assert response.json() == {'stage': stage, 'resource': resource_path}
    for path in ['/ordersandmore/pets', '/orders/prod/pets', '/dynamic/missing/pets']:
        assert requests.get(endpoint + path, headers={'Host': DOMAIN}, timeout=5).status_code == 403
    api.update_rest_api(restApiId=aid, patchOperations=[
        {'op': 'replace', 'path': '/disableExecuteApiEndpoint', 'value': 'true'}])
    deploy(api, aid)
    assert requests.get(endpoint + f'/_aws/apigateway-rest/{aid}/prod/pets', timeout=5).status_code == 403
    assert requests.get(endpoint + '/pets', headers={'Host': DOMAIN}, timeout=5).json()['stage'] == 'prod'
    process.kill()
    process.wait(timeout=10)
    start(emulator)
    assert requests.get(endpoint + '/orders/pets', headers={'Host': DOMAIN}, timeout=5).json()['stage'] == 'beta'
    api.delete_base_path_mapping(domainName=DOMAIN, basePath='orders')
    assert requests.get(endpoint + '/orders/pets', headers={'Host': DOMAIN}, timeout=5).status_code == 403


def test_edge_wildcard_exact_precedence_and_api_cleanup(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    wildcard = '*.example.test'
    created = api.create_domain_name(domainName=wildcard, certificateArn=CERTIFICATE)
    assert created['endpointConfiguration']['types'] == ['EDGE']
    assert created['certificateArn'] == CERTIFICATE
    aid, _ = setup(api, response_template='{"stage":"$context.stage"}')
    deploy(api, aid, stage='wild')
    deploy(api, aid, stage='exact')
    api.create_base_path_mapping(domainName=wildcard, restApiId=aid, stage='wild')
    domain(api)
    api.create_base_path_mapping(domainName=DOMAIN, restApiId=aid, stage='exact')
    for host, stage in [(DOMAIN, 'exact'), ('other.example.test', 'wild')]:
        response = requests.get(endpoint + '/', headers={'Host': host}, timeout=5)
        assert response.json() == {'stage': stage}
    api.delete_domain_name(domainName=DOMAIN)
    assert requests.get(endpoint + '/', headers={'Host': DOMAIN}, timeout=5).json() == {'stage': 'wild'}
    api.delete_rest_api(restApiId=aid)
    assert api.get_base_path_mappings(domainName=wildcard)['items'] == []
    assert requests.get(endpoint + '/', headers={'Host': DOMAIN}, timeout=5).status_code == 404
