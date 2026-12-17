"""HTTP API custom domain routing against a native loopback origin."""
import requests

from test_apigatewayv2 import setup
from test_apigatewayv2_domains import CONFIG, DOMAIN
from test_apigatewayv2_runtime import backend
from test_sns import client


def mapping(api, backend, key, label, stage='$default', domain=DOMAIN):
    created, _, _ = setup(api, backend + '/' + label + '/{proxy}')
    api.create_stage(ApiId=created['ApiId'], StageName=stage, AutoDeploy=True)
    item = api.create_api_mapping(DomainName=domain, ApiId=created['ApiId'], Stage=stage, ApiMappingKey=key)
    return created, item['ApiMappingId']


def request(endpoint, path, host=DOMAIN):
    return requests.get(endpoint + path, headers={'Host':host}, timeout=5)


def test_longest_mapping_and_stage_selection(emulator, backend):
    process, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    api.create_domain_name(DomainName=DOMAIN, DomainNameConfigurations=CONFIG)
    mapping(api, backend, '', 'fallback')
    created, base = mapping(api, backend, 'orders', 'single', stage='prod')
    assert request(endpoint, '/ordersandmore').json()['path'] == '/fallback/ordersandmore'
    assert request(endpoint, '/orders/10').json()['path'] == '/single/10'
    deep, deep_id = mapping(api, backend, 'orders/v2/items', 'nested')
    assert request(endpoint, '/ordersandmore').json()['path'] == '/single/andmore'
    assert request(endpoint, '/orders/v2/items/5?q=x&q=y', 'API.EXAMPLE.TEST:443').json()['path'] == '/nested/5?q=x&q=y'
    # No route for "/" on the selected API. Do not retry less-specific mappings.
    assert request(endpoint, '/orders/v2/items').status_code == 404
    api.update_api(ApiId=created['ApiId'], DisableExecuteApiEndpoint=True)
    assert requests.get(created['ApiEndpoint'] + '/prod/10', timeout=5).status_code == 403
    assert request(endpoint, '/orders/prod/10').json()['path'] == '/single/prod/10'
    process.terminate()
    process.wait(timeout=10)
    emulator()
    assert request(endpoint, '/orders/v2/items/5').json()['path'] == '/nested/5'
    api.delete_api_mapping(DomainName=DOMAIN, ApiMappingId=deep_id)
    assert request(endpoint, '/orders/v2/items/5').json()['path'] == '/single/v2/items/5'
    api.update_api_mapping(DomainName=DOMAIN,ApiMappingId=base,ApiId=deep['ApiId'],Stage='$default')
    assert request(endpoint, '/orders/10').json()['path'] == '/nested/10'


def test_wildcard_exact_and_ambiguous_hosts(emulator, backend):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    wildcard = '*.example.test'
    api.create_domain_name(DomainName=wildcard, DomainNameConfigurations=CONFIG)
    mapping(api, backend, '', 'shared', domain=wildcard)
    assert request(endpoint, '/hello').json()['path'] == '/shared/hello'
    api.create_domain_name(DomainName=DOMAIN, DomainNameConfigurations=CONFIG)
    assert request(endpoint, '/hello').status_code == 404
    mapping(api, backend, 'team', 'exact')
    assert request(endpoint, '/team/hello').json()['path'] == '/exact/hello'
    assert request(endpoint, '/hello', 'other.example.test').json()['path'] == '/shared/hello'
    other = client(endpoint, 'apigatewayv2', region='eu-west-1')
    other.create_domain_name(DomainName=DOMAIN, DomainNameConfigurations=CONFIG)
    assert request(endpoint, '/team/hello').status_code == 409
    other.delete_domain_name(DomainName=DOMAIN)
    api.delete_domain_name(DomainName=DOMAIN)
    assert request(endpoint, '/team/hello').json()['path'] == '/shared/team/hello'


def test_custom_domain_native_lambda_payload_paths(emulator, monkeypatch):
    import shutil
    import pytest
    from test_lambda_native import native_create

    if not shutil.which('python3.12'):
        pytest.skip('Native Lambda requires Python 3.12')
    monkeypatch.setenv('AWS_MOCK_LAMBDA_DOCKER', 'false')
    _, endpoint, _ = emulator('--docker', '/nonexistent/docker')
    api = client(endpoint, 'apigatewayv2')
    source = """import json
def handler(event, context):
    return {'statusCode': 200, 'body': json.dumps(event)}
"""
    function = native_create(client(endpoint, 'lambda'), 'custom-domain', source)['FunctionArn']
    aid = api.create_api(Name='custom', ProtocolType='HTTP')['ApiId']
    integration = api.create_integration(ApiId=aid, IntegrationType='AWS_PROXY', IntegrationMethod='POST',
        IntegrationUri=function, PayloadFormatVersion='2.0')['IntegrationId']
    api.create_route(ApiId=aid, RouteKey='GET /orders/{item}', Target='integrations/' + integration)
    api.create_stage(ApiId=aid, StageName='prod', AutoDeploy=True)
    api.create_domain_name(DomainName=DOMAIN, DomainNameConfigurations=CONFIG)
    api.create_api_mapping(DomainName=DOMAIN, ApiId=aid, Stage='prod', ApiMappingKey='shop/v1')
    path = '/shop/v1/orders/a%2Fb'
    event = request(endpoint, path + '?value=1&value=2').json()
    assert event['rawPath'] == '/orders/a%2Fb'
    assert event['pathParameters'] == {'item':'a/b'}
    assert event['rawQueryString'] == 'value=1&value=2'
    context = event['requestContext']
    assert (context['domainName'],context['domainPrefix'],context['stage']) == (DOMAIN,'api','prod')
    api.update_integration(ApiId=aid, IntegrationId=integration, PayloadFormatVersion='1.0')
    legacy = request(endpoint, path).json()
    assert legacy['path'] == legacy['requestContext']['path'] == path
    assert legacy['requestContext']['domainName'] == DOMAIN
