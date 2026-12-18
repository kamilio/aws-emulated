import sqlite3

import requests

from test_apigateway import deploy, setup as proxy_setup, start
from test_apigateway_mock import setup
from test_apigatewayv2 import error
from test_apigatewayv2_domains import CONFIG, DOMAIN
from test_apigatewayv2_runtime import backend
from test_sns import client


def action(aid, strip=False, stage='prod'):
    return [{'InvokeApi': {'ApiId': aid, 'Stage': stage, 'StripBasePath': strip}}]


def invoke(endpoint, path='/', **headers):
    return requests.get(endpoint + path, headers={'Host': DOMAIN, **headers}, timeout=5)


def test_routing_rule_lifecycle_pagination_restart(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigatewayv2')
    rest = client(endpoint, 'apigateway')
    aid, _ = setup(rest, response_template='{"stage":"$context.stage"}')
    deploy(rest, aid)
    deploy(rest, aid, stage='canary')
    api.create_domain_name(DomainName=DOMAIN, DomainNameConfigurations=CONFIG,
                           RoutingMode='ROUTING_RULE_ONLY')
    rules = [api.create_routing_rule(DomainName=DOMAIN, Actions=action(aid),
                                    Conditions=[], Priority=p) for p in [300, 100, 200]]
    created = rules[0]
    rid = created['RoutingRuleId']
    assert created['ResponseMetadata']['HTTPStatusCode'] == 201
    assert created['RoutingRuleArn'].endswith('/routingrules/' + rid)
    assert created['Actions'] == action(aid)
    assert created['Conditions'] == []
    assert api.get_routing_rule(DomainName=DOMAIN, RoutingRuleId=rid)['Priority'] == 300
    first = api.list_routing_rules(DomainName=DOMAIN, MaxResults=2)
    assert [r['Priority'] for r in first['RoutingRules']] == [100, 200]
    second = api.list_routing_rules(DomainName=DOMAIN, MaxResults=2, NextToken=first['NextToken'])
    assert [r['RoutingRuleId'] for r in second['RoutingRules']] == [rid]
    assert 'NextToken' not in second
    changed = api.put_routing_rule(DomainName=DOMAIN, RoutingRuleId=rid, Priority=50,
                                   Actions=action(aid, stage='canary'), Conditions=[])
    assert changed['RoutingRuleId'] == rid
    assert changed['RoutingRuleArn'] == created['RoutingRuleArn']
    assert invoke(endpoint).json() == {'stage': 'canary'}
    process.kill()
    process.wait(timeout=10)
    start(emulator)
    assert api.get_routing_rule(DomainName=DOMAIN, RoutingRuleId=rid)['Priority'] == 50
    assert invoke(endpoint).json() == {'stage': 'canary'}
    assert api.delete_routing_rule(DomainName=DOMAIN, RoutingRuleId=rid)['ResponseMetadata']['HTTPStatusCode'] == 204
    error('NotFoundException', api.get_routing_rule, DomainName=DOMAIN, RoutingRuleId=rid)
    assert invoke(endpoint).json() == {'stage': 'prod'}
    api.delete_domain_name(DomainName=DOMAIN)
    api.create_domain_name(DomainName=DOMAIN, DomainNameConfigurations=CONFIG,
                           RoutingMode='ROUTING_RULE_ONLY')
    assert api.list_routing_rules(DomainName=DOMAIN)['RoutingRules'] == []
    assert invoke(endpoint).status_code == 403


def test_routing_rule_headers_paths_priority_and_strip(emulator, backend):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigatewayv2')
    rest = client(endpoint, 'apigateway')
    fallback, _ = setup(rest, response_template='{"route":"fallback"}')
    deploy(rest, fallback)
    aid, _, _ = proxy_setup(rest, backend + '/{proxy}')
    deploy(rest, aid)
    api.create_domain_name(DomainName=DOMAIN, DomainNameConfigurations=CONFIG,
                           RoutingMode='ROUTING_RULE_ONLY')
    api.create_routing_rule(DomainName=DOMAIN, Actions=action(fallback), Conditions=[], Priority=100)
    conditions = [
        {'MatchHeaders': {'AnyOf': [{'Header': 'X-Version', 'ValueGlob': 'beta*'}]}},
        {'MatchBasePaths': {'AnyOf': ['shop']}},
    ]
    rule = api.create_routing_rule(DomainName=DOMAIN, Actions=action(aid, strip=True),
                                   Conditions=conditions, Priority=10)
    assert invoke(endpoint, '/shop/items?q=x&q=y', **{'x-version': 'beta2'}).json()['path'] == '/items?q=x&q=y'
    # Header names ignore case; glob values and base paths retain case.
    for path, headers in [('/', {'X-Version': 'beta2'}), ('/', {'X-Version': 'Beta2'})]:
        assert invoke(endpoint, path, **headers).json() == {'route': 'fallback'}
    for path, headers in [('/shop/items', {}), ('/shop/items', {'X-Version': 'Beta2'}),
                          ('/Shop/items', {'X-Version': 'beta2'}),
                          ('/shopping/items', {'X-Version': 'beta2'})]:
        assert invoke(endpoint, path, **headers).status_code == 403
    api.put_routing_rule(DomainName=DOMAIN, RoutingRuleId=rule['RoutingRuleId'],
                         Actions=action(aid), Conditions=conditions, Priority=10)
    assert invoke(endpoint, '/shop/items', **{'X-Version': 'beta2'}).json()['path'] == '/shop/items'
    conditions[0]['MatchHeaders']['AnyOf'][0]['ValueGlob'] = '*preview'
    api.put_routing_rule(DomainName=DOMAIN, RoutingRuleId=rule['RoutingRuleId'],
                         Actions=action(aid, strip=True), Conditions=conditions, Priority=10)
    assert invoke(endpoint, '/shop/items', **{'X-Version': 'next-preview'}).json()['path'] == '/items'
    conditions[0]['MatchHeaders']['AnyOf'][0]['ValueGlob'] = 'beta*'
    # A selected rule's missing resource does not retry the catch-all rule.
    api.put_routing_rule(DomainName=DOMAIN, RoutingRuleId=rule['RoutingRuleId'],
                         Actions=action(aid, strip=True), Conditions=conditions, Priority=10)
    assert invoke(endpoint, '/shop', **{'X-Version': 'beta2'}).status_code == 403


def test_routing_rule_validation_scope_and_failed_update(emulator):
    _, endpoint, database = start(emulator)
    api = client(endpoint, 'apigatewayv2')
    rest = client(endpoint, 'apigateway')
    aid, _ = setup(rest)
    deploy(rest, aid)
    api.create_domain_name(DomainName=DOMAIN, DomainNameConfigurations=CONFIG,
                           RoutingMode='ROUTING_RULE_ONLY')
    fields = dict(DomainName=DOMAIN, Actions=action(aid), Conditions=[], Priority=10)
    rule = api.create_routing_rule(**fields)
    rid = rule['RoutingRuleId']
    error('ConflictException', api.create_routing_rule, **fields)
    api.create_routing_rule(**{**fields, 'Priority': 20})
    error('ConflictException', api.put_routing_rule, RoutingRuleId=rid, **{**fields, 'Priority': 20})
    error('BadRequestException', api.put_routing_rule, RoutingRuleId=rid,
          **{**fields, 'Actions': action(aid, stage='missing')})
    error('BadRequestException', api.put_routing_rule, RoutingRuleId=rid,
          **{**fields, 'Actions': []})
    assert api.get_routing_rule(DomainName=DOMAIN, RoutingRuleId=rid)['Actions'] == action(aid)
    assert api.get_routing_rule(DomainName=DOMAIN, RoutingRuleId=rid)['Priority'] == 10
    for scoped in [client(endpoint, 'apigatewayv2', account='111222333444'),
                   client(endpoint, 'apigatewayv2', region='eu-west-1')]:
        error('NotFoundException', scoped.get_routing_rule, DomainName=DOMAIN, RoutingRuleId=rid)
        error('NotFoundException', scoped.list_routing_rules, DomainName=DOMAIN)
    for query in [dict(MaxResults=101), dict(NextToken='invalid')]:
        error('BadRequestException', api.list_routing_rules, DomainName=DOMAIN, **query)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_rule BEFORE UPDATE ON apigateway_routing_rules BEGIN SELECT RAISE(FAIL,'rule write failed'); END")
    try:
        error('InternalError', api.put_routing_rule, RoutingRuleId=rid, **{**fields, 'Priority': 5})
    finally:
        with sqlite3.connect(database) as db:
            db.execute('DROP TRIGGER reject_rule')
    assert api.get_routing_rule(DomainName=DOMAIN, RoutingRuleId=rid)['Priority'] == 10
    assert invoke(endpoint).json() == {'ok': True}


def test_domain_routing_modes(emulator, backend):
    from test_apigatewayv2_domain_runtime import mapping

    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigatewayv2')
    rest = client(endpoint, 'apigateway')
    aid, _ = setup(rest, response_template='{"via":"rule"}')
    deploy(rest, aid)
    api.create_domain_name(DomainName=DOMAIN, DomainNameConfigurations=CONFIG)
    mapping(api, backend, '', 'mapped')
    api.update_domain_name(DomainName=DOMAIN, RoutingMode='ROUTING_RULE_THEN_API_MAPPING')
    api.create_routing_rule(DomainName=DOMAIN, Actions=action(aid, strip=True),
                            Conditions=[{'MatchBasePaths': {'AnyOf': ['orders']}}], Priority=1)
    assert invoke(endpoint, '/orders').json() == {'via': 'rule'}
    assert invoke(endpoint, '/other').json()['path'] == '/mapped/other'
    api.update_domain_name(DomainName=DOMAIN, RoutingMode='ROUTING_RULE_ONLY')
    assert invoke(endpoint, '/other').status_code == 403
    api.update_domain_name(DomainName=DOMAIN, RoutingMode='API_MAPPING_ONLY')
    assert invoke(endpoint, '/orders').json()['path'] == '/mapped/orders'


def test_domain_rule_quota_allows_replacement(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigatewayv2')
    rest = client(endpoint, 'apigateway')
    aid, _ = setup(rest)
    deploy(rest, aid)
    api.create_domain_name(DomainName=DOMAIN, DomainNameConfigurations=CONFIG,
                           RoutingMode='ROUTING_RULE_ONLY')
    fields = dict(DomainName=DOMAIN, Actions=action(aid), Conditions=[])
    for priority in range(1, 51):
        rule = api.create_routing_rule(**fields, Priority=priority)
    error('TooManyRequestsException', api.create_routing_rule, **fields, Priority=51)
    rid = rule['RoutingRuleId']
    api.put_routing_rule(**fields, RoutingRuleId=rid, Priority=51)
    api.delete_routing_rule(DomainName=DOMAIN, RoutingRuleId=rid)
    assert api.create_routing_rule(**fields, Priority=50)['Priority'] == 50


def test_rest_and_http_share_domain_keys_and_route_by_longest_mapping(emulator, backend):
    from test_apigatewayv2_domain_runtime import mapping

    process, endpoint, _ = start(emulator)
    rest = client(endpoint, 'apigateway')
    http = client(endpoint, 'apigatewayv2')
    rest.create_domain_name(domainName=DOMAIN, endpointConfiguration={'types': ['REGIONAL']},
                            regionalCertificateArn=CONFIG[0]['CertificateArn'])
    shared = http.get_domain_name(DomainName=DOMAIN)
    arn = shared['DomainNameArn']
    rest.tag_resource(resourceArn=arn, tags={'owner': 'test'})
    assert http.get_tags(ResourceArn=arn)['Tags'] == {'owner': 'test'}
    rest.untag_resource(resourceArn=arn, tagKeys=['owner'])
    assert rest.get_tags(resourceArn=arn)['tags'] == {}
    assert shared['RoutingMode'] == 'API_MAPPING_ONLY'
    assert shared['DomainNameConfigurations'][0]['CertificateArn'] == CONFIG[0]['CertificateArn']
    aid, _ = setup(rest, response_template='{"stage":"$context.stage"}')
    deploy(rest, aid)
    deploy(rest, aid, stage='beta')
    rest.create_base_path_mapping(domainName=DOMAIN, basePath='shop', restApiId=aid, stage='prod')
    base, = http.get_api_mappings(DomainName=DOMAIN)['Items']
    assert base['ApiId'] == aid and base['ApiMappingKey'] == 'shop'
    created, _ = mapping(http, backend, 'shop/items', 'http')
    mapping(http, backend, 'catalog', 'catalog')
    error('ConflictException', rest.create_base_path_mapping, domainName=DOMAIN, basePath='catalog',
          restApiId=aid, stage='prod')
    error('ConflictException', http.create_api_mapping, DomainName=DOMAIN, ApiMappingKey='shop',
          ApiId=created['ApiId'], Stage='$default')
    deep = http.create_api_mapping(DomainName=DOMAIN, ApiId=aid, Stage='beta',
                                   ApiMappingKey='shop/items/special')
    for restart in [False, True]:
        if restart:
            process.kill()
            process.wait(timeout=10)
            start(emulator)
        assert invoke(endpoint, '/shop').json() == {'stage': 'prod'}
        assert invoke(endpoint, '/shop/items/42').json()['path'] == '/http/42'
        assert invoke(endpoint, '/shop/items/special').json() == {'stage': 'beta'}
    http.update_api_mapping(DomainName=DOMAIN, ApiMappingId=base['ApiMappingId'], ApiId=aid, Stage='beta')
    assert rest.get_base_path_mapping(domainName=DOMAIN, basePath='shop')['stage'] == 'beta'
    http.delete_api_mapping(DomainName=DOMAIN, ApiMappingId=deep['ApiMappingId'])
    assert invoke(endpoint, '/shop/items/special').json()['path'] == '/http/special'
    rest.delete_stage(restApiId=aid, stageName='beta')
    assert {m['ApiMappingKey'] for m in http.get_api_mappings(DomainName=DOMAIN)['Items']} == {'shop/items', 'catalog'}
    rest.delete_domain_name(domainName=DOMAIN)
    error('NotFoundException', http.get_domain_name, DomainName=DOMAIN)


def test_shared_domain_survives_switching_gateway_modules(emulator, backend):
    import os
    import pytest
    from test_apigatewayv2_domain_runtime import mapping

    rest_binary = os.getenv('AWS_MOCK_APIGATEWAY_BINARY')
    http_binary = os.getenv('AWS_MOCK_APIGATEWAYV2_BINARY')
    if not rest_binary or not http_binary:
        pytest.skip('Requires standalone REST and HTTP gateway binaries')
    process, endpoint, _ = emulator(executable=rest_binary)
    rest = client(endpoint, 'apigateway')
    http = client(endpoint, 'apigatewayv2')
    rest.create_domain_name(domainName=DOMAIN, endpointConfiguration={'types': ['REGIONAL']},
                            regionalCertificateArn=CONFIG[0]['CertificateArn'])
    aid, _ = setup(rest)
    deploy(rest, aid)
    rest.create_base_path_mapping(domainName=DOMAIN, restApiId=aid, stage='prod')
    process.kill()
    process.wait(timeout=10)
    process, _, _ = emulator(executable=http_binary)
    assert http.get_api_mappings(DomainName=DOMAIN)['Items'][0]['ApiId'] == aid
    mapping(http, backend, 'orders', 'http')
    assert invoke(endpoint, '/orders/42').json()['path'] == '/http/42'
    process.kill()
    process.wait(timeout=10)
    process, _, _ = emulator(executable=rest_binary)
    assert invoke(endpoint).json() == {'ok': True}
    error('ConflictException', rest.create_base_path_mapping, domainName=DOMAIN,
          restApiId=aid, stage='prod', basePath='orders')
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert invoke(endpoint).json() == {'ok': True}
    assert invoke(endpoint, '/orders/42').json()['path'] == '/http/42'
