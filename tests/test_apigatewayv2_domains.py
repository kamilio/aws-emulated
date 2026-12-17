import requests

from test_apigatewayv2 import error
from test_sns import client


DOMAIN = 'api.example.test'
CONFIG = [{'CertificateArn': 'arn:aws:acm:us-east-1:000000000000:certificate/synthetic',
           'EndpointType': 'REGIONAL', 'SecurityPolicy': 'TLS_1_2'}]


def target(api, name='http'):
    aid = api.create_api(Name=name, ProtocolType='HTTP')['ApiId']
    api.create_stage(ApiId=aid, StageName='$default', AutoDeploy=True)
    return aid


def test_domain_mapping_lifecycle_pagination_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    domain = api.create_domain_name(DomainName=DOMAIN, DomainNameConfigurations=CONFIG,
                                    Tags={'owner': 'fixture'})
    assert domain['ResponseMetadata']['HTTPStatusCode'] == 201
    assert domain['DomainNameConfigurations'] == CONFIG
    assert domain['ApiMappingSelectionExpression'] == '$request.basepath'
    arn = domain['DomainNameArn']
    api.tag_resource(ResourceArn=arn, Tags={'extra': 'value'})
    api.untag_resource(ResourceArn=arn, TagKeys=['owner'])
    assert api.get_tags(ResourceArn=arn)['Tags'] == {'extra': 'value'}
    updated = api.update_domain_name(DomainName=DOMAIN, RoutingMode='API_MAPPING_ONLY',
                                     DomainNameConfigurations=CONFIG)
    assert updated['Tags'] == {'extra': 'value'}
    aid = target(api)
    other = target(api, 'other')
    mapping = api.create_api_mapping(DomainName=DOMAIN, ApiId=aid, Stage='$default')
    mid = mapping['ApiMappingId']
    assert mapping['ResponseMetadata']['HTTPStatusCode'] == 201
    assert mapping['ApiMappingKey'] == ''
    changed = api.update_api_mapping(DomainName=DOMAIN, ApiMappingId=mid,
                                     ApiId=other, ApiMappingKey='v1/items')
    assert changed['ApiId'] == other and changed['Stage'] == '$default'
    assert api.get_api_mapping(DomainName=DOMAIN, ApiMappingId=mid)['ApiMappingKey'] == 'v1/items'
    for index in range(3):
        api.create_api_mapping(DomainName=DOMAIN, ApiId=aid, Stage='$default', ApiMappingKey=f'v{index}')
        api.create_domain_name(DomainName=f'other{index}.example.test', DomainNameConfigurations=CONFIG)
    first = api.get_api_mappings(DomainName=DOMAIN, MaxResults='2')
    second = api.get_api_mappings(DomainName=DOMAIN, NextToken=first['NextToken'], MaxResults='2')
    assert len({m['ApiMappingId'] for m in first['Items'] + second['Items']}) == 4
    assert 'NextToken' not in second
    domains = api.get_domain_names(MaxResults='2')
    assert len(domains['Items']) == 2
    assert len(api.get_domain_names(NextToken=domains['NextToken'])['Items']) == 2
    error('BadRequestException', api.get_api_mappings, DomainName='other0.example.test',
          NextToken=first['NextToken'])
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert api.get_domain_name(DomainName=DOMAIN)['Tags'] == {'extra': 'value'}
    assert api.get_api_mapping(DomainName=DOMAIN, ApiMappingId=mid)['ApiId'] == other
    assert len(api.get_api_mappings(DomainName=DOMAIN, NextToken=first['NextToken'])['Items']) == 2
    assert api.delete_api_mapping(DomainName=DOMAIN, ApiMappingId=mid)['ResponseMetadata']['HTTPStatusCode'] == 204
    error('NotFoundException', api.get_api_mapping, DomainName=DOMAIN, ApiMappingId=mid)
    api.delete_stage(ApiId=aid, StageName='$default')
    assert api.get_api_mappings(DomainName=DOMAIN)['Items'] == []
    api.create_stage(ApiId=aid, StageName='$default')
    api.create_api_mapping(DomainName=DOMAIN, ApiId=aid, Stage='$default')
    api.delete_api(ApiId=aid)
    assert api.get_api_mappings(DomainName=DOMAIN)['Items'] == []
    api.create_api_mapping(DomainName=DOMAIN, ApiId=other, Stage='$default')
    assert api.delete_domain_name(DomainName=DOMAIN)['ResponseMetadata']['HTTPStatusCode'] == 204
    error('NotFoundException', api.get_domain_name, DomainName=DOMAIN)
    api.create_domain_name(DomainName=DOMAIN, DomainNameConfigurations=CONFIG)
    assert api.get_api_mappings(DomainName=DOMAIN)['Items'] == []


def test_domains_mapping_validation_and_isolation(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint, 'apigatewayv2')
    aid = target(api)
    api.create_domain_name(DomainName=DOMAIN, DomainNameConfigurations=CONFIG)
    error('ConflictException', api.create_domain_name, DomainName=DOMAIN, DomainNameConfigurations=CONFIG)
    mid = api.create_api_mapping(DomainName=DOMAIN, ApiId=aid, Stage='$default')['ApiMappingId']
    api.create_api_mapping(DomainName=DOMAIN, ApiId=aid, Stage='$default', ApiMappingKey='taken')
    error('ConflictException', api.create_api_mapping, DomainName=DOMAIN, ApiId=aid, Stage='$default')
    error('ConflictException', api.update_api_mapping, DomainName=DOMAIN, ApiMappingId=mid,
          ApiId=aid, ApiMappingKey='taken')
    for fields in [dict(ApiId='missing', Stage='$default'), dict(ApiId=aid, Stage='missing')]:
        error('NotFoundException', api.update_api_mapping, DomainName=DOMAIN, ApiMappingId=mid, **fields)
    assert api.get_api_mapping(DomainName=DOMAIN, ApiMappingId=mid)['ApiMappingKey'] == ''
    for scoped in [client(endpoint, 'apigatewayv2', account='111222333444'),
                   client(endpoint, 'apigatewayv2', region='eu-west-1')]:
        assert scoped.get_domain_names()['Items'] == []
        for operation in [scoped.get_domain_name, scoped.delete_domain_name, scoped.update_domain_name,
                          scoped.get_api_mappings]:
            error('NotFoundException', operation, DomainName=DOMAIN)
        scoped.create_domain_name(DomainName=DOMAIN, DomainNameConfigurations=CONFIG)
        for operation in [scoped.get_api_mapping, scoped.delete_api_mapping]:
            error('NotFoundException', operation, DomainName=DOMAIN, ApiMappingId=mid)
        error('NotFoundException', scoped.create_api_mapping, DomainName=DOMAIN, ApiId=aid, Stage='$default')
        assert scoped.get_api_mappings(DomainName=DOMAIN)['Items'] == []
    for query in [dict(MaxResults='0'), dict(MaxResults='501'), dict(NextToken='bad')]:
        error('BadRequestException', api.get_domain_names, **query)
        error('BadRequestException', api.get_api_mappings, DomainName=DOMAIN, **query)
    for body in [{'apiMappingId': 'injected'}, {'apiMappingKey': 3}, {'stage': ''}]:
        response = requests.patch(f'{endpoint}/v2/domainnames/{DOMAIN}/apimappings/{mid}',
                                  json=body, timeout=5)
        assert response.status_code == 400
    error('BadRequestException', api.update_domain_name, DomainName=DOMAIN, DomainNameConfigurations=[])
    assert api.get_domain_name(DomainName=DOMAIN)['DomainNameConfigurations'] == CONFIG
