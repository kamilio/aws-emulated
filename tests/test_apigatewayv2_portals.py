from datetime import datetime

from test_apigateway import deploy, start
from test_apigateway_mock import setup
from test_apigatewayv2 import error
from test_sns import client


def portal_content(name='Developer portal'):
    return {'DisplayName': name, 'Description': 'Synthetic documentation', 'Theme': {
        'CustomColors': {key: '#112233' for key in (
            'AccentColor', 'BackgroundColor', 'ErrorValidationColor',
            'HeaderColor', 'NavigationColor', 'TextColor')}}}


def test_portal_product_publish_preview_tags_and_restart(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigatewayv2')
    product = api.create_portal_product(DisplayName='Catalog', Description='Original', Tags={'env': 'test'})
    pid = product['PortalProductId']
    assert product['PortalProductArn'] == f'arn:aws:apigateway:us-east-1:000000000000:/portalproducts/{pid}'
    assert isinstance(product['LastModified'], datetime)
    updated = api.update_portal_product(PortalProductId=pid, DisplayName='Catalog v2', Description='Updated')
    assert updated['DisplayName'] == 'Catalog v2' and updated['Description'] == 'Updated'
    created = api.create_portal(Authorization={'None': {}}, EndpointConfiguration={'None': {}},
                                PortalContent=portal_content(), IncludedPortalProductArns=[product['PortalProductArn']],
                                Tags={'env': 'test'})
    portal = created['PortalId']
    assert created['PortalArn'] == f'arn:aws:apigateway:us-east-1:000000000000:/portals/{portal}'
    assert created['EndpointConfiguration']['PortalDefaultDomainName']
    assert created['EndpointConfiguration']['PortalDomainHostedZoneId']
    assert created['PortalContent'] == portal_content()
    for arn in [created['PortalArn'], product['PortalProductArn']]:
        api.tag_resource(ResourceArn=arn, Tags={'owner': 'sdk', 'env': 'updated'})
        api.untag_resource(ResourceArn=arn, TagKeys=['env'])
        assert api.get_tags(ResourceArn=arn)['Tags'] == {'owner': 'sdk'}
    assert api.get_portal_product(PortalProductId=pid)['Tags'] == {'owner': 'sdk'}
    assert api.get_portal(PortalId=portal)['Tags'] == {'owner': 'sdk'}
    api.update_portal(PortalId=portal, PortalContent=portal_content('Updated portal'))
    api.preview_portal(PortalId=portal)
    preview = api.get_portal(PortalId=portal)['Preview']
    assert preview['PreviewStatus'] == 'PREVIEW_READY' and preview['PreviewUrl']
    api.publish_portal(PortalId=portal, Description='Release one')
    published = api.get_portal(PortalId=portal)
    assert published['PublishStatus'] == 'PUBLISHED'
    assert published['LastPublishedDescription'] == 'Release one'
    assert isinstance(published['LastPublished'], datetime)
    error('ConflictException', api.delete_portal_product, PortalProductId=pid)
    process.kill()
    process.wait(timeout=10)
    start(emulator)
    restored = api.get_portal(PortalId=portal)
    assert restored['PublishStatus'] == 'PUBLISHED'
    assert restored['PortalContent'] == portal_content('Updated portal')
    assert restored['LastPublished'] == published['LastPublished']
    assert api.get_portal_product(PortalProductId=pid)['DisplayName'] == 'Catalog v2'
    api.disable_portal(PortalId=portal)
    assert api.get_portal(PortalId=portal)['PublishStatus'] == 'DISABLED'
    api.delete_portal(PortalId=portal)
    error('NotFoundException', api.get_portal, PortalId=portal)
    api.delete_portal_product(PortalProductId=pid)
    error('NotFoundException', api.get_portal_product, PortalProductId=pid)


def test_portal_lists_scope_and_validation(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigatewayv2')
    products = [api.create_portal_product(DisplayName=f'Product {i}') for i in range(3)]
    portals = [api.create_portal(Authorization={'None': {}}, EndpointConfiguration={'None': {}},
                                PortalContent=portal_content(f'Portal {i}')) for i in range(3)]
    for listing, objects, key in [(api.list_portal_products, products, 'PortalProductId'),
                                   (api.list_portals, portals, 'PortalId')]:
        first = listing(MaxResults='2')
        second = listing(MaxResults='2', NextToken=first['NextToken'])
        assert len(first['Items']) == 2 and len(second['Items']) == 1
        assert 'NextToken' not in second
        assert {item[key] for item in first['Items'] + second['Items']} == {item[key] for item in objects}
        for invalid in [{'NextToken': 'invalid'}, {'MaxResults': '0'}, {'MaxResults': 'abc'}]:
            error('BadRequestException', listing, **invalid)
    for other in [client(endpoint, 'apigatewayv2', account='111222333444'),
                  client(endpoint, 'apigatewayv2', region='eu-west-1')]:
        assert other.list_portals()['Items'] == []
        assert other.list_portal_products()['Items'] == []
        error('NotFoundException', other.get_portal, PortalId=portals[0]['PortalId'])
        error('NotFoundException', other.get_portal_product, PortalProductId=products[0]['PortalProductId'])
    error('BadRequestException', api.update_portal, PortalId=portals[0]['PortalId'], Authorization={})
    assert api.get_portal(PortalId=portals[0]['PortalId'])['Authorization'] == {'None': {}}
    for operation in [api.preview_portal, api.publish_portal, api.disable_portal, api.delete_portal]:
        error('NotFoundException', operation, PortalId='missing')


def test_product_pages_lifecycle_pagination_scope_and_restart(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigatewayv2')
    rest = client(endpoint, 'apigateway')
    aid, _ = setup(rest, verb='GET')
    deploy(rest, aid)
    pid = api.create_portal_product(DisplayName='Documentation')['PortalProductId']
    other_pid = api.create_portal_product(DisplayName='Other')['PortalProductId']
    pages = [api.create_product_page(PortalProductId=pid, DisplayContent={'Title': f'Page {i}', 'Body': f'Body {i}'})
             for i in range(3)]
    page = pages[0]
    page_id = page['ProductPageId']
    fields = {'PortalProductId': pid, 'ProductPageId': page_id}
    changed = api.update_product_page(**fields, DisplayContent={'Title': 'New title', 'Body': 'New body'})
    assert changed['ProductPageArn'] == page['ProductPageArn']
    assert api.get_product_page(**fields)['DisplayContent'] == {'Title': 'New title', 'Body': 'New body'}
    identifier = {'IdentifierParts': {'RestApiId': aid, 'Stage': 'prod', 'Method': 'GET', 'Path': '/'}}
    endpoint_page = api.create_product_rest_endpoint_page(PortalProductId=pid, RestEndpointIdentifier=identifier,
        DisplayContent={'Overrides': {'Body': 'Endpoint docs', 'OperationName': 'GetRoot', 'Endpoint': 'GET /'}},
        TryItState='DISABLED')
    endpoint_id = endpoint_page['ProductRestEndpointPageId']
    endpoint_fields = {'PortalProductId': pid, 'ProductRestEndpointPageId': endpoint_id}
    assert endpoint_page['RestEndpointIdentifier'] == identifier
    assert endpoint_page['Status'] == 'AVAILABLE'
    assert endpoint_page['DisplayContent']['Body'] == 'Endpoint docs'
    changed = api.update_product_rest_endpoint_page(**endpoint_fields, TryItState='ENABLED',
        DisplayContent={'Overrides': {'Body': 'Updated docs', 'OperationName': 'ReadRoot', 'Endpoint': 'GET /'}})
    assert changed['TryItState'] == 'ENABLED'
    assert changed['ProductRestEndpointPageArn'] == endpoint_page['ProductRestEndpointPageArn']
    assert api.get_product_rest_endpoint_page(**endpoint_fields)['DisplayContent']['Body'] == 'Updated docs'
    assert api.list_product_rest_endpoint_pages(PortalProductId=pid)['Items'][0]['OperationName'] == 'ReadRoot'
    raw = api.get_product_rest_endpoint_page(**endpoint_fields, IncludeRawDisplayContent='true')
    assert isinstance(raw['RawDisplayContent'], str) and raw['RawDisplayContent']
    assert 'RawDisplayContent' not in api.get_product_rest_endpoint_page(**endpoint_fields)
    missing = api.create_product_rest_endpoint_page(PortalProductId=pid,
        RestEndpointIdentifier={'IdentifierParts': {'RestApiId': 'missing', 'Stage': 'prod', 'Method': 'GET', 'Path': '/'}})
    assert missing['Status'] == 'FAILED' and missing['StatusException']['Message']
    first_endpoints = api.list_product_rest_endpoint_pages(PortalProductId=pid, MaxResults='1')
    next_endpoints = api.list_product_rest_endpoint_pages(PortalProductId=pid, MaxResults='1',
                                                        NextToken=first_endpoints['NextToken'])
    assert {p['ProductRestEndpointPageId'] for p in first_endpoints['Items'] + next_endpoints['Items']} == {
        endpoint_id, missing['ProductRestEndpointPageId']}
    assert 'NextToken' not in next_endpoints
    order = {'OverviewPageArn': page['ProductPageArn'], 'ProductPageArns': [p['ProductPageArn'] for p in pages],
             'Contents': [{'SectionName': 'API', 'ProductRestEndpointPageArns': [endpoint_page['ProductRestEndpointPageArn']]}]}
    assert api.update_portal_product(PortalProductId=pid, DisplayOrder=order)['DisplayOrder'] == order
    first = api.list_product_pages(PortalProductId=pid, MaxResults='2')
    second = api.list_product_pages(PortalProductId=pid, MaxResults='2', NextToken=first['NextToken'])
    assert len(first['Items']) == 2 and len(second['Items']) == 1 and 'NextToken' not in second
    assert {p['ProductPageId'] for p in first['Items'] + second['Items']} == {p['ProductPageId'] for p in pages}
    assert {p['PageTitle'] for p in first['Items'] + second['Items']} == {'New title', 'Page 1', 'Page 2'}
    for operation, params in [(api.get_product_page, {'ProductPageId': page_id}),
                              (api.get_product_rest_endpoint_page, {'ProductRestEndpointPageId': endpoint_id})]:
        error('NotFoundException', operation, PortalProductId=other_pid, **params)
    for listing in [api.list_product_pages, api.list_product_rest_endpoint_pages]:
        error('BadRequestException', listing, PortalProductId=pid, NextToken='invalid')
    error('BadRequestException', api.update_product_rest_endpoint_page, **endpoint_fields, TryItState='INVALID')
    assert api.get_product_rest_endpoint_page(**endpoint_fields)['TryItState'] == 'ENABLED'
    for other in [client(endpoint, 'apigatewayv2', account='111222333444'),
                  client(endpoint, 'apigatewayv2', region='eu-west-1')]:
        error('NotFoundException', other.get_product_page, **fields)
        error('NotFoundException', other.get_product_rest_endpoint_page, **endpoint_fields)
    process.kill()
    process.wait(timeout=10)
    start(emulator)
    assert api.get_product_page(**fields)['DisplayContent']['Title'] == 'New title'
    assert api.get_product_rest_endpoint_page(**endpoint_fields)['DisplayContent']['Body'] == 'Updated docs'
    assert api.get_portal_product(PortalProductId=pid)['DisplayOrder'] == order
    reset = api.update_product_rest_endpoint_page(**endpoint_fields, DisplayContent={'None': {}})
    assert reset['DisplayContent'].get('Body') != 'Updated docs'
    api.delete_product_page(**fields)
    api.delete_product_rest_endpoint_page(**endpoint_fields)
    updated_order = api.get_portal_product(PortalProductId=pid)['DisplayOrder']
    assert 'OverviewPageArn' not in updated_order
    assert updated_order['ProductPageArns'] == [p['ProductPageArn'] for p in pages[1:]]
    assert updated_order['Contents'][0]['ProductRestEndpointPageArns'] == []
    error('NotFoundException', api.get_product_page, **fields)
    error('NotFoundException', api.get_product_rest_endpoint_page, **endpoint_fields)
    api.delete_portal_product(PortalProductId=pid)
    error('NotFoundException', api.get_product_page, PortalProductId=pid, ProductPageId=pages[1]['ProductPageId'])


def test_endpoint_page_refresh_uses_deployed_stage(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigatewayv2')
    rest = client(endpoint, 'apigateway')
    aid, rid = setup(rest, verb='GET')
    product = api.create_portal_product(DisplayName='Operations')['PortalProductId']
    identifier = {'IdentifierParts': {'RestApiId': aid, 'Stage': 'prod', 'Method': 'GET', 'Path': '/'}}
    page = api.create_product_rest_endpoint_page(PortalProductId=product, RestEndpointIdentifier=identifier)
    assert page['Status'] == 'FAILED'
    fields = {'PortalProductId': product, 'ProductRestEndpointPageId': page['ProductRestEndpointPageId']}
    error('ConflictException', api.create_product_rest_endpoint_page,
          PortalProductId=product, RestEndpointIdentifier=identifier)
    deploy(rest, aid)
    rest.delete_method(restApiId=aid, resourceId=rid, httpMethod='GET')
    refreshed = api.update_product_rest_endpoint_page(**fields, TryItState='DISABLED')
    assert refreshed['Status'] == 'AVAILABLE' and 'StatusException' not in refreshed
    assert refreshed['DisplayContent']['Endpoint'].endswith('/prod/')
    rest.delete_stage(restApiId=aid, stageName='prod')
    failed = api.update_product_rest_endpoint_page(**fields, TryItState='ENABLED')
    assert failed['Status'] == 'FAILED' and failed['StatusException']['Message']


def test_foreign_page_and_product_references_rollback(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigatewayv2')
    product = api.create_portal_product(DisplayName='First')
    other = api.create_portal_product(DisplayName='Second')
    page = api.create_product_page(PortalProductId=other['PortalProductId'],
                                   DisplayContent={'Title': 'Introduction', 'Body': 'Hello'})
    error('BadRequestException', api.update_portal_product, PortalProductId=product['PortalProductId'],
          DisplayName='Invalid', DisplayOrder={'ProductPageArns': [page['ProductPageArn']]})
    assert api.get_portal_product(PortalProductId=product['PortalProductId'])['DisplayName'] == 'First'
    foreign = product['PortalProductArn'].replace('000000000000', '111122223333')
    error('BadRequestException', api.create_portal, Authorization={'None': {}},
          EndpointConfiguration={'None': {}}, IncludedPortalProductArns=[foreign], PortalContent=portal_content())
    assert api.list_portals()['Items'] == []
    error('NotFoundException', api.get_portal_product, PortalProductId=product['PortalProductId'],
          ResourceOwnerAccountId='111122223333')
