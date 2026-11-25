import json
import re

import pytest
import requests
from test_sns import client
from test_apigatewayv2 import error, setup
from test_apigatewayv2_runtime import backend


def exported(api, aid, **kwargs):
    response = api.export_api(ApiId=aid, Specification='OAS30', OutputType='JSON', **kwargs)
    assert response['ResponseMetadata']['HTTPStatusCode'] == 200
    assert response['ResponseMetadata']['HTTPHeaders']['content-type'] == 'application/json'
    return json.loads(response['body'].read())


@pytest.mark.parametrize('output_type', ['JSON', 'YAML'])
def test_export_round_trip_shared_integration_default_routes_and_restart(emulator, backend, output_type):
    process, endpoint, _ = emulator(); api = client(endpoint, 'apigatewayv2')
    created, integration, route = setup(api, backend + '/shared')
    aid = created['ApiId']
    api.create_route(ApiId=aid, RouteKey='GET /exact', Target='integrations/' + integration['IntegrationId'], OperationName='exactRequest')
    fallback = api.create_integration(ApiId=aid, IntegrationType='HTTP_PROXY', IntegrationUri=backend + '/fallback')['IntegrationId']
    api.create_route(ApiId=aid, RouteKey='$default', Target='integrations/' + fallback)
    api.create_stage(ApiId=aid, StageName='$default', AutoDeploy=True)
    api.update_api(ApiId=aid, CorsConfiguration={'AllowOrigins':['https://export.example'],'AllowMethods':['GET']}, Description='Exported description')
    document = exported(api, aid)
    assert re.fullmatch(r'\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}UTC', document['info']['version'])
    assert document['info']['description'] == 'Exported description'
    assert document['tags'] == [{'name':'Environment','x-amazon-apigateway-tag-value':'development'}]
    assert document['paths']['/exact']['get']['operationId'] == 'exactRequest'
    assert document['paths']['$default']['x-amazon-apigateway-any-method']['isDefaultRoute'] is True
    shared = document['paths']['/exact']['get']['x-amazon-apigateway-integration']
    assert shared == document['paths']['/{proxy+}']['x-amazon-apigateway-any-method']['x-amazon-apigateway-integration']
    assert shared['$ref'].startswith('#/components/x-amazon-apigateway-integrations/')
    raw = api.export_api(ApiId=aid, Specification='OAS30', OutputType=output_type)['body'].read()
    clone = api.import_api(Body=raw.decode())
    assert len(api.get_integrations(ApiId=clone['ApiId'])['Items']) == 2
    api.create_stage(ApiId=clone['ApiId'], StageName='$default', AutoDeploy=True)
    for path, expected in [('/exact','/shared'),('/several/path/parts','/shared'),('','/fallback')]:
        response = requests.get(clone['ApiEndpoint'] + path, headers={'Origin':'https://export.example'}, timeout=5)
        assert response.json()['path'] == expected
        assert response.headers['Access-Control-Allow-Origin'] == 'https://export.example'
    process.kill(); process.wait(timeout=10); emulator()
    assert exported(api, aid) == document
    assert requests.get(clone['ApiEndpoint'] + '/exact', timeout=5).json()['path'] == '/shared'


def test_export_manual_stage_snapshot_undeployed_stage_and_extension_filter(emulator, backend):
    _, endpoint, _ = emulator(); api = client(endpoint, 'apigatewayv2')
    created, integration, route = setup(api, backend + '/old')
    aid = created['ApiId']
    deployment = api.create_deployment(ApiId=aid)['DeploymentId']
    api.create_stage(ApiId=aid, StageName='release', DeploymentId=deployment)
    api.create_stage(ApiId=aid, StageName='empty')
    api.update_integration(ApiId=aid, IntegrationId=integration['IntegrationId'], IntegrationUri=backend + '/new')
    api.update_route(ApiId=aid, RouteId=route['RouteId'], RouteKey='POST /new')
    latest = exported(api, aid)
    assert list(latest['paths']) == ['/new']
    assert latest['paths']['/new']['post']['x-amazon-apigateway-integration']['uri'] == backend + '/new'
    release = exported(api, aid, StageName='release')
    assert list(release['paths']) == ['/{proxy+}']
    assert release['paths']['/{proxy+}']['x-amazon-apigateway-any-method']['x-amazon-apigateway-integration']['uri'] == backend + '/old'
    server = release['servers'][0]
    assert server['url'].replace('{basePath}', server['variables']['basePath']['default']) == created['ApiEndpoint'] + '/release'
    assert exported(api, aid, StageName='empty')['paths'] == {}
    plain = exported(api, aid, IncludeExtensions=False)
    assert 'x-amazon-apigateway-importexport-version' not in plain
    assert 'tags' not in plain
    assert 'x-amazon-apigateway-integration' not in plain['paths']['/new']['post']
    error('NotFoundException', api.export_api, ApiId=aid, StageName='missing', Specification='OAS30', OutputType='JSON')
    for options in [{'Specification':'Swagger','OutputType':'JSON'}, {'Specification':'OAS30','OutputType':'XML'}, {'Specification':'OAS30','OutputType':'JSON','ExportVersion':'2.0'}]:
        error('BadRequestException', api.export_api, ApiId=aid, **options)
    for other in [client(endpoint,'apigatewayv2',account='111222333444'),client(endpoint,'apigatewayv2',region='eu-west-1')]:
        error('NotFoundException', other.export_api, ApiId=aid, Specification='OAS30', OutputType='JSON')
