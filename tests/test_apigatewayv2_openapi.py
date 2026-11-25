import copy
import json

import pytest
import requests
from test_sns import client
from test_apigatewayv2 import error
from test_apigatewayv2_runtime import backend


def definition(target, title='Imported application'):
    return {'openapi':'3.0.1', 'info':{'title':title, 'version':'1.0'}, 'paths':{'/orders/{id}':{'get':{'operationId':'readOrder', 'responses':{'200':{'description':'OK'}}, 'x-amazon-apigateway-integration':{'type':'http_proxy', 'httpMethod':'ANY', 'uri':target + '/orders/{id}', 'payloadFormatVersion':'1.0'}}}}}


def test_import_reimport_atomic_replacement_and_manual_snapshot(emulator, backend):
    process, endpoint, _ = emulator(); api = client(endpoint, 'apigatewayv2')
    doc = definition(backend + '/first')
    created = api.import_api(Body=json.dumps(doc))
    aid, url = created['ApiId'], created['ApiEndpoint']
    api.create_stage(ApiId=aid, StageName='$default', AutoDeploy=True)
    old = api.get_stage(ApiId=aid, StageName='$default')['DeploymentId']
    api.create_stage(ApiId=aid, StageName='manual', DeploymentId=old)
    api.update_api(ApiId=aid, CorsConfiguration={'AllowOrigins':['https://app.example'], 'AllowMethods':['GET']})
    arn = f'arn:aws:apigateway:us-east-1::/apis/{aid}'
    api.tag_resource(ResourceArn=arn, Tags={'environment':'local'})
    assert requests.get(url + '/orders/12', timeout=5).json()['path'] == '/first/orders/12'
    replacement = definition(backend + '/second', title='Updated application')
    replacement['paths']['/replacement/{id}'] = replacement['paths'].pop('/orders/{id}')
    before = len(api.get_deployments(ApiId=aid)['Items'])
    api.reimport_api(ApiId=aid, Body=json.dumps(replacement))
    assert len(api.get_deployments(ApiId=aid)['Items']) == before + 1
    assert api.get_api(ApiId=aid)['Tags'] == {'environment':'local'}
    assert api.get_api(ApiId=aid)['CorsConfiguration']['AllowOrigins'] == ['https://app.example']
    assert requests.get(url + '/orders/12', timeout=5).status_code == 404
    assert requests.get(url + '/replacement/12', timeout=5).json()['path'] == '/second/orders/12'
    assert requests.get(url + '/manual/orders/12', timeout=5).json()['path'] == '/first/orders/12'
    route_ids = [route['RouteId'] for route in api.get_routes(ApiId=aid)['Items']]
    current = api.get_stage(ApiId=aid, StageName='$default')['DeploymentId']
    broken = copy.deepcopy(replacement)
    broken['info']['title'] = 'must rollback'
    broken['paths']['/zbad'] = {'post':{'x-amazon-apigateway-integration':{'type':'http_proxy', 'uri':'ftp://invalid'}}}
    error('BadRequestException', api.reimport_api, ApiId=aid, Body=json.dumps(broken))
    assert api.get_api(ApiId=aid)['Name'] == 'Updated application'
    assert [route['RouteId'] for route in api.get_routes(ApiId=aid)['Items']] == route_ids
    assert api.get_stage(ApiId=aid, StageName='$default')['DeploymentId'] == current
    broken = copy.deepcopy(replacement)
    broken['paths']['/replacement/{id}']['get']['security'] = [{'jwt':['orders.read']}]
    error('BadRequestException', api.reimport_api, ApiId=aid, Body=json.dumps(broken))
    process.kill(); process.wait(timeout=10); emulator()
    assert requests.get(url + '/replacement/13', timeout=5).json()['path'] == '/second/orders/13'
    assert requests.get(url + '/manual/orders/13', timeout=5).json()['path'] == '/first/orders/13'
    replacement['paths'] = {}
    api.reimport_api(ApiId=aid, Body=json.dumps(replacement))
    assert requests.get(url + '/replacement/13', timeout=5).status_code == 404
    assert requests.get(url + '/manual/orders/13', timeout=5).status_code == 201


@pytest.mark.parametrize('mode,path', [('ignore','/orders/7'), ('prepend','/dev/v1/orders/7'), ('split','/v1/orders/7')])
def test_yaml_import_references_and_basepath_modes(emulator, backend, mode, path):
    _, endpoint, _ = emulator(); api = client(endpoint, 'apigatewayv2')
    doc = f'''openapi: 3.0.1
info:
  title: YAML API
  version: '1.0'
servers:
  - url: https://example.test/{{stage}}/v1
    variables:
      stage:
        default: dev
paths:
  /orders/{{id}}:
    get:
      responses:
        '200':
          description: OK
      x-amazon-apigateway-integration:
        $ref: '#/components/x-amazon-apigateway-integrations/backend'
components:
  x-amazon-apigateway-integrations:
    backend:
      type: http_proxy
      httpMethod: GET
      uri: '{backend}/orders/{{id}}'
      payloadFormatVersion: '1.0'
'''
    doc += """  pathItems:
    reused:
      get:
        x-amazon-apigateway-integration:
          $ref: '#/components/x-amazon-apigateway-integrations/backend'
"""
    doc = doc.replace('paths:\n', "paths:\n  /other/{id}:\n    $ref: '#/components/pathItems/reused'\n")
    created = api.import_api(Body=doc, Basepath=mode)
    assert len(api.get_routes(ApiId=created['ApiId'])['Items']) == 2
    assert len(api.get_integrations(ApiId=created['ApiId'])['Items']) == 1
    api.create_stage(ApiId=created['ApiId'], StageName='$default', AutoDeploy=True)
    assert requests.get(created['ApiEndpoint'] + path, timeout=5).json()['path'] == '/orders/7'


def test_import_warnings_default_route_and_failed_import_leave_no_resources(emulator, backend):
    _, endpoint, _ = emulator(); api = client(endpoint, 'apigatewayv2')
    doc = definition(backend)
    doc['paths']['/orders/{id}']['trace'] = {'responses':{'200':{'description':'ignored'}}}
    error('BadRequestException', api.import_api, Body=json.dumps(doc), FailOnWarnings=True)
    assert api.get_apis()['Items'] == []
    imported = api.import_api(Body=json.dumps(doc), FailOnWarnings=False)
    assert 'trace' in imported['Warnings'][0]
    api.delete_api(ApiId=imported['ApiId'])
    for bad in ['not an OpenAPI document', json.dumps({'openapi':'3.0.1','info':{'title':'invalid'},'paths':[]}), '{broken-json']:
        error('BadRequestException', api.import_api, Body=bad)
    cyclic = definition(backend)
    cyclic['paths']['/orders/{id}']['get']['x-amazon-apigateway-integration'] = {'$ref':'#/paths/~1orders~1{id}/get/x-amazon-apigateway-integration'}
    error('BadRequestException', api.import_api, Body=json.dumps(cyclic))
    assert api.get_apis()['Items'] == []
    default = definition(backend)
    operation = default['paths']['/orders/{id}'].pop('get')
    operation['isDefaultRoute'] = True
    operation['x-amazon-apigateway-integration']['uri'] = backend + '/default'
    default['paths'] = {'/$default':{'x-amazon-apigateway-any-method':operation}}
    imported = api.import_api(Body=json.dumps(default))
    api.create_stage(ApiId=imported['ApiId'], StageName='$default', AutoDeploy=True)
    assert requests.get(imported['ApiEndpoint'] + '/any/route', timeout=5).json()['path'] == '/default'


def test_imported_lambda_integration_reaches_official_runtime(emulator):
    import os
    if os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1': pytest.skip('Requires official Lambda runtime and Docker')
    from test_lambda_runtime import create
    _, endpoint, _ = emulator(); api, functions = client(endpoint, 'apigatewayv2'), client(endpoint, 'lambda')
    function = create(functions, 'openapi-function', 'def handler(event,context):\n return {"event":event,"arn":context.invoked_function_arn}\n')
    doc = definition('http://placeholder')
    doc['paths']['/orders/{id}']['get']['x-amazon-apigateway-integration'] = {'type':'aws_proxy','httpMethod':'POST','uri':'arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/' + function['FunctionArn'] + '/invocations','payloadFormatVersion':'2.0'}
    created = api.import_api(Body=json.dumps(doc)); aid = created['ApiId']
    api.create_stage(ApiId=aid, StageName='$default', AutoDeploy=True)
    response = requests.get(created['ApiEndpoint'] + '/orders/imported', timeout=30)
    assert response.status_code == 200, response.text
    assert response.json()['event']['pathParameters'] == {'id':'imported'}
    assert response.json()['arn'] == function['FunctionArn']
