import copy
import json
import os
import sqlite3

import pytest
import requests
from test_apigateway import deploy, start
from test_apigatewayv2 import error
from test_apigatewayv2_runtime import backend
from test_sns import client


def definition(backend):
    return {
        'openapi': '3.0.1', 'info': {'title': 'imported', 'version': '1.0', 'description': 'from definition'},
        'paths': {'/{proxy+}': {'parameters': [{'$ref': '#/components/parameters/proxy'}], 'x-amazon-apigateway-any-method': {
            'operationId': 'proxy', 'responses': {'201': {'description': 'Created', 'headers': {'X-Response': {'schema': {'type': 'string'}}}}},
            'x-amazon-apigateway-integration': {'type': 'http_proxy', 'httpMethod': 'ANY', 'uri': backend + '/first/{proxy}',
                'requestParameters': {'integration.request.path.proxy': 'method.request.path.proxy'}},
        }}},
        'components': {'parameters': {'proxy': {'name': 'proxy', 'in': 'path', 'required': True, 'schema': {'type': 'string'}}}},
        'x-amazon-apigateway-binary-media-types': ['application/octet-stream'],
    }


def nodes(api, aid):
    return {v['path']: v for v in api.get_resources(restApiId=aid, limit=500)['items']}


def test_rest_import_merge_overwrite_snapshots_and_atomicity(emulator, backend):
    process, endpoint, database = start(emulator); api = client(endpoint, 'apigateway')
    document = definition(backend)
    created = api.import_rest_api(body=json.dumps(document), parameters={'endpointConfigurationTypes': 'REGIONAL'})
    aid = created['id']; root = created['rootResourceId']; original = nodes(api, aid)['/{proxy+}']['id']
    assert created['name'] == 'imported' and created['endpointConfiguration']['types'] == ['REGIONAL']
    assert created['version'] == '1.0' and created['binaryMediaTypes'] == ['application/octet-stream']
    did = deploy(api, aid); url = endpoint + f'/_aws/apigateway-rest/{aid}/prod'
    assert requests.post(url+'/orders/a%2Fb?x=1&x=2', timeout=5).json()['path'] == '/first/orders/a%2Fb?x=1&x=2'
    operation = document['paths']['/{proxy+}']['x-amazon-apigateway-any-method']
    document['paths']['/{proxy+}']['get'] = copy.deepcopy(operation)
    document['paths']['/{proxy+}'].pop('x-amazon-apigateway-any-method')
    document['paths']['/{proxy+}']['get']['x-amazon-apigateway-integration']['uri'] = backend + '/second/{proxy}'
    document['paths']['/extra'] = {'get': {'responses': {'200': {'description': 'ok'}}, 'x-amazon-apigateway-integration': {'type': 'http_proxy', 'httpMethod': 'GET', 'uri': backend+'/extra'}}}
    api.put_rest_api(restApiId=aid, body=json.dumps(document))  # AWS default is merge.
    assert set(nodes(api,aid)['/{proxy+}']['resourceMethods']) == {'GET','ANY'}
    assert requests.get(url+'/anything',timeout=5).json()['path'] == '/first/anything'
    api.put_rest_api(restApiId=aid, body=json.dumps(document), mode='overwrite')
    assert set(nodes(api,aid)['/{proxy+}']['resourceMethods']) == {'GET'}
    assert nodes(api,aid)['/{proxy+}']['id'] == original and nodes(api,aid)['/']['id'] == root
    api.put_rest_api(restApiId=aid, body=json.dumps(document), mode='overwrite')
    assert nodes(api,aid)['/{proxy+}']['id'] == original
    assert api.get_stage(restApiId=aid,stageName='prod')['deploymentId'] == did
    assert requests.post(url+'/anything',timeout=5).status_code == 201
    deploy(api,aid)
    assert requests.get(url+'/anything',timeout=5).json()['path'] == '/second/anything'
    assert requests.post(url+'/anything',timeout=5).status_code == 403
    before = nodes(api,aid); before_api = api.get_rest_api(restApiId=aid)
    changed = copy.deepcopy(document); changed['info']['title']='failed'; changed['paths'].pop('/extra')
    changed['paths']['/{proxy+}']['get']['responses'] = {'202': {'description':'new'}}
    changed['paths']['/{proxy+}']['get']['x-amazon-apigateway-integration']['type']='unsupported'
    error('BadRequestException',api.put_rest_api,restApiId=aid,body=json.dumps(changed),mode='overwrite',failOnWarnings=True)
    assert nodes(api,aid) == before and api.get_rest_api(restApiId=aid)['name'] == before_api['name']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_import BEFORE UPDATE ON rest_gateway_apis BEGIN SELECT RAISE(FAIL,'import failed'); END")
    changed['paths']['/{proxy+}']['get']['x-amazon-apigateway-integration']['type']='http_proxy'
    error('InternalError',api.put_rest_api,restApiId=aid,body=json.dumps(changed),mode='overwrite')
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_import')
    assert nodes(api,aid) == before
    api.put_rest_api(restApiId=aid,body=json.dumps(changed),mode='merge')
    assert '/extra' in nodes(api,aid)
    responses = api.get_method(restApiId=aid,resourceId=original,httpMethod='GET')['methodResponses']
    assert set(responses) == {'202'}  # A conflicting method is replaced, not recursively merged.
    api.put_rest_api(restApiId=aid,body=json.dumps(changed),mode='overwrite')
    assert '/extra' not in nodes(api,aid)
    assert requests.get(url+'/extra',timeout=5).json()['path'] == '/extra'
    process.kill();process.wait(timeout=10);start(emulator)
    assert requests.get(url+'/extra',timeout=5).json()['path'] == '/extra'
    assert '/extra' not in nodes(api,aid)
    api.delete_rest_api(restApiId=aid)


@pytest.mark.parametrize('mode,expected', [('ignore','/hello'),('prepend','/v1/service/hello'),('split','/service/hello')])
def test_rest_yaml_swagger_and_openapi_basepaths(emulator, backend, mode, expected):
    _,endpoint,_ = start(emulator); api = client(endpoint,'apigateway')
    for version in ['swagger: "2.0"\nbasePath: /v1/service', 'openapi: 3.0.3\nservers:\n  - url: https://ignored.example/ignored\n  - url: https://also-ignored.example\n    variables:\n      basePath:\n        default: /v1/service']:
        body = version + '''
info: {title: yaml, version: '1'}
paths:
  /hello:
    $ref: '#/x-paths/hello'
x-paths:
  hello:
    get:
      responses:
        201: {description: Created}
      x-amazon-apigateway-integration:
        type: http_proxy
        httpMethod: GET
        uri: ''' + backend + '/yaml\n'
        aid = api.import_rest_api(body=body,parameters={'basepath':mode})['id']
        assert expected in nodes(api,aid)
        deploy(api,aid)
        assert requests.get(endpoint+f'/_aws/apigateway-rest/{aid}/prod'+expected,timeout=5).json()['path']=='/yaml'
        api.delete_rest_api(restApiId=aid)


def test_rest_import_warnings_references_security_and_provider_patches(emulator,backend):
    _,endpoint,_ = start(emulator); api=client(endpoint,'apigateway')
    doc=definition(backend);doc['paths']['/unsupported']={'trace':{}}
    error('BadRequestException',api.import_rest_api,body=json.dumps(doc),failOnWarnings=True)
    assert api.get_rest_apis()['items']==[]
    imported=api.import_rest_api(body=json.dumps(doc));aid=imported['id']
    assert 'trace' in imported['warnings'][0]
    saved=nodes(api,aid)
    error('BadRequestException',api.put_rest_api,restApiId=aid,body=json.dumps(doc),failOnWarnings=True,mode='overwrite')
    assert nodes(api,aid)==saved
    for ref,code in [('#/paths/~1cycle','BadRequestException'),('#/missing','BadRequestException'),('https://invalid.example/api.json','NotImplemented')]:
        invalid=copy.deepcopy(doc);invalid['paths']['/cycle']={'$ref':ref}
        error(code,api.put_rest_api,restApiId=aid,body=json.dumps(invalid),mode='overwrite')
        assert nodes(api,aid)==saved
    secure=definition(backend);secure['security']=[{'iam':[]}]
    error('NotImplemented',api.import_rest_api,body=json.dumps(secure))
    secure['paths']['/{proxy+}']['x-amazon-apigateway-any-method']['security']=[]
    public=api.import_rest_api(body=json.dumps(secure))['id'];api.delete_rest_api(restApiId=public)
    secure['paths']['/{proxy+}']['x-amazon-apigateway-any-method']['x-amazon-apigateway-request-validator']='validate'
    error('BadRequestException',api.put_rest_api,restApiId=aid,body=json.dumps(secure),mode='overwrite')
    assert nodes(api,aid)==saved
    for other in [client(endpoint,'apigateway',region='eu-west-1'),client(endpoint,'apigateway',account='111111111111')]:
        error('NotFoundException',other.put_rest_api,restApiId=aid,body=json.dumps(doc))
    patched=api.update_rest_api(restApiId=aid,patchOperations=[
        {'op':'remove','path':'/binaryMediaTypes/application~1octet-stream'},
        {'op':'add','path':'/binaryMediaTypes/image~1png'},
        {'op':'replace','path':'/minimumCompressionSize'},
    ])
    assert patched['binaryMediaTypes']==['image/png'] and 'minimumCompressionSize' not in patched
    api.delete_rest_api(restApiId=aid)


@pytest.mark.parametrize('export_type,accepts', [('swagger','application/json'),('oas30','application/yaml')])
def test_rest_export_deployed_snapshot_roundtrip(emulator,backend,export_type,accepts):
    _,endpoint,_=start(emulator);api=client(endpoint,'apigateway');doc=definition(backend)
    aid=api.import_rest_api(body=json.dumps(doc))['id'];deploy(api,aid)
    changed=copy.deepcopy(doc);changed['info']['title']='unpublished';changed['paths']['/{proxy+}']['x-amazon-apigateway-any-method']['x-amazon-apigateway-integration']['uri']=backend+'/unpublished/{proxy}'
    api.put_rest_api(restApiId=aid,body=json.dumps(changed),mode='overwrite')
    result=api.get_export(restApiId=aid,stageName='prod',exportType=export_type,accepts=accepts,parameters={'extensions':'integrations'})
    assert result['contentType']==accepts and result['contentDisposition'].startswith('attachment;')
    raw=result['body'].read();restored=api.import_rest_api(body=raw,failOnWarnings=True)
    assert restored['name']=='imported' and restored['binaryMediaTypes']==['application/octet-stream']
    rid=nodes(api,restored['id'])['/{proxy+}']['id']
    method=api.get_method(restApiId=restored['id'],resourceId=rid,httpMethod='ANY')
    assert method['operationName']=='proxy' and set(method['methodResponses'])=={'201'}
    deploy(api,restored['id'])
    assert requests.post(endpoint+f'/_aws/apigateway-rest/{restored["id"]}/prod/orders',timeout=5).json()['path']=='/first/orders'
    without=api.get_export(restApiId=aid,stageName='prod',exportType='oas30',accepts='application/json')['body'].read()
    exported=json.loads(without)
    assert 'x-amazon-apigateway-integration' not in exported['paths']['/{proxy+}']['x-amazon-apigateway-any-method']
    error('NotFoundException',client(endpoint,'apigateway',region='eu-west-1').get_export,restApiId=aid,stageName='prod',exportType=export_type)
    error('NotFoundException',api.get_export,restApiId=aid,stageName='absent',exportType=export_type)
    for identifier in [aid,restored['id']]:api.delete_rest_api(restApiId=identifier)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA')!='1',reason='Requires native Lambda runtime')
def test_rest_imported_lambda_proxy_export_and_restart(emulator,name):
    from test_lambda_runtime import create
    process,endpoint,_=start(emulator);api=client(endpoint,'apigateway');functions=client(endpoint,'lambda')
    function=create(functions,name,source='import json\ndef handler(event,context):\n return {"statusCode":200,"body":json.dumps(event)}\n')
    document={
        'swagger':'2.0','info':{'title':'Lambda import','version':'1'},
        'paths':{'/hello':{'get':{'responses':{'200':{'description':'OK'}},'x-amazon-apigateway-integration':{
            'type':'aws_proxy','httpMethod':'POST','uri':f'arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/{function["FunctionArn"]}/invocations',
        }}}},
    }
    aid=api.import_rest_api(body=json.dumps(document),failOnWarnings=True)['id'];deploy(api,aid)
    url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/hello'
    response=requests.get(url+'?x=1&x=2',timeout=30);assert response.status_code==200,response.text
    event=response.json();assert event['resource']=='/hello' and event['httpMethod']=='GET' and event['multiValueQueryStringParameters']['x']==['1','2']
    exported=api.get_export(restApiId=aid,stageName='prod',exportType='oas30',parameters={'extensions':'integrations'})['body'].read()
    api.put_rest_api(restApiId=aid,body=exported,mode='overwrite',failOnWarnings=True);deploy(api,aid)
    process.kill();process.wait(timeout=10);start(emulator)
    assert requests.get(url,timeout=30).json()['resource']=='/hello'
    api.delete_rest_api(restApiId=aid);functions.delete_function(FunctionName=name)


@pytest.mark.parametrize('operation', ['get', 'x-amazon-apigateway-any-method'])
def test_import_security_warnings_persist_inherit_and_clear(emulator, operation):
    process, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    document = {'openapi': '3.0.1', 'info': {'title': 'warnings', 'version': '1'},
        'security': [{'key': []}],
        'components': {'securitySchemes': {'key': {'type': 'apiKey', 'in': 'header', 'name': 'x-api-key'}}},
        'paths': {'/item': {operation: {'security': 'invalid', 'responses': {'200': {'description': 'ok'}}}}}}
    error('BadRequestException', api.import_rest_api, body=json.dumps(document), failOnWarnings=True)
    assert api.get_rest_apis()['items'] == []
    imported = api.import_rest_api(body=json.dumps(document))
    aid = imported['id']
    before = nodes(api, aid)
    method = {'restApiId': aid, 'resourceId': before['/item']['id'], 'httpMethod': 'GET' if operation == 'get' else 'ANY'}
    assert api.get_method(**method)['apiKeyRequired'] is True
    assert 'security' in imported['warnings'][0]
    assert api.get_rest_api(restApiId=aid)['warnings'] == imported['warnings']
    process.kill(); process.wait(timeout=10); start(emulator)
    assert api.get_rest_api(restApiId=aid)['warnings'] == imported['warnings']
    document['info']['title'] = 'rejected'
    for mode in ['merge', 'overwrite']:
        error('BadRequestException', api.put_rest_api, restApiId=aid, body=json.dumps(document), mode=mode, failOnWarnings=True)
        assert api.get_rest_api(restApiId=aid)['name'] == 'warnings'
        assert nodes(api, aid) == before
    document['paths']['/item'][operation]['security'] = []
    api.put_rest_api(restApiId=aid, body=json.dumps(document), failOnWarnings=True)
    assert not api.get_rest_api(restApiId=aid).get('warnings')
    assert api.get_method(**method)['apiKeyRequired'] is False
    document['security'] = 'invalid'
    document['paths']['/item'][operation].pop('security')
    updated = api.put_rest_api(restApiId=aid, body=json.dumps(document))
    assert 'security' in updated['warnings'][0]
    assert api.get_method(**method)['apiKeyRequired'] is False
    assert api.get_rest_api(restApiId=aid)['warnings'] == updated['warnings']


@pytest.mark.parametrize('mode', ['merge', 'overwrite'])
def test_unknown_import_integration_warns_without_losing_method_responses(emulator, mode):
    process, endpoint, _ = start(emulator)
    api = client(endpoint, 'apigateway')
    operation = {'responses': {'200': {'description': 'ok'}},
        'x-amazon-apigateway-integration': {'type': 'mock', 'responses': {'default': {'statusCode': '200'}}}}
    document = {'openapi': '3.0.1', 'info': {'title': 'integration warnings', 'version': '1'},
        'paths': {'/item': {'get': operation}}}
    aid = api.import_rest_api(body=json.dumps(document), failOnWarnings=True)['id']
    before = nodes(api, aid)
    method = {'restApiId': aid, 'resourceId': before['/item']['id'], 'httpMethod': 'GET'}
    deploy(api, aid)
    url = endpoint + f'/execute-api/{aid}/prod/item'
    assert requests.get(url, timeout=5).status_code == 200
    for kind in ['custom_type', '', ' mock', 'mock ', 'http-proxy', 'moc\u212a']:
        operation['x-amazon-apigateway-integration']['type'] = kind
        error('BadRequestException', api.put_rest_api, restApiId=aid, body=json.dumps(document), mode=mode, failOnWarnings=True)
        assert nodes(api, aid) == before
    updated = api.put_rest_api(restApiId=aid, body=json.dumps(document), mode=mode)
    assert updated['warnings'] == ["Unknown integration type 'moc\u212a' for 'GET /item'. Ignoring."]
    current = api.get_method(**method)
    assert 'methodIntegration' not in current and set(current['methodResponses']) == {'200'}
    error('NotFoundException', api.get_integration, **method)
    process.kill(); process.wait(timeout=10); start(emulator)
    assert api.get_rest_api(restApiId=aid)['warnings'] == updated['warnings']
    assert requests.get(url, timeout=5).status_code == 200  # Published deployment is unchanged.
    operation['x-amazon-apigateway-integration']['type'] = 'MoCk'
    api.put_rest_api(restApiId=aid, body=json.dumps(document), mode=mode, failOnWarnings=True)
    assert api.get_integration(**method)['type'] == 'MOCK'
    assert not api.get_rest_api(restApiId=aid).get('warnings')
