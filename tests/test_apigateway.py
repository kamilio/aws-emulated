import base64
import json
import os
import sqlite3

import pytest
import requests
from test_apigatewayv2 import error
from test_apigatewayv2_runtime import backend, send
from test_lambda_runtime import create
from test_sns import client


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_APIGATEWAY_COMBINED_BINARY') or os.environ.get('AWS_MOCK_APIGATEWAY_BINARY'))


def setup(api, target):
    created = api.create_rest_api(name='application', endpointConfiguration={'types': ['REGIONAL']}, tags={'Environment': 'development'})
    aid = created['id']; root = created['rootResourceId']
    resource = api.create_resource(restApiId=aid, parentId=root, pathPart='{proxy+}')['id']
    api.put_method(restApiId=aid, resourceId=resource, httpMethod='ANY', authorizationType='NONE', requestParameters={'method.request.path.proxy': True})
    api.put_integration(restApiId=aid, resourceId=resource, httpMethod='ANY', type='HTTP_PROXY', integrationHttpMethod='ANY', uri=target, requestParameters={'integration.request.path.proxy': 'method.request.path.proxy'})
    return aid, root, resource


def deploy(api, aid, stage='prod', **kwargs):
    return api.create_deployment(restApiId=aid, stageName=stage, **kwargs)['id']


def test_rest_control_scope_pagination_tags_atomicity_and_restart(emulator, backend):
    process, endpoint, database = start(emulator); api = client(endpoint, 'apigateway')
    aid, root, resource = setup(api, backend + '/{proxy}')
    nodes = list(api.get_paginator('get_resources').paginate(restApiId=aid, PaginationConfig={'PageSize': 1}))
    assert {v['id'] for page in nodes for v in page['items']} == {root, resource}
    token = nodes[0]['position']
    error('BadRequestException', api.get_rest_apis, position=token)
    for other in [client(endpoint,'apigateway',region='eu-west-1'),client(endpoint,'apigateway',account='111111111111')]:
        assert other.get_rest_apis()['items'] == []
        error('NotFoundException', other.get_resource, restApiId=aid, resourceId=root)
    arn = f'arn:aws:apigateway:us-east-1::/restapis/{aid}'
    api.tag_resource(resourceArn=arn, tags={'Team': 'testing', 'Environment': 'updated'})
    api.untag_resource(resourceArn=arn, tagKeys=['Team'])
    assert api.get_tags(resourceArn=arn)['tags'] == {'Environment': 'updated'}
    # Provider 5 sends an empty stageName when deployment and stage are separate resources.
    unassigned = deploy(api, aid, stage='')
    assert api.get_stages(restApiId=aid)['item'] == []
    assert api.get_deployment(restApiId=aid, deploymentId=unassigned)['id'] == unassigned
    api.delete_deployment(restApiId=aid, deploymentId=unassigned)
    did = deploy(api, aid, description='snapshot', variables={'environment':'first'})
    error('BadRequestException', api.delete_deployment, restApiId=aid, deploymentId=did)
    error('NotImplemented', api.update_method, restApiId=aid, resourceId=resource, httpMethod='ANY', patchOperations=[{'op':'replace','path':'/authorizationType','value':'AWS_IAM'}])
    assert api.get_method(restApiId=aid, resourceId=resource, httpMethod='ANY')['authorizationType'] == 'NONE'
    api.update_method(restApiId=aid,resourceId=resource,httpMethod='ANY',patchOperations=[{'op':'replace','path':'/operationName','value':'Orders'}])
    cleared=api.update_method(restApiId=aid,resourceId=resource,httpMethod='ANY',patchOperations=[{'op':'replace','path':'/operationName'}])
    assert 'operationName' not in cleared

    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_rest_write BEFORE UPDATE ON rest_gateway_resources BEGIN SELECT RAISE(FAIL,'REST write failed'); END")
    error('InternalError', api.update_stage, restApiId=aid, stageName='prod', patchOperations=[{'op':'replace','path':'/variables/environment','value':'lost'}])
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER reject_rest_write')
    assert api.get_stage(restApiId=aid, stageName='prod')['variables'] == {'environment':'first'}
    process.kill(); process.wait(timeout=10); start(emulator)
    assert api.get_rest_api(restApiId=aid)['tags'] == {'Environment':'updated'}
    assert 'operationName' not in api.get_method(restApiId=aid,resourceId=resource,httpMethod='ANY')
    assert api.get_deployment(restApiId=aid, deploymentId=did)['apiSummary']['/{proxy+}']['ANY']['authorizationType'] == 'NONE'
    assert api.get_resources(restApiId=aid,position=token,limit=1)['items'] == nodes[1]['items']
    api.delete_rest_api(restApiId=aid)
    assert api.get_rest_apis()['items'] == []
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM rest_gateway_resources').fetchone()[0] == 0


def test_rest_http_proxy_deployment_snapshots_mapping_routes_and_restart(emulator, backend):
    process, endpoint, _ = start(emulator); api = client(endpoint, 'apigateway')
    aid, root, resource = setup(api, backend + '/${stageVariables.environment}/{proxy}')
    did = deploy(api, aid, variables={'environment':'first'})
    url = endpoint + '/_aws/apigateway-rest/' + aid + '/prod'
    status, headers, payload = send(url + '/a%25b/a%2Fb?dup=one&dup=two', method='POST', headers=[('X-Duplicate','one'),('X-Duplicate','two'),('Connection','x-private'),('X-Private','remove'),('X-Forwarded-For','spoofed')], body=b'\x00\xff')
    value = json.loads(payload)
    assert status == 201 and value['method'] == 'POST' and value['path'] == '/first/a%25b/a%2Fb?dup=one&dup=two'
    assert value['headers']['x-duplicate'] == ['one','two'] and value['headers']['x-forwarded-for'] == ['127.0.0.1']
    assert 'x-private' not in value['headers'] and base64.b64decode(value['body']) == b'\x00\xff'
    assert [v for k,v in headers if k.lower()=='set-cookie'] == ['one=1','two=2']
    assert not any(k.lower()=='x-hop' for k,_ in headers)
    for address, fields in [(endpoint+f'/restapis/{aid}/prod/_user_request_/legacy',{}),(endpoint+'/prod/host',{'Host':f'{aid}.execute-api.us-east-1.amazonaws.com'})]:
        assert requests.get(address,headers=fields,timeout=5).status_code == 201
    assert requests.get(endpoint+'/prod/host',headers={'Host':f'{aid}.execute-api.eu-west-1.amazonaws.com'},timeout=5).status_code == 403
    fixed = api.create_resource(restApiId=aid,parentId=root,pathPart='fixed')['id']
    api.put_method(restApiId=aid,resourceId=fixed,httpMethod='GET',authorizationType='NONE')
    api.put_integration(restApiId=aid,resourceId=fixed,httpMethod='GET',type='HTTP_PROXY',integrationHttpMethod='POST',uri=backend+'/fixed')
    assert requests.get(url+'/fixed',timeout=5).json()['path'] == '/first/fixed'
    second = deploy(api,aid)
    assert second != did and requests.get(url+'/fixed',timeout=5).json()['method'] == 'POST'
    assert requests.post(url+'/fixed',timeout=5).status_code == 403
    api.update_stage(restApiId=aid,stageName='prod',patchOperations=[{'op':'replace','path':'/variables/environment','value':'updated'}])
    assert requests.get(url+'/other',timeout=5).json()['path'] == '/updated/other'
    api.delete_resource(restApiId=aid,resourceId=resource)
    process.kill(); process.wait(timeout=10); start(emulator)
    assert requests.get(url+'/other',timeout=5).json()['path'] == '/updated/other'
    api.create_stage(restApiId=aid,stageName='preview',deploymentId=second)
    api.update_rest_api(restApiId=aid,patchOperations=[{'op':'replace','path':'/disableExecuteApiEndpoint','value':'true'}])
    assert requests.get(url+'/fixed',timeout=5).status_code == 201
    api.update_stage(restApiId=aid,stageName='prod',patchOperations=[{'op':'replace','path':'/description','value':'publish endpoint setting'}])
    assert requests.get(url+'/fixed',timeout=5).status_code == 403
    assert requests.get(endpoint+f'/_aws/apigateway-rest/{aid}/preview/fixed',timeout=5).status_code == 403
    api.update_rest_api(restApiId=aid,patchOperations=[{'op':'replace','path':'/disableExecuteApiEndpoint','value':'false'}])
    deploy(api,aid)
    assert requests.get(url+'/other',timeout=5).status_code == 403
    api.delete_stage(restApiId=aid,stageName='prod')
    api.delete_stage(restApiId=aid,stageName='preview')
    for deployment in api.get_deployments(restApiId=aid)['items']: api.delete_deployment(restApiId=aid,deploymentId=deployment['id'])
    api.delete_rest_api(restApiId=aid)
    assert requests.get(url+'/fixed',timeout=5).status_code == 403


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires native Lambda runtime')
def test_rest_lambda_proxy_event_binary_errors_and_restart(emulator, name):
    process, endpoint, _ = start(emulator); api = client(endpoint, 'apigateway'); functions = client(endpoint,'lambda')
    fn = create(functions,name,source='''import json,base64
def handler(event,context):
 if event['path'].endswith('/binary'): return {'statusCode':202,'body':base64.b64encode(b'\\x00\\xff').decode(),'isBase64Encoded':True,'headers':{'Content-Type':'application/octet-stream'},'multiValueHeaders':{'Set-Cookie':['one=1','two=2']}}
 if event['path'].endswith('/bad'): return {'body':'missing status'}
 return {'statusCode':200,'body':json.dumps(event)}
''')
    created = api.create_rest_api(name='lambda-api',binaryMediaTypes=['application/octet-stream'])
    aid=created['id']; rid=api.create_resource(restApiId=aid,parentId=created['rootResourceId'],pathPart='{proxy+}')['id']
    api.put_method(restApiId=aid,resourceId=rid,httpMethod='ANY',authorizationType='NONE')
    target=f"arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/{fn['FunctionArn']}/invocations"
    api.put_integration(restApiId=aid,resourceId=rid,httpMethod='ANY',type='AWS_PROXY',integrationHttpMethod='POST',uri=target)
    deploy(api,aid,variables={'environment':'local'})
    url=endpoint+f'/_aws/apigateway-rest/{aid}/prod'
    event=requests.post(url+'/one/a%20b?q=one&q=two',data=b'\x00\xff',headers={'Content-Type':'application/octet-stream'},timeout=30).json()
    assert 'path' in event, event
    assert event['path']=='/one/a b' and event['resource']=='/{proxy+}' and event['pathParameters']=={'proxy':'one/a b'}
    assert event['multiValueQueryStringParameters']=={'q':['one','two']} and event['queryStringParameters']=={'q':'two'}
    assert event['isBase64Encoded'] and base64.b64decode(event['body'])==b'\x00\xff'
    assert event['stageVariables']=={'environment':'local'} and event['requestContext']['path']=='/prod/one/a b'
    status,headers,body=send(url+'/binary',headers=[('Accept','application/octet-stream')])
    assert status==202 and body==b'\x00\xff'
    assert [v for k,v in headers if k.lower()=='set-cookie']==['one=1','two=2']
    assert requests.get(url+'/binary',headers={'Accept':'text/plain'},timeout=10).text==base64.b64encode(b'\x00\xff').decode()
    assert requests.get(url+'/bad',timeout=10).status_code==502
    process.kill();process.wait(timeout=10);start(emulator)
    assert requests.get(url+'/restarted',timeout=30).json()['path']=='/restarted'
    api.delete_rest_api(restApiId=aid);functions.delete_function(FunctionName=name)
