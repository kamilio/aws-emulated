import copy
import json
import os
import sqlite3

import pytest
import requests
from test_apigateway import deploy, setup, start
from test_apigatewayv2 import error
from test_apigatewayv2_runtime import backend, send
from test_sns import client


def configure(api, aid, rid, **fields):
    api.delete_method(restApiId=aid, resourceId=rid, httpMethod='ANY')
    api.put_method(restApiId=aid, resourceId=rid, httpMethod='ANY', authorizationType='NONE', **fields)


def integration(api, aid, rid, backend):
    api.put_integration(restApiId=aid,resourceId=rid,httpMethod='ANY',type='HTTP_PROXY',integrationHttpMethod='ANY',uri=backend+'/validated')


def test_models_validators_control_scope_atomicity_and_restart(emulator, backend):
    process,endpoint,database=start(emulator);api=client(endpoint,'apigateway')
    aid,_,rid=setup(api,backend+'/{proxy}')
    assert {v['name'] for v in api.get_models(restApiId=aid)['items']}=={'Empty','Error'}
    model=api.create_model(restApiId=aid,name='Order',contentType='application/json',schema='{"type":"object"}')
    validator=api.create_request_validator(restApiId=aid,name='checks')
    assert validator['validateRequestBody'] is False and validator['validateRequestParameters'] is False
    pages=list(api.get_paginator('get_models').paginate(restApiId=aid,PaginationConfig={'PageSize':1}))
    assert {m['name'] for page in pages for m in page['items']}=={'Empty','Error','Order'}
    token=pages[0]['position']
    error('BadRequestException',api.get_request_validators,restApiId=aid,position=token)
    error('ConflictException',api.create_model,restApiId=aid,name='Order',contentType='application/json')
    for schema in ['[]','not json','{"type":"unknown"}','{"$ref":"#/missing"}','{"$ref":"file:///etc/passwd"}','{"$ref":"https://example.com/private"}']:
        error('BadRequestException',api.update_model,restApiId=aid,modelName='Order',patchOperations=[{'op':'replace','path':'/schema','value':schema}])
    assert api.get_model(restApiId=aid,modelName='Order')['schema']=='{"type":"object"}'
    for other in [client(endpoint,'apigateway',region='eu-west-1'),client(endpoint,'apigateway',account='111111111111')]:
        error('NotFoundException',other.get_model,restApiId=aid,modelName='Order')
        error('NotFoundException',other.get_request_validator,restApiId=aid,requestValidatorId=validator['id'])
    configure(api,aid,rid,requestModels={'application/json':'Order'},requestValidatorId=validator['id'])
    for invalid_id in ['', 'unknown']:
        error('BadRequestException',api.update_method,restApiId=aid,resourceId=rid,httpMethod='ANY',patchOperations=[{'op':'replace','path':'/requestValidatorId','value':invalid_id}])
    integration(api,aid,rid,backend)
    api.put_method_response(restApiId=aid,resourceId=rid,httpMethod='ANY',statusCode='201',responseModels={'application/json':'Order'})
    patched=api.update_method_response(restApiId=aid,resourceId=rid,httpMethod='ANY',statusCode='201',patchOperations=[{'op':'replace','path':'/responseModels/application~1json','value':'Empty'}])
    assert patched['responseModels']=={'application/json':'Empty'}
    error('ConflictException',api.delete_model,restApiId=aid,modelName='Order')
    error('ConflictException',api.delete_request_validator,restApiId=aid,requestValidatorId=validator['id'])
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER reject_models BEFORE UPDATE ON rest_gateway_resources BEGIN SELECT RAISE(FAIL,'model write failed'); END")
    error('InternalError',api.update_request_validator,restApiId=aid,requestValidatorId=validator['id'],patchOperations=[{'op':'replace','path':'/validateRequestBody','value':'true'}])
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_models')
    assert api.get_request_validator(restApiId=aid,requestValidatorId=validator['id'])['validateRequestBody'] is False
    process.kill();process.wait(timeout=10);start(emulator)
    assert api.get_model(restApiId=aid,modelName='Order')['id']==model['id']
    assert api.get_models(restApiId=aid,position=token,limit=1)['items']==pages[1]['items']
    api.delete_method(restApiId=aid,resourceId=rid,httpMethod='ANY')
    api.delete_model(restApiId=aid,modelName='Order');api.delete_request_validator(restApiId=aid,requestValidatorId=validator['id'])
    api.delete_rest_api(restApiId=aid)
    with sqlite3.connect(database) as db:assert db.execute('SELECT COUNT(*) FROM rest_gateway_resources').fetchone()[0]==0


@pytest.mark.parametrize('models',[{'application/json':'Named'},{'$default':'Fallback'},{'application/json':'Named','$default':'Fallback'}])
def test_model_content_types_draft4_and_deployed_snapshots(emulator,backend,models):
    process,endpoint,_=start(emulator);api=client(endpoint,'apigateway');aid,_,rid=setup(api,backend+'/{proxy}')
    for name,field in [('Named','name'),('Fallback','fallback')]:
        api.create_model(restApiId=aid,name=name,contentType='application/json',schema=json.dumps({'type':'object','required':[field],'properties':{field:{'type':'string','minLength':1},'count':{'type':'integer','minimum':1,'maximum':10},'items':{'type':'array','minItems':1,'uniqueItems':True}},'additionalProperties':False}))
    validator=api.create_request_validator(restApiId=aid,name='body',validateRequestBody=True)['id']
    configure(api,aid,rid,requestModels=models,requestValidatorId=validator);integration(api,aid,rid,backend);deploy(api,aid)
    url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/orders'
    for content in ['application/json','application/json; charset=utf-8','text/plain',None]:
        selected=models.get((content or 'application/json').split(';')[0],models.get('$default'))
        field={'Named':'name','Fallback':'fallback'}.get(selected)
        for value in [{},{'name':'ok'},{'fallback':'ok'}]:
            result=send(url,method='POST',headers=[] if content is None else [('Content-Type',content)],body=json.dumps(value).encode())
            assert result[0]==(201 if field is None or field in value else 400),(content,value,result)
    media='application/json';field='name' if 'application/json' in models else 'fallback'
    for payload in [b'',b'invalid',json.dumps({field:'','count':1}).encode(),json.dumps({field:'ok','count':11}).encode(),json.dumps({field:'ok','items':[1,1]}).encode(),json.dumps({field:'ok','extra':True}).encode()]:
        assert send(url,method='POST',headers=[('Content-Type',media)],body=payload)[0]==400
    assert requests.post(url,json={field:'ok','items':[1,2],'count':2},timeout=5).status_code==201
    selected=models.get('application/json',models.get('$default'))
    api.update_model(restApiId=aid,modelName=selected,patchOperations=[{'op':'replace','path':'/schema','value':'{"type":"object","required":["updated"]}'}])
    assert requests.post(url,json={field:'ok'},timeout=5).status_code==201
    deploy(api,aid)
    assert requests.post(url,json={field:'ok'},timeout=5).status_code==400
    process.kill();process.wait(timeout=10);start(emulator)
    assert requests.post(url,json={'updated':True},timeout=5).status_code==201
    api.update_request_validator(restApiId=aid,requestValidatorId=validator,patchOperations=[{'op':'replace','path':'/validateRequestBody','value':'false'}])
    assert requests.post(url,json={},timeout=5).status_code==400
    assert requests.post(url,json={'updated':True},timeout=5).status_code==201
    deploy(api,aid);assert requests.post(url,json={},timeout=5).status_code==201
    api.delete_rest_api(restApiId=aid)


def test_required_parameters_and_unattached_validation(emulator,backend):
    _,endpoint,_=start(emulator);api=client(endpoint,'apigateway');aid,_,rid=setup(api,backend+'/{proxy}')
    validator=api.create_request_validator(restApiId=aid,name='parameters',validateRequestParameters=True)['id']
    configure(api,aid,rid,requestParameters={'method.request.header.X-Required':True,'method.request.querystring.q':True,'method.request.querystring.optional':False,'method.request.path.proxy':True},requestModels={'application/json':'Empty'})
    integration(api,aid,rid,backend);deploy(api,aid);url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/orders'
    assert requests.post(url,data='not JSON',timeout=5).status_code==201
    api.update_method(restApiId=aid,resourceId=rid,httpMethod='ANY',patchOperations=[{'op':'replace','path':'/requestValidatorId','value':validator}]);deploy(api,aid)
    for query,headers in [('',{}),('?q=',{'X-Required':'yes'}),('?q=yes',{})]:
        response=requests.post(url+query,headers=headers,data='not JSON',timeout=5)
        assert response.status_code==400 and 'Missing required request parameters' in response.text
    assert requests.post(url+'?q=&q=yes',headers={'x-required':'yes'},data='not JSON',timeout=5).status_code==201
    api.update_method(restApiId=aid,resourceId=rid,httpMethod='ANY',patchOperations=[{'op':'replace','path':'/requestValidatorId'}]);deploy(api,aid)
    assert requests.post(url,data='not JSON',timeout=5).status_code==201
    api.delete_rest_api(restApiId=aid)


def definition(backend,version):
    prefix='#/definitions/' if version=='swagger' else '#/components/schemas/'
    schemas={'Status':{'type':'string','enum':['READY']},'Request':{'type':'object','required':['status'],'properties':{'status':{'$ref':prefix+'Status'},'child':{'$ref':prefix+'Request'}}}}
    operation={'responses':{'201':{'description':'accepted'}},'x-amazon-apigateway-integration':{'type':'http_proxy','httpMethod':'POST','uri':backend+'/validated'}}
    doc={'info':{'title':'recursive-models','version':'1'},'paths':{'/orders':{'post':operation}},'x-amazon-apigateway-request-validators':{'body':{'validateRequestBody':True}},'x-amazon-apigateway-request-validator':'body'}
    if version=='swagger':
        doc.update(swagger='2.0',definitions=schemas,consumes=['application/json'])
        operation['parameters']=[{'name':'body','in':'body','schema':{'$ref':prefix+'Request'}}]
        operation['responses']['201']['schema']={'$ref':prefix+'Status'}
    else:
        doc.update(openapi='3.0.1',components={'schemas':schemas})
        operation['requestBody']={'content':{'application/json':{'schema':{'$ref':prefix+'Request'}}}}
        operation['responses']['201']['content']={'application/json':{'schema':{'$ref':prefix+'Status'}}}
    return doc


@pytest.mark.parametrize('version',['swagger','oas30'])
def test_import_recursive_sibling_models_exports_and_overwrite(emulator,backend,version):
    _,endpoint,_=start(emulator);api=client(endpoint,'apigateway');doc=definition(backend,version)
    aid=api.import_rest_api(body=json.dumps(doc),failOnWarnings=True)['id'];deploy(api,aid)
    url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/orders'
    assert requests.post(url,json={'status':'READY','child':{'status':'READY'}},timeout=5).status_code==201
    for body in [{},{'status':'wrong'},{'status':'READY','child':{'status':'wrong'}}]:
        assert requests.post(url,json=body,timeout=5).status_code==400
    api.update_model(restApiId=aid,modelName='Status',patchOperations=[{'op':'replace','path':'/schema','value':'{"type":"string","enum":["DONE"]}'}])
    for export in ['swagger','oas30']:
        raw=api.get_export(restApiId=aid,stageName='prod',exportType=export,parameters={'extensions':'integrations'})['body'].read()
        clone=api.import_rest_api(body=raw,failOnWarnings=True)['id'];deploy(api,clone)
        target=endpoint+f'/_aws/apigateway-rest/{clone}/prod/orders'
        assert requests.post(target,json={'status':'READY','child':{'status':'READY'}},timeout=5).status_code==201
        assert requests.post(target,json={'status':'DONE'},timeout=5).status_code==400
        api.delete_rest_api(restApiId=clone)
    deploy(api,aid)
    assert requests.post(url,json={'status':'DONE','child':{'status':'DONE'}},timeout=5).status_code==201
    assert requests.post(url,json={'status':'READY'},timeout=5).status_code==400
    missing_definitions=copy.deepcopy(doc);del missing_definitions['x-amazon-apigateway-request-validators']
    error('BadRequestException',api.put_rest_api,restApiId=aid,mode='overwrite',body=json.dumps(missing_definitions))
    invalid=copy.deepcopy(doc);invalid['x-amazon-apigateway-request-validator']='missing'
    error('BadRequestException',api.put_rest_api,restApiId=aid,mode='overwrite',body=json.dumps(invalid))
    assert requests.post(url,json={'status':'DONE'},timeout=5).status_code==201
    # Overwrite removes validation in the working API only; the old deployment remains protected.
    empty={'openapi':'3.0.1','info':doc['info'],'paths':{'/orders':{'post':{'responses':{'201':{'description':'ok'}},'x-amazon-apigateway-integration':doc['paths']['/orders']['post']['x-amazon-apigateway-integration']}}}}
    api.put_rest_api(restApiId=aid,mode='overwrite',body=json.dumps(empty),failOnWarnings=True)
    assert api.get_request_validators(restApiId=aid)['items']==[]
    assert {m['name'] for m in api.get_models(restApiId=aid)['items']}=={'Empty','Error'}
    assert requests.post(url,json={},timeout=5).status_code==400
    assert requests.post(url,json={'status':'DONE'},timeout=5).status_code==201
    deploy(api,aid);assert requests.post(url,json={},timeout=5).status_code==201
    api.delete_rest_api(restApiId=aid)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA')!='1',reason='Requires native Lambda runtime')
def test_request_validation_with_native_lambda(emulator):
    from test_lambda_runtime import create
    _,endpoint,_=start(emulator);api=client(endpoint,'apigateway');functions=client(endpoint,'lambda')
    aid,_,rid=setup(api,'http://127.0.0.1/unused')
    api.create_model(restApiId=aid,name='Input',contentType='application/json',schema='{"type":"object","required":["name"],"properties":{"name":{"type":"string"}}}')
    validator=api.create_request_validator(restApiId=aid,name='body',validateRequestBody=True)['id']
    configure(api,aid,rid,requestModels={'application/json':'Input'},requestValidatorId=validator)
    fn=create(functions,'rest-validation','import json\ndef handler(event,context):\n return {"statusCode":200,"body":json.dumps(event)}\n')
    uri=f'arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/{fn["FunctionArn"]}/invocations'
    api.put_integration(restApiId=aid,resourceId=rid,httpMethod='ANY',type='AWS_PROXY',integrationHttpMethod='POST',uri=uri);deploy(api,aid)
    url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/orders'
    assert requests.post(url,json={},timeout=10).status_code==400
    response=requests.post(url,json={'name':'developer'},timeout=30)
    assert response.status_code==200 and json.loads(response.json()['body'])=={'name':'developer'}
    api.delete_rest_api(restApiId=aid);functions.delete_function(FunctionName='rest-validation')
