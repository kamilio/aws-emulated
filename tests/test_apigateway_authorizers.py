import json
import os
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
import requests
from test_apigateway import deploy, setup, start
from test_apigatewayv2 import error
from test_apigatewayv2_runtime import backend, send
from test_lambda_runtime import create
from test_sns import client

RUNTIME=pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA')!='1',reason='Requires native Lambda runtime')
AUTHORIZER='''import json,time
completed=''
def handler(event,context):
 global completed
 token=event.get('authorizationToken',event.get('headers',{}).get('authorization','missing'))
 mode=event.get('headers',{}).get('x-mode',token)
 if mode=='unauthorized':raise Exception('Unauthorized')
 if mode=='error':raise Exception('failure')
 if mode=='invalid':return {'isAuthorized':True}
 if mode=='sleep':time.sleep(1)
 if mode=='timeout':time.sleep(30)
 arn=event['methodArn']
 resource=arn if mode=='exact' else arn.rsplit('/',2)[0]+'/*/*'
 statements=[{'Action':['execute-api:Invoke'],'Effect':'Allow','Resource':resource}]
 if mode=='deny':statements.append({'Action':'*','Effect':'Deny','Resource':arn})
 if mode=='condition':statements[0]['Condition']={'Bool':{'aws:SecureTransport':'true'}}
 data={'event':json.dumps(event),'invocation':context.aws_request_id,'number':7,'boolean':True,'previous':completed}
 completed=mode
 if mode=='nested':data['nested']={'value':1}
 return {'principalId':'developer','policyDocument':{'Version':'2012-10-17','Statement':statements},'context':data}
'''
ECHO='import json\ndef handler(event,context):\n return {"statusCode":200,"body":json.dumps(event)}\n'


def configure(api,aid,arn,**options):
    values=dict(restApiId=aid,name='authorizer',type='TOKEN',authorizerUri=f'arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/{arn}/invocations',identitySource='method.request.header.Authorization',authorizerResultTtlInSeconds=300)
    values.update(options)
    return api.create_authorizer(**values)['id']


def protect(api,aid,rid,auth):
    api.update_method(restApiId=aid,resourceId=rid,httpMethod='ANY',patchOperations=[{'op':'replace','path':'/authorizationType','value':'CUSTOM'},{'op':'replace','path':'/authorizerId','value':auth}])


def protected(emulator,**options):
    process,endpoint,database=start(emulator);api=client(endpoint,'apigateway');functions=client(endpoint,'lambda')
    auth=create(functions,'rest-authorizer',AUTHORIZER)['FunctionArn']
    echo=create(functions,'rest-echo',ECHO)['FunctionArn']
    aid,_,rid=setup(api,'http://127.0.0.1/placeholder')
    api.put_integration(restApiId=aid,resourceId=rid,httpMethod='ANY',type='AWS_PROXY',integrationHttpMethod='POST',uri=f'arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/{echo}/invocations')
    auth=configure(api,aid,auth,**options);protect(api,aid,rid,auth);deploy(api,aid,variables={'tenant':'local'})
    return process,endpoint,database,api,aid,rid,auth,endpoint+f'/_aws/apigateway-rest/{aid}/prod'


def call(url,token='allow',mode=None):
    headers={'Authorization':token}
    if mode:headers['X-Mode']=mode
    return requests.get(url,headers=headers,timeout=40)


def context(response):
    assert response.status_code==200,response.text
    return response.json()['requestContext']['authorizer']


def test_rest_authorizer_control_validation_snapshot_export_and_rollback(emulator,backend):
    process,endpoint,database=start(emulator);api=client(endpoint,'apigateway')
    aid,_,rid=setup(api,backend+'/{proxy}');arn='arn:aws:lambda:us-east-1:000000000000:function:auth:live'
    auth=configure(api,aid,arn,identityValidationExpression='Bearer [a-z]+');protect(api,aid,rid,auth)
    assert api.get_authorizers(restApiId=aid)['items'][0]['id']==auth
    for patch in [{'authorizerResultTtlInSeconds':'3601'},{'identitySource':'method.request.path.id'},{'identitySource':'method.request.querystring.token'},{'identityValidationExpression':'('}]:
        error('BadRequestException',api.update_authorizer,restApiId=aid,authorizerId=auth,patchOperations=[{'op':'replace','path':'/'+k,'value':v} for k,v in patch.items()])
    for other in [client(endpoint,'apigateway',region='eu-west-1'),client(endpoint,'apigateway',account='111111111111')]:
        error('NotFoundException',other.get_authorizer,restApiId=aid,authorizerId=auth)
    error('ConflictException',api.delete_authorizer,restApiId=aid,authorizerId=auth)
    for type in ['TOKEN','REQUEST']:
        if type=='REQUEST':
            api.update_authorizer(restApiId=aid,authorizerId=auth,patchOperations=[{'op':'replace','path':'/type','value':type},{'op':'replace','path':'/identitySource','value':'method.request.header.Authorization,context.httpMethod,stageVariables.tenant'}])
        deploy(api,aid,variables={'tenant':'local'})
        for export_type in ['swagger','oas30']:
            exported=api.get_export(restApiId=aid,stageName='prod',exportType=export_type,parameters={'extensions':'integrations'})['body'].read()
            cloned=api.import_rest_api(body=exported,failOnWarnings=True)['id']
            authorizer=api.get_authorizers(restApiId=cloned)['items'][0]
            assert authorizer['authorizerUri'].endswith(arn+'/invocations')
            assert authorizer['type']==type
            assert authorizer['identitySource']==('method.request.header.Authorization' if type=='TOKEN' else 'method.request.header.Authorization,context.httpMethod,stageVariables.tenant')
            assert any(v.get('resourceMethods',{}).get('ANY',{}).get('authorizationType')=='CUSTOM' for v in api.get_resources(restApiId=cloned)['items'])
            api.delete_rest_api(restApiId=cloned)
    plain=api.get_export(restApiId=aid,stageName='prod',exportType='oas30')['body'].read()
    assert json.loads(plain)['paths']['/{proxy+}']['x-amazon-apigateway-any-method']['security']==[{auth:[]}]
    error('NotImplemented',api.import_rest_api,body=plain)
    original=api.get_authorizer(restApiId=aid,authorizerId=auth)
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER reject_auth BEFORE UPDATE ON rest_gateway_resources BEGIN SELECT RAISE(FAIL,'authorizer failed'); END")
    error('InternalError',api.update_authorizer,restApiId=aid,authorizerId=auth,patchOperations=[{'op':'replace','path':'/name','value':'failed'}])
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_auth')
    assert api.get_authorizer(restApiId=aid,authorizerId=auth)['name']==original['name']
    assert api.flush_stage_authorizers_cache(restApiId=aid,stageName='prod')['ResponseMetadata']['HTTPStatusCode']==202
    error('NotFoundException',api.flush_stage_authorizers_cache,restApiId=aid,stageName='absent')
    process.kill();process.wait(timeout=10);start(emulator)
    assert api.get_authorizer(restApiId=aid,authorizerId=auth)['name']==original['name']
    api.delete_rest_api(restApiId=aid)


@RUNTIME
def test_rest_token_authorizer_policy_cache_regex_restart_and_flush(emulator):
    process,endpoint,database,api,aid,rid,auth,url=protected(emulator,identityValidationExpression='^[a-z]+$')
    assert requests.get(url+'/orders',timeout=5).status_code==401
    assert call(url+'/orders',token='invalid-token').status_code==401
    # Missing integration stage variables must not bypass the authorizer's 401 response.
    integration=api.get_integration(restApiId=aid,resourceId=rid,httpMethod='ANY')
    api.update_integration(restApiId=aid,resourceId=rid,httpMethod='ANY',patchOperations=[{'op':'replace','path':'/uri','value':integration['uri'].replace('rest-echo','${stageVariables.target}')}])
    deploy(api,aid)
    assert requests.get(url+'/orders',timeout=5).status_code==401
    api.update_integration(restApiId=aid,resourceId=rid,httpMethod='ANY',patchOperations=[{'op':'replace','path':'/uri','value':integration['uri']}]);deploy(api,aid)
    assert send(url+'/orders',headers=[('Authorization','one'),('Authorization','two')])[0]==401
    first=context(call(url+'/orders',token='exact'));event=json.loads(first['event'])
    assert event=={'type':'TOKEN','authorizationToken':'exact','methodArn':f'arn:aws:execute-api:us-east-1:000000000000:{aid}/prod/GET/orders'}
    assert first['principalId']=='developer' and first['number']==7 and first['boolean'] is True
    assert call(url+'/different',token='exact').status_code==403
    assert context(call(url+'/orders',token='exact'))==first
    api.create_stage(restApiId=aid,stageName='preview',deploymentId=api.get_stage(restApiId=aid,stageName='prod')['deploymentId'])
    assert context(call(endpoint+f'/_aws/apigateway-rest/{aid}/preview/orders',token='exact'))['invocation']!=first['invocation']
    api.delete_stage(restApiId=aid,stageName='preview')
    with sqlite3.connect(database) as db:
        keys=db.execute('SELECT key FROM rest_gateway_authorizer_cache').fetchall()
        assert len(keys)==1 and len(keys[0][0])==64 and 'exact' not in keys[0][0]
    process.kill();process.wait(timeout=10);start(emulator)
    assert context(call(url+'/orders',token='exact'))==first
    api.flush_stage_authorizers_cache(restApiId=aid,stageName='prod')
    assert context(call(url+'/orders',token='exact'))['invocation']!=first['invocation']
    for mode,status in [('deny',403),('unauthorized',401),('error',500),('invalid',500),('condition',500),('nested',500)]:
        assert call(url+'/orders',token=mode).status_code==status
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM rest_gateway_authorizer_cache').fetchone()[0]==2
    api.update_authorizer(restApiId=aid,authorizerId=auth,patchOperations=[{'op':'replace','path':'/identitySource','value':'method.request.header.Changed'}])
    assert call(url+'/orders').status_code==200  # Working changes do not alter deployed authorization.
    deploy(api,aid)
    assert call(url+'/orders').status_code==401
    api.delete_method(restApiId=aid,resourceId=rid,httpMethod='ANY');api.delete_authorizer(restApiId=aid,authorizerId=auth)
    assert requests.get(url+'/orders',headers={'Changed':'allow'},timeout=40).status_code==200  # Snapshot owns the authorizer.
    api.delete_stage(restApiId=aid,stageName='prod')
    with sqlite3.connect(database) as db:assert db.execute('SELECT COUNT(*) FROM rest_gateway_authorizer_cache').fetchone()[0]==0
    api.delete_rest_api(restApiId=aid)


@RUNTIME
def test_rest_request_authorizer_identities_ttl_zero_expiry_and_openapi(emulator):
    process,endpoint,database,api,aid,rid,auth,url=protected(emulator,type='REQUEST',identitySource='method.request.header.Authorization,method.request.querystring.tenant,context.resourcePath,stageVariables.tenant')
    assert call(url+'/one').status_code==401
    assert call(url+'/one?tenant=a&tenant=b').status_code==401
    first=context(call(url+'/one?tenant=a&extra=1&extra=2'));event=json.loads(first['event'])
    assert event['type']=='REQUEST' and event['pathParameters']=={'proxy':'one'}
    assert event['queryStringParameters']['extra']=='2' and event['multiValueQueryStringParameters']['extra']==['1','2']
    assert event['stageVariables']=={'tenant':'local'} and 'body' not in event and 'isBase64Encoded' not in event
    assert context(call(url+'/two?tenant=a'))==first
    assert context(call(url+'/two?tenant=b'))['invocation']!=first['invocation']
    with sqlite3.connect(database) as db:db.execute('UPDATE rest_gateway_authorizer_cache SET expires=0')
    assert context(call(url+'/one?tenant=a'))['invocation']!=first['invocation']
    exported=api.get_export(restApiId=aid,stageName='prod',exportType='oas30',parameters={'extensions':'integrations'})['body'].read()
    clone=api.import_rest_api(body=exported)['id'];deploy(api,clone,variables={'tenant':'local'})
    assert call(endpoint+f'/_aws/apigateway-rest/{clone}/prod/one?tenant=a').status_code==200
    api.put_rest_api(restApiId=aid,body=exported,mode='overwrite',failOnWarnings=True);deploy(api,aid)
    assert call(url+'/one').status_code==401
    auth=api.get_authorizers(restApiId=aid)['items'][0]['id']
    api.update_authorizer(restApiId=aid,authorizerId=auth,patchOperations=[{'op':'replace','path':'/authorizerResultTtlInSeconds','value':'0'}]);deploy(api,aid)
    assert requests.get(url+'/one',timeout=40).status_code==200  # REQUEST sources are not mandatory without caching.
    assert context(call(url+'/one'))['invocation']!=context(call(url+'/one'))['invocation']
    for identifier in [aid,clone]:api.delete_rest_api(restApiId=identifier)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM rest_gateway_authorizer_cache').fetchone()[0]==0
        assert db.execute('SELECT COUNT(*) FROM rest_gateway_authorizer_generations').fetchone()[0]==0


@RUNTIME
def test_rest_cache_flush_during_invocation_cannot_repopulate(emulator):
    _,_,database,api,aid,_,_,url=protected(emulator,type='REQUEST')
    with ThreadPoolExecutor() as pool:
        pending=pool.submit(call,url+'/orders',mode='sleep')
        for _ in range(200):
            with sqlite3.connect(database) as db:started=db.execute('SELECT COUNT(*) FROM rest_gateway_authorizer_generations').fetchone()[0]
            if started:break
            time.sleep(.01)
        assert started
        api.flush_stage_authorizers_cache(restApiId=aid,stageName='prod')
        assert pending.result(timeout=40).status_code==200
    with sqlite3.connect(database) as db:assert db.execute('SELECT COUNT(*) FROM rest_gateway_authorizer_cache').fetchone()[0]==0
    assert call(url+'/orders').status_code==200
    api.delete_rest_api(restApiId=aid)


@pytest.mark.skipif(not os.environ.get('AWS_MOCK_APIGATEWAY_ONLY_BINARY'),reason='Requires REST-only executable')
def test_rest_authorizer_without_lambda_stays_protected(emulator,backend):
    executable=os.environ['AWS_MOCK_APIGATEWAY_ONLY_BINARY']
    process,endpoint,_=emulator(executable=executable);api=client(endpoint,'apigateway')
    aid,_,rid=setup(api,backend+'/{proxy}')
    auth=configure(api,aid,'arn:aws:lambda:us-east-1:000000000000:function:absent');protect(api,aid,rid,auth);deploy(api,aid)
    url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/orders'
    assert call(url).status_code==500
    process.kill();process.wait(timeout=10);emulator(executable=executable)
    assert call(url).status_code==500
    api.delete_rest_api(restApiId=aid)


@RUNTIME
def test_rest_authorizer_deadline_allows_accepted_lambda_to_finish(emulator):
    _,endpoint,database,api,aid,_,_,url=protected(emulator,type='REQUEST')
    client(endpoint,'lambda').update_function_configuration(FunctionName='rest-authorizer',Timeout=35)
    context(call(url+'/orders',token='warm'))
    started=time.monotonic()
    assert call(url+'/orders',token='deadline',mode='timeout').status_code==500
    assert 28<=time.monotonic()-started<34
    time.sleep(2)
    assert context(call(url+'/orders',token='finished'))['previous']=='timeout'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM rest_gateway_authorizer_cache').fetchone()[0]==2  # Warm and finished calls, never the timed-out result.
    api.delete_rest_api(restApiId=aid)
