"""Native REST Lambda integrations with separate gateway and function catalogs."""
import base64
import json
import os
import sqlite3
import time

import pytest
import requests

from test_discovered_logs import services
from test_apigateway import deploy, setup as proxy_setup
from test_apigateway_authorizers import AUTHORIZER, configure, protect, call
from test_apigateway_lambda_custom import SOURCE, setup, address, callbacks
from test_apigatewayv2_runtime import backend
from test_lambda_runtime import create
from test_service_discovery import publish
from test_sns import client


@pytest.fixture
def gateway(services):
    process, endpoint, database = services('apigateway')
    return process, endpoint, database, client(endpoint, 'apigateway')


@pytest.fixture
def functions(services):
    process, endpoint, database = services('lambda', '--docker', '/does-not-exist')
    return process, database, client(endpoint, 'lambda')


def post(endpoint, fields, value):
    return requests.post(address(endpoint, fields), json=value, timeout=40)


def test_custom_results_errors_headers_alias_scope_and_restart(gateway, functions, services):
    _, endpoint, database, api = gateway
    process, _, fn = functions
    create(fn, 'mapped', SOURCE, Publish=True)
    alias = fn.create_alias(FunctionName='mapped', Name='live', FunctionVersion='1')['AliasArn']
    encoded = base64.b64encode(json.dumps({'custom': {'from': 'gateway'}}).encode()).decode()
    fields = setup(api, alias, requestParameters={
        'integration.request.header.X-Amz-Client-Context': "'" + encoded + "'",
        'integration.request.header.X-Amz-Log-Type': "'Tail'"})
    api.put_method_response(**fields, statusCode='400')
    api.put_integration_response(**fields, statusCode='400', selectionPattern='(?s).*',
        responseTemplates={'application/json': '{"failure":$input.json("$.errorMessage")}'})
    api.update_method_response(**fields, statusCode='201', patchOperations=[{'op':'add','path':'/responseParameters/method.response.header.X-Logs','value':'false'}])
    api.update_integration_response(**fields, statusCode='201', patchOperations=[{'op':'add','path':'/responseParameters/method.response.header.X-Logs','value':'integration.response.header.x-amz-log-result'}])
    deploy(api, fields['restApiId'])
    response = post(endpoint, fields, {'value': 'quotes " & 雪'})
    assert response.status_code == 201, response.text
    assert response.json()['event'] == {'value': 'quotes " & 雪'}
    assert response.json()['custom'] == {'from': 'gateway'}
    assert response.json()['arn'] == alias and response.headers['X-Version'] == '1'
    assert 'REPORT' in base64.b64decode(response.headers['X-Logs']).decode()
    for value in [None, True, 123, 'text', [1, 'two']]:
        response = requests.post(address(endpoint, fields), data=json.dumps(value), headers={'Content-Type':'application/json'}, timeout=10)
        assert response.status_code == 201 and response.json() == value, response.text
    number = 1234567890123456789012345678901234567890
    response = post(endpoint, fields, number)
    assert response.status_code == 201 and response.json() == number
    assert post(endpoint, fields, {'error_shaped': True}).status_code == 201
    response = post(endpoint, fields, {'_fail':'multiline\nerror'})
    assert response.status_code == 400 and response.json() == {'failure':'multiline\nerror'}
    api.update_integration(**fields, patchOperations=[{'op':'replace','path':'/credentials','value':'arn:aws:iam::111122223333:role/gateway'}])
    assert post(endpoint, fields, {}).status_code == 201  # Immutable deployment.
    deploy(api, fields['restApiId'])
    assert post(endpoint, fields, {}).status_code == 500
    api.update_integration(**fields, patchOperations=[{'op':'remove','path':'/credentials'}]);deploy(api, fields['restApiId'])
    process.kill();process.wait(timeout=10);services('lambda', '--docker', '/does-not-exist')
    assert post(endpoint, fields, {}).json()['version'] == '1'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT service,remote FROM rest_gateway_backends').fetchall() == [('lambda',1)]
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='lambda_functions'").fetchone()


def test_async_admission_version_pin_restart_validation_and_timeout(gateway, functions, services, callbacks):
    _, endpoint, _, api = gateway
    process, database, fn = functions
    callback, received = callbacks
    create(fn, 'async', SOURCE, Publish=True)
    alias = fn.create_alias(FunctionName='async', Name='live', FunctionVersion='1')['AliasArn']
    fields = setup(api, alias, requestParameters={'integration.request.header.X-Amz-Invocation-Type':"'Event'"})
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER delay_event AFTER INSERT ON lambda_events BEGIN UPDATE lambda_events SET available=available+3600 WHERE id=NEW.id; END")
    response = post(endpoint, fields, {'_callback':callback,'marker':'accepted','large':123456789012345678901234567890})
    assert response.status_code == 201 and response.content == b'', response.text
    assert post(endpoint, fields, {'oversized':'x'*(1024*1024)}).status_code == 500
    api.update_integration(**fields, patchOperations=[{'op':'add','path':'/requestParameters/integration.request.header.X-Amz-Client-Context','value':"'invalid-base64'"}]);deploy(api,fields['restApiId'])
    assert post(endpoint,fields,{}).status_code == 500
    api.update_integration(**fields, patchOperations=[{'op':'remove','path':'/requestParameters/integration.request.header.X-Amz-Client-Context'}]);deploy(api,fields['restApiId'])
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT executed_version FROM lambda_events').fetchall() == [('1',)]
        db.execute("CREATE TRIGGER reject_event BEFORE INSERT ON lambda_events BEGIN SELECT RAISE(FAIL,'admission failure'); END")
    assert post(endpoint,fields,{}).status_code == 500
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM lambda_events').fetchone()[0] == 1
        db.execute('DROP TRIGGER reject_event')
    fn.update_function_configuration(FunctionName='async',Timeout=10)
    version = fn.publish_version(FunctionName='async')['Version']
    fn.update_alias(FunctionName='async',Name='live',FunctionVersion=version)
    process.kill();process.wait(timeout=10);services('lambda','--docker','/does-not-exist')
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER delay_event');db.execute('UPDATE lambda_events SET available=0')
    delivered = received.get(timeout=30)
    assert delivered['version'] == '1' and delivered['event']['marker'] == 'accepted'
    assert delivered['event']['large'] == 123456789012345678901234567890
    api.update_integration(**fields,patchOperations=[{'op':'remove','path':'/requestParameters/integration.request.header.X-Amz-Invocation-Type'}]);deploy(api,fields['restApiId'])
    started=time.monotonic()
    assert post(endpoint,fields,{'_sleep':5.5}).json()['version'] == version
    assert time.monotonic()-started >= 5.5
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/timeoutInMillis','value':'50'}]);deploy(api,fields['restApiId'])
    assert post(endpoint,fields,{'_sleep':.3,'_callback':callback,'marker':'after-timeout'}).status_code == 504
    assert received.get(timeout=10)['event']['marker'] == 'after-timeout'


def test_proxy_binary_events_errors_and_backend_outage(gateway, functions, services):
    _, endpoint, database, api = gateway
    process, _, fn = functions
    source='''import json
def handler(event, context):
 if event['path']=='/fail': raise ValueError('failure')
 if event['path']=='/binary': return {'statusCode':202,'isBase64Encoded':True,'body':event['body'],'multiValueHeaders':{'Set-Cookie':['one=1','two=2']}}
 return {'statusCode':200,'body':json.dumps(event)}
'''
    arn=create(fn,'proxy',source)['FunctionArn']
    aid,_,rid=proxy_setup(api,'http://127.0.0.1/unused')
    api.put_integration(restApiId=aid,resourceId=rid,httpMethod='ANY',type='AWS_PROXY',integrationHttpMethod='POST',uri=f'arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/{arn}/invocations')
    api.update_rest_api(restApiId=aid,patchOperations=[{'op':'add','path':'/binaryMediaTypes/application~1octet-stream'}]);deploy(api,aid,variables={'tenant':'local'})
    url=endpoint+f'/_aws/apigateway-rest/{aid}/prod'
    response=requests.post(url+'/binary',data=b'\x00\xff',headers={'Content-Type':'application/octet-stream','Accept':'application/octet-stream'},timeout=10)
    assert response.status_code==202 and response.content==b'\x00\xff',response.text
    assert response.raw.headers.getlist('Set-Cookie')==['one=1','two=2']
    event=requests.get(url+'/orders?key=one&key=two',timeout=10).json()
    assert event['multiValueQueryStringParameters']=={'key':['one','two']} and event['stageVariables']=={'tenant':'local'}
    assert requests.get(url+'/fail',timeout=10).status_code==502
    process.kill();process.wait(timeout=10)
    assert requests.get(url+'/orders',timeout=10).status_code==502
    services('lambda','--docker','/does-not-exist')
    for endpoints in [{},{'lambda':'https://lambda.us-east-1.amazonaws.com'},{'lambda':'http://127.0.0.1:9/invalid'}]:
        publish(database.parent.parent,endpoints)
        assert requests.get(url+'/orders',timeout=10).status_code==502
    publish(database.parent.parent,services.endpoints)
    assert requests.get(url+'/orders',timeout=10).status_code==200


@pytest.mark.parametrize('kind',['TOKEN','REQUEST'])
def test_authorizers_http_backend_cache_outage_restart_and_flush(gateway, functions, services, backend, kind):
    process,endpoint,database,api=gateway
    worker,_,fn=functions
    arn=create(fn,'auth',AUTHORIZER)['FunctionArn']
    aid,_,rid=proxy_setup(api,backend+'/{proxy}')
    auth=configure(api,aid,arn,type=kind)
    protect(api,aid,rid,auth)
    api.update_integration(restApiId=aid,resourceId=rid,httpMethod='ANY',patchOperations=[{'op':'add','path':'/requestParameters/integration.request.header.X-Invocation','value':'context.authorizer.invocation'}])
    deploy(api,aid)
    url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/orders'
    assert requests.get(url,timeout=10).status_code==401
    for token,status in [('deny',403),('unauthorized',401),('error',500),('invalid',500)]:
        assert call(url,token=token).status_code==status
    first=call(url).json()['headers']['x-invocation']
    worker.kill();worker.wait(timeout=10)
    assert call(url).json()['headers']['x-invocation']==first
    assert call(url,token='uncached').status_code==500
    process.kill();process.wait(timeout=10)
    _,endpoint,_=services('apigateway');api=client(endpoint,'apigateway')
    url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/orders'
    assert call(url).json()['headers']['x-invocation']==first
    api.flush_stage_authorizers_cache(restApiId=aid,stageName='prod')
    assert call(url).status_code==500
    services('lambda','--docker','/does-not-exist')
    assert call(url).json()['headers']['x-invocation']!=first
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT remote FROM rest_gateway_backends').fetchall()==[(1,)]


@pytest.mark.parametrize('mode',['remote','local','legacy'])
def test_lambda_backend_ownership_survives_module_changes(services,emulator,tmp_path,mode):
    local=mode!='remote'
    names=['AWS_MOCK_APIGATEWAY_BINARY','AWS_MOCK_APIGATEWAY_COMBINED_BINARY']
    if mode=='legacy':names+=['AWS_MOCK_APIGATEWAY_LEGACY_BINARY']
    if any(not os.environ.get(name) for name in names):pytest.skip('Set standalone, combined and legacy gateway binaries')
    bare,combined=[os.environ[name] for name in names[:2]]
    _,remote_endpoint,_=services('lambda','--docker','/does-not-exist')
    remote=client(remote_endpoint,'lambda')
    create(remote,'ownership','def handler(event,context): return "remote"')
    original=os.environ[names[-1]] if mode=='legacy' else combined if local else bare
    process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=original)
    api=client(endpoint,'apigateway');arn='arn:aws:lambda:us-east-1:000000000000:function:ownership'
    if local:create(client(endpoint,'lambda'),'ownership','def handler(event,context): return "local"')
    fields=setup(api,arn)
    if mode=='legacy':
        with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM rest_gateway_backends').fetchone()[0]==0
    process.kill();process.wait(timeout=10)
    process,_,_=emulator(executable=bare if local else combined)
    if not local:create(client(endpoint,'lambda'),'ownership','def handler(event,context): return "local"')
    # Both the saved deployment and a new deployment preserve ownership.
    for redeploy in [False,True]:
        if redeploy:deploy(api,fields['restApiId'])
        response=post(endpoint,fields,{})
        assert response.status_code==(501 if local else 201),response.text
        if local:
            assert response.headers['x-amzn-errortype']=='GatewayException'
            assert response.json()=={'message':'Lambda module is disabled'}
        else:assert response.json()=='remote'
    with sqlite3.connect(database) as db:assert db.execute('SELECT remote FROM rest_gateway_backends').fetchall()==[(int(not local),)]
    process.kill();process.wait(timeout=10);emulator(executable=combined if local else bare)
    assert post(endpoint,fields,{}).json()==('local' if local else 'remote')


def test_custom_cross_account_region_openapi_and_binary(gateway, functions, services):
    _,endpoint,_,api=gateway
    fn=client(services.endpoints['lambda'],'lambda',account='111122223333',region='eu-west-1')
    from test_lambda_runtime import deployment
    arn=fn.create_function(FunctionName='scoped',Runtime='python3.11',Handler='app.handler',Role='arn:aws:iam::111122223333:role/test',Timeout=3,Code={'ZipFile':deployment(SOURCE)})['FunctionArn']
    fields=setup(api,arn,credentials='arn:aws:iam::111122223333:role/gateway')
    assert post(endpoint,fields,{'scope':'correct'}).json()['arn']==arn
    exported=api.get_export(restApiId=fields['restApiId'],stageName='prod',exportType='oas30',parameters={'extensions':'integrations'})['body'].read()
    copied=api.import_rest_api(body=exported)['id'];deploy(api,copied)
    assert post(endpoint,{'restApiId':copied},{'imported':True}).json()['event']=={'imported':True}
    api.update_rest_api(restApiId=fields['restApiId'],patchOperations=[{'op':'add','path':'/binaryMediaTypes/application~1octet-stream'}])
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/contentHandling','value':'CONVERT_TO_TEXT'},{'op':'add','path':'/requestTemplates/application~1octet-stream','value':'{"binary":"$input.body"}'}])
    api.update_integration_response(**fields,statusCode='201',patchOperations=[{'op':'replace','path':'/contentHandling','value':'CONVERT_TO_BINARY'},{'op':'replace','path':'/responseTemplates/application~1json','value':'$input.path("$.event.binary")'}]);deploy(api,fields['restApiId'])
    response=requests.post(address(endpoint,fields),data=b'\x00\xff',headers={'Content-Type':'application/octet-stream','Accept':'application/octet-stream'},timeout=10)
    assert response.status_code==201 and response.content==b'\x00\xff',response.text


def test_authorizer_flush_race_and_timeout_continue_without_caching(gateway, functions, backend):
    from concurrent.futures import ThreadPoolExecutor
    _,endpoint,database,api=gateway
    _,_,fn=functions
    arn=create(fn,'auth',AUTHORIZER)['FunctionArn']
    fn.update_function_configuration(FunctionName='auth',Timeout=35)
    aid,_,rid=proxy_setup(api,backend+'/{proxy}')
    auth=configure(api,aid,arn,type='REQUEST');protect(api,aid,rid,auth)
    api.update_integration(restApiId=aid,resourceId=rid,httpMethod='ANY',patchOperations=[{'op':'add','path':'/requestParameters/integration.request.header.X-Previous','value':'context.authorizer.previous'}])
    deploy(api,aid)
    url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/orders'
    with ThreadPoolExecutor() as pool:
        pending=pool.submit(call,url,token='race',mode='sleep')
        for _ in range(200):
            with sqlite3.connect(database) as db:started=db.execute('SELECT count(*) FROM rest_gateway_authorizer_generations').fetchone()[0]
            if started:break
            time.sleep(.01)
        assert started
        api.flush_stage_authorizers_cache(restApiId=aid,stageName='prod')
        assert pending.result(timeout=10).status_code==201
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM rest_gateway_authorizer_cache').fetchone()[0]==0
    started=time.monotonic()
    assert call(url,token='deadline',mode='timeout').status_code==500
    assert 28<=time.monotonic()-started<34
    time.sleep(2)
    assert call(url,token='finished').json()['headers']['x-previous']==['timeout']
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM rest_gateway_authorizer_cache').fetchone()[0]==1
