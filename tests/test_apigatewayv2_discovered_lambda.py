"""HTTP API Lambda execution and request authorization across independent owners."""
from concurrent.futures import ThreadPoolExecutor
import base64
import json
import os
import sqlite3
import time

import pytest
import requests

from test_discovered_logs import services
from botocore.exceptions import ClientError
from test_apigatewayv2_runtime import backend, send
from test_apigatewayv2_request_authorizer import AUTHORIZER, ECHO, configure, call, context
from test_apigateway_lambda_custom import callbacks
from test_lambda_runtime import create, deployment
from test_service_discovery import publish
from test_sns import client

SOURCE='''import json,time,urllib.request
def handler(event,context):
 mode=(event.get('queryStringParameters') or {}).get('mode','echo')
 if mode=='error': raise ValueError('requested failure')
 if mode=='invalid': return {'statusCode':200,'body':{'invalid':'object'}}
 if mode=='binary': return {'statusCode':206,'body':'AP8=','isBase64Encoded':True,'cookies':['one=1','two=2'],'multiValueHeaders':{'Set-Cookie':['one=1','two=2']}}
 if mode=='integer': return 123456789012345678901234567890
 if mode=='long': time.sleep(5.5)
 if mode=='callback':
  time.sleep(.3)
  req=urllib.request.Request(event['headers']['x-callback'],data=json.dumps({'version':context.function_version,'event':event}).encode(),headers={'Content-Type':'application/json'})
  with urllib.request.urlopen(req,timeout=5) as response: response.read()
 value={'event':event,'version':context.function_version,'arn':context.invoked_function_arn}
 if event['version']=='1.0': return {'statusCode':200,'body':json.dumps(value)}
 return value
'''


@pytest.fixture
def gateway(services):
    process,endpoint,database=services('apigatewayv2')
    return process,endpoint,database,client(endpoint,'apigatewayv2')


@pytest.fixture
def functions(services):
    process,endpoint,database=services('lambda','--docker','/does-not-exist')
    return process,endpoint,database,client(endpoint,'lambda')


@pytest.mark.parametrize('version',['1.0','2.0'])
def test_payload_binary_headers_aliases_stage_snapshots_and_openapi(gateway,functions,version):
    _,_,database,api=gateway;_,_,_,fn=functions
    create(fn,'proxy',SOURCE,Publish=True)
    arn=fn.create_alias(FunctionName='proxy',Name='live',FunctionVersion='1')['AliasArn']
    created=api.create_api(Name='payload',ProtocolType='HTTP');aid=created['ApiId'];url=created['ApiEndpoint']
    iid=api.create_integration(ApiId=aid,IntegrationType='AWS_PROXY',IntegrationMethod='POST',IntegrationUri=arn,PayloadFormatVersion=version)['IntegrationId']
    api.create_route(ApiId=aid,RouteKey='ANY /orders/{id}',Target='integrations/'+iid)
    api.create_stage(ApiId=aid,StageName='prod',AutoDeploy=True,StageVariables={'tenant':'local'})
    status,_,body=send(url+'/prod/orders/a%2Fb?dup=one&dup=two',method='POST',headers=[('Content-Type','application/octet-stream'),('X-Duplicate','one'),('X-Duplicate','two')],body=b'\x00\xff')
    value=json.loads(body);assert status==200,value
    event=value['event'];assert value['version']=='1' and value['arn']==arn
    assert event['pathParameters']=={'id':'a/b'} and event['stageVariables']=={'tenant':'local'}
    assert event['version']==version and base64.b64decode(event['body'])==b'\x00\xff' and event['isBase64Encoded']
    if version=='1.0':
        assert event['multiValueHeaders']['x-duplicate']==['one','two']
        assert event['multiValueQueryStringParameters']=={'dup':['one','two']}
    else:assert event['headers']['x-duplicate']=='one,two' and event['queryStringParameters']=={'dup':'one,two'}
    response=requests.get(url+'/prod/orders/1?mode=binary',timeout=10)
    assert response.status_code==206 and response.content==b'\x00\xff'
    assert response.raw.headers.getlist('Set-Cookie')==['one=1','two=2']
    snapshot=api.get_stage(ApiId=aid,StageName='prod')['DeploymentId']
    api.create_stage(ApiId=aid,StageName='manual',DeploymentId=snapshot)
    changed='2.0' if version=='1.0' else '1.0'
    api.update_integration(ApiId=aid,IntegrationId=iid,PayloadFormatVersion=changed)
    assert requests.get(url+'/prod/orders/1',timeout=10).json()['event']['version']==changed
    assert requests.get(url+'/manual/orders/1',timeout=10).json()['event']['version']==version
    exported=api.export_api(ApiId=aid,StageName='manual',OutputType='JSON',Specification='OAS30',IncludeExtensions=True)['body'].read()
    copied=api.import_api(Body=exported.decode());api.create_stage(ApiId=copied['ApiId'],StageName='$default',AutoDeploy=True)
    assert requests.get(copied['ApiEndpoint']+'/orders/1',timeout=10).json()['event']['version']==version
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT remote FROM apigateway_lambda_backends').fetchall()==[(1,),(1,)]
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='lambda_functions'").fetchone()


def test_quick_create_errors_long_calls_timeout_and_version_pin(gateway,functions,callbacks):
    _,_,_,api=gateway;_,_,_,fn=functions;callback,received=callbacks
    create(fn,'quick',SOURCE);fn.update_function_configuration(FunctionName='quick',Timeout=10)
    version=fn.publish_version(FunctionName='quick')['Version']
    arn=fn.create_alias(FunctionName='quick',Name='live',FunctionVersion=version)['AliasArn']
    created=api.create_api(Name='quick',ProtocolType='HTTP',Target=arn);aid=created['ApiId'];url=created['ApiEndpoint']
    assert requests.get(url+'?mode=integer',timeout=10).json()==123456789012345678901234567890
    for mode in ['error','invalid']:assert requests.get(url+'?mode='+mode,timeout=10).status_code==502
    started=time.monotonic();assert requests.get(url+'?mode=long',timeout=15).status_code==200
    assert time.monotonic()-started>=5.5
    iid=api.get_integrations(ApiId=aid)['Items'][0]['IntegrationId']
    api.update_integration(ApiId=aid,IntegrationId=iid,TimeoutInMillis=50)
    assert requests.get(url+'?mode=callback',headers={'X-Callback':callback},timeout=5).status_code==504
    fn.update_function_configuration(FunctionName='quick',Description='second');second=fn.publish_version(FunctionName='quick')['Version']
    fn.update_alias(FunctionName='quick',Name='live',FunctionVersion=second)
    assert received.get(timeout=10)['version']==version
    api.update_integration(ApiId=aid,IntegrationId=iid,TimeoutInMillis=30000)
    assert requests.get(url,timeout=10).json()['version']==second


@pytest.mark.parametrize('version',['1.0','2.0'])
def test_authorizer_policies_simple_results_cache_outages_restart_and_reset(gateway,functions,services,backend,version):
    process,endpoint,database,api=gateway;worker,_,_,fn=functions
    arn=create(fn,'auth',AUTHORIZER)['FunctionArn']
    created=api.create_api(Name='protected',ProtocolType='HTTP',Target=backend);aid=created['ApiId'];url=created['ApiEndpoint']+'/orders'
    auth=configure(api,aid,arn,AuthorizerPayloadFormatVersion=version,EnableSimpleResponses=version=='2.0')
    route=api.get_routes(ApiId=aid)['Items'][0]['RouteId'];api.update_route(ApiId=aid,RouteId=route,AuthorizationType='CUSTOM',AuthorizerId=auth)
    assert requests.get(url,timeout=5).status_code==401
    mode='policy-exact' if version=='1.0' else 'allow'
    assert call(url,mode=mode).status_code==201
    with sqlite3.connect(database) as db:
        document=json.loads(db.execute('SELECT document FROM apigateway_authorizer_cache').fetchone()[0]);event=json.loads(document['context']['event'])
    assert event['version']==version and 'body' not in event and 'isBase64Encoded' not in event
    assert event['identitySource']==('secret-token' if version=='1.0' else ['secret-token'])
    if version=='1.0':assert call(created['ApiEndpoint']+'/different',mode=mode).status_code==403
    worker.kill();worker.wait(timeout=10)
    assert call(url,mode=mode).status_code==201
    assert call(url,token='uncached').status_code==500
    process.kill();process.wait(timeout=10);services('apigatewayv2')
    assert call(url,mode=mode).status_code==201
    api.reset_authorizers_cache(ApiId=aid,StageName='$default')
    assert call(url,mode=mode).status_code==500
    services('lambda','--docker','/does-not-exist')
    assert call(url,mode=mode).status_code==201
    api.update_authorizer(ApiId=aid,AuthorizerId=auth,AuthorizerResultTtlInSeconds=0)
    for failed,status in [('unauthorized',401),('error',500),('invalid',500),('policy-deny',403)]:
        assert call(url,mode=failed).status_code==status
    with sqlite3.connect(database) as db:assert db.execute('SELECT remote FROM apigateway_lambda_backends').fetchall()==[(1,)]


def test_authorizer_context_reaches_separate_lambda_with_exact_numbers(gateway,functions):
    _,_,_,api=gateway;_,_,_,fn=functions
    auth=create(fn,'auth',AUTHORIZER.replace("'number':7","'number':123456789012345678901234567890"))['FunctionArn']
    echo=create(fn,'echo',ECHO)['FunctionArn']
    created=api.create_api(Name='context',ProtocolType='HTTP',Target=echo);aid=created['ApiId']
    auth=configure(api,aid,auth);route=api.get_routes(ApiId=aid)['Items'][0]['RouteId']
    api.update_route(ApiId=aid,RouteId=route,AuthorizationType='CUSTOM',AuthorizerId=auth)
    value=context(call(created['ApiEndpoint']+'/orders'))
    assert value['nested']['number']==123456789012345678901234567890
    assert value['claims']=={'sub':'developer'}


def test_authorizer_reset_race_and_deadline_preserve_execution(gateway,functions,backend):
    _,_,database,api=gateway;_,_,_,fn=functions
    source='''import time
completed='initial'
def handler(event,context):
 global completed
 mode=event['headers'].get('x-mode','allow')
 previous=completed
 if mode=='sleep': time.sleep(1)
 if mode=='timeout': time.sleep(11)
 completed=mode
 return {'isAuthorized':True,'context':{'previous':previous}}
'''
    arn=create(fn,'deadline',source)['FunctionArn'];fn.update_function_configuration(FunctionName='deadline',Timeout=15)
    created=api.create_api(Name='deadline',ProtocolType='HTTP',Target=backend);aid=created['ApiId'];url=created['ApiEndpoint']+'/orders'
    auth=configure(api,aid,arn);route=api.get_routes(ApiId=aid)['Items'][0]['RouteId']
    api.update_route(ApiId=aid,RouteId=route,AuthorizationType='CUSTOM',AuthorizerId=auth)
    with ThreadPoolExecutor() as pool:
        pending=pool.submit(call,url,mode='sleep')
        for _ in range(200):
            with sqlite3.connect(database) as db:started=db.execute('SELECT count(*) FROM apigateway_authorizer_generations').fetchone()[0]
            if started:break
            time.sleep(.01)
        assert started
        api.reset_authorizers_cache(ApiId=aid,StageName='$default')
        assert pending.result(timeout=10).status_code==201
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM apigateway_authorizer_cache').fetchone()[0]==0
    started=time.monotonic();assert call(url,mode='timeout',token='deadline').status_code==500
    assert 9<=time.monotonic()-started<13
    time.sleep(2);assert call(url,token='finished').status_code==201
    with sqlite3.connect(database) as db:
        rows=db.execute('SELECT document FROM apigateway_authorizer_cache').fetchall()
        assert len(rows)==1 and json.loads(rows[0][0])['context']['previous']=='timeout'


def test_scope_and_invalid_or_missing_discovery_fail_closed(gateway,functions,services,tmp_path):
    _,_,_,api=gateway;worker,endpoint,_,_=functions
    fn=client(endpoint,'lambda',account='111222333444',region='eu-west-1')
    arn=fn.create_function(FunctionName='scoped',Runtime='python3.11',Handler='app.handler',Role='arn:aws:iam::111222333444:role/test',Timeout=3,Code={'ZipFile':deployment(ECHO)})['FunctionArn']
    foreign=api.create_api(Name='wrong-scope',ProtocolType='HTTP',Target=arn)
    assert requests.get(foreign['ApiEndpoint'],timeout=10).status_code==502
    scoped=client(gateway[1],'apigatewayv2',account='111222333444',region='eu-west-1')
    created=scoped.create_api(Name='scoped',ProtocolType='HTTP',Target=arn);url=created['ApiEndpoint']
    assert requests.get(url,timeout=10).status_code==200
    worker.kill();worker.wait(timeout=10);assert requests.get(url,timeout=10).status_code==502
    services('lambda','--docker','/does-not-exist')
    for endpoints in [{},{'lambda':'https://lambda.eu-west-1.amazonaws.com'},{'lambda':'http://127.0.0.1:9/invalid'}]:
        publish(tmp_path,endpoints);assert requests.get(url,timeout=10).status_code==502
    publish(tmp_path,services.endpoints);assert requests.get(url,timeout=10).status_code==200


@pytest.mark.parametrize('mode',['remote','local','legacy'])
def test_lambda_authority_survives_module_changes_and_redeployments(services,emulator,tmp_path,mode):
    names=['AWS_MOCK_APIGATEWAYV2_BINARY','AWS_MOCK_HTTP_COMBINED_BINARY']
    if mode=='legacy':names+=['AWS_MOCK_HTTP_LEGACY_BINARY']
    if any(not os.environ.get(name) for name in names):pytest.skip('Set standalone, combined and legacy HTTP gateway binaries')
    bare,combined=[os.environ[name] for name in names[:2]];local=mode!='remote'
    _,owner,_=services('lambda','--docker','/does-not-exist')
    arn=create(client(owner,'lambda'),'ownership','def handler(event,context): return "remote"')['FunctionArn']
    original=os.environ[names[-1]] if mode=='legacy' else combined if local else bare
    process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=original)
    if local:create(client(endpoint,'lambda'),'ownership','def handler(event,context): return "local"')
    api=client(endpoint,'apigatewayv2');created=api.create_api(Name='ownership',ProtocolType='HTTP',Target=arn);aid=created['ApiId'];url=created['ApiEndpoint']
    if mode=='legacy':
        with sqlite3.connect(database) as db:assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='apigateway_lambda_backends'").fetchone()
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=bare if local else combined)
    if not local:create(client(endpoint,'lambda'),'ownership','def handler(event,context): return "local"')
    for redeploy in [False,True]:
        if redeploy:api.update_api(ApiId=aid,Description='redeployed')
        response=requests.get(url,timeout=10)
        assert response.status_code==(501 if local else 200),response.text
        if local:assert response.json()=={'message':'Lambda module is disabled'}
        else:assert response.text=='remote'
    with sqlite3.connect(database) as db:assert db.execute('SELECT remote FROM apigateway_lambda_backends').fetchall()==[(int(not local),)]
    process.kill();process.wait(timeout=10);emulator(executable=combined if local else bare)
    assert requests.get(url,timeout=10).text==('local' if local else 'remote')
    api.delete_api(ApiId=aid)
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM apigateway_lambda_backends').fetchone()[0]==0


def test_binding_failures_roll_back_quick_create_and_authorizer_autodeployment(gateway,functions,backend):
    _,_,database,api=gateway;_,_,_,fn=functions
    arn=create(fn,'auth',AUTHORIZER)['FunctionArn']
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER reject_binding BEFORE INSERT ON apigateway_lambda_backends BEGIN SELECT RAISE(FAIL,'binding failed'); END")
    with pytest.raises(ClientError,match='Database operation failed'):api.create_api(Name='failed',ProtocolType='HTTP',Target=arn)
    assert api.get_apis()['Items']==[]
    created=api.create_api(Name='http',ProtocolType='HTTP',Target=backend);aid=created['ApiId']
    auth=configure(api,aid,arn);route=api.get_routes(ApiId=aid)['Items'][0]['RouteId']
    with pytest.raises(ClientError,match='Database operation failed'):api.update_route(ApiId=aid,RouteId=route,AuthorizationType='CUSTOM',AuthorizerId=auth)
    assert api.get_route(ApiId=aid,RouteId=route)['AuthorizationType']=='NONE'
    assert requests.get(created['ApiEndpoint'],timeout=10).status_code==201
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM apigateway_lambda_backends').fetchone()[0]==0
        db.execute('DROP TRIGGER reject_binding')
    api.update_route(ApiId=aid,RouteId=route,AuthorizationType='CUSTOM',AuthorizerId=auth)
    assert call(created['ApiEndpoint']).status_code==201
