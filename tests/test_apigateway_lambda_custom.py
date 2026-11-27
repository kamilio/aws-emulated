import base64
import json
import os
import queue
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests
from test_apigateway import start, deploy
from test_lambda_runtime import create, deployment
from test_sns import client

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1', reason='Requires native Lambda runtime')

SOURCE = '''import json,time,urllib.request
def handler(event,context):
 if not isinstance(event,dict): return event
 if '_fail' in event: raise ValueError(event['_fail'])
 if event.get('_sleep'): time.sleep(event['_sleep'])
 if event.get('_callback'):
  req=urllib.request.Request(event['_callback'],data=json.dumps({'event':event,'version':context.function_version}).encode(),headers={'Content-Type':'application/json'})
  with urllib.request.urlopen(req,timeout=5) as response: response.read()
 if event.get('error_shaped'): return {'errorMessage':'a success','errorType':'Data'}
 return {'event':event,'version':context.function_version,'arn':context.invoked_function_arn,'custom':context.client_context.custom if context.client_context else None}
'''


def setup(api,arn,**kwargs):
    created=api.create_rest_api(name='custom-lambda');fields=dict(restApiId=created['id'],resourceId=created['rootResourceId'],httpMethod='POST')
    api.put_method(**fields,authorizationType='NONE')
    api.put_integration(**fields,type='AWS',integrationHttpMethod='POST',uri=f'arn:aws:apigateway:{arn.split(":")[3]}:lambda:path/2015-03-31/functions/{arn}/invocations',**kwargs)
    api.put_method_response(**fields,statusCode='201',responseParameters={'method.response.header.X-Version':False,'method.response.header.Content-Type':False})
    api.put_integration_response(**fields,statusCode='201',responseTemplates={'application/json':''},responseParameters={'method.response.header.X-Version':'integration.response.header.x-amz-executed-version','method.response.header.Content-Type':"'application/json'"})
    deploy(api,fields['restApiId']);return fields


def address(endpoint,fields):return endpoint+f'/_aws/apigateway-rest/{fields["restApiId"]}/prod/'


@pytest.fixture
def callbacks():
    received=queue.Queue()
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            received.put(json.loads(self.rfile.read(int(self.headers['Content-Length']))))
            self.send_response(204);self.end_headers()
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler);thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    yield 'http://'+os.environ.get('AWS_MOCK_LAMBDA_RUNTIME_HOST','127.0.0.1')+':'+str(server.server_port),received
    server.shutdown();server.server_close();thread.join(timeout=5)


def test_custom_lambda_templates_results_errors_and_binary(emulator,name):
    _,endpoint,_=start(emulator);api=client(endpoint,'apigateway');functions=client(endpoint,'lambda');fn=create(functions,name,source=SOURCE)
    fields=setup(api,fn['FunctionArn'],requestTemplates={'application/json':'{"message":$input.json("$.message"),"method":"$context.httpMethod","environment":"$stageVariables.environment"}'},requestParameters={'integration.request.header.X-Amz-Client-Context':"'"+base64.b64encode(json.dumps({'custom':{'from':'gateway'}}).encode()).decode()+"'"})
    deploy(api,fields['restApiId'],variables={'environment':'local'});url=address(endpoint,fields)
    response=requests.post(url,json={'message':'quoted " & ☃'},timeout=40)
    assert response.status_code==201,response.text
    assert response.json()['event']=={'message':'quoted " & ☃','method':'POST','environment':'local'}
    assert response.json()['custom']=={'from':'gateway'} and response.headers['X-Version']=='$LATEST'
    assert len(response.raw.headers.getlist('Content-Type'))==1
    api.update_integration(**fields,patchOperations=[{'op':'remove','path':'/requestTemplates/application~1json'}])
    api.put_method_response(**fields,statusCode='400')
    api.put_integration_response(**fields,statusCode='400',selectionPattern='(?s).*',responseTemplates={'application/json':'{"failure":$input.json("$.errorMessage"),"kind":$input.json("$.errorType")}'})
    deploy(api,fields['restApiId'])
    for payload in [None,True,123,'string',[1,'two']]:
        response=requests.post(url,data=json.dumps(payload),headers={'Content-Type':'application/json'},timeout=10)
        assert response.status_code==201 and response.json()==payload,response.text
    response=requests.post(url,json={'error_shaped':True},timeout=10)
    assert response.status_code==201 and response.json()['errorMessage']=='a success'
    for message in ['Malformed order','multiline\nerror','']:
        response=requests.post(url,json={'_fail':message},timeout=10)
        assert response.status_code==400 and response.json()=={'failure':message,'kind':'ValueError'},response.text
    assert requests.post(url,data='invalid json',timeout=5).status_code==500
    assert requests.post(url,data=json.dumps('x'*(6*1024*1024)),headers={'Content-Type':'application/json'},timeout=10).status_code==500
    api.update_rest_api(restApiId=fields['restApiId'],patchOperations=[{'op':'add','path':'/binaryMediaTypes/application~1octet-stream'}])
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/contentHandling','value':'CONVERT_TO_TEXT'},{'op':'add','path':'/requestTemplates/application~1octet-stream','value':'{"binary":"$input.body"}'}])
    api.update_integration_response(**fields,statusCode='201',patchOperations=[{'op':'replace','path':'/contentHandling','value':'CONVERT_TO_BINARY'},{'op':'replace','path':'/responseTemplates/application~1json','value':'$input.path("$.event.binary")'}]);deploy(api,fields['restApiId'])
    response=requests.post(url,data=b'\x00\xff',headers={'Content-Type':'application/octet-stream','Accept':'application/octet-stream'},timeout=10)
    assert response.status_code==201 and response.content==b'\x00\xff',response.content
    api.delete_rest_api(restApiId=fields['restApiId']);functions.delete_function(FunctionName=name)


def test_custom_lambda_alias_scope_openapi_deployment_restart(emulator,name):
    process,endpoint,_=start(emulator);api=client(endpoint,'apigateway');functions=client(endpoint,'lambda',account='111111111111',region='eu-west-1')
    fn=functions.create_function(FunctionName=name,Runtime='python3.11',Handler='app.handler',Role='arn:aws:iam::111111111111:role/test',MemorySize=256,Timeout=3,Code={'ZipFile':deployment(SOURCE)},Publish=True);arn=fn['FunctionArn'].removesuffix(':1')
    alias=functions.create_alias(FunctionName=name,Name='live',FunctionVersion='1')['AliasArn']
    fields=setup(api,alias,credentials='arn:aws:iam::111111111111:role/gateway');url=address(endpoint,fields)
    assert requests.post(url,json={'first':True},timeout=40).json()['version']=='1'
    exported=api.get_export(restApiId=fields['restApiId'],stageName='prod',exportType='oas30',parameters={'extensions':'integrations'})['body'].read()
    copied=api.import_rest_api(body=exported)['id'];deploy(api,copied)
    assert requests.post(endpoint+f'/_aws/apigateway-rest/{copied}/prod/',json={},timeout=10).json()['arn']==alias
    functions.update_function_configuration(FunctionName=name,Description='second');second=functions.publish_version(FunctionName=name)['Version']
    functions.update_alias(FunctionName=name,Name='live',FunctionVersion=second)
    assert requests.post(url,json={},timeout=40).json()['version']==second
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/uri','value':f'arn:aws:apigateway:eu-west-1:lambda:path/2015-03-31/functions/{arn}:1/invocations'}])
    assert requests.post(url,json={},timeout=10).json()['version']==second
    process.kill();process.wait(timeout=10);start(emulator)
    assert requests.post(url,json={},timeout=40).json()['version']==second
    deploy(api,fields['restApiId']);assert requests.post(url,json={},timeout=40).json()['version']=='1'
    functions.delete_function(FunctionName=name)
    assert requests.post(url,json={},timeout=10).status_code==500
    for aid in [fields['restApiId'],copied]:api.delete_rest_api(restApiId=aid)


def test_custom_lambda_async_persistence_alias_pin_rollback_and_timeout(emulator,name,callbacks):
    process,endpoint,database=start(emulator);api=client(endpoint,'apigateway');functions=client(endpoint,'lambda');callback,received=callbacks
    fn=create(functions,name,source=SOURCE,Publish=True);alias=functions.create_alias(FunctionName=name,Name='live',FunctionVersion='1')['AliasArn']
    fields=setup(api,alias,requestParameters={'integration.request.header.X-Amz-Invocation-Type':"'Event'"});url=address(endpoint,fields)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER delay_custom_event AFTER INSERT ON lambda_events BEGIN UPDATE lambda_events SET available=available+3600 WHERE id=NEW.id; END")
    assert requests.post(url,json={'oversized':'x'*(1024*1024)},timeout=10).status_code==500
    response=requests.post(url,json={'_callback':callback,'marker':'durable'},timeout=5)
    assert response.status_code==201 and response.content==b'',response.text
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT executed_version FROM lambda_events').fetchall()==[('1',)]
        db.execute("CREATE TRIGGER reject_custom_event BEFORE INSERT ON lambda_events BEGIN SELECT RAISE(FAIL,'event failed'); END")
    assert requests.post(url,json={'marker':'rejected'},timeout=5).status_code==500
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM lambda_events').fetchone()[0]==1
        db.execute('DROP TRIGGER reject_custom_event')
    functions.update_function_configuration(FunctionName=name,Description='second');version=functions.publish_version(FunctionName=name)['Version'];functions.update_alias(FunctionName=name,Name='live',FunctionVersion=version)
    process.kill();process.wait(timeout=10);start(emulator)
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER delay_custom_event');db.execute('UPDATE lambda_events SET available=0')
    delivered=received.get(timeout=40);assert delivered['version']=='1' and delivered['event']['marker']=='durable'
    api.update_integration(**fields,patchOperations=[{'op':'remove','path':'/requestParameters/integration.request.header.X-Amz-Invocation-Type'}]);deploy(api,fields['restApiId'])
    assert requests.post(url,json={},timeout=40).json()['version']==version
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/timeoutInMillis','value':'50'}]);deploy(api,fields['restApiId'])
    assert requests.post(url,json={'_sleep':.3,'_callback':callback,'marker':'after-timeout'},timeout=5).status_code==504
    assert received.get(timeout=15)['event']['marker']=='after-timeout'
    api.delete_rest_api(restApiId=fields['restApiId']);functions.delete_function(FunctionName=name)


@pytest.mark.skipif(not os.environ.get('AWS_MOCK_APIGATEWAY_ONLY_BINARY'),reason='Requires REST-only executable')
def test_custom_lambda_module_removal_preserves_function_and_integration(emulator,name):
    process,endpoint,_=start(emulator);api=client(endpoint,'apigateway');functions=client(endpoint,'lambda');fn=create(functions,name,source=SOURCE)
    fields=setup(api,fn['FunctionArn']);url=address(endpoint,fields)
    assert requests.post(url,json={'retained':True},timeout=40).json()['event']=={'retained':True}
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=os.environ['AWS_MOCK_APIGATEWAY_ONLY_BINARY'])
    assert requests.post(url,json={},timeout=5).status_code==501
    assert api.get_integration(**fields)['type']=='AWS'
    process.kill();process.wait(timeout=10);start(emulator)
    assert requests.post(url,json={'restored':True},timeout=40).json()['event']=={'restored':True}
    api.delete_rest_api(restApiId=fields['restApiId']);functions.delete_function(FunctionName=name)
