import base64
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests
from test_apigateway import deploy, start
from test_apigateway_mock import setup as mock_setup
from test_apigatewayv2 import error
from test_sns import client

BINARY=b'\x89PNG\xff\xd8\x00\x01\xfe\x7f'
ENCODED=base64.b64encode(BINARY)


@pytest.fixture
def binary_backend():
    state={'body':b'{"ok":true}','content_type':'application/json','status':200,'requests':[],'delay':0}
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            state['requests'].append({'body':self.rfile.read(int(self.headers.get('Content-Length',0))),'path':self.path,'headers':dict(self.headers)})
            time.sleep(state['delay'])
            self.send_response(state['status']);self.send_header('Content-Type',state['content_type']);self.send_header('X-Backend','received');self.send_header('Content-Length',str(len(state['body'])));self.end_headers()
            try:self.wfile.write(state['body'])
            except (BrokenPipeError,ConnectionResetError):pass
        do_GET=do_POST
        def log_message(self,*args):pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler);thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    state['url']=f'http://127.0.0.1:{server.server_port}'
    try:yield state
    finally:server.shutdown();server.server_close();thread.join(timeout=5)


def setup(api,backend):
    created=api.create_rest_api(name='binary-http',binaryMediaTypes=['image/png']);aid=created['id'];rid=created['rootResourceId']
    fields=dict(restApiId=aid,resourceId=rid,httpMethod='POST')
    api.put_method(**fields,authorizationType='NONE')
    api.put_integration(**fields,type='HTTP',integrationHttpMethod='POST',uri=backend['url'])
    api.put_method_response(**fields,statusCode='200',responseParameters={'method.response.header.Content-Type':False,'method.response.header.X-Result':False})
    api.put_integration_response(**fields,statusCode='200',responseParameters={'method.response.header.Content-Type':'integration.response.header.Content-Type','method.response.header.X-Result':'integration.response.header.X-Backend'})
    return fields


def test_http_request_binary_conversions_templates_and_failure(emulator,binary_backend):
    _,endpoint,_=start(emulator);api=client(endpoint,'apigateway');fields=setup(api,binary_backend);aid=fields['restApiId']
    url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/'
    rows=[('image/png',BINARY,None,BINARY),('image/png',BINARY,'CONVERT_TO_BINARY',BINARY),('image/png',BINARY,'CONVERT_TO_TEXT',ENCODED),
          ('text/plain',ENCODED,None,ENCODED),('text/plain',ENCODED,'CONVERT_TO_BINARY',BINARY),('text/plain',ENCODED,'CONVERT_TO_TEXT',ENCODED)]
    for media,payload,handling,expected in rows:
        patches=[{'op':'replace','path':'/contentHandling','value':handling}] if handling else [{'op':'remove','path':'/contentHandling'}]
        api.update_integration(**fields,patchOperations=patches);deploy(api,aid)
        response=requests.post(url,data=payload,headers={'Content-Type':media+'; charset=utf-8'},timeout=5)
        assert response.status_code==200 and binary_backend['requests'][-1]['body']==expected,(media,handling,response.text)
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/contentHandling','value':'CONVERT_TO_TEXT'},{'op':'add','path':'/requestTemplates/image~1png','value':'{"data":"$input.body"}'}]);deploy(api,aid)
    assert requests.post(url,data=BINARY,headers={'Content-Type':'image/png'},timeout=5).status_code==200
    assert json.loads(binary_backend['requests'][-1]['body'])=={'data':ENCODED.decode()}
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/contentHandling','value':'CONVERT_TO_BINARY'},{'op':'add','path':'/requestTemplates/text~1plain','value':'$input.body'}]);deploy(api,aid)
    assert requests.post(url,data=ENCODED,headers={'Content-Type':'text/plain'},timeout=5).status_code==200
    assert binary_backend['requests'][-1]['body']==BINARY
    before=len(binary_backend['requests'])
    assert requests.post(url,data='invalid base64!',headers={'Content-Type':'text/plain'},timeout=5).status_code==500
    assert len(binary_backend['requests'])==before
    error('BadRequestException',api.update_integration,**fields,patchOperations=[{'op':'replace','path':'/contentHandling','value':'UNKNOWN'}])
    assert api.get_integration(**fields)['contentHandling']=='CONVERT_TO_BINARY'
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/contentHandling','value':''}])
    assert 'contentHandling' not in api.get_integration(**fields)
    # Working conversion changes do not replace deployed behavior until redeployment.
    assert requests.post(url,data=ENCODED,headers={'Content-Type':'text/plain'},timeout=5).status_code==200
    assert binary_backend['requests'][-1]['body']==BINARY
    deploy(api,aid)
    assert requests.post(url,data=ENCODED,headers={'Content-Type':'text/plain'},timeout=5).status_code==200
    assert binary_backend['requests'][-1]['body']==ENCODED
    api.delete_rest_api(restApiId=aid)


def test_http_response_conversion_table_accept_and_templates(emulator,binary_backend):
    _,endpoint,_=start(emulator);api=client(endpoint,'apigateway');fields=setup(api,binary_backend);aid=fields['restApiId']
    url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/'
    rows=[('text/plain',ENCODED,'text/plain',None,ENCODED),('text/plain',ENCODED,'text/plain','CONVERT_TO_BINARY',BINARY),('text/plain',ENCODED,'text/plain','CONVERT_TO_TEXT',ENCODED),
          ('text/plain',ENCODED,'image/png',None,BINARY),('text/plain',ENCODED,'image/png','CONVERT_TO_BINARY',BINARY),('text/plain',ENCODED,'image/png','CONVERT_TO_TEXT',ENCODED),
          ('image/png',BINARY,'text/plain',None,ENCODED),('image/png',BINARY,'text/plain','CONVERT_TO_BINARY',BINARY),('image/png',BINARY,'text/plain','CONVERT_TO_TEXT',ENCODED),
          ('image/png',BINARY,'image/png',None,BINARY),('image/png',BINARY,'image/png','CONVERT_TO_BINARY',BINARY),('image/png',BINARY,'image/png','CONVERT_TO_TEXT',ENCODED)]
    for media,payload,accept,handling,expected in rows:
        binary_backend.update(body=payload,content_type=media)
        patch={'op':'replace','path':'/contentHandling','value':handling} if handling else {'op':'remove','path':'/contentHandling'}
        api.update_integration_response(**fields,statusCode='200',patchOperations=[patch]);deploy(api,aid)
        response=requests.post(url,headers={'Accept':accept},timeout=5)
        assert response.status_code==200 and response.content==expected,(media,accept,handling,response.content)
        assert response.headers['X-Result']=='received' and response.headers['Content-Type']==media
    binary_backend.update(body=ENCODED,content_type='text/plain')
    api.update_integration_response(**fields,statusCode='200',patchOperations=[{'op':'remove','path':'/contentHandling'}]);deploy(api,aid)
    assert requests.post(url,headers={'Accept':'text/plain, image/png'},timeout=5).content==ENCODED
    assert requests.post(url,headers={'Accept':'image/png, text/plain'},timeout=5).content==BINARY
    binary_backend['body']=b'not base64!'
    assert requests.post(url,headers={'Accept':'image/png'},timeout=5).status_code==500
    binary_backend.update(body=BINARY,content_type='image/png')
    api.update_integration_response(**fields,statusCode='200',patchOperations=[{'op':'replace','path':'/contentHandling','value':'CONVERT_TO_TEXT'},{'op':'add','path':'/responseTemplates/application~1json','value':'{"bytes":"$input.body"}'}]);deploy(api,aid)
    assert requests.post(url,timeout=5).json()=={'bytes':ENCODED.decode()}
    binary_backend.update(body=b'ignored',content_type='text/plain')
    api.update_integration_response(**fields,statusCode='200',patchOperations=[{'op':'replace','path':'/contentHandling','value':'CONVERT_TO_BINARY'},{'op':'replace','path':'/responseTemplates/application~1json','value':ENCODED.decode()}]);deploy(api,aid)
    assert requests.post(url,timeout=5).content==BINARY
    exported=api.get_export(restApiId=aid,stageName='prod',exportType='oas30',parameters={'extensions':'integrations'})['body'].read()
    copied=api.import_rest_api(body=exported)['id'];deploy(api,copied)
    assert requests.post(endpoint+f'/_aws/apigateway-rest/{copied}/prod/',timeout=5).content==BINARY
    api.delete_rest_api(restApiId=copied)
    api.delete_rest_api(restApiId=aid)


def test_http_mapping_status_isolation_deployment_and_restart(emulator,binary_backend):
    process,endpoint,_=start(emulator);api=client(endpoint,'apigateway');fields=setup(api,binary_backend);aid=fields['restApiId']
    api.update_method(**fields,patchOperations=[{'op':'add','path':'/requestParameters/method.request.querystring.input','value':'false'}])
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/uri','value':binary_backend['url']+'/mapped/{name}?fixed=yes'},
        {'op':'add','path':'/requestParameters/integration.request.path.name','value':"'two words'"},
        {'op':'add','path':'/requestParameters/integration.request.querystring.output','value':'method.request.querystring.input'},
        {'op':'add','path':'/requestParameters/integration.request.header.X-Mapped','value':'stageVariables.environment'}])
    api.put_method_response(**fields,statusCode='502')
    api.put_integration_response(**fields,statusCode='502',selectionPattern='5[0-9]{2}',responseTemplates={'application/json':'{"failed":true}'})
    deploy(api,aid,variables={'environment':'local'});url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/'
    response=requests.post(url+'?input=hello&secret=hidden',data='body',headers={'Authorization':'private','Cookie':'secret=1','X-Unmapped':'hidden'},timeout=5)
    assert response.status_code==200 and response.json()=={'ok':True}
    sent=binary_backend['requests'][-1];assert sent['path']=='/mapped/two%20words?fixed=yes&output=hello'
    headers={k.lower():v for k,v in sent['headers'].items()}
    assert headers['x-mapped']=='local' and not {'authorization','cookie','x-unmapped'} & headers.keys()
    assert 'x-backend' not in response.headers
    binary_backend['status']=503
    response=requests.post(url,timeout=5);assert response.status_code==502 and response.json()=={'failed':True}
    api.update_integration_response(**fields,statusCode='502',patchOperations=[{'op':'replace','path':'/responseTemplates/application~1json','value':'{"changed":true}'}])
    assert requests.post(url,timeout=5).json()=={'failed':True}
    process.kill();process.wait(timeout=10);start(emulator)
    assert requests.post(url,timeout=5).json()=={'failed':True}
    deploy(api,aid);assert requests.post(url,timeout=5).json()=={'changed':True}
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/timeoutInMillis','value':'50'}]);deploy(api,aid)
    binary_backend['delay']=0.3
    assert requests.post(url,timeout=5).status_code==504
    api.delete_rest_api(restApiId=aid)


def test_mock_binary_cors_and_conversion_openapi_restart(emulator):
    process,endpoint,_=start(emulator);api=client(endpoint,'apigateway');aid,rid=mock_setup(api)
    fields=dict(restApiId=aid,resourceId=rid,httpMethod='ANY')
    api.update_rest_api(restApiId=aid,patchOperations=[{'op':'add','path':'/binaryMediaTypes/*~1*'}])
    api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/contentHandling','value':'CONVERT_TO_TEXT'}])
    api.update_integration_response(**fields,statusCode='200',patchOperations=[{'op':'replace','path':'/contentHandling','value':'CONVERT_TO_TEXT'}])
    deploy(api,aid);url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/'
    response=requests.options(url,timeout=5)
    assert response.status_code==200 and response.json()=={'ok':True} and response.headers['Access-Control-Allow-Origin']=='*'
    exported=json.loads(api.get_export(restApiId=aid,stageName='prod',exportType='oas30',parameters={'extensions':'integrations'})['body'].read())
    integration=exported['paths']['/']['x-amazon-apigateway-any-method']['x-amazon-apigateway-integration']
    assert integration['contentHandling']==integration['responses']['default']['contentHandling']=='CONVERT_TO_TEXT'
    copied=api.import_rest_api(body=json.dumps(exported))['id'];deploy(api,copied)
    process.kill();process.wait(timeout=10);start(emulator)
    assert requests.options(endpoint+f'/_aws/apigateway-rest/{copied}/prod/',timeout=5).json()=={'ok':True}
    api.update_integration_response(**fields,statusCode='200',patchOperations=[{'op':'replace','path':'/contentHandling','value':'CONVERT_TO_BINARY'},{'op':'replace','path':'/responseTemplates/application~1json','value':ENCODED.decode()}]);deploy(api,aid)
    assert requests.options(url,timeout=5).content==BINARY
    api.delete_rest_api(restApiId=aid);api.delete_rest_api(restApiId=copied)
