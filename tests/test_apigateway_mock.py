import json
import sqlite3

import pytest
import requests
from test_apigateway import deploy,start
from test_apigatewayv2 import error
from test_sns import client


def setup(api,request_template='{"statusCode":200}',response_template='{"ok":true}',verb='ANY'):
    created=api.create_rest_api(name='mock');aid=created['id'];rid=created['rootResourceId']
    api.put_method(restApiId=aid,resourceId=rid,httpMethod=verb,authorizationType='NONE')
    api.put_integration(restApiId=aid,resourceId=rid,httpMethod=verb,type='MOCK',requestTemplates={'application/json':request_template})
    api.put_method_response(restApiId=aid,resourceId=rid,httpMethod=verb,statusCode='200',responseParameters={'method.response.header.Access-Control-Allow-Origin':False,'method.response.header.X-Route':False})
    fields={} if response_template is None else {'responseTemplates':{'application/json':response_template}}
    api.put_integration_response(restApiId=aid,resourceId=rid,httpMethod=verb,statusCode='200',responseParameters={'method.response.header.Access-Control-Allow-Origin':"'*'"},**fields)
    return aid,rid


def test_mock_cors_templates_selection_and_restart(emulator):
    process,endpoint,_=start(emulator);api=client(endpoint,'apigateway')
    request='#set($code = 200)#if($input.params("code") == "fail")#set($code = 503)#end{"statusCode":$code,"echo":$input.json("$")}'
    response='#set($data=$input.path("$.echo")){"name":"$util.escapeJavaScript($data.name)","stage":"$context.stage","code":$input.json("$.statusCode")}'
    aid,rid=setup(api,request,response)
    api.put_method_response(restApiId=aid,resourceId=rid,httpMethod='ANY',statusCode='500',responseParameters={'method.response.header.X-Route':False})
    api.put_integration_response(restApiId=aid,resourceId=rid,httpMethod='ANY',statusCode='500',selectionPattern='5\\d{2}',responseTemplates={'application/json':'{"failed":true}'},responseParameters={'method.response.header.X-Route':"'failure'"})
    deploy(api,aid);url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/'
    response=requests.post(url,json={'name':'developer'},timeout=10)
    assert response.status_code==200 and response.json()=={'name':'developer','stage':'prod','code':200},response.text
    assert response.headers['access-control-allow-origin']=='*'
    failed=requests.post(url+'?code=fail',json={},timeout=10)
    assert failed.status_code==500 and failed.json()=={'failed':True} and failed.headers['x-route']=='failure'
    process.kill();process.wait(timeout=10);start(emulator)
    assert requests.post(url,json={'name':'again'},timeout=10).json()['name']=='again'
    api.update_integration_response(restApiId=aid,resourceId=rid,httpMethod='ANY',statusCode='200',patchOperations=[{'op':'replace','path':'/responseTemplates/application~1json','value':'{"updated":true}'}])
    assert requests.post(url,json={'name':'old'},timeout=10).json()['name']=='old'
    deploy(api,aid);assert requests.post(url,json={},timeout=10).json()=={'updated':True}
    api.delete_rest_api(restApiId=aid)


def test_mock_vtl_maps_collections_helpers_and_overrides(emulator):
    _,endpoint,_=start(emulator);api=client(endpoint,'apigateway')
    template='''#set($parsed = $util.parseJson($input.body))
#set($context.responseOverride.status = 202)
#set($context.responseOverride.header["X-Result"] = "override")
$parsed.headers.isEmpty()|$parsed.headers.size()|#foreach($entry in $parsed.headers.entrySet())$entry.getKey()=$entry.getValue()#end|$parsed.items.isEmpty()|$parsed.items.size()|#foreach($item in $parsed.items)$item:$foreach.index:$foreach.count:$foreach.hasNext#if($foreach.hasNext),#end#end|$util.base64Decode($util.base64Encode("a b"))|$util.urlDecode($util.urlEncode("a+b &x"))'''
    aid,rid=setup(api,'$input.body',template);deploy(api,aid);url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/'
    response=requests.post(url,json={'statusCode':200,'headers':{'x-test':'yes'},'items':['a','b']},timeout=10)
    assert response.status_code==202,response.text
    assert response.headers['x-result']=='override'
    assert response.text.strip()=='false|1|x-test=yes|false|2|a:0:1:true,b:1:2:false|a b|a+b &x',response.text
    api.delete_rest_api(restApiId=aid)


def test_mock_passthrough_params_accept_and_empty_response(emulator):
    _,endpoint,_=start(emulator);api=client(endpoint,'apigateway')
    aid,rid=setup(api,response_template=None)
    fields=dict(restApiId=aid,resourceId=rid,httpMethod='ANY')
    deploy(api,aid)
    url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/'
    response=requests.options(url,timeout=5)
    assert response.status_code==200 and response.content==b'' and response.headers['Access-Control-Allow-Origin']=='*'
    api.update_integration_response(**fields,statusCode='200',patchOperations=[
        {'op':'add','path':'/responseTemplates/text~1plain','value':'$input.params("X-Test")|$input.params("q")|$stageVariables.name|$context.resourcePath'},
        {'op':'add','path':'/responseTemplates/application~1json','value':'$input.body'}])
    for behavior in ['WHEN_NO_MATCH','WHEN_NO_TEMPLATES','NEVER']:
        api.update_integration(**fields,patchOperations=[{'op':'replace','path':'/passthroughBehavior','value':behavior}])
        deploy(api,aid,variables={'name':'local'})
        response=requests.post(url+'?q=hello%20world',data='raw',headers={'Content-Type':'text/plain','Accept':'text/plain','X-Test':'yes'},timeout=5)
        if behavior=='WHEN_NO_MATCH':
            assert response.status_code==200 and response.text=='yes|hello world|local|/'
        else:
            assert response.status_code==415
        assert requests.post(url,json={},headers={'Content-Type':'Application/JSON; charset=utf-8'},timeout=5).json()=={'statusCode':200}
    api.update_integration(**fields,patchOperations=[{'op':'remove','path':'/requestTemplates/application~1json'},{'op':'replace','path':'/passthroughBehavior','value':'WHEN_NO_TEMPLATES'}])
    deploy(api,aid)
    response=requests.post(url,data='unparsed',headers={'Content-Type':'text/plain','Accept':'application/json'},timeout=5)
    assert response.status_code==200 and response.text=='unparsed'
    api.delete_rest_api(restApiId=aid)


def test_mock_overrides_failures_jsonpath_and_request_isolation(emulator):
    _,endpoint,_=start(emulator);api=client(endpoint,'apigateway')
    aid,rid=setup(api,'$input.body');fields=dict(restApiId=aid,resourceId=rid,httpMethod='ANY',statusCode='200')
    url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/'
    def render(source,body=None):
        api.update_integration_response(**fields,patchOperations=[{'op':'replace','path':'/responseTemplates/application~1json','value':source}]);deploy(api,aid)
        return requests.post(url,json={'statusCode':200} if body is None else body,timeout=5)
    response=render('#set($context.responseOverride.header["Set-Cookie"]=["one=1","two=2"])ok')
    assert response.status_code==200 and response.raw.headers.getlist('Set-Cookie')==['one=1','two=2']
    for source in ['#set($context.responseOverride.status=201)#set($context.responseOverride.status=202)bad',
                   '#set($context.responseOverride.header.X="one")#set($context.responseOverride.header.x="two")bad',
                   '#set($context.responseOverride.status=700)bad', '#if(', '#include("/etc/passwd")']:
        response=render(source)
        assert response.status_code==500,(source,response.status_code,response.text)
        assert 'root:' not in response.text
    response=render("""$input.json("$.items[*]")|$input.json("$.items[0]")|$input.json("$.items[0:1]")|$input.json("$['a*b']")""",{'statusCode':200,'items':[7],'a*b':8})
    assert response.status_code==200 and response.text=='[7]|7|[7]|8',response.text
    response=render('$!context.responseOverride.status|$!context.responseOverride.header.X|$!secret')
    assert response.status_code==200 and response.text=='||'
    api.delete_rest_api(restApiId=aid)


@pytest.mark.parametrize('export_type',['oas30','swagger'])
def test_mock_openapi_roundtrip_and_response_control_atomicity(emulator,export_type):
    process,endpoint,database=start(emulator);api=client(endpoint,'apigateway')
    aid,rid=setup(api);fields=dict(restApiId=aid,resourceId=rid,httpMethod='ANY',statusCode='200')
    deploy(api,aid)
    exported=json.loads(api.get_export(restApiId=aid,stageName='prod',exportType=export_type,parameters={'extensions':'integrations'})['body'].read())
    operation=exported['paths']['/']['x-amazon-apigateway-any-method']
    assert operation['x-amazon-apigateway-integration']['responses']['default']['statusCode']=='200'
    copied=api.import_rest_api(body=json.dumps(exported))['id'];deploy(api,copied)
    response=requests.options(endpoint+f'/_aws/apigateway-rest/{copied}/prod/',timeout=5)
    assert response.status_code==200 and response.json()=={'ok':True} and response.headers['access-control-allow-origin']=='*'
    before=api.get_integration_response(**fields)
    method_fields=dict(restApiId=aid,resourceId=rid,httpMethod='ANY')
    for code in ['0200','+200','99','600']:
        error('BadRequestException',api.put_integration_response,**method_fields,statusCode=code)
        error('BadRequestException',api.put_method_response,**method_fields,statusCode=code)
    error('BadRequestException',api.put_integration_response,**fields,responseTemplates={'application/json':'x'*(300*1024+1)})
    error('NotImplemented',api.put_integration_response,**fields,contentHandling='CONVERT_TO_TEXT')
    for other in [client(endpoint,'apigateway',region='eu-west-1'),client(endpoint,'apigateway',account='111111111111')]:
        error('NotFoundException',other.get_integration_response,**fields)
    error('BadRequestException',api.update_integration_response,**fields,patchOperations=[{'op':'replace','path':'/selectionPattern','value':'['}])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_mock BEFORE UPDATE ON rest_gateway_resources BEGIN SELECT RAISE(FAIL,'mock write failed'); END")
    error('InternalError',api.update_integration_response,**fields,patchOperations=[{'op':'replace','path':'/responseTemplates/application~1json','value':'lost'}])
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_mock')
    assert api.get_integration_response(**fields)['responseTemplates']==before['responseTemplates']
    api.delete_integration_response(**fields)
    error('NotFoundException',api.get_integration_response,**fields)
    assert requests.options(endpoint+f'/_aws/apigateway-rest/{aid}/prod/',timeout=5).status_code==200
    deploy(api,aid)
    assert requests.options(endpoint+f'/_aws/apigateway-rest/{aid}/prod/',timeout=5).status_code==500
    process.kill();process.wait(timeout=10);start(emulator)
    assert requests.options(endpoint+f'/_aws/apigateway-rest/{copied}/prod/',timeout=5).json()=={'ok':True}
    api.delete_rest_api(restApiId=aid);api.delete_rest_api(restApiId=copied)
