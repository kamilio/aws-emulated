import base64
import json
import os
import socket
from urllib.parse import urlsplit

import boto3
import pytest
import requests
from botocore.exceptions import ClientError

from test_lambda_runtime import client, create, containers, deployment

SOURCE = '''import json, base64
counter = 0
def handler(event, context):
 global counter
 counter += 1
 path = event["rawPath"]
 if path == "/error": raise ValueError("not exposed to HTTP clients")
 if path == "/string": return "plain result"
 if path == "/json": return {"answer":42}
 if path == "/binary": return {"statusCode":201,"headers":{"content-type":"application/octet-stream","x-app":"yes","content-length":"99999","connection":"close"},"cookies":["a=1; Path=/","b=2; HttpOnly"],"body":base64.b64encode(b"\\x00\\xffbinary").decode(),"isBase64Encoded":True}
 if path == "/empty": return {"statusCode":204,"body":"must be suppressed"}
 if path == "/malformed": return {"statusCode":200,"body":{"not":"a string"}}
 if path == "/bad-base64": return {"body":"!invalid!","isBase64Encoded":True}
 if path == "/bad-header": return {"headers":{"x-bad":"first\\r\\nsecond"},"body":"invalid"}
 if path == "/bad-status": return {"statusCode":700,"body":"invalid"}
 return {"statusCode":202,"headers":{"content-type":"application/json"},"body":json.dumps({"event":event,"counter":counter,"version":context.function_version,"arn":context.invoked_function_arn,"requestId":context.aws_request_id})}
'''


def public(api,name,qualifier=None):
    options={'Qualifier':qualifier} if qualifier else {}
    api.add_permission(FunctionName=name,StatementId='url',Action='lambda:InvokeFunctionUrl',Principal='*',FunctionUrlAuthType='NONE',**options)
    api.add_permission(FunctionName=name,StatementId='invoke',Action='lambda:InvokeFunction',Principal='*',InvokedViaFunctionUrl=True,**options)


@pytest.fixture
def runtime():
    if os.environ.get('AWS_MOCK_TEST_LAMBDA') != '1': pytest.skip('Set AWS_MOCK_TEST_LAMBDA=1 with a reachable Docker daemon')


def test_url_configuration_lifecycle_pagination_and_isolation(emulator,name):
    process,endpoint,_=emulator()
    api=client(endpoint)
    function=create(api,name,SOURCE,Publish=True)
    api.create_alias(FunctionName=name,Name='live',FunctionVersion='1')
    api.create_function_url_config(FunctionName=name,AuthType='NONE')
    first=api.get_function_url_config(FunctionName=name)
    alias=api.create_function_url_config(FunctionName=name,Qualifier='live',AuthType='NONE',Cors={'AllowOrigins':['https://example.test'],'AllowMethods':['GET'],'MaxAge':0,'AllowCredentials':False})
    assert first['FunctionArn'] == function['FunctionArn'].removesuffix(':1')
    assert alias['FunctionArn'].endswith(':live')
    assert first['FunctionUrl'] != alias['FunctionUrl']
    assert first['InvokeMode'] == 'BUFFERED'
    assert 'Cors' not in first
    for config in [first,alias]:
        assert urlsplit(config['FunctionUrl']).path == '/'
        assert requests.get(config['FunctionUrl'],timeout=5).status_code == 403
    with pytest.raises(ClientError,match='ResourceConflictException'):
        api.create_function_url_config(FunctionName=name,AuthType='NONE')
    for options in [dict(AuthType='invalid'),dict(InvokeMode='RESPONSE_STREAM'),dict(Cors={'MaxAge':86401})]:
        with pytest.raises(ClientError): api.update_function_url_config(FunctionName=name,**options)
        assert api.get_function_url_config(FunctionName=name)['LastModifiedTime'] == first['LastModifiedTime']
    for qualifier in ['1','$LATEST']:
        with pytest.raises(ClientError): api.create_function_url_config(FunctionName=name,Qualifier=qualifier,AuthType='NONE')
    pages=api.get_paginator('list_function_url_configs').paginate(FunctionName=name,PaginationConfig={'PageSize':1})
    assert {c['FunctionUrl'] for page in pages for c in page['FunctionUrlConfigs']} == {first['FunctionUrl'],alias['FunctionUrl']}
    for account,region in [('111111111111','us-east-1'),('test','us-west-2')]:
        other=boto3.client('lambda',endpoint_url=endpoint,region_name=region,aws_access_key_id=account,aws_secret_access_key='test')
        with pytest.raises(ClientError,match='ResourceNotFoundException'): other.get_function_url_config(FunctionName=name)
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert api.get_function_url_config(FunctionName=name)['FunctionUrl'] == first['FunctionUrl']
    assert requests.get(alias['FunctionUrl'],timeout=5).status_code == 403
    changed=api.update_function_url_config(FunctionName=name,Qualifier='live',Cors={})
    assert 'Cors' not in changed
    assert api.get_function_url_config(FunctionName=name,Qualifier='live')['CreationTime'] == alias['CreationTime']
    assert changed['FunctionUrl'] == alias['FunctionUrl']
    api.delete_function_url_config(FunctionName=name)
    assert requests.get(first['FunctionUrl'],timeout=5).status_code == 403
    replacement=api.create_function_url_config(FunctionName=name,AuthType='NONE')
    assert replacement['FunctionUrl'] != first['FunctionUrl']
    api.delete_alias(FunctionName=name,Name='live')
    assert requests.get(alias['FunctionUrl'],timeout=5).status_code == 403
    assert len(api.list_function_url_configs(FunctionName=name)['FunctionUrlConfigs']) == 1
    api.delete_function(FunctionName=name)
    assert requests.get(replacement['FunctionUrl'],timeout=5).status_code == 403


def test_url_cors_preflight_requires_no_runtime_or_public_grant(emulator,name):
    _,endpoint,database=emulator('--lambda-docker','--docker','/unavailable-for-preflight')
    api=client(endpoint)
    create(api,name,SOURCE)
    config=api.create_function_url_config(FunctionName=name,AuthType='NONE',Cors={'AllowOrigins':['https://example.test'],'AllowMethods':['GET','POST'],'AllowHeaders':['content-type','X-Client'],'ExposeHeaders':['x-app'],'AllowCredentials':True,'MaxAge':120})
    url=config['FunctionUrl']
    headers={'Origin':'https://example.test','Access-Control-Request-Method':'POST','Access-Control-Request-Headers':'Content-Type,x-client'}
    result=requests.options(url+'resource',headers=headers,timeout=5)
    assert result.status_code == 200
    assert result.content == b''
    assert result.headers['access-control-allow-origin'] == headers['Origin']
    assert result.headers['access-control-allow-methods'] == 'GET,POST'
    assert result.headers['access-control-allow-headers'] == 'content-type,X-Client'
    assert result.headers['access-control-allow-credentials'] == 'true'
    assert result.headers['access-control-max-age'] == '120'
    for changes in [{'Origin':'https://unlisted.test'},{'Access-Control-Request-Method':'DELETE'},{'Access-Control-Request-Headers':'not-allowed'}]:
        assert requests.options(url,headers={**headers,**changes},timeout=5).status_code == 403
    denied=requests.get(url,headers={'Origin':headers['Origin']},timeout=5)
    assert denied.status_code == 403
    assert denied.headers['access-control-allow-origin'] == headers['Origin']
    for cors in [{'AllowOrigins':['bad\r\norigin']},{'AllowMethods':['GET']*7},{'AllowCredentials':'yes'},{'Unknown':True}]:
        response=requests.put(endpoint+'/2021-10-31/functions/'+name+'/url',json={'Cors':cors},timeout=5)
        assert response.status_code == 400
        assert api.get_function_url_config(FunctionName=name)['Cors'] == config['Cors']


def test_url_http_event_binary_response_errors_and_grant_revocation(emulator,name,runtime):
    _,endpoint,database=emulator()
    api=client(endpoint)
    create(api,name,SOURCE)
    config=api.create_function_url_config(FunctionName=name,AuthType='NONE',Cors={'AllowOrigins':['https://example.test'],'ExposeHeaders':['x-app']})
    url=config['FunctionUrl']
    assert requests.get(url,timeout=10).status_code == 403
    api.add_permission(FunctionName=name,StatementId='url',Action='lambda:InvokeFunctionUrl',Principal='*',FunctionUrlAuthType='NONE')
    assert requests.get(url,timeout=10).status_code == 403
    api.add_permission(FunctionName=name,StatementId='invoke',Action='lambda:InvokeFunction',Principal='*',InvokedViaFunctionUrl=True)
    result=requests.post(url+'a%20path/%E9%9B%AA?x=one&x=two&space=a+b&empty=',data='snow 雪'.encode(),headers={'content-type':'text/plain; charset=utf-8','cookie':'a=1; b=2','Origin':'https://example.test','Authorization':'Bearer app-token','x-forwarded-for':'forged'},timeout=90)
    assert result.status_code == 202,result.text
    assert result.headers['access-control-allow-origin'] == 'https://example.test'
    assert result.headers['access-control-expose-headers'] == 'x-app'
    value=result.json()
    event=value['event']
    assert event['version'] == '2.0'
    assert event['rawPath'] == '/a%20path/%E9%9B%AA'
    assert event['requestContext']['http']['path'] == '/a path/雪'
    assert event['rawQueryString'] == 'x=one&x=two&space=a+b&empty='
    assert event['queryStringParameters'] == {'x':'one,two','space':'a b','empty':''}
    assert event['cookies'] == ['a=1','b=2']
    assert event['body'] == 'snow 雪'
    assert event['isBase64Encoded'] is False
    assert event['headers']['authorization'] == 'Bearer app-token'
    assert event['headers']['x-forwarded-for'] == event['requestContext']['http']['sourceIp'] == '127.0.0.1'
    assert event['requestContext']['requestId'] == value['requestId'] == result.headers['x-amzn-requestid']
    assert event['requestContext']['http']['method'] == 'POST'
    assert event['requestContext']['http']['protocol'] == 'HTTP/1.1'
    assert event['requestContext']['accountId'] == '000000000000'
    assert value['counter'] == 1
    binary=requests.put(url,data=b'\x00\xff',headers={'content-type':'application/octet-stream'},timeout=20).json()['event']
    assert base64.b64decode(binary['body']) == b'\x00\xff'
    assert binary['isBase64Encoded'] is True
    response=requests.get(url+'binary',timeout=20)
    assert response.status_code == 201
    assert response.content == b'\x00\xffbinary'
    assert response.headers['content-type'] == 'application/octet-stream'
    assert response.headers['content-length'] == str(len(response.content))
    assert response.raw.headers.getlist('set-cookie') == ['a=1; Path=/','b=2; HttpOnly']
    assert requests.get(url+'string',timeout=20).text == 'plain result'
    assert requests.get(url+'json',timeout=20).json() == {'answer':42}
    assert requests.get(url+'empty',timeout=20).content == b''
    assert requests.head(url,timeout=20).content == b''
    for path in ['error','malformed','bad-base64','bad-header','bad-status']:
        result=requests.get(url+path,headers={'Origin':'https://example.test'},timeout=20)
        assert result.status_code == 502,(path,result.text)
        assert result.headers['access-control-allow-origin'] == 'https://example.test'
        assert 'not exposed' not in result.text
    assert len(containers(database)) == 1
    api.remove_permission(FunctionName=name,StatementId='invoke')
    assert requests.get(url,timeout=20).status_code == 403
    api.add_permission(FunctionName=name,StatementId='invoke',Action='lambda:InvokeFunction',Principal='*',InvokedViaFunctionUrl=False)
    assert requests.get(url,timeout=20).status_code == 403
    api.remove_permission(FunctionName=name,StatementId='invoke')
    api.add_permission(FunctionName=name,StatementId='invoke',Action='lambda:InvokeFunction',Principal='123456789012')
    assert requests.get(url,timeout=20).status_code == 403
    api.delete_function(FunctionName=name)
    assert requests.get(url,timeout=20).status_code == 403
    assert containers(database) == []


def test_url_alias_versions_request_ids_and_persistent_address(emulator,name,runtime):
    process,endpoint,database=emulator()
    api=client(endpoint)
    first=create(api,name,SOURCE,Publish=True)
    api.create_alias(FunctionName=name,Name='live',FunctionVersion='1')
    config=api.create_function_url_config(FunctionName=name,Qualifier='live',AuthType='NONE')
    public(api,name,qualifier='live')
    url=config['FunctionUrl']
    result=requests.get(url,timeout=90).json()
    assert result['version'] == '1'
    assert result['arn'] == first['FunctionArn'].removesuffix(':1')+':live'
    api.update_function_code(FunctionName=name,ZipFile=deployment(SOURCE+'\n# second'),Publish=True)
    api.update_alias(FunctionName=name,Name='live',RoutingConfig={'AdditionalVersionWeights':{'2':1.0}})
    assert requests.get(url,timeout=90).json()['version'] == '2'
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert api.get_function_url_config(FunctionName=name,Qualifier='live')['FunctionUrl'] == url
    result=requests.get(url,timeout=90).json()
    assert result['version'] == '2'
    assert result['requestId'] == result['event']['requestContext']['requestId']
    api.delete_function_url_config(FunctionName=name,Qualifier='live')
    assert requests.get(url,timeout=10).status_code == 403
    api.delete_function(FunctionName=name)
    assert containers(database) == []


def test_url_binary_event_size_limit_does_not_start_runtime(emulator,name):
    _,endpoint,_=emulator('--lambda-docker','--docker','/unavailable-for-size-validation')
    api=client(endpoint)
    create(api,name,SOURCE)
    url=api.create_function_url_config(FunctionName=name,AuthType='NONE')['FunctionUrl']
    public(api,name)
    result=requests.post(url,data=b'x'*(5*1024*1024),headers={'content-type':'application/octet-stream'},timeout=20)
    assert result.status_code == 413


def test_url_restart_reports_port_conflict_without_changing_address(emulator,name):
    process,endpoint,_=emulator()
    api=client(endpoint)
    create(api,name,SOURCE)
    url=api.create_function_url_config(FunctionName=name,AuthType='NONE')['FunctionUrl']
    port=urlsplit(url).port
    process.terminate()
    process.wait(timeout=20)
    with socket.socket() as blocker:
        blocker.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
        blocker.bind(('127.0.0.1',port))
        blocker.listen()
        with pytest.raises(AssertionError,match='Unable to bind Lambda URL port'):
            emulator()
    emulator()
    assert api.get_function_url_config(FunctionName=name)['FunctionUrl'] == url
    assert requests.get(url,timeout=5).status_code == 403
