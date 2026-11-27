import os

import pytest
import requests

from test_apigateway import start, deploy
from test_apigateway_usage import protected, key_plan, usage
from test_apigateway_authorizers import configure, protect
from test_lambda_runtime import create
from test_sns import client


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA')!='1',reason='Requires native Lambda runtime')
def test_usage_identifier_from_native_cached_authorizer_and_proxy_identity(emulator):
    process,endpoint,_=start(emulator);api=client(endpoint,'apigateway');functions=client(endpoint,'lambda')
    aid,rid,url=protected(api,endpoint);key,plan=key_plan(api,aid,quota={'limit':10,'period':'DAY'})
    source='''calls=0
def handler(event,context):
 global calls
 calls+=1
 result={"principalId":"developer","context":{"calls":calls},"policyDocument":{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"execute-api:Invoke","Resource":"*"}]}}
 token=event["authorizationToken"]
 if token!="missing":result["usageIdentifierKey"]=42 if token=="invalid" else token
 return result
'''
    auth_fn=create(functions,'usage-authorizer',source)['FunctionArn']
    echo=create(functions,'usage-echo','import json\ndef handler(event,context):\n return {"statusCode":200,"body":json.dumps(event)}\n')['FunctionArn']
    auth=configure(api,aid,auth_fn);protect(api,aid,rid,auth)
    api.put_integration(restApiId=aid,resourceId=rid,httpMethod='ANY',type='AWS_PROXY',integrationHttpMethod='POST',uri=f'arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/{echo}/invocations')
    api.update_rest_api(restApiId=aid,patchOperations=[{'op':'replace','path':'/apiKeySource','value':'AUTHORIZER'}]);deploy(api,aid)
    def call(token=key['value']):return requests.get(url,headers={'Authorization':token,'X-API-Key':'deliberately-wrong'},timeout=45)
    first=call();assert first.status_code==200,first.text
    context=first.json()['requestContext'];assert context['identity']['apiKey']==key['value'] and context['identity']['apiKeyId']==key['id']
    assert call().json()['requestContext']['authorizer']['calls']==context['authorizer']['calls']
    assert usage(api,plan,key)==[2,8]
    assert call('missing').status_code==403 and call('invalid').status_code==500
    api.update_api_key(apiKey=key['id'],patchOperations=[{'op':'replace','path':'/enabled','value':'false'}])
    assert call().status_code==403 and usage(api,plan,key)==[2,8]
    api.update_api_key(apiKey=key['id'],patchOperations=[{'op':'replace','path':'/enabled','value':'true'}])
    process.kill();process.wait(timeout=10);start(emulator)
    assert call().json()['requestContext']['authorizer']['calls']==context['authorizer']['calls']
    assert usage(api,plan,key)==[3,7]
    for name in ['usage-authorizer','usage-echo']:functions.delete_function(FunctionName=name)
