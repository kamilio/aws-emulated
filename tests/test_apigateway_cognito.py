import base64
import json
import os
import sqlite3
import time

import pytest
import requests
from cryptography.hazmat.primitives import hashes,serialization
from cryptography.hazmat.primitives.asymmetric import padding,rsa
from test_apigateway import deploy,setup,start
from test_apigatewayv2 import error
from test_apigatewayv2_runtime import backend,send
from test_apigatewayv2_jwt import encoded
from test_cognito import client as cognito_client
from test_cognito_auth import setup as pool_setup,create,login,decode
from test_sns import client


def identity(endpoint,account='test',region='us-east-1'):
    api=cognito_client(endpoint,account=account,region=region)
    pool,app=pool_setup(api,secret=False)
    create(api,pool,UserAttributes=[{'Name':'email','Value':'developer@example.com'}])
    api.create_group(UserPoolId=pool,GroupName='developers')
    api.admin_add_user_to_group(UserPoolId=pool,Username='developer',GroupName='developers')
    tokens=login(api,app)['AuthenticationResult']
    arn=api.describe_user_pool(UserPoolId=pool)['UserPool']['Arn']
    return api,pool,app,tokens,arn


def protected(api,backend,providers,**options):
    aid,_,rid=setup(api,backend+'/{proxy}')
    auth=api.create_authorizer(restApiId=aid,name='identity',type='COGNITO_USER_POOLS',providerARNs=providers,identitySource='method.request.header.Authorization',**options)['id']
    api.update_method(restApiId=aid,resourceId=rid,httpMethod='ANY',patchOperations=[{'op':'replace','path':'/authorizationType','value':'COGNITO_USER_POOLS'},{'op':'replace','path':'/authorizerId','value':auth}])
    api.update_integration(restApiId=aid,resourceId=rid,httpMethod='ANY',patchOperations=[{'op':'add','path':'/requestParameters/integration.request.header.X-User','value':'context.authorizer.claims.sub'},{'op':'add','path':'/requestParameters/integration.request.header.X-Groups','value':'context.authorizer.claims.cognito:groups'}])
    return aid,rid,auth


def call(url,token):return requests.get(url,headers={'Authorization':token},timeout=15)


def mutate(database,pool,token,changes=None,header_changes=None,wrong_key=False):
    with sqlite3.connect(database) as db:
        key=json.loads(db.execute("SELECT internal FROM cognito_resources WHERE kind='pool' AND id=?",(pool,)).fetchone()[0])['signingKeys']['id']
    header,claims,_=token.split('.');header=json.loads(decode(header));claims=json.loads(decode(claims))
    claims.update(changes or {});header.update(header_changes or {})
    claims={k:v for k,v in claims.items() if v is not None}
    message=encoded(header)+'.'+encoded(claims)
    private=rsa.generate_private_key(public_exponent=65537,key_size=2048) if wrong_key else serialization.load_der_private_key(base64.b64decode(key['private']),password=None)
    algorithm=hashes.SHA384() if header['alg']=='RS384' else hashes.SHA256()
    return message+'.'+encoded(private.sign(message.encode(),padding.PKCS1v15(),algorithm))


def test_rest_cognito_signature_expiry_audience_scopes_claims_and_restart(emulator,backend):
    process,endpoint,database=start(emulator);api=client(endpoint,'apigateway')
    users,pool,app,tokens,arn=identity(endpoint)
    aid,rid,auth=protected(api,backend,[arn]);deploy(api,aid);url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/orders'
    id_token=tokens['IdToken'];claims=json.loads(decode(id_token.split('.')[1]))
    assert requests.get(url,timeout=5).status_code==401
    response=call(url,'Bearer '+id_token);assert response.status_code==201,response.text
    assert response.json()['headers']['x-user']==[claims['sub']]
    assert response.json()['headers']['x-groups']==['["developers"]']
    assert send(url,headers=[('Authorization',id_token),('Authorization',id_token)])[0]==401
    for bad in [
        mutate(database,pool,id_token,{'exp':int(time.time())-1}),mutate(database,pool,id_token,{'exp':None}),
        mutate(database,pool,id_token,{'nbf':int(time.time())+100}),mutate(database,pool,id_token,{'iat':int(time.time())+100}),
        mutate(database,pool,id_token,{'iss':claims['iss']+'/wrong'}),mutate(database,pool,id_token,{'token_use':'refresh'}),
        mutate(database,pool,id_token,header_changes={'alg':'none'}),mutate(database,pool,id_token,header_changes={'b64':False}),mutate(database,pool,id_token,header_changes={'alg':'RS384'}),
        mutate(database,pool,id_token,header_changes={'kid':'unknown'}),mutate(database,pool,id_token,header_changes={'crit':['unknown']}),
        mutate(database,pool,id_token,wrong_key=True),'invalid.token',id_token+'.extra',
    ]:assert call(url,bad).status_code==401
    api.update_authorizer(restApiId=aid,authorizerId=auth,patchOperations=[{'op':'replace','path':'/identityValidationExpression','value':'^'+app['ClientId']+'$'}]);deploy(api,aid)
    assert call(url,id_token).status_code==201
    assert call(url,tokens['AccessToken']).status_code==401  # aud is required when a validation expression is configured; client_id does not replace it.
    assert call(url,mutate(database,pool,id_token,{'aud':'wrong'})).status_code==401
    api.update_authorizer(restApiId=aid,authorizerId=auth,patchOperations=[{'op':'remove','path':'/identityValidationExpression'}])
    api.update_method(restApiId=aid,resourceId=rid,httpMethod='ANY',patchOperations=[{'op':'add','path':'/authorizationScopes','value':'orders.read'},{'op':'add','path':'/authorizationScopes','value':'aws.cognito.signin.user.admin'}])
    assert call(url,id_token).status_code==201  # Working method updates wait for deployment.
    deploy(api,aid)
    assert call(url,id_token).status_code==401 and call(url,tokens['AccessToken']).status_code==201
    api.update_method(restApiId=aid,resourceId=rid,httpMethod='ANY',patchOperations=[{'op':'remove','path':'/authorizationScopes','value':'aws.cognito.signin.user.admin'}]);deploy(api,aid)
    assert call(url,tokens['AccessToken']).status_code==401
    api.update_method(restApiId=aid,resourceId=rid,httpMethod='ANY',patchOperations=[{'op':'add','path':'/authorizationScopes','value':'aws.cognito.signin.user.admin'}]);deploy(api,aid)
    process.kill();process.wait(timeout=10);start(emulator)
    assert call(url,tokens['AccessToken']).status_code==201
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM rest_gateway_jwks').fetchone()[0]==0
        assert db.execute('SELECT COUNT(*) FROM rest_gateway_authorizer_cache').fetchone()[0]==0
    users.delete_user_pool(UserPoolId=pool)
    assert call(url,tokens['AccessToken']).status_code==401
    api.delete_rest_api(restApiId=aid)


def test_rest_cognito_multiple_pools_stage_variables_export_and_control_atomicity(emulator,backend):
    _,endpoint,database=start(emulator);api=client(endpoint,'apigateway')
    user1,pool1,_,tokens1,arn1=identity(endpoint)
    user2,pool2,_,tokens2,arn2=identity(endpoint,account='111222333444',region='eu-west-1')
    aid,rid,auth=protected(api,backend,[arn1,arn2]);deploy(api,aid);url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/orders'
    assert call(url,tokens1['IdToken']).status_code==201 and call(url,tokens2['IdToken']).status_code==201
    error('BadRequestException',api.update_authorizer,restApiId=aid,authorizerId=auth,patchOperations=[{'op':'add','path':'/providerARNs','value':'invalid-arn'}])
    error('BadRequestException',api.update_method,restApiId=aid,resourceId=rid,httpMethod='ANY',patchOperations=[{'op':'replace','path':'/authorizationType','value':'CUSTOM'}])
    error('ConflictException',api.delete_authorizer,restApiId=aid,authorizerId=auth)
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER reject_scope BEFORE UPDATE ON rest_gateway_resources BEGIN SELECT RAISE(FAIL,'scope write failed'); END")
    error('InternalError',api.update_method,restApiId=aid,resourceId=rid,httpMethod='ANY',patchOperations=[{'op':'add','path':'/authorizationScopes','value':'denied'}])
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_scope')
    assert not api.get_method(restApiId=aid,resourceId=rid,httpMethod='ANY').get('authorizationScopes')
    api.update_authorizer(restApiId=aid,authorizerId=auth,patchOperations=[{'op':'remove','path':'/providerARNs','value':arn2}])
    assert call(url,tokens2['IdToken']).status_code==201
    deploy(api,aid);assert call(url,tokens2['IdToken']).status_code==401
    wrong=arn1.replace('000000000000','999999999999')
    api.update_authorizer(restApiId=aid,authorizerId=auth,patchOperations=[{'op':'add','path':'/providerARNs','value':wrong},{'op':'remove','path':'/providerARNs','value':arn1}]);deploy(api,aid)
    assert call(url,tokens1['IdToken']).status_code==401
    variable=arn2.replace(pool2,'${stageVariables.pool}')
    api.update_authorizer(restApiId=aid,authorizerId=auth,patchOperations=[{'op':'add','path':'/providerARNs','value':arn1},{'op':'add','path':'/providerARNs','value':variable},{'op':'remove','path':'/providerARNs','value':wrong}]);deploy(api,aid,variables={'pool':pool2})
    assert call(url,tokens2['IdToken']).status_code==201
    api.update_stage(restApiId=aid,stageName='prod',patchOperations=[{'op':'replace','path':'/variables/pool','value':pool1}])
    assert call(url,tokens2['IdToken']).status_code==401
    api.update_stage(restApiId=aid,stageName='prod',patchOperations=[{'op':'replace','path':'/variables/pool','value':pool2}])
    api.update_method(restApiId=aid,resourceId=rid,httpMethod='ANY',patchOperations=[{'op':'add','path':'/authorizationScopes','value':'aws.cognito.signin.user.admin'}]);deploy(api,aid)
    for format in ['swagger','oas30']:
        exported=api.get_export(restApiId=aid,stageName='prod',exportType=format,parameters={'extensions':'integrations'})['body'].read()
        clone=api.import_rest_api(body=exported,failOnWarnings=True)['id'];deploy(api,clone,variables={'pool':pool2})
        target=endpoint+f'/_aws/apigateway-rest/{clone}/prod/orders'
        assert call(target,tokens1['IdToken']).status_code==401
        assert call(target,tokens1['AccessToken']).status_code==201 and call(target,tokens2['AccessToken']).status_code==201
        api.delete_rest_api(restApiId=clone)
    api.delete_rest_api(restApiId=aid);user1.delete_user_pool(UserPoolId=pool1);user2.delete_user_pool(UserPoolId=pool2)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_LAMBDA')!='1',reason='Requires native Lambda runtime')
def test_rest_cognito_verified_claims_reach_lambda(emulator):
    from test_lambda_runtime import create as create_function
    process,endpoint,_=start(emulator);api=client(endpoint,'apigateway');functions=client(endpoint,'lambda')
    users,pool,_,tokens,arn=identity(endpoint)
    aid,rid,_=protected(api,'http://127.0.0.1/unused',[arn])
    function=create_function(functions,'cognito-echo','import json\ndef handler(event,context):\n return {"statusCode":200,"body":json.dumps(event)}\n')
    uri=f'arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/{function["FunctionArn"]}/invocations'
    api.put_integration(restApiId=aid,resourceId=rid,httpMethod='ANY',type='AWS_PROXY',integrationHttpMethod='POST',uri=uri);deploy(api,aid)
    url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/orders'
    response=call(url,tokens['IdToken']);assert response.status_code==200,response.text
    authorization=response.json()['requestContext']['authorizer']
    assert 'principalId' not in authorization
    assert authorization['claims']['email']=='developer@example.com' and authorization['claims']['cognito:groups']=='["developers"]' and authorization['claims']['iat'].isdigit()
    process.kill();process.wait(timeout=10);start(emulator)
    assert call(url,tokens['IdToken']).json()['requestContext']['authorizer']==authorization
    api.delete_rest_api(restApiId=aid);functions.delete_function(FunctionName='cognito-echo');users.delete_user_pool(UserPoolId=pool)


@pytest.mark.skipif(not os.environ.get('AWS_MOCK_APIGATEWAY_ONLY_BINARY'),reason='Requires REST-only executable')
def test_rest_cognito_published_keys_work_without_cognito_module(emulator,backend):
    process,endpoint,_=start(emulator);api=client(endpoint,'apigateway')
    users,pool,_,tokens,arn=identity(endpoint)
    aid,_,_=protected(api,backend,[arn]);deploy(api,aid);url=endpoint+f'/_aws/apigateway-rest/{aid}/prod/orders'
    assert call(url,tokens['IdToken']).status_code==201
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=os.environ['AWS_MOCK_APIGATEWAY_ONLY_BINARY'])
    assert call(url,tokens['IdToken']).status_code==201
    process.kill();process.wait(timeout=10);start(emulator)
    users.delete_user_pool(UserPoolId=pool)
    assert call(url,tokens['IdToken']).status_code==401
    api.delete_rest_api(restApiId=aid)
