"""HTTP JWT authorizers discover public Cognito keys across independent owners."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
import sqlite3
import time

import pytest
import requests

from test_discovered_logs import services
from test_apigateway_cognito import identity, call, mutate
from test_apigatewayv2 import setup
from test_apigatewayv2_runtime import backend, send
from test_cognito_auth import login, decode
from test_secretsmanager_discovered_writes import delayed_kms
from test_service_discovery import publish
from test_sns import client


@pytest.fixture
def gateway(services):
    process,endpoint,database=services('apigatewayv2')
    return process,endpoint,database,client(endpoint,'apigatewayv2')


@pytest.fixture
def source(services):
    return services('cognito-idp')


def issuer(token):return json.loads(decode(token.split('.')[1]))['iss']


def protect(api,backend,token,audience,scopes=None):
    created,integration,route=setup(api,backend+'/protected');aid=created['ApiId']
    auth=api.create_authorizer(ApiId=aid,Name='cognito',AuthorizerType='JWT',IdentitySource=['$request.header.Authorization'],JwtConfiguration={'Issuer':issuer(token),'Audience':[audience]})['AuthorizerId']
    api.update_route(ApiId=aid,RouteId=route['RouteId'],AuthorizationType='JWT',AuthorizerId=auth,AuthorizationScopes=['aws.cognito.signin.user.admin'] if scopes is None else scopes)
    api.create_stage(ApiId=aid,StageName='$default',AutoDeploy=True)
    return created,integration,route,auth


@pytest.mark.parametrize('region',['us-east-1','cn-northwest-1','us-gov-east-1'])
def test_cross_account_region_issuers_signatures_scopes_and_public_state(gateway,source,backend,region):
    _,_,database,api=gateway;_,owner,owner_db=source
    _,pool,app,tokens,_=identity(owner,account='111222333444',region=region)
    created,_,route,_=protect(api,backend,tokens['IdToken'],app['ClientId']);url=created['ApiEndpoint']+'/orders'
    assert requests.get(url,timeout=5).status_code==401
    assert call(url,'Bearer '+tokens['AccessToken']).status_code==201
    assert call(url,tokens['IdToken']).status_code==403
    api.update_route(ApiId=created['ApiId'],RouteId=route['RouteId'],AuthorizationScopes=[])
    assert call(url,tokens['IdToken']).status_code==201
    assert send(url,headers=[('Authorization',tokens['IdToken']),('Authorization',tokens['IdToken'])])[0]==401
    for token in [mutate(owner_db,pool,tokens['IdToken'],{'exp':time.time()-1}),mutate(owner_db,pool,tokens['IdToken'],{'nbf':time.time()+100}),mutate(owner_db,pool,tokens['IdToken'],{'aud':'wrong','client_id':app['ClientId']}),mutate(owner_db,pool,tokens['IdToken'],wrong_key=True),mutate(owner_db,pool,tokens['IdToken'],header_changes={'alg':'RS384'})]:
        assert call(url,token).status_code==401
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT issuer,remote FROM apigateway_cognito_backends').fetchall()==[(issuer(tokens['IdToken']),1)]
        assert db.execute('SELECT count(*) FROM apigateway_jwks').fetchone()[0]==0
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name IN ('cognito_resources','cognito_issuers')").fetchone()
    with sqlite3.connect(owner_db) as db:
        secrets=[key['private'] for key in json.loads(db.execute("SELECT internal FROM cognito_resources WHERE kind='pool' AND id=?",[pool]).fetchone()[0])['signingKeys'].values()]
    for path in [database,database.with_name(database.name+'-wal'),database.parent/'server.log']:
        if path.exists():
            data=path.read_bytes()
            for value in [*secrets,tokens['IdToken'],tokens['AccessToken']]:assert value.encode() not in data


def test_rotation_deletion_outages_and_restarts_ignore_external_key_cache(gateway,source,services,backend,tmp_path):
    process,_,database,api=gateway;worker,owner,owner_db=source
    users,pool,app,tokens,_=identity(owner)
    created,_,_,_=protect(api,backend,tokens['AccessToken'],app['ClientId']);url=created['ApiEndpoint']+'/orders'
    assert call(url,tokens['AccessToken']).status_code==201
    with sqlite3.connect(owner_db) as db:db.execute("UPDATE cognito_resources SET internal=json_remove(internal,'$.signingKeys.access') WHERE kind='pool' AND id=?",[pool])
    rotated=login(users,app)['AuthenticationResult']['AccessToken']
    assert call(url,rotated).status_code==201 and call(url,tokens['AccessToken']).status_code==401
    public=requests.post(owner,json={'Issuer':issuer(rotated)},headers={'x-amz-target':'AwsEmulatedCognito.GetSigningKeys'},timeout=5).json()
    with sqlite3.connect(database) as db:db.execute('INSERT INTO apigateway_jwks(issuer,document,expires) VALUES(?,?,?)',[issuer(rotated),json.dumps(public),int(time.time())+7200])
    worker.kill();worker.wait(timeout=10);assert call(url,rotated).status_code==401
    services('cognito-idp');assert call(url,rotated).status_code==201
    for endpoints in [{},{'cognito-idp':'https://cognito-idp.us-east-1.amazonaws.com'},{'cognito-idp':'http://127.0.0.1:9/invalid'}]:
        publish(tmp_path,endpoints);assert call(url,rotated).status_code==401
    publish(tmp_path,services.endpoints)
    process.kill();process.wait(timeout=10);process,_,_=services('apigatewayv2',discovery=False)
    assert call(url,rotated).status_code==401
    process.kill();process.wait(timeout=10);services('apigatewayv2')
    assert call(url,rotated).status_code==201
    users.delete_user_pool(UserPoolId=pool);assert call(url,rotated).status_code==401


def test_native_issuer_updates_deployments_query_identity_and_openapi(gateway,source,backend):
    _,_,_,api=gateway;_,owner,_=source
    _,_,first,tokens1,_=identity(owner)
    _,_,second,tokens2,_=identity(owner,account='111222333444',region='eu-west-1')
    created,_,_,auth=protect(api,backend,tokens1['AccessToken'],first['ClientId']);aid=created['ApiId'];url=created['ApiEndpoint']
    snapshot=api.get_stage(ApiId=aid,StageName='$default')['DeploymentId'];api.create_stage(ApiId=aid,StageName='release',DeploymentId=snapshot)
    api.update_authorizer(ApiId=aid,AuthorizerId=auth,JwtConfiguration={'Issuer':issuer(tokens2['AccessToken']),'Audience':[second['ClientId']]},IdentitySource=['$request.querystring.token'])
    assert requests.get(url+'/orders',params={'token':tokens2['AccessToken']},timeout=10).status_code==201
    assert requests.get(url+'/orders',params={'token':tokens1['AccessToken']},timeout=10).status_code==401
    assert requests.get(url+'/orders',params=[('token',tokens2['AccessToken']),('token',tokens2['AccessToken'])],timeout=10).status_code==401
    assert call(url+'/release/orders',tokens1['AccessToken']).status_code==201
    assert call(url+'/release/orders',tokens2['AccessToken']).status_code==401
    exported=api.export_api(ApiId=aid,StageName='release',Specification='OAS30',OutputType='JSON',IncludeExtensions=True)['body'].read()
    copied=api.import_api(Body=exported.decode());api.create_stage(ApiId=copied['ApiId'],StageName='$default',AutoDeploy=True)
    assert call(copied['ApiEndpoint']+'/orders',tokens1['AccessToken']).status_code==201


@pytest.mark.parametrize('change',['delete','expire'])
def test_inflight_key_reads_release_lock_and_recheck_token_expiration(gateway,source,services,backend,tmp_path,change):
    _,_,_,api=gateway;_,owner,owner_db=source
    users,pool,app,tokens,_=identity(owner)
    created,_,_,_=protect(api,backend,tokens['IdToken'],app['ClientId'],scopes=[]);url=created['ApiEndpoint']+'/orders'
    token=mutate(owner_db,pool,tokens['IdToken'],{'exp':time.time()+3}) if change=='expire' else tokens['IdToken']
    with delayed_kms(services,tmp_path,owner,action='GetSigningKeys',service='cognito-idp') as (accepted,release),ThreadPoolExecutor() as executor:
        pending=executor.submit(call,url,token)
        try:
            assert accepted.wait(5)
            started=time.monotonic();api.get_api(ApiId=created['ApiId']);assert time.monotonic()-started<1
            if change=='delete':users.delete_user_pool(UserPoolId=pool)
            else:time.sleep(3.1)
        finally:release.set()
        assert pending.result(timeout=10).status_code==(201 if change=='delete' else 401)
    assert call(url,token).status_code==401


@pytest.mark.parametrize('version',['1.0','2.0'])
def test_verified_claims_reach_independent_lambda(gateway,source,services,version):
    from test_lambda_runtime import create
    _,_,_,api=gateway;_,owner,_=source
    _,_,app,tokens,_=identity(owner)
    _,lambda_endpoint,_=services('lambda','--docker','/does-not-exist')
    arn=create(client(lambda_endpoint,'lambda'),'claims','import json\ndef handler(event,context): return {"statusCode":200,"body":json.dumps(event)}')['FunctionArn']
    created,_,route,_=protect(api,'http://127.0.0.1/unused',tokens['AccessToken'],app['ClientId'])
    aid=created['ApiId'];integration=api.create_integration(ApiId=aid,IntegrationType='AWS_PROXY',IntegrationUri=arn,PayloadFormatVersion=version)['IntegrationId']
    api.update_route(ApiId=aid,RouteId=route['RouteId'],Target='integrations/'+integration)
    response=call(created['ApiEndpoint']+'/orders',tokens['AccessToken']);assert response.status_code==200,response.text
    context=response.json()['requestContext']['authorizer'];context=context['jwt'] if version=='2.0' else context
    assert context['claims']['cognito:groups']=='["developers"]'
    assert context['claims']['client_id']==app['ClientId'] and context['scopes']==['aws.cognito.signin.user.admin']


@pytest.mark.parametrize('mode',['remote','local','legacy'])
def test_issuer_authority_survives_module_changes_and_legacy_upgrade(source,services,emulator,tmp_path,backend,mode):
    names=['AWS_MOCK_APIGATEWAYV2_BINARY','AWS_MOCK_COGNITO_GATEWAY_BINARY']
    if mode=='legacy':names+=['AWS_MOCK_COGNITO_GATEWAY_LEGACY_BINARY']
    if any(not os.environ.get(name) for name in names):pytest.skip('Set standalone, combined and legacy HTTP gateway binaries')
    bare,combined=[os.environ[name] for name in names[:2]];local=mode!='remote'
    original=os.environ[names[-1]] if mode=='legacy' else combined if local else bare
    process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=original)
    _,owner,_=source
    _,pool,app,tokens,_=identity(endpoint if local else owner)
    api=client(endpoint,'apigatewayv2');created,_,_,_=protect(api,backend,tokens['AccessToken'],app['ClientId']);url=created['ApiEndpoint']+'/orders'
    assert call(url,tokens['AccessToken']).status_code==201
    if mode=='legacy':
        with sqlite3.connect(database) as db:assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='apigateway_cognito_backends'").fetchone()
    process.kill();process.wait(timeout=10);process,_,_=emulator(executable=bare if local else combined)
    if not local:
        with sqlite3.connect(database) as db:db.execute('INSERT INTO cognito_issuers(issuer,pool_id,jwks) VALUES(?,?,?)',[issuer(tokens['AccessToken']),pool,'{"keys":[]}'])
    assert call(url,tokens['AccessToken']).status_code==201
    api.update_api(ApiId=created['ApiId'],Description='redeployed');assert call(url,tokens['AccessToken']).status_code==201
    with sqlite3.connect(database) as db:assert db.execute('SELECT remote FROM apigateway_cognito_backends').fetchall()==[(int(not local),)]
    process.kill();process.wait(timeout=10);process,_,_=emulator('--endpoint-file',str(tmp_path/'gateway.json'),executable=bare if local else combined)
    assert call(url,tokens['AccessToken']).status_code==(201 if local else 401)
    process.kill();process.wait(timeout=10);emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=combined if local else bare)
    assert call(url,tokens['AccessToken']).status_code==201


def test_existing_external_cache_cannot_replace_native_owner_after_discovery_enabled(source,services,emulator,tmp_path,backend):
    binary=os.environ.get('AWS_MOCK_APIGATEWAYV2_BINARY')
    if not binary:pytest.skip('Set standalone HTTP API gateway binary')
    _,owner,_=source
    users,pool,app,tokens,_=identity(owner);token=tokens['AccessToken'];url_issuer=issuer(token)
    public=requests.post(owner,json={'Issuer':url_issuer},headers={'x-amz-target':'AwsEmulatedCognito.GetSigningKeys'},timeout=5).json()
    process,endpoint,database=emulator(executable=binary);api=client(endpoint,'apigatewayv2')
    created,_,_,_=protect(api,backend,token,app['ClientId']);url=created['ApiEndpoint']+'/orders'
    with sqlite3.connect(database) as db:db.execute('INSERT INTO apigateway_jwks(issuer,document,expires) VALUES(?,?,?)',[url_issuer,json.dumps(public),int(time.time())+7200])
    assert call(url,token).status_code==201
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM apigateway_cognito_backends').fetchone()[0]==0
    process.kill();process.wait(timeout=10);emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=binary)
    users.delete_user_pool(UserPoolId=pool)
    assert call(url,token).status_code==401
    with sqlite3.connect(database) as db:assert db.execute('SELECT remote FROM apigateway_cognito_backends').fetchall()==[(1,)]


def test_failed_binding_denies_request_and_missing_issuer_retains_owner(gateway,source,services,backend,tmp_path):
    process,_,database,api=gateway;_,owner,_=source
    _,_,app,tokens,_=identity(owner)
    created,_,_,_=protect(api,backend,tokens['AccessToken'],app['ClientId']);url=created['ApiEndpoint']+'/orders'
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER reject_binding BEFORE INSERT ON apigateway_cognito_backends BEGIN SELECT RAISE(FAIL,'binding failed'); END")
    assert call(url,tokens['AccessToken']).status_code==401
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM apigateway_cognito_backends').fetchone()[0]==0
        db.execute('DROP TRIGGER reject_binding')
    publish(tmp_path,{})
    assert call(url,tokens['AccessToken']).status_code==401
    with sqlite3.connect(database) as db:assert db.execute('SELECT remote FROM apigateway_cognito_backends').fetchall()==[(1,)]
    process.kill();process.wait(timeout=10);services('apigatewayv2')
    assert call(url,tokens['AccessToken']).status_code==201


def test_missing_local_issuer_cannot_fall_back_to_remote_owner_or_external_cache(source,emulator,tmp_path,backend):
    combined=os.environ.get('AWS_MOCK_COGNITO_GATEWAY_BINARY')
    if not combined:pytest.skip('Set combined Cognito and HTTP gateway binary')
    _,owner,_=source
    _,_,app,tokens,_=identity(owner);token=tokens['AccessToken'];url_issuer=issuer(token)
    public=requests.post(owner,json={'Issuer':url_issuer},headers={'x-amz-target':'AwsEmulatedCognito.GetSigningKeys'},timeout=5).json()
    _,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=combined)
    api=client(endpoint,'apigatewayv2');created,_,_,_=protect(api,backend,token,app['ClientId'])
    with sqlite3.connect(database) as db:db.execute('INSERT INTO apigateway_jwks(issuer,document,expires) VALUES(?,?,?)',[url_issuer,json.dumps(public),int(time.time())+7200])
    assert call(created['ApiEndpoint']+'/orders',token).status_code==401
    with sqlite3.connect(database) as db:assert db.execute('SELECT remote FROM apigateway_cognito_backends').fetchall()==[(0,)]
