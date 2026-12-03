"""REST Cognito authorizers verify native tokens across independent databases."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
import sqlite3
import time

import pytest
import requests

from test_discovered_logs import services
from test_apigateway import deploy
from test_apigateway_cognito import identity, protected, call, mutate
from test_apigatewayv2_runtime import backend
from test_cognito_auth import login, decode
from test_secretsmanager_discovered_writes import delayed_kms
from test_service_discovery import publish
from test_sns import client


@pytest.fixture
def gateway(services):
    process,endpoint,database=services('apigateway')
    return process,endpoint,database,client(endpoint,'apigateway')


@pytest.fixture
def source(services):
    return services('cognito-idp')


def url(endpoint,aid):return endpoint+f'/_aws/apigateway-rest/{aid}/prod/orders'


@pytest.mark.parametrize('region,partition',[('us-east-1','aws'),('cn-northwest-1','aws-cn'),('us-gov-east-1','aws-us-gov')])
def test_scoped_pools_signatures_claims_and_no_private_state(gateway,source,backend,region,partition):
    _,endpoint,database,api=gateway;_,owner,owner_db=source
    users,pool,app,tokens,arn=identity(owner,account='111222333444',region=region)
    assert arn.startswith(f'arn:{partition}:')
    wrong=arn.replace('111222333444','999999999999')
    aid,rid,auth=protected(api,backend,[wrong]);deploy(api,aid)
    assert call(url(endpoint,aid),tokens['IdToken']).status_code==401
    api.update_authorizer(restApiId=aid,authorizerId=auth,patchOperations=[{'op':'add','path':'/providerARNs','value':arn}]);deploy(api,aid)
    response=call(url(endpoint,aid),'Bearer '+tokens['IdToken'])
    assert response.status_code==201,response.text
    claims=json.loads(decode(tokens['IdToken'].split('.')[1]))
    assert response.json()['headers']['x-user']==[claims['sub']]
    assert response.json()['headers']['x-groups']==['["developers"]']
    for token in [mutate(owner_db,pool,tokens['IdToken'],{'exp':time.time()-1}),mutate(owner_db,pool,tokens['IdToken'],{'nbf':time.time()+100}),mutate(owner_db,pool,tokens['IdToken'],{'token_use':'refresh'}),mutate(owner_db,pool,tokens['IdToken'],wrong_key=True),mutate(owner_db,pool,tokens['IdToken'],header_changes={'alg':'RS384'})]:
        assert call(url(endpoint,aid),token).status_code==401
    api.update_authorizer(restApiId=aid,authorizerId=auth,patchOperations=[{'op':'replace','path':'/identityValidationExpression','value':'^'+app['ClientId']+'$'}]);deploy(api,aid)
    assert call(url(endpoint,aid),tokens['IdToken']).status_code==201
    assert call(url(endpoint,aid),tokens['AccessToken']).status_code==401
    api.update_authorizer(restApiId=aid,authorizerId=auth,patchOperations=[{'op':'remove','path':'/identityValidationExpression'}])
    api.update_method(restApiId=aid,resourceId=rid,httpMethod='ANY',patchOperations=[{'op':'add','path':'/authorizationScopes','value':'aws.cognito.signin.user.admin'}]);deploy(api,aid)
    assert call(url(endpoint,aid),tokens['AccessToken']).status_code==201
    assert call(url(endpoint,aid),tokens['IdToken']).status_code==401
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT service,remote FROM rest_gateway_backends').fetchall()==[('cognito-idp',1)]
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name IN ('cognito_resources','cognito_issuers')").fetchone()
        assert db.execute('SELECT count(*) FROM rest_gateway_jwks').fetchone()[0]==0
    with sqlite3.connect(owner_db) as db:
        secrets=[key['private'] for key in json.loads(db.execute("SELECT internal FROM cognito_resources WHERE kind='pool' AND id=?",[pool]).fetchone()[0])['signingKeys'].values()]
    for path in [database,database.with_name(database.name+'-wal'),database.parent/'server.log']:
        if path.exists():
            data=path.read_bytes()
            for value in [*secrets,tokens['IdToken'],tokens['AccessToken']]:assert value.encode() not in data


def test_current_keys_rotation_deletion_outages_and_restarts(gateway,source,services,backend,tmp_path):
    process,endpoint,_,api=gateway;worker,owner,owner_db=source
    users,pool,app,tokens,arn=identity(owner)
    aid,_,_=protected(api,backend,[arn]);deploy(api,aid)
    assert call(url(endpoint,aid),tokens['IdToken']).status_code==201
    with sqlite3.connect(owner_db) as db:db.execute("UPDATE cognito_resources SET internal=json_remove(internal,'$.signingKeys.id') WHERE kind='pool' AND id=?",[pool])
    rotated=login(users,app)['AuthenticationResult']['IdToken']
    assert call(url(endpoint,aid),rotated).status_code==201
    assert call(url(endpoint,aid),tokens['IdToken']).status_code==401
    worker.kill();worker.wait(timeout=10)
    assert call(url(endpoint,aid),rotated).status_code==401
    services('cognito-idp')
    assert call(url(endpoint,aid),rotated).status_code==201
    for endpoints in [{},{'cognito-idp':'https://cognito-idp.us-east-1.amazonaws.com'},{'cognito-idp':'http://127.0.0.1:9/invalid'}]:
        publish(tmp_path,endpoints)
        assert call(url(endpoint,aid),rotated).status_code==401
    publish(tmp_path,services.endpoints)
    process.kill();process.wait(timeout=10)
    _,endpoint,_=services('apigateway')
    assert call(url(endpoint,aid),rotated).status_code==201
    users.delete_user_pool(UserPoolId=pool)
    assert call(url(endpoint,aid),rotated).status_code==401


def test_multiple_pools_stage_variables_immutable_deployments_and_openapi(gateway,source,backend):
    _,endpoint,_,api=gateway;_,owner,_=source
    _,pool1,_,tokens1,arn1=identity(owner)
    _,pool2,_,tokens2,arn2=identity(owner,account='111222333444',region='eu-west-1')
    variable=arn2.replace(pool2,'${stageVariables.pool}')
    aid,_,auth=protected(api,backend,[arn1,variable]);deploy(api,aid,variables={'pool':pool2})
    assert call(url(endpoint,aid),tokens1['IdToken']).status_code==201
    assert call(url(endpoint,aid),tokens2['IdToken']).status_code==201
    api.update_authorizer(restApiId=aid,authorizerId=auth,patchOperations=[{'op':'remove','path':'/providerARNs','value':arn1}])
    assert call(url(endpoint,aid),tokens1['IdToken']).status_code==201
    deploy(api,aid);assert call(url(endpoint,aid),tokens1['IdToken']).status_code==401
    api.update_stage(restApiId=aid,stageName='prod',patchOperations=[{'op':'replace','path':'/variables/pool','value':pool1}])
    assert call(url(endpoint,aid),tokens2['IdToken']).status_code==401
    api.update_stage(restApiId=aid,stageName='prod',patchOperations=[{'op':'replace','path':'/variables/pool','value':pool2}])
    for kind in ['swagger','oas30']:
        definition=api.get_export(restApiId=aid,stageName='prod',exportType=kind,parameters={'extensions':'integrations'})['body'].read()
        copied=api.import_rest_api(body=definition)['id'];deploy(api,copied,variables={'pool':pool2})
        assert call(url(endpoint,copied),tokens2['IdToken']).status_code==201
        assert call(url(endpoint,copied),tokens1['IdToken']).status_code==401


def test_scoped_rpc_retains_unscoped_contract_and_reads_only_public_keys(source):
    _,endpoint,_=source
    users,pool,_,tokens,arn=identity(endpoint,account='111222333444')
    issuer=json.loads(decode(tokens['IdToken'].split('.')[1]))['iss']
    def read(**extra):
        response=requests.post(endpoint,json={'Issuer':issuer,**extra},headers={'x-amz-target':'AwsEmulatedCognito.GetSigningKeys','authorization':'AWS4-HMAC-SHA256 Credential=999999999999/19700101/cn-north-1/cognito-idp/aws4_request'},timeout=5)
        assert response.status_code==200,response.text
        return response.json()
    public=read();assert set(public)=={'keys'}
    scoped=read(UserPoolArn=arn);assert scoped==dict(public,UserPoolArn=arn)
    assert all(set(key)=={'kty','use','alg','kid','n','e'} for key in scoped['keys'])
    for invalid in [arn.replace('111222333444','999999999999'),arn.replace('arn:aws:','arn:aws-cn:'),arn+'missing']:
        assert read(UserPoolArn=invalid) is None
    users.delete_user_pool(UserPoolId=pool)
    assert read(UserPoolArn=arn) is None and read()=={'keys':[]}


def test_inflight_key_snapshot_does_not_lock_gateway_or_cache_deleted_pool(gateway,source,services,backend,tmp_path):
    _,endpoint,_,api=gateway;_,owner,_=source
    users,pool,_,tokens,arn=identity(owner)
    aid,_,_=protected(api,backend,[arn]);deploy(api,aid)
    with delayed_kms(services,tmp_path,owner,action='GetSigningKeys',service='cognito-idp') as (accepted,release),ThreadPoolExecutor() as executor:
        pending=executor.submit(call,url(endpoint,aid),tokens['IdToken'])
        try:
            assert accepted.wait(5)
            started=time.monotonic();api.get_rest_api(restApiId=aid);assert time.monotonic()-started<1
            users.delete_user_pool(UserPoolId=pool)
        finally:release.set()
        assert pending.result(timeout=10).status_code==201
    assert call(url(endpoint,aid),tokens['IdToken']).status_code==401


def test_verified_cognito_claims_reach_independent_lambda(gateway,source,services):
    from test_lambda_runtime import create
    _,endpoint,_,api=gateway;_,owner,_=source
    _,_,_,tokens,arn=identity(owner)
    _,fn_endpoint,_=services('lambda','--docker','/does-not-exist')
    fn=create(client(fn_endpoint,'lambda'),'claims','import json\ndef handler(event,context): return {"statusCode":200,"body":json.dumps(event)}')['FunctionArn']
    aid,rid,_=protected(api,'http://127.0.0.1/unused',[arn])
    api.put_integration(restApiId=aid,resourceId=rid,httpMethod='ANY',type='AWS_PROXY',integrationHttpMethod='POST',uri=f'arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/{fn}/invocations');deploy(api,aid)
    response=call(url(endpoint,aid),tokens['IdToken'])
    assert response.status_code==200,response.text
    claims=response.json()['requestContext']['authorizer']['claims']
    assert claims['email']=='developer@example.com' and claims['cognito:groups']=='["developers"]'


@pytest.mark.parametrize('mode',['remote','local','legacy'])
def test_saved_authority_survives_module_changes_and_discovery_removal(source,services,emulator,tmp_path,backend,mode):
    names=['AWS_MOCK_APIGATEWAY_BINARY','AWS_MOCK_APIGATEWAY_COMBINED_BINARY']
    if mode=='legacy':names+=['AWS_MOCK_APIGATEWAY_LEGACY_BINARY']
    if any(not os.environ.get(name) for name in names):pytest.skip('Set standalone/combined/legacy gateway binaries')
    bare,combined=[os.environ[name] for name in names[:2]];local=mode!='remote'
    original=os.environ[names[-1]] if mode=='legacy' else combined if local else bare
    process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=original)
    _,owner,_=source
    users,pool,_,tokens,arn=identity(endpoint if local else owner)
    api=client(endpoint,'apigateway');aid,_,_=protected(api,backend,[arn]);deploy(api,aid)
    assert call(url(endpoint,aid),tokens['IdToken']).status_code==201
    process.kill();process.wait(timeout=10)
    process,_,_=emulator(executable=bare if local else combined)
    if not local:
        claims=json.loads(decode(tokens['IdToken'].split('.')[1]))
        with sqlite3.connect(database) as db:db.execute('INSERT INTO cognito_issuers(issuer,pool_id,jwks) VALUES(?,?,?)',[claims['iss'],pool,'{"keys":[]}'])
    assert call(url(endpoint,aid),tokens['IdToken']).status_code==201
    deploy(api,aid);assert call(url(endpoint,aid),tokens['IdToken']).status_code==201
    with sqlite3.connect(database) as db:assert db.execute("SELECT remote FROM rest_gateway_backends WHERE service='cognito-idp'").fetchone()[0]==int(not local)
    process.kill();process.wait(timeout=10)
    process,_,_=emulator('--endpoint-file',str(tmp_path/'endpoint.json'),executable=bare if local else combined)
    assert call(url(endpoint,aid),tokens['IdToken']).status_code==(201 if local else 401)
    process.kill();process.wait(timeout=10)
    emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=combined if local else bare)
    assert call(url(endpoint,aid),tokens['IdToken']).status_code==201


def test_legacy_unscoped_owner_cannot_authorize_pool_account(gateway,services,emulator,tmp_path,backend):
    legacy=os.environ.get('AWS_MOCK_APIGATEWAY_LEGACY_BINARY')
    if not legacy:pytest.skip('Set legacy Cognito-capable executable')
    _,endpoint,_,api=gateway
    _,owner,_=emulator(executable=legacy)
    _,_,_,tokens,arn=identity(owner)
    publish(tmp_path,dict(services.endpoints,**{'cognito-idp':owner}))
    aid,_,_=protected(api,backend,[arn]);deploy(api,aid)
    assert call(url(endpoint,aid),tokens['IdToken']).status_code==401


def test_public_key_cache_is_preserved_without_discovery_but_cannot_override_remote_scope(source,services,emulator,tmp_path,backend):
    binary=os.environ.get('AWS_MOCK_APIGATEWAY_BINARY')
    if not binary:pytest.skip('Set standalone gateway binary')
    _,owner,_=source
    _,_,_,tokens,arn=identity(owner)
    issuer=json.loads(decode(tokens['IdToken'].split('.')[1]))['iss']
    public=requests.post(owner,json={'Issuer':issuer},headers={'x-amz-target':'AwsEmulatedCognito.GetSigningKeys'},timeout=5).json()
    process,endpoint,database=emulator(executable=binary)
    api=client(endpoint,'apigateway');aid,_,auth=protected(api,backend,[arn]);deploy(api,aid)
    with sqlite3.connect(database) as db:db.execute('INSERT INTO rest_gateway_jwks(issuer,document,expires) VALUES(?,?,?)',[issuer,json.dumps(public),int(time.time())+7200])
    assert call(url(endpoint,aid),tokens['IdToken']).status_code==201
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM rest_gateway_backends').fetchone()[0]==0
    process.kill();process.wait(timeout=10)
    emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=binary)
    wrong=arn.replace('000000000000','999999999999')
    api.update_authorizer(restApiId=aid,authorizerId=auth,patchOperations=[{'op':'remove','path':'/providerARNs','value':arn},{'op':'add','path':'/providerARNs','value':wrong}]);deploy(api,aid)
    assert call(url(endpoint,aid),tokens['IdToken']).status_code==401
    api.update_authorizer(restApiId=aid,authorizerId=auth,patchOperations=[{'op':'add','path':'/providerARNs','value':arn}]);deploy(api,aid)
    assert call(url(endpoint,aid),tokens['IdToken']).status_code==201
    publish(tmp_path,{})
    assert call(url(endpoint,aid),tokens['IdToken']).status_code==401


def test_failed_backend_binding_denies_request_and_recovers(gateway,source,backend):
    _,endpoint,database,api=gateway;_,owner,_=source
    _,_,_,tokens,arn=identity(owner)
    aid,_,_=protected(api,backend,[arn]);deploy(api,aid)
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER reject_binding BEFORE INSERT ON rest_gateway_backends BEGIN SELECT RAISE(FAIL,'binding failure'); END")
    assert call(url(endpoint,aid),tokens['IdToken']).status_code==500
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM rest_gateway_backends').fetchone()[0]==0
        db.execute('DROP TRIGGER reject_binding')
    assert call(url(endpoint,aid),tokens['IdToken']).status_code==201
    api.delete_rest_api(restApiId=aid)
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM rest_gateway_backends').fetchone()[0]==0
