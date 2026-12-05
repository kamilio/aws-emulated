"""STS verifies native identities without sharing issuer databases or private keys."""
import json
import os
import sqlite3

import pytest

from test_discovered_logs import services
from test_discovered_credentials import api
from test_cognito_auth import setup as pool_setup, create, login, decode
from test_sts_web_identity import setup as role_setup, assume, rejected


@pytest.fixture
def cognito(services, monkeypatch):
    binary = os.environ.get('AWS_MOCK_COGNITO_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_COGNITO_BINARY')
    monkeypatch.setenv('AWS_MOCK_COGNITO_IDP_BINARY', binary)
    process, endpoint, db = services('cognito-idp')
    client = api('cognito-idp', endpoint, account='111222333444')
    pool, app = pool_setup(client, secret=False)
    create(client, pool)
    tokens = login(client, app)['AuthenticationResult']
    claims = json.loads(decode(tokens['IdToken'].split('.')[1]))
    return process, client, db, pool, app, tokens, claims


def configure(services, claims, audience):
    _, endpoint, _ = services('iam')
    iam, provider, role, _ = role_setup(endpoint, claims['iss'], audience=audience, conditions={
        'StringEquals':{claims['iss'].split('://',1)[1]+':aud':audience, claims['iss'].split('://',1)[1]+':sub':claims['sub']}})
    process, endpoint, db = services('sts')
    return iam, provider, role, process, endpoint, db


def test_independent_cognito_id_token_and_real_queue_traffic(services, cognito):
    _, _, _, _, app, tokens, claims = cognito
    iam, _, role, _, endpoint, db = configure(services, claims, app['ClientId'])
    iam.put_role_policy(RoleName=role['RoleName'],PolicyName='queue-test',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Action':['sqs:CreateQueue','sqs:GetQueueAttributes','sqs:SendMessage','sqs:ReceiveMessage'],'Resource':'arn:aws:sqs:us-east-1:111222333444:native-identity'}]}))
    result = assume(endpoint, role, tokens['IdToken'])
    assert result['SubjectFromWebIdentityToken'] == claims['sub']
    credentials = result['Credentials']
    assert api('sts', endpoint, credentials).get_caller_identity()['Account'] == '111222333444'
    _, endpoint, _ = services('sqs')
    sqs = api('sqs', endpoint, credentials)
    url = sqs.create_queue(QueueName='native-identity')['QueueUrl']
    sqs.send_message(QueueUrl=url, MessageBody='independent native identity')
    assert sqs.receive_message(QueueUrl=url)['Messages'][0]['Body'] == 'independent native identity'
    with sqlite3.connect(db) as sql:
        assert not sql.execute("SELECT name FROM sqlite_master WHERE name IN ('cognito_resources','cognito_issuers','iam_resources','iam_oidc_providers')").fetchall()


def test_cognito_rotation_deletion_and_private_key_isolation(services, cognito):
    _, source, source_db, pool, app, tokens, claims = cognito
    _, _, role, _, endpoint, db = configure(services, claims, app['ClientId'])
    credentials = assume(endpoint, role, tokens['IdToken'])['Credentials']
    with sqlite3.connect(source_db) as sql:
        internal = json.loads(sql.execute("SELECT internal FROM cognito_resources WHERE kind='pool' AND id=?", [pool]).fetchone()[0])
        secrets = [key['private'] for key in internal['signingKeys'].values()]
        # Force the native issuer to generate and publish a new ID-token signing key.
        sql.execute("UPDATE cognito_resources SET internal=json_remove(internal,'$.signingKeys.id') WHERE kind='pool' AND id=?", [pool])
    rotated = login(source, app)['AuthenticationResult']['IdToken']
    assert json.loads(decode(rotated.split('.')[0]))['kid'] != json.loads(decode(tokens['IdToken'].split('.')[0]))['kid']
    assert assume(endpoint, role, rotated)['Credentials']
    rejected(endpoint, role, tokens['IdToken'])
    source.delete_user_pool(UserPoolId=pool)
    rejected(endpoint, role, rotated)
    assert api('sts', endpoint, credentials).get_caller_identity()['Account'] == '111222333444'
    for path in [db,db.with_name(db.name+'-wal'),db.parent/'server.log']:
        if path.exists():
            data=path.read_bytes()
            for value in [*secrets,tokens['IdToken'],rotated]: assert value.encode() not in data


def test_cognito_outages_missing_discovery_and_independent_restarts(services, cognito, tmp_path):
    from test_service_discovery import publish
    process, _, _, _, app, tokens, claims = cognito
    _, _, role, sts_process, endpoint, db = configure(services, claims, app['ClientId'])
    credentials = assume(endpoint, role, tokens['IdToken'])['Credentials']
    process.kill(); process.wait(timeout=10)
    rejected(endpoint, role, tokens['IdToken'], code='InternalError')
    assert api('sts', endpoint, credentials).get_caller_identity()['Account'] == '111222333444'
    services('cognito-idp')
    assert assume(endpoint, role, tokens['IdToken'])['Credentials']
    publish(tmp_path, {name:url for name,url in services.endpoints.items() if name!='cognito-idp'})
    rejected(endpoint, role, tokens['IdToken'], code='ServiceDisabled')
    publish(tmp_path, services.endpoints)
    sts_process.kill(); sts_process.wait(timeout=10); services('sts')
    assert assume(endpoint, role, tokens['IdToken'])['Credentials']
    with sqlite3.connect(db) as sql:
        assert sql.execute('SELECT issuer,service FROM sts_issuer_sources').fetchall() == [(claims['iss'],'cognito-idp')]


@pytest.mark.parametrize('table', ['sts_issuer_sources', 'local_credentials'])
def test_failed_binding_and_session_writes_are_atomic(services, cognito, table):
    _, _, _, _, app, tokens, claims = cognito
    _, _, role, _, endpoint, db = configure(services, claims, app['ClientId'])
    with sqlite3.connect(db) as sql:
        sql.execute(f"CREATE TRIGGER fail_session BEFORE INSERT ON {table} BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    rejected(endpoint, role, tokens['IdToken'], code='InternalError')
    with sqlite3.connect(db) as sql:
        for name in ['sts_issuer_sources','sts_remote_roles','local_credentials']:
            assert sql.execute('SELECT count(*) FROM '+name).fetchone()[0] == 0
        sql.execute('DROP TRIGGER fail_session')
    assert assume(endpoint, role, tokens['IdToken'])['Credentials']


def test_inflight_public_key_snapshot_does_not_lock_sts_or_cache_keys(services, cognito, tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from test_secretsmanager_discovered_writes import delayed_kms
    _, source, _, pool, app, tokens, claims = cognito
    _, _, role, _, endpoint, _ = configure(services, claims, app['ClientId'])
    with delayed_kms(services,tmp_path,source.meta.endpoint_url,action='GetSigningKeys',service='cognito-idp') as (accepted,release), ThreadPoolExecutor() as executor:
        future = executor.submit(assume, endpoint, role, tokens['IdToken'])
        try:
            assert accepted.wait(5)
            assert api('sts', endpoint).get_session_token()['Credentials']
            source.delete_user_pool(UserPoolId=pool)
        finally: release.set()
        assert future.result(timeout=5)['Credentials']
    rejected(endpoint, role, tokens['IdToken'])


def test_native_key_rpc_returns_only_public_keys_and_exact_issuer(services, cognito):
    import requests
    _, source, _, _, _, _, claims = cognito
    def read(issuer):
        response=requests.post(source.meta.endpoint_url, json={'Issuer':issuer}, headers={
            'x-amz-target':'AwsEmulatedCognito.GetSigningKeys',
            'authorization':'AWS4-HMAC-SHA256 Credential=999999999999/19700101/cn-north-1/cognito-idp/aws4_request',
        }, timeout=5)
        assert response.status_code==200,response.text
        return response.json()
    result=read(claims['iss'])
    assert len(result['keys'])==2
    assert all(set(key)=={'kty','use','alg','kid','n','e'} for key in result['keys'])
    for issuer in [claims['iss']+'/',claims['iss'].replace('https:','http:'),claims['iss']+'missing']:
        assert read(issuer) is None


@pytest.mark.parametrize('region,partition',[('cn-northwest-1','aws-cn'),('us-gov-east-1','aws-us-gov')])
def test_native_keys_support_partition_and_cross_account_federation(services, monkeypatch, region, partition):
    monkeypatch.setenv('AWS_MOCK_COGNITO_IDP_BINARY',os.environ['AWS_MOCK_COGNITO_BINARY'])
    _, endpoint, _ = services('cognito-idp')
    source=api('cognito-idp',endpoint,account='444455556666',region=region)
    pool,app=pool_setup(source,secret=False);create(source,pool)
    jwt=login(source,app)['AuthenticationResult']['IdToken'];claims=json.loads(decode(jwt.split('.')[1]))
    _, endpoint, _ = services('iam');iam=api('iam',endpoint,account='111222333444',region=region)
    provider=iam.create_open_id_connect_provider(Url=claims['iss'],ClientIDList=[app['ClientId']])['OpenIDConnectProviderArn']
    role=iam.create_role(RoleName='federated',AssumeRolePolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':{'Federated':provider},'Action':'sts:AssumeRoleWithWebIdentity'}]}))['Role']
    _, endpoint, _ = services('sts')
    credentials=assume(endpoint,role,jwt)['Credentials']
    assert api('sts',endpoint,credentials,region=region).get_caller_identity()['Arn']==f'arn:{partition}:sts::111222333444:assumed-role/federated/developer-session'


def test_remote_issuer_survives_adding_local_cognito(emulator, services, cognito, tmp_path):
    full=os.environ.get('AWS_MOCK_KEYS_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_KEYS_FULL_BINARY')
    _, source, _, pool, app, tokens, claims=cognito
    _, iam_endpoint, _=services('iam')
    _, _, role, _=role_setup(iam_endpoint,claims['iss'],audience=app['ClientId'],conditions={'StringEquals':{claims['iss'].split('://',1)[1]+':sub':claims['sub']}})
    process,endpoint,db=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_STS_BINARY'])
    assert assume(endpoint,role,tokens['IdToken'])['Credentials']
    process.kill();process.wait(timeout=10);emulator(executable=full)
    with sqlite3.connect(db) as sql:
        sql.execute('INSERT INTO cognito_issuers(issuer,pool_id,jwks) VALUES(?,?,?)',[claims['iss'],pool,json.dumps({'keys':[]})])
    assert assume(endpoint,role,tokens['IdToken'])['Credentials']
    source.delete_user_pool(UserPoolId=pool)
    rejected(endpoint,role,tokens['IdToken'])


def test_legacy_local_keys_survive_module_removal_and_keep_authority(emulator, services, tmp_path):
    legacy=os.environ.get('AWS_MOCK_KEYS_LEGACY_BINARY')
    if not legacy:pytest.skip('Set AWS_MOCK_KEYS_LEGACY_BINARY')
    process,endpoint,db=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=legacy)
    source=api('cognito-idp',endpoint,account='111222333444')
    pool,app=pool_setup(source,secret=False);create(source,pool)
    jwt=login(source,app)['AuthenticationResult']['IdToken'];claims=json.loads(decode(jwt.split('.')[1]))
    _,_,role,_=role_setup(endpoint,claims['iss'],audience=app['ClientId'],conditions={'StringEquals':{claims['iss'].split('://',1)[1]+':sub':claims['sub']}})
    # An empty publication is enough: this issuer and role remain local.
    from test_service_discovery import publish
    publish(tmp_path,{})
    process.kill();process.wait(timeout=10)
    process,_,_=emulator(executable=os.environ['AWS_MOCK_STS_BINARY'])
    assert assume(endpoint,role,jwt)['Credentials']
    with sqlite3.connect(db) as sql:
        assert sql.execute('SELECT issuer,service FROM sts_issuer_sources').fetchall()==[(claims['iss'],'local')]
    process.kill();process.wait(timeout=10)
    process,_,_=emulator(executable=legacy)
    source.delete_user_pool(UserPoolId=pool)
    process.kill();process.wait(timeout=10);emulator(executable=os.environ['AWS_MOCK_STS_BINARY'])
    rejected(endpoint,role,jwt)
