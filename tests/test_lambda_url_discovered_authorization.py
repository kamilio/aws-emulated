"""The existing URL authorization contract also holds across separate IAM/STS owners."""
from concurrent.futures import ThreadPoolExecutor
import os
import time

import pytest

import test_lambda_url_authorization as auth
from test_lambda_url_authorization import (
    test_private_url_root_context_alias_updates_and_public_transition,
    test_private_url_users_groups_managed_versions_and_explicit_deny,
    test_private_url_cross_account_requires_identity_and_resource_grants,
    test_private_url_boundaries_role_sessions_and_deny_precedence,
    test_private_url_policy_conditions_tags_and_negated_lists,
    test_private_url_federation_direct_grants_and_issuer_denies,
    test_private_url_direct_user_grants_and_boundary_denies,
    test_private_url_role_session_tags_source_identity_and_context,
    test_private_url_recreated_roles_do_not_inherit_old_sessions,
)
from test_lambda_urls import runtime,SOURCE
from test_lambda_runtime import client,create
from test_sns import client as sdk
from test_discovered_logs import services
from test_service_discovery import publish
from test_secretsmanager_discovered_writes import delayed_kms
from test_scheduler import records,execute


@pytest.fixture
def emulator(emulator,services,monkeypatch,tmp_path):
    binary=os.environ.get('AWS_MOCK_LAMBDA_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_LAMBDA_BINARY to the Lambda-only executable')
    owners={name:services(name) for name in ['iam','sts']}
    original=auth.service
    monkeypatch.setattr(auth,'service',lambda endpoint,name,**kwargs:original(owners[name][1] if name in owners else endpoint,name,**kwargs))
    def start(*args,**kwargs):
        return emulator(*args,'--service-endpoints',str(tmp_path/'endpoints.json'),executable=kwargs.pop('executable',binary),**kwargs)
    start.owners=owners
    return start


def setup(emulator,name):
    process,endpoint,database=emulator()
    api=client(endpoint);iam=auth.service(endpoint,'iam')
    function=create(api,name,SOURCE)
    url=api.create_function_url_config(FunctionName=name,AuthType='AWS_IAM')['FunctionUrl']
    identity,key=auth.user(iam,name)
    iam.put_user_policy(UserName=name,PolicyName='invoke',PolicyDocument=auth.policy())
    return process,endpoint,database,api,iam,function,url,identity,key


def test_owner_outages_updates_restart_and_secret_isolation(emulator,services,tmp_path,name,runtime):
    process,endpoint,database,api,iam,function,url,identity,key=setup(emulator,name)
    assert auth.request(url,key).status_code==202
    temporary=auth.service(endpoint,'sts',credentials=key).get_session_token()['Credentials']
    for credentials in [key,temporary]:
        for query in [False,True]:
            options={} if query else {'method':'POST','data':b'body stays in Lambda','headers':{'Content-Type':'text/plain'}}
            response=auth.request(url,credentials,query=query,**options)
            assert response.status_code==202,response.text
            if not query:assert response.json()['event']['body']=='body stays in Lambda'
        assert auth.request(url,dict(credentials,SecretAccessKey='wrong')).status_code==403
    assert not records(database,"SELECT name FROM sqlite_master WHERE name IN ('iam_resources','local_credentials')")
    assert records(database,'SELECT id,source FROM lambda_url_identities')==[(identity['UserId'],'iam')]
    for path in [database,*database.parent.glob(database.name+'-*'),database.parent/'server.log']:
        data=path.read_bytes()
        for secret in [key['SecretAccessKey'],temporary['SecretAccessKey'],temporary['SessionToken']]:assert secret.encode() not in data
    for service,credentials in [('iam',key),('sts',temporary)]:
        owner,_,_=emulator.owners[service];owner.kill();owner.wait(timeout=10)
        assert auth.request(url,credentials).status_code==403
        emulator.owners[service]=services(service)
        assert auth.request(url,credentials).status_code==202
    process.kill();process.wait(timeout=10);emulator()
    assert api.get_function_url_config(FunctionName=name)['FunctionUrl']==url
    assert auth.request(url,temporary).status_code==202
    publish(tmp_path,{'sts':services.endpoints['sts']})
    assert auth.request(url,temporary).status_code==403  # No ignored identity denies during IAM outage.
    publish(tmp_path,services.endpoints)
    iam.put_user_policy(UserName=name,PolicyName='deny',PolicyDocument=auth.policy(effect='Deny'))
    assert auth.request(url,temporary).status_code==403
    iam.delete_user_policy(UserName=name,PolicyName='deny')
    assert auth.request(url,temporary).status_code==202
    execute(emulator.owners['sts'][2],"UPDATE local_credentials SET document=json_set(document,'$.Expiration',?) WHERE id=?",[time.time()-1,temporary['AccessKeyId']])
    assert auth.request(url,temporary).status_code==403
    api.delete_function(FunctionName=name)


def test_delayed_owner_rechecks_expiration_url_changes_and_local_resource_denies(emulator,services,tmp_path,name,runtime):
    _,endpoint,database,api,iam,function,url,identity,key=setup(emulator,name)
    with delayed_kms(services,tmp_path,services.endpoints['iam'],action='VerifyFunctionUrlRequest',service='iam') as (entered,resume):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(auth.request,url,key,query=True,expires=1)
            assert entered.wait(10)
            api.tag_resource(Resource=function['FunctionArn'],Tags={'during-auth':'available'})
            time.sleep(1.1);resume.set();assert pending.result(timeout=10).status_code==403
    with delayed_kms(services,tmp_path,services.endpoints['iam'],action='GetFunctionUrlPolicies',service='iam') as (entered,resume):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(auth.request,url,key);assert entered.wait(10)
            api.update_function_url_config(FunctionName=name,AuthType='NONE')
            resume.set();assert pending.result(timeout=10).status_code==403
    api.update_function_url_config(FunctionName=name,AuthType='AWS_IAM')
    assert auth.request(url,key).status_code==202
    # A resource-policy change on Lambda is checked after remote policy lookup.
    with delayed_kms(services,tmp_path,services.endpoints['iam'],action='GetFunctionUrlPolicies',service='iam') as (entered,resume):
        with ThreadPoolExecutor(1) as pool:
            pending=pool.submit(auth.request,url,key);assert entered.wait(10)
            api.delete_function_url_config(FunctionName=name)
            resume.set();assert pending.result(timeout=10).status_code==403
    api.delete_function(FunctionName=name)


def test_module_additions_keep_remote_policy_owner_and_failed_binding_rejects(emulator,services,name,runtime):
    full=os.environ.get('AWS_MOCK_LAMBDA_URL_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_LAMBDA_URL_FULL_BINARY')
    process,endpoint,database,api,iam,function,url,identity,key=setup(emulator,name)
    execute(database,"CREATE TRIGGER fail_binding BEFORE INSERT ON lambda_url_identities BEGIN SELECT RAISE(FAIL,'policy owner checkpoint'); END")
    assert auth.request(url,key).status_code==500
    execute(database,'DROP TRIGGER fail_binding')
    assert auth.request(url,key).status_code==202
    process.kill();process.wait(timeout=10);emulator(executable=full)
    # Newly available local IAM with a same-name identity cannot replace its owner.
    local=sdk(endpoint,'iam')
    shadow=local.create_user(UserName=name)['User'];assert shadow['UserId']!=identity['UserId']
    local.put_user_policy(UserName=name,PolicyName='deny',PolicyDocument=auth.policy(effect='Deny'))
    assert auth.request(url,key).status_code==202
    iam.put_user_policy(UserName=name,PolicyName='deny',PolicyDocument=auth.policy(effect='Deny'))
    assert auth.request(url,key).status_code==403
    api.delete_function(FunctionName=name)
