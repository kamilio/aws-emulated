import json
import os

import boto3
import pytest
import requests

from test_lambda_runtime import client, create
from test_lambda_urls import SOURCE, public, runtime
from test_lambda_url_signatures import signed, send
from test_discovered_logs import services

ACTIONS=['lambda:InvokeFunctionUrl','lambda:InvokeFunction']


def service(endpoint,name,account='test',credentials=None):
    options={'aws_access_key_id':account,'aws_secret_access_key':'test'}
    if credentials: options={'aws_access_key_id':credentials['AccessKeyId'],'aws_secret_access_key':credentials['SecretAccessKey'],'aws_session_token':credentials.get('SessionToken')}
    return boto3.client(name,endpoint_url=endpoint,region_name='us-east-1',**options)


def policy(resource='*',actions=ACTIONS,effect='Allow',condition=None,**extra):
    statement={'Effect':effect,'Action':actions,'Resource':resource,**extra}
    if condition is not None: statement['Condition']=condition
    return json.dumps({'Version':'2012-10-17','Statement':[statement]})


def user(iam,name):
    identity=iam.create_user(UserName=name)['User']
    credentials=iam.create_access_key(UserName=name)['AccessKey']
    return identity,credentials


def request(url,credentials,**options):
    return send(signed(url,key=credentials['AccessKeyId'],secret=credentials['SecretAccessKey'],token=credentials.get('SessionToken'),**options))


def grant(api,name,principal,qualifier=None):
    options={'Qualifier':qualifier} if qualifier else {}
    api.add_permission(FunctionName=name,StatementId='url',Action='lambda:InvokeFunctionUrl',Principal=principal,FunctionUrlAuthType='AWS_IAM',**options)
    api.add_permission(FunctionName=name,StatementId='invoke',Action='lambda:InvokeFunction',Principal=principal,InvokedViaFunctionUrl=True,**options)


def test_private_url_root_context_alias_updates_and_public_transition(emulator,name,runtime):
    process,endpoint,_=emulator()
    api=client(endpoint)
    function=create(api,name,SOURCE,Publish=True)
    api.create_alias(FunctionName=name,Name='live',FunctionVersion='1')
    config=api.create_function_url_config(FunctionName=name,Qualifier='live',AuthType='AWS_IAM',Cors={'AllowOrigins':['https://example.test'],'AllowMethods':['GET']})
    url=config['FunctionUrl']
    assert requests.get(url,timeout=10).status_code == 403
    assert requests.options(url,headers={'Origin':'https://example.test','Access-Control-Request-Method':'GET'},timeout=10).status_code == 200
    response=send(signed(url))
    assert response.status_code == 202,response.text
    value=response.json()
    assert value['version']=='1' and value['arn'].endswith(':live')
    assert value['event']['requestContext']['authorizer']['iam'] == {'accessKey':'test','accountId':'000000000000','userArn':'arn:aws:iam::000000000000:root','userId':'000000000000'}
    assert send(signed(url,query=True)).status_code == 202
    assert send(signed(url,key='111222333444')).status_code == 403
    process.kill();process.wait(timeout=10);emulator()
    assert api.get_function_url_config(FunctionName=name,Qualifier='live')['FunctionUrl']==url
    assert send(signed(url)).status_code == 202
    api.update_function_url_config(FunctionName=name,Qualifier='live',AuthType='NONE')
    assert requests.get(url,timeout=10).status_code == 403
    public(api,name,'live')
    assert 'authorizer' not in requests.get(url,timeout=10).json()['event']['requestContext']
    api.update_function_url_config(FunctionName=name,Qualifier='live',AuthType='AWS_IAM')
    assert requests.get(url,timeout=10).status_code == 403
    api.delete_function(FunctionName=name)


def test_private_url_users_groups_managed_versions_and_explicit_deny(emulator,name,runtime):
    _,endpoint,_=emulator()
    api=client(endpoint);iam=service(endpoint,'iam')
    function=create(api,name,SOURCE)
    url=api.create_function_url_config(FunctionName=name,AuthType='AWS_IAM')['FunctionUrl']
    identity,credentials=user(iam,name)
    assert request(url,credentials).status_code == 403
    iam.put_user_policy(UserName=name,PolicyName='invoke',PolicyDocument=policy(function['FunctionArn'],[ACTIONS[0]]))
    assert request(url,credentials).status_code == 403
    iam.put_user_policy(UserName=name,PolicyName='invoke',PolicyDocument=policy(function['FunctionArn'],condition={'StringEquals':{'lambda:FunctionUrlAuthType':'AWS_IAM'},'Bool':{'lambda:InvokedViaFunctionUrl':'true'}}))
    result=request(url,credentials)
    assert result.status_code == 202,result.text
    assert result.json()['event']['requestContext']['authorizer']['iam']['userArn']==identity['Arn']
    iam.create_group(GroupName=name)
    iam.add_user_to_group(GroupName=name,UserName=name)
    iam.put_group_policy(GroupName=name,PolicyName='deny',PolicyDocument=policy(effect='Deny',actions=[ACTIONS[1]]))
    grant(api,name,identity['Arn'])
    assert request(url,credentials).status_code == 403
    iam.delete_group_policy(GroupName=name,PolicyName='deny')
    iam.delete_user_policy(UserName=name,PolicyName='invoke')
    assert request(url,credentials).status_code == 202  # Direct resource grant.
    api.remove_permission(FunctionName=name,StatementId='url')
    api.remove_permission(FunctionName=name,StatementId='invoke')
    assert request(url,credentials).status_code == 403
    managed=iam.create_policy(PolicyName=name,PolicyDocument=policy(function['FunctionArn']))['Policy']['Arn']
    iam.attach_group_policy(GroupName=name,PolicyArn=managed)
    assert request(url,credentials).status_code == 202
    iam.create_policy_version(PolicyArn=managed,PolicyDocument=policy(actions='s3:*'),SetAsDefault=True)
    assert request(url,credentials).status_code == 403
    iam.set_default_policy_version(PolicyArn=managed,VersionId='v1')
    assert request(url,credentials).status_code == 202
    iam.detach_group_policy(GroupName=name,PolicyArn=managed)
    iam.attach_user_policy(UserName=name,PolicyArn='arn:aws:iam::aws:policy/AWSLambda_FullAccess')
    assert request(url,credentials).status_code == 202
    api.update_function_url_config(FunctionName=name,AuthType='NONE')
    public(api,name)
    assert request(url,credentials).status_code == 202
    iam.put_group_policy(GroupName=name,PolicyName='deny',PolicyDocument=policy(effect='Deny'))
    assert request(url,credentials).status_code == 403
    assert requests.get(url,timeout=10).status_code == 202
    api.delete_function(FunctionName=name)


def test_private_url_cross_account_requires_identity_and_resource_grants(emulator,name,runtime):
    _,endpoint,_=emulator()
    api=client(endpoint);iam=service(endpoint,'iam',account='111222333444')
    function=create(api,name,SOURCE,Publish=True)
    api.create_alias(FunctionName=name,Name='live',FunctionVersion='1')
    url=api.create_function_url_config(FunctionName=name,Qualifier='live',AuthType='AWS_IAM')['FunctionUrl']
    identity,credentials=user(iam,name)
    grant(api,name,'111222333444','live')
    assert request(url,credentials).status_code == 403
    iam.put_user_policy(UserName=name,PolicyName='invoke',PolicyDocument=policy(function['FunctionArn'].removesuffix(':1')))
    assert request(url,credentials).status_code == 403  # An unqualified ARN does not grant an alias.
    iam.put_user_policy(UserName=name,PolicyName='invoke',PolicyDocument=policy(function['FunctionArn'].removesuffix(':1')+':live'))
    assert request(url,credentials).status_code == 202
    api.remove_permission(FunctionName=name,Qualifier='live',StatementId='url')
    assert request(url,credentials).status_code == 403
    api.add_permission(FunctionName=name,Qualifier='live',StatementId='url',Action=ACTIONS[0],Principal=identity['Arn'],FunctionUrlAuthType='AWS_IAM')
    assert request(url,credentials).status_code == 202
    iam.delete_user_policy(UserName=name,PolicyName='invoke')
    assert request(url,credentials).status_code == 403
    api.delete_function(FunctionName=name)


def test_private_url_boundaries_role_sessions_and_deny_precedence(emulator,name,runtime):
    _,endpoint,_=emulator()
    api=client(endpoint);iam=service(endpoint,'iam');sts=service(endpoint,'sts')
    function=create(api,name,SOURCE)
    url=api.create_function_url_config(FunctionName=name,AuthType='AWS_IAM')['FunctionUrl']
    boundary=iam.create_policy(PolicyName=name,PolicyDocument=policy(actions=[ACTIONS[0]]))['Policy']['Arn']
    role=iam.create_role(RoleName=name,PermissionsBoundary=boundary,AssumeRolePolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':'*','Action':'sts:AssumeRole'}]}))['Role']
    iam.put_role_policy(RoleName=name,PolicyName='invoke',PolicyDocument=policy())
    assumed=sts.assume_role(RoleArn=role['Arn'],RoleSessionName='developer')
    credentials=assumed['Credentials']
    assert request(url,credentials).status_code == 403
    grant(api,name,role['Arn'])
    assert request(url,credentials).status_code == 403  # A role ARN grant retains the boundary.
    for sid in ['url','invoke']:api.remove_permission(FunctionName=name,StatementId=sid)
    grant(api,name,assumed['AssumedRoleUser']['Arn'])
    result=request(url,credentials)
    assert result.status_code == 202,result.text  # Direct session grants bypass an implicit boundary deny.
    assert result.json()['event']['requestContext']['authorizer']['iam']['userArn']==assumed['AssumedRoleUser']['Arn']
    iam.create_policy_version(PolicyArn=boundary,PolicyDocument=policy(effect='Deny'),SetAsDefault=True)
    assert request(url,credentials).status_code == 403  # An explicit boundary deny always applies.
    iam.delete_role_permissions_boundary(RoleName=name)
    assert request(url,credentials).status_code == 202
    iam.put_role_policy(RoleName=name,PolicyName='deny',PolicyDocument=policy(effect='Deny'))
    assert request(url,credentials).status_code == 403
    iam.delete_role_policy(RoleName=name,PolicyName='deny')
    api.delete_function(FunctionName=name)


def test_private_url_policy_conditions_tags_and_negated_lists(emulator,name,runtime):
    _,endpoint,_=emulator()
    api=client(endpoint);iam=service(endpoint,'iam')
    create(api,name,SOURCE,Tags={'Team':'development'})
    url=api.create_function_url_config(FunctionName=name,AuthType='AWS_IAM')['FunctionUrl']
    identity,credentials=user(iam,name)
    iam.tag_user(UserName=name,Tags=[{'Key':'Team','Value':'development'}])
    cases=[
        ({'StringEquals':{'aws:ResourceTag/Team':'${aws:PrincipalTag/Team}'}},202),
        ({'StringEquals':{'aws:ResourceTag/Team':'production'}},403),
        ({'StringEquals':{'aws:username':name,'aws:PrincipalType':'User'}},202),
        ({'ArnLike':{'aws:PrincipalArn':'arn:aws:iam::*:user/'+name}},202),
        ({'IpAddress':{'aws:SourceIp':'127.0.0.0/8'}},202),
        ({'NotIpAddress':{'aws:SourceIp':['127.0.0.0/8','10.0.0.0/8']}},403),
        ({'Bool':{'aws:SecureTransport':True}},403),
        ({'Null':{'aws:MultiFactorAuthPresent':True}},202),
        ({'BoolIfExists':{'aws:MultiFactorAuthPresent':True}},202),
        ({'StringNotEquals':{'lambda:FunctionUrlAuthType':['NONE','AWS_IAM']}},403),
        ({'NumericNotEquals':{'aws:EpochTime':[0,1]}},202),
        ({'DateGreaterThan':{'aws:CurrentTime':'2000-01-01T00:00:00Z'}},202),
        ({'StringEquals':{'aws:PrincipalOrgID':'o-unavailable'}},403),
        ({'Unsupported':{'aws:SourceArn':'anything'}},501),
        ({'StringEquals':{'aws:UnknownCondition':'value'}},501),
    ]
    for condition,status in cases:
        iam.put_user_policy(UserName=name,PolicyName='invoke',PolicyDocument=policy(condition=condition))
        response=request(url,credentials)
        assert response.status_code==status,(condition,response.text)
    iam.put_user_policy(UserName=name,PolicyName='invoke',PolicyDocument=json.dumps({'Version':'2012-10-17','Statement':{'Effect':'Allow','NotAction':'s3:*','NotResource':'arn:aws:lambda:us-west-2:*:function:*'}}))
    assert request(url,credentials).status_code == 202
    api.delete_function(FunctionName=name)


def test_private_url_federation_direct_grants_and_issuer_denies(emulator,name,runtime):
    _,endpoint,_=emulator()
    api=client(endpoint);iam=service(endpoint,'iam')
    create(api,name,SOURCE)
    url=api.create_function_url_config(FunctionName=name,AuthType='AWS_IAM')['FunctionUrl']
    identity,keys=user(iam,name)
    iam.put_user_policy(UserName=name,PolicyName='allow',PolicyDocument=policy())
    iam.put_user_policy(UserName=name,PolicyName='federation',PolicyDocument=policy(actions='sts:GetFederationToken',resource='*'))
    result=service(endpoint,'sts',credentials=keys).get_federation_token(Name='developer')
    credentials=result['Credentials']
    assert request(url,credentials).status_code == 403  # No session policy was passed to STS.
    grant(api,name,result['FederatedUser']['Arn'])
    assert request(url,credentials).status_code == 202
    iam.put_user_policy(UserName=name,PolicyName='deny',PolicyDocument=policy(effect='Deny'))
    assert request(url,credentials).status_code == 403
    iam.update_user(UserName=name,NewUserName=name+'-renamed')
    assert request(url,credentials).status_code == 403
    iam.delete_user_policy(UserName=name+'-renamed',PolicyName='deny')
    assert request(url,credentials).status_code == 202
    api.delete_function(FunctionName=name)


def test_private_url_direct_user_grants_and_boundary_denies(emulator,name,runtime):
    _,endpoint,_=emulator()
    api=client(endpoint);iam=service(endpoint,'iam')
    create(api,name,SOURCE)
    url=api.create_function_url_config(FunctionName=name,AuthType='AWS_IAM')['FunctionUrl']
    identity,credentials=user(iam,name)
    boundary=iam.create_policy(PolicyName=name,PolicyDocument=policy(actions='s3:*'))['Policy']['Arn']
    iam.put_user_permissions_boundary(UserName=name,PermissionsBoundary=boundary)
    iam.put_user_policy(UserName=name,PolicyName='invoke',PolicyDocument=policy())
    assert request(url,credentials).status_code == 403
    grant(api,name,identity['Arn'])
    assert request(url,credentials).status_code == 202
    iam.create_policy_version(PolicyArn=boundary,PolicyDocument=policy(effect='Deny'),SetAsDefault=True)
    assert request(url,credentials).status_code == 403
    api.delete_function(FunctionName=name)


def test_private_url_policies_and_credentials_work_with_lambda_only(emulator,name,runtime):
    import os
    binary=os.environ.get('AWS_MOCK_BOOTSTRAP_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_BOOTSTRAP_BINARY to a full build and run against a Lambda-only build')
    process,endpoint,_=emulator(executable=binary)
    api=client(endpoint);iam=service(endpoint,'iam')
    create(api,name,SOURCE)
    url=api.create_function_url_config(FunctionName=name,AuthType='AWS_IAM')['FunctionUrl']
    identity,credentials=user(iam,name)
    iam.attach_user_policy(UserName=name,PolicyArn='arn:aws:iam::aws:policy/AWSLambda_FullAccess')
    group=name+'-group'
    iam.create_group(GroupName=group)
    iam.add_user_to_group(GroupName=group,UserName=name)
    iam.put_group_policy(GroupName=group,PolicyName='deny-url',PolicyDocument=policy(actions=[ACTIONS[0]],effect='Deny'))
    assert request(url,credentials).status_code==403
    process.terminate();process.wait(timeout=20)
    process,_,_=emulator()
    assert request(url,credentials).status_code==403
    # Change the policy through the IAM API in the full server, then reopen it in Lambda-only again.
    process.terminate();process.wait(timeout=20)
    process,_,_=emulator(executable=binary)
    iam.delete_group_policy(GroupName=group,PolicyName='deny-url')
    temporary=service(endpoint,'sts',credentials=credentials).get_session_token(DurationSeconds=900)['Credentials']
    process.terminate();process.wait(timeout=20)
    emulator()
    for keys in [credentials,temporary]:
        result=request(url,keys)
        assert result.status_code==202,result.text
        assert result.json()['event']['requestContext']['authorizer']['iam']['userArn']==identity['Arn']
    api.delete_function(FunctionName=name)


def test_private_url_role_session_tags_source_identity_and_context(emulator,name,runtime):
    _,endpoint,_=emulator()
    api=client(endpoint);iam=service(endpoint,'iam');sts=service(endpoint,'sts')
    create(api,name,SOURCE)
    url=api.create_function_url_config(FunctionName=name,AuthType='AWS_IAM')['FunctionUrl']
    role=iam.create_role(RoleName=name,Tags=[{'Key':'Team','Value':'production'}],AssumeRolePolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':'*','Action':['sts:AssumeRole','sts:TagSession','sts:SetSourceIdentity']}]}))['Role']
    iam.put_role_policy(RoleName=name,PolicyName='url',PolicyDocument=policy(condition={'StringEquals':{'aws:PrincipalTag/Team':'development','aws:SourceIdentity':'developer','aws:PrincipalArn':role['Arn'],'aws:PrincipalType':'AssumedRole'},'Bool':{'aws:MultiFactorAuthPresent':False},'Null':{'aws:username':True}}))
    for team,status in [('production',403),('development',202)]:
        credentials=sts.assume_role(RoleArn=role['Arn'],RoleSessionName='local',SourceIdentity='developer',Tags=[{'Key':'Team','Value':team}])['Credentials']
        result=request(url,credentials)
        assert result.status_code==status,result.text
    api.delete_function(FunctionName=name)


def test_private_url_recreated_roles_do_not_inherit_old_sessions(emulator,name,runtime):
    _,endpoint,_=emulator()
    api=client(endpoint);iam=service(endpoint,'iam');sts=service(endpoint,'sts')
    create(api,name,SOURCE)
    url=api.create_function_url_config(FunctionName=name,AuthType='AWS_IAM')['FunctionUrl']
    trust=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':'*','Action':'sts:AssumeRole'}]})
    first=iam.create_role(RoleName=name,AssumeRolePolicyDocument=trust)['Role']
    old=sts.assume_role(RoleArn=first['Arn'],RoleSessionName='old')['Credentials']
    iam.delete_role(RoleName=name)
    second=iam.create_role(RoleName=name,AssumeRolePolicyDocument=trust)['Role']
    assert second['RoleId'] != first['RoleId']
    iam.put_role_policy(RoleName=name,PolicyName='invoke',PolicyDocument=policy())
    grant(api,name,second['Arn'])
    assert request(url,old).status_code == 403
    new=sts.assume_role(RoleArn=second['Arn'],RoleSessionName='new')['Credentials']
    assert request(url,new).status_code == 202
    api.delete_function(FunctionName=name)


@pytest.mark.parametrize('legacy_binding', [False, True])
def test_colocated_session_first_request_without_discovery_keeps_remote_denies(emulator, services, tmp_path, name, runtime, legacy_binding):
    binary = os.environ.get('AWS_MOCK_LAMBDA_STS_BINARY')
    if not binary:
        pytest.skip('Set AWS_MOCK_LAMBDA_STS_BINARY to cli,lambda,sts without IAM')
    _, endpoint, _ = services('iam')
    iam = service(endpoint, 'iam')
    iam.create_role(RoleName='test', AssumeRolePolicyDocument=policy(actions='sts:AssumeRole', Principal={'Service':'lambda.amazonaws.com'}))
    identity, key = user(iam, name)
    iam.put_user_policy(UserName=name, PolicyName='deny', PolicyDocument=policy(effect='Deny'))
    discovery = str(tmp_path / 'endpoints.json')
    process, endpoint, database = emulator('--service-endpoints', discovery, executable=binary)
    temporary = service(endpoint, 'sts', credentials=key).get_session_token()['Credentials']
    api = client(endpoint)
    create(api, name, SOURCE)
    url = api.create_function_url_config(FunctionName=name, AuthType='AWS_IAM')['FunctionUrl']
    grant(api, name, identity['Arn'])
    if legacy_binding:
        from test_scheduler import execute
        execute(database, "INSERT INTO lambda_url_identities(account,partition,id,source) VALUES('000000000000','aws',?,'local')", [identity['UserId']])
    # The first signed request arrives with a locally stored session, while IAM
    # discovery is unavailable. Its resource grant cannot bypass remote denies.
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator('--docker', '/nonexistent/docker', executable=binary)
    for query in [False, True]:
        response = request(url, temporary, query=query)
        assert response.status_code == 403, response.text
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator('--service-endpoints', discovery, executable=binary)
    assert request(url, temporary).status_code == 403
    iam.delete_user_policy(UserName=name, PolicyName='deny')
    for query in [False, True]:
        response = request(url, temporary, query=query)
        assert response.status_code == 202, response.text
    iam.put_user_policy(UserName=name, PolicyName='deny', PolicyDocument=policy(effect='Deny'))
    assert request(url, temporary).status_code == 403
    process.kill(); process.wait(timeout=10)
    emulator(executable=binary)
    assert request(url, temporary).status_code == 403
    api.delete_function(FunctionName=name)
