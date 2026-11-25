import concurrent.futures
import json
import sqlite3

import boto3
import pytest
import requests
from botocore.exceptions import ClientError

from test_lambda import create
from test_lambda_runtime import client


def policy(api,name,**options):
    response = api.get_policy(FunctionName=name,**options)
    return json.loads(response['Policy']),response['RevisionId']


def grant(api,name,sid='invoke',**options):
    response = api.add_permission(FunctionName=name,StatementId=sid,Action='lambda:InvokeFunction',Principal='s3.amazonaws.com',**options)
    assert response['ResponseMetadata']['HTTPStatusCode'] == 201
    return json.loads(response['Statement'])


def test_policy_statement_conditions_and_revision_atomicity(emulator,name):
    _,endpoint,_ = emulator()
    api=client(endpoint)
    function=create(api,name)
    with pytest.raises(ClientError,match='ResourceNotFoundException'):
        policy(api,name)
    with pytest.raises(ClientError,match='PreconditionFailedException'):
        grant(api,name,RevisionId='missing-policy')
    statement=grant(api,name,SourceArn='arn:aws:s3:::uploads-*',SourceAccount='123456789012',PrincipalOrgID='o-0123456789',EventSourceToken='token_1.2-3',FunctionUrlAuthType='NONE',InvokedViaFunctionUrl=True)
    assert statement == {'Sid':'invoke','Effect':'Allow','Action':'lambda:InvokeFunction','Principal':{'Service':'s3.amazonaws.com'},'Resource':function['FunctionArn'],'Condition':{'ArnLike':{'AWS:SourceArn':'arn:aws:s3:::uploads-*'},'StringEquals':{'AWS:SourceAccount':'123456789012','aws:PrincipalOrgID':'o-0123456789','lambda:EventSourceToken':'token_1.2-3','lambda:FunctionUrlAuthType':'NONE'},'Bool':{'lambda:InvokedViaFunctionUrl':'true'}}}
    document,revision=policy(api,name)
    assert document == {'Version':'2012-10-17','Id':'default','Statement':[statement]}
    with pytest.raises(ClientError,match='ResourceConflictException'):
        grant(api,name)
    with pytest.raises(ClientError,match='PreconditionFailedException'):
        grant(api,name,'stale',RevisionId='outdated')
    with pytest.raises(ClientError,match='PreconditionFailedException'):
        api.remove_permission(FunctionName=name,StatementId='invoke',RevisionId='outdated')
    assert policy(api,name) == (document,revision)
    second=grant(api,name,'second',RevisionId=revision,InvokedViaFunctionUrl=False)
    assert second['Condition']['Bool']['lambda:InvokedViaFunctionUrl'] == 'false'
    _,next_revision=policy(api,name)
    assert next_revision != revision
    assert api.get_function_configuration(FunctionName=name)['RevisionId'] == function['RevisionId']
    with pytest.raises(ClientError,match='ResourceNotFoundException'):
        api.remove_permission(FunctionName=name,StatementId='absent')
    assert policy(api,name)[1] == next_revision
    api.remove_permission(FunctionName=name,StatementId='second',RevisionId=next_revision)
    assert policy(api,name)[0]['Statement'] == [statement]
    api.remove_permission(FunctionName=name,StatementId='invoke')
    with pytest.raises(ClientError,match='ResourceNotFoundException'):
        policy(api,name)
    with pytest.raises(ClientError,match='PreconditionFailedException'):
        grant(api,name,RevisionId=next_revision)


@pytest.mark.parametrize('principal,expected',[
    ('*','*'),
    ('123456789012',{'AWS':'arn:aws:iam::123456789012:root'}),
    ('arn:aws:iam::123456789012:role/path/invoker',{'AWS':'arn:aws:iam::123456789012:role/path/invoker'}),
    ('arn:aws:iam::123456789012:user/developer',{'AWS':'arn:aws:iam::123456789012:user/developer'}),
    ('arn:aws:sts::123456789012:assumed-role/invoker/session',{'AWS':'arn:aws:sts::123456789012:assumed-role/invoker/session'}),
    ('logs.us-east-1.amazonaws.com',{'Service':'logs.us-east-1.amazonaws.com'}),
    ('alexa-appkit.amazon.com',{'Service':'alexa-appkit.amazon.com'}),
])
def test_policy_principals_render_as_aws_documents(emulator,name,principal,expected):
    _,endpoint,_=emulator()
    api=client(endpoint)
    create(api,name)
    statement=json.loads(api.add_permission(FunctionName=name,StatementId='principal',Action='lambda:*',Principal=principal)['Statement'])
    assert statement['Principal'] == expected
    assert 'Condition' not in statement


def test_policy_validation_rejects_malformed_grants_without_changing_revision(emulator,name):
    _,endpoint,_=emulator()
    api=client(endpoint)
    create(api,name)
    grant(api,name)
    original=policy(api,name)
    bad=[{'Principal':'s3'},{'Principal':'s3.'},{'Principal':'arn:aws:s3:::bucket'},
        {'Principal':'arn:aws:iam::123456789012:policy/not-an-identity'},
        {'Principal':'arn:aws:iam::123456789012:role/'},{'Principal':'arn:aws:iam::123:root'},
        {'Principal':'user name'},{'Action':'s3:GetObject'},{'Action':'lambda:Invoke*'},
        {'StatementId':'contains.dot'},{'StatementId':'x'*101},{'SourceArn':'not-an-arn'},
        {'SourceArn':'arn:not-aws:s3:::bucket'},{'RevisionId':False},
        {'SourceAccount':'123'},{'PrincipalOrgID':'o-short'},{'EventSourceToken':'bad token'},
        {'FunctionUrlAuthType':'OTHER'},{'InvokedViaFunctionUrl':'true'}]
    for invalid in bad:
        request={'StatementId':'invalid','Action':'lambda:InvokeFunction','Principal':'*',**invalid}
        response=requests.post(endpoint+'/2015-03-31/functions/'+name+'/policy',json=request,timeout=5)
        assert response.status_code == 400,(invalid,response.text)
        assert response.json()['__type'] == 'InvalidParameterValueException'
        assert policy(api,name) == original
    response=requests.get(endpoint+'/2015-03-31/functions/'+name+'/policy/extra/path',timeout=5)
    assert response.status_code == 501


def test_policies_are_separate_for_functions_versions_aliases_and_accounts(emulator,name):
    process,endpoint,database=emulator()
    api=client(endpoint)
    function=create(api,name,Publish=True)
    alias=api.create_alias(FunctionName=name,Name='live',FunctionVersion='1')
    base=function['FunctionArn'].removesuffix(':1')
    for qualifier in [None,'1','live']:
        statement=grant(api,name,**({'Qualifier':qualifier} if qualifier else {}))
        assert statement['Resource'] == base+(':'+qualifier if qualifier else '')
    for request in [{'FunctionName':name,'Qualifier':'$LATEST'},{'FunctionName':name+':$LATEST'}]:
        with pytest.raises(ClientError,match='InvalidParameterValueException'):
            api.add_permission(**request,StatementId='latest',Action='lambda:InvokeFunction',Principal='*')
        with pytest.raises(ClientError,match='ResourceNotFoundException'):
            api.get_policy(**request)
        with pytest.raises(ClientError,match='ResourceNotFoundException'):
            api.remove_permission(**request,StatementId='invoke')
    api.update_function_configuration(FunctionName=name,Description='publish second')
    api.publish_version(FunctionName=name)
    with pytest.raises(ClientError,match='ResourceNotFoundException'):
        policy(api,name,Qualifier='2')
    api.update_alias(FunctionName=name,Name='live',FunctionVersion='2')
    assert policy(api,alias['AliasArn'])[0]['Statement'][0]['Resource'] == alias['AliasArn']
    for account,region in [('111111111111','us-east-1'),('test','us-west-2')]:
        other=boto3.client('lambda',endpoint_url=endpoint,aws_access_key_id=account,aws_secret_access_key='test',region_name=region)
        with pytest.raises(ClientError,match='ResourceNotFoundException'):
            policy(other,name)
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert policy(api,base.split(':',4)[4]+':live')[0]['Statement'][0]['Resource'] == alias['AliasArn']
    api.delete_function(FunctionName=name,Qualifier='1')
    api.delete_alias(FunctionName=name,Name='live')
    api.create_alias(FunctionName=name,Name='live',FunctionVersion='2')
    with pytest.raises(ClientError,match='ResourceNotFoundException'):
        policy(api,name,Qualifier='live')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT qualifier FROM lambda_policies').fetchall() == [('$LATEST',)]
    api.delete_function(FunctionName=name)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM lambda_policies').fetchone()[0] == 0


def test_policy_concurrent_revisions_and_size_limit_are_atomic(emulator,name):
    _,endpoint,_=emulator()
    api=client(endpoint)
    create(api,name)
    grant(api,name)
    _,revision=policy(api,name)
    def add(index):
        try:
            grant(api,name,'writer-'+str(index),RevisionId=revision)
            return 'success'
        except ClientError as error:
            return error.response['Error']['Code']
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        outcomes=list(pool.map(add,range(8)))
    assert outcomes.count('success') == 1
    assert outcomes.count('PreconditionFailedException') == 7
    for index in range(10):
        original=policy(api,name)
        try:
            grant(api,name,'large-'+str(index),SourceArn='arn:aws:s3:::'+'a'*9000)
        except ClientError as error:
            assert error.response['Error']['Code'] == 'PolicyLengthExceededException'
            assert policy(api,name) == original
            break
    else:
        raise AssertionError('Policy quota was not enforced')
