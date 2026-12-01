import datetime
import hashlib
import json
import sqlite3
import subprocess
import time
from unittest.mock import patch

import boto3
import pytest
import requests
from botocore.auth import SigV4Auth, SigV4QueryAuth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials

from test_lambda_runtime import client, create
from test_lambda_urls import SOURCE, public, runtime


def signed(url, method='GET', data=b'', headers=None, key='test', secret='test', token=None,
           service='lambda', region='us-east-1', query=False, expires=60, age=0):
    prepared=requests.Request(method,url,data=data,headers=headers or {}).prepare()
    request=AWSRequest(method=method,url=prepared.url,data=data,headers=dict(prepared.headers))
    credentials=Credentials(key,secret,token)
    signer=SigV4QueryAuth(credentials,service,region,expires=expires) if query else SigV4Auth(credentials,service,region)
    now=datetime.datetime.now(datetime.timezone.utc)-datetime.timedelta(seconds=age)
    with patch('botocore.auth.get_current_datetime',return_value=now):
        signer.add_auth(request)
    return requests.Request(method,request.url,data=request.data,headers=dict(request.headers)).prepare()


def send(request):
    with requests.Session() as session:
        return session.send(request,timeout=90)


def test_url_signatures_reject_tampering_without_starting_runtime(emulator,name):
    _,endpoint,_=emulator('--lambda-docker','--docker','/unavailable-for-signature-tests')
    api=client(endpoint)
    create(api,name,SOURCE)
    url=api.create_function_url_config(FunctionName=name,AuthType='NONE',Cors={'AllowOrigins':['https://example.test']})['FunctionUrl']
    public(api,name)
    # Correct authentication reaches the unavailable runtime; failures stop before it.
    for options in [{},{'query':True},{'headers':{'Date':'placeholder'}},{'key':'111222333444'}]:
        result=send(signed(url,**options))
        assert result.status_code == 500,result.text
    for options in [
        {'secret':'incorrect'}, {'key':'AKIAUNKNOWN'}, {'service':'s3'}, {'region':'us-west-2'},
        {'age':301}, {'age':-600}, {'query':True,'age':61}, {'query':True,'expires':0},
        {'query':True,'expires':604801}, {'token':'unexpected'},
        {'headers':{'x-amz-content-sha256':'UNSIGNED-PAYLOAD'}},
        {'headers':{'x-amz-content-sha256':hashlib.sha256(b'different').hexdigest()}},
    ]:
        result=send(signed(url,**options))
        assert result.status_code == 403,(options,result.text)
    for mutate in [
        lambda r: setattr(r,'body',b'after!'),
        lambda r: setattr(r,'url',r.url+'changed'),
        lambda r: setattr(r,'method','PUT'),
        lambda r: r.headers.__setitem__('x-signed','changed'),
        lambda r: r.headers.__setitem__('Host','wrong.example'),
        lambda r: r.headers.__setitem__('Authorization',r.headers['Authorization']+', Signature='+'0'*64),
        lambda r: r.headers.__setitem__('Authorization',r.headers['Authorization'].replace('SignedHeaders=','SignedHeaders=host;')),
    ]:
        request=signed(url,method='POST',data=b'before',headers={'x-signed':'original','Origin':'https://example.test'})
        mutate(request)
        result=send(request)
        assert result.status_code == 403,result.text
        assert result.headers['access-control-allow-origin'] == 'https://example.test'
    request=signed(url+'?value=1',query=True)
    for suffix in ['&value=2','&X-Amz-Date=20200101T000000Z','&X-Amz-Signature='+'0'*64]:
        changed=request.copy()
        changed.url+=suffix
        assert send(changed).status_code == 403
    request.headers['Authorization']=signed(url).headers['Authorization']
    assert send(request).status_code == 403
    for query in ['X-Amz-App=one&X-Amz-App=two','%FF=value']:
        assert requests.get(url+'?'+query,timeout=5).status_code == 500
    # Arbitrary application Bearer authorization is not an AWS credential.
    assert requests.get(url,headers={'Authorization':'Bearer application-token'},timeout=5).status_code == 500


def test_url_signed_http_and_presigned_paths_use_public_grants(emulator,name,runtime):
    process,endpoint,_=emulator()
    api=client(endpoint)
    create(api,name,SOURCE)
    url=api.create_function_url_config(FunctionName=name,AuthType='NONE')['FunctionUrl']
    assert send(signed(url,key='111222333444')).status_code == 403
    public(api,name)
    body='snow 雪'.encode()
    for path in ['', 'a%20path/%E9%9B%AA?z=last&x=two&x=one&empty=&space=a%20b', 'a//b/', 'percent%2520literal']:
        request=signed(url+path,method='POST',data=body,headers={'content-type':'text/plain','x-amz-content-sha256':hashlib.sha256(body).hexdigest(),'x-spaces':'a   b'})
        result=send(request)
        assert result.status_code == 202,(path,result.text)
        event=result.json()['event']
        assert event['body'] == 'snow 雪'
        assert 'authorizer' not in event['requestContext']
    curl=subprocess.run(['curl','--silent','--show-error','--fail-with-body','--max-time','90','--aws-sigv4','aws:amz:us-east-1:lambda','--user','test:test','--data-binary','curl payload',url+'curl'],capture_output=True,text=True)
    assert curl.returncode == 0,curl.stderr+curl.stdout
    assert json.loads(curl.stdout)['event']['body'] == 'curl payload'
    presigned=signed(url+'a%20path?space=a%20b',query=True,key='111222333444')
    assert send(presigned).status_code == 202
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert send(presigned).status_code == 202
    api.remove_permission(FunctionName=name,StatementId='invoke')
    assert send(presigned).status_code == 403
    api.delete_function(FunctionName=name)


def test_url_local_iam_credentials_status_and_usage(emulator,name,runtime):
    _,endpoint,_=emulator()
    api=client(endpoint)
    create(api,name,SOURCE)
    url=api.create_function_url_config(FunctionName=name,AuthType='NONE')['FunctionUrl']
    public(api,name)
    iam=boto3.client('iam',endpoint_url=endpoint,region_name='us-east-1',aws_access_key_id='test',aws_secret_access_key='test')
    iam.create_user(UserName=name)
    credentials=iam.create_access_key(UserName=name)['AccessKey']
    options={'key':credentials['AccessKeyId'],'secret':credentials['SecretAccessKey']}
    result=send(signed(url,**{**options,'secret':'incorrect'}))
    assert result.status_code == 403
    used=iam.get_access_key_last_used(AccessKeyId=options['key'])['AccessKeyLastUsed']
    assert used['ServiceName'] == 'N/A'
    # This application header is part of the query signature, not an AWS caller override.
    bearer='Bearer Credential=AKIAAPPLICATION/20260101/us-west-2/s3/aws4_request'
    assert send(signed(url,query=True,headers={'Authorization':bearer},**options)).status_code == 202
    used=iam.get_access_key_last_used(AccessKeyId=options['key'])['AccessKeyLastUsed']
    assert used['ServiceName'] == 'lambda' and used['Region'] == 'us-east-1'
    assert send(signed(url,**options)).status_code == 202
    assert send(signed(url,query=True,**options)).status_code == 202
    iam.update_access_key(UserName=name,AccessKeyId=options['key'],Status='Inactive')
    assert send(signed(url,**options)).status_code == 403
    iam.update_access_key(UserName=name,AccessKeyId=options['key'],Status='Active')
    assert send(signed(url,**options)).status_code == 202
    iam.delete_access_key(UserName=name,AccessKeyId=options['key'])
    assert send(signed(url,query=True,**options)).status_code == 403
    iam.delete_user(UserName=name)
    api.delete_function(FunctionName=name)


def test_url_sts_tokens_and_expiry_survive_restart(emulator,name,runtime):
    process,endpoint,database=emulator()
    api=client(endpoint)
    create(api,name,SOURCE)
    url=api.create_function_url_config(FunctionName=name,AuthType='NONE')['FunctionUrl']
    public(api,name)
    sts=boto3.client('sts',endpoint_url=endpoint,region_name='us-east-1',aws_access_key_id='test',aws_secret_access_key='test')
    credentials=sts.get_session_token(DurationSeconds=900)['Credentials']
    options={'key':credentials['AccessKeyId'],'secret':credentials['SecretAccessKey'],'token':credentials['SessionToken']}
    for query in [False,True]:
        assert send(signed(url,query=query,**options)).status_code == 202
        for token in [None,'wrong']:
            assert send(signed(url,query=query,**{**options,'token':token})).status_code == 403
    process.kill()
    process.wait(timeout=10)
    emulator()
    assert send(signed(url,**options)).status_code == 202
    with sqlite3.connect(database) as db:
        db.execute("UPDATE local_credentials SET document=json_set(document,'$.Expiration',?) WHERE id=?",[time.time()-1,options['key']])
    assert send(signed(url,**options)).status_code == 403
    assert send(signed(url,query=True,**options)).status_code == 403
    api.delete_function(FunctionName=name)
