"""RUM management through the AWS wire protocol, with durable and isolated state."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
import sqlite3
import subprocess
import time

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
import pytest
import requests

from test_logs_cli import cli
from test_oam import error

ACCOUNT='111111111111'


def client(endpoint, account=ACCOUNT, region='us-east-1'):
    return boto3.client('rum', endpoint_url=endpoint, aws_access_key_id=account, aws_secret_access_key='test', region_name=region,
        config=Config(retries={'max_attempts':0}, connect_timeout=3, read_timeout=10))


@pytest.fixture
def rum(emulator):
    process,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_RUM_BINARY'))
    return process,client(endpoint),database


def arn(name, account=ACCOUNT, region='us-east-1', partition='aws'):
    return f'arn:{partition}:rum:{region}:{account}:appmonitor/{name}'


def test_monitor_lifecycle_partial_updates_and_restart(rum, emulator):
    process,api,_=rum
    name='local#application'
    config={'AllowCookies':True,'EnableXRay':True,'SessionSampleRate':.25,'Telemetries':['errors','performance','http'],
        'IncludedPages':['/app/*'],'FavoritePages':['/app/home'],'GuestRoleArn':f'arn:aws:iam::{ACCOUNT}:role/guest',
        'IdentityPoolId':'us-east-1:01234567-89ab-cdef-0123-456789abcdef'}
    maps={'JavaScriptSourceMaps':{'Status':'ENABLED','S3Uri':'s3://source-maps/app'}}
    created=api.create_app_monitor(Name=name, Domain='*.example.com', AppMonitorConfiguration=config,
        Tags={'env1':'dev','keep':'yes'}, CustomEvents={'Status':'ENABLED'}, DeobfuscationConfiguration=maps, Platform='Android')
    before=api.get_app_monitor(Name=name)['AppMonitor']
    assert before['Id']==created['Id'] and before['State']=='CREATED' and before['Platform']=='Android'
    assert len(before['Created'])==19 and before['Created']==before['LastModified']
    assert before['DataStorage']=={'CwLog':{'CwLogEnabled':False}}
    assert before['AppMonitorConfiguration']==config
    assert 'OwnerAccountId' not in before and 'Arn' not in before
    api.update_app_monitor(Name=name)
    assert api.get_app_monitor(Name=name)['AppMonitor']==before
    api.update_app_monitor(Name=name,DomainList=['localhost','127.0.0.1'],CwLogEnabled=True,
        AppMonitorConfiguration={'AllowCookies':False,'SessionSampleRate':0,'FavoritePages':[]},
        DeobfuscationConfiguration={'JavaScriptSourceMaps':{'Status':'DISABLED'}})
    updated=api.get_app_monitor(Name=name)['AppMonitor']
    assert updated['Id']==before['Id'] and updated['Created']==before['Created']
    assert 'Domain' not in updated and updated['DomainList']==['localhost','127.0.0.1']
    assert updated['AppMonitorConfiguration']==config|{'AllowCookies':False,'SessionSampleRate':0,'FavoritePages':[]}
    assert updated['DeobfuscationConfiguration']=={'JavaScriptSourceMaps':{'Status':'DISABLED','S3Uri':'s3://source-maps/app'}}
    assert updated['CustomEvents']=={'Status':'ENABLED'} and updated['Tags']==before['Tags']
    assert updated['DataStorage']=={'CwLog':{'CwLogEnabled':True}}
    process.kill();process.wait(timeout=15);emulator(executable=os.environ.get('AWS_MOCK_RUM_BINARY'))
    assert api.get_app_monitor(Name=name)['AppMonitor']==updated
    api.update_app_monitor(Name=name,Domain='new.example.com',CwLogEnabled=False)
    assert 'DomainList' not in api.get_app_monitor(Name=name)['AppMonitor']
    api.delete_app_monitor(Name=name)
    error('ResourceNotFoundException',api.get_app_monitor,Name=name)
    error('ResourceNotFoundException',api.delete_app_monitor,Name=name)
    assert api.list_app_monitors()['AppMonitorSummaries']==[]


@pytest.mark.parametrize('account,region,partition',[(ACCOUNT,'us-east-1','aws'),('222222222222','cn-north-1','aws-cn'),(ACCOUNT,'us-gov-west-1','aws-us-gov')])
def test_scope_and_tags(rum, account, region, partition):
    _,base,_=rum;api=client(base.meta.endpoint_url,account,region)
    api.create_app_monitor(Name='scoped',Domain='example.com')
    resource=arn('scoped',account,region,partition)
    assert api.get_app_monitor(Name='scoped')['AppMonitor']['Platform']=='Web'
    assert 'Tags' not in api.get_app_monitor(Name='scoped')['AppMonitor']
    assert api.list_tags_for_resource(ResourceArn=resource)['Tags']=={}
    api.tag_resource(ResourceArn=resource,Tags={'env1':'test','team':'dev'})
    api.untag_resource(ResourceArn=resource,TagKeys=['team','absent'])
    assert api.list_tags_for_resource(ResourceArn=resource)['Tags']=={'env1':'test'}
    for foreign in [client(base.meta.endpoint_url,'999999999999',region),client(base.meta.endpoint_url,account,'eu-west-1')]:
        assert foreign.list_app_monitors()['AppMonitorSummaries']==[]
        error('ResourceNotFoundException',foreign.get_app_monitor,Name='scoped')
        error('ResourceNotFoundException',foreign.tag_resource,ResourceArn=resource,Tags={'bad':'write'})
    assert api.get_app_monitor(Name='scoped')['AppMonitor']['Tags']=={'env1':'test'}
    api.delete_app_monitor(Name='scoped')


def test_name_pagination_defaults_tokens_restart_and_deletion(rum,emulator):
    process,api,_=rum
    names=[f'page-{i:03}' for i in range(53)]
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(lambda name:api.create_app_monitor(Name=name,Domain='localhost'),reversed(names)))
    first=api.list_app_monitors()
    assert [v['Name'] for v in first['AppMonitorSummaries']]==names[:50]
    assert set(first['AppMonitorSummaries'][0])=={'Name','Id','State','Platform','Created','LastModified'}
    token=first['NextToken']
    api.delete_app_monitor(Name=names[49])
    process.kill();process.wait(timeout=15);emulator(executable=os.environ.get('AWS_MOCK_RUM_BINARY'))
    assert [v['Name'] for v in api.list_app_monitors(NextToken=token)['AppMonitorSummaries']]==names[50:]
    for foreign in [client(api.meta.endpoint_url,'999999999999'),client(api.meta.endpoint_url,region='eu-west-1')]:
        error('ValidationException',foreign.list_app_monitors,NextToken=token)
    error('ValidationException',api.list_app_monitors,NextToken='invalid')
    pages=list(api.get_paginator('list_app_monitors').paginate(PaginationConfig={'PageSize':7}))
    assert [v['Name'] for page in pages for v in page['AppMonitorSummaries']]==names[:49]+names[50:]


def test_duplicate_creates_and_failed_updates_preserve_snapshot(rum):
    _,api,database=rum
    with ThreadPoolExecutor(max_workers=6) as pool:
        results=[pool.submit(api.create_app_monitor,Name='same',Domain='example.com') for _ in range(6)]
        successful=[]
        for future in results:
            try:successful.append(future.result())
            except ClientError as e:assert e.response['Error']['Code']=='ConflictException'
    assert len(successful)==1
    before=api.get_app_monitor(Name='same')['AppMonitor']
    for statement, call in [
        ('UPDATE',lambda:api.update_app_monitor(Name='same',Domain='new.example.com',CwLogEnabled=True)),
        ('UPDATE',lambda:api.tag_resource(ResourceArn=arn('same'),Tags={'team':'new'})),
        ('DELETE',lambda:api.delete_app_monitor(Name='same')),
        ('INSERT',lambda:api.create_app_monitor(Name='failed',Domain='localhost')),
    ]:
        with sqlite3.connect(database) as db:db.execute(f"CREATE TRIGGER refuse_write BEFORE {statement} ON rum_monitors BEGIN SELECT RAISE(ABORT,'injected failure'); END")
        error('InternalServerException',call)
        with sqlite3.connect(database) as db:db.execute('DROP TRIGGER refuse_write')
        assert api.get_app_monitor(Name='same')['AppMonitor']==before
        assert [v['Name'] for v in api.list_app_monitors()['AppMonitorSummaries']]==['same']
    # Concurrent configuration and tagging writes must retain both changes.
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures=[pool.submit(api.update_app_monitor,Name='same',Domain='new.example.com'),pool.submit(api.tag_resource,ResourceArn=arn('same'),Tags={'team':'new'})]
        for future in futures:future.result()
    after=api.get_app_monitor(Name='same')['AppMonitor']
    assert after['Domain']=='new.example.com' and after['Tags']=={'team':'new'}


@pytest.mark.parametrize('change',[
    {'Domain':''},{'Domain':'https://example.com'},{'Domain':'bad..example.com'},
    {'Domain':'example.com','DomainList':['localhost']},{'DomainList':[],'Domain':None},
    {'AppMonitorConfiguration':{'SessionSampleRate':1.1}},
    {'AppMonitorConfiguration':{'AllowCookies':'true'}},
    {'AppMonitorConfiguration':{'IncludedPages':[],'ExcludedPages':[]}},
    {'AppMonitorConfiguration':{'Telemetries':['unsupported']}},
    {'AppMonitorConfiguration':[]},{'CustomEvents':{'Status':'wrong'}},
    {'DeobfuscationConfiguration':{'JavaScriptSourceMaps':{'Status':'ENABLED'}}},
    {'DeobfuscationConfiguration':{'JavaScriptSourceMaps':{'Status':'ENABLED','S3Uri':'https://example.com/maps'}}},
    {'Tags':{'aws:reserved':'no'}},{'CwLogEnabled':'true'},{'Platform':'Windows'},
])
def test_invalid_create_never_persists(rum,change):
    _,api,_=rum
    response=requests.post(api.meta.endpoint_url+'/appmonitor',json={'Name':'invalid','Domain':'example.com'}|change,
        headers={'Authorization':f'AWS4-HMAC-SHA256 Credential={ACCOUNT}/20261204/us-east-1/rum/aws4_request'},timeout=3)
    assert response.status_code==400,response.text
    assert response.json()['__type']=='ValidationException'
    assert response.headers['x-amzn-requestid']
    assert api.list_app_monitors()['AppMonitorSummaries']==[]


def test_cli_tags_and_validation_leave_state_unchanged(rum):
    _,api,_=rum;endpoint=api.meta.endpoint_url
    identifier=json.loads(cli(endpoint,'rum','create-app-monitor','--name','cli-monitor','--domain','localhost'))['Id']
    resource=arn('cli-monitor','000000000000')
    cli(endpoint,'rum','tag-resource','--resource-arn',resource,'--tags','{"env1":"dev"}')
    assert json.loads(cli(endpoint,'rum','list-tags-for-resource','--resource-arn',resource))['Tags']=={'env1':'dev'}
    cli(endpoint,'rum','update-app-monitor','--name','cli-monitor','--domain-list','example.com','localhost')
    result=json.loads(cli(endpoint,'rum','get-app-monitor','--name','cli-monitor'))['AppMonitor']
    assert result['Id']==identifier and result['DomainList']==['example.com','localhost']
    cli(endpoint,'rum','untag-resource','--resource-arn',resource,'--tag-keys','env1')
    assert json.loads(cli(endpoint,'rum','list-tags-for-resource','--resource-arn',resource))['Tags']=={}
    cli(endpoint,'rum','delete-app-monitor','--name','cli-monitor')
    api.create_app_monitor(Name='limits',Domain='localhost',Tags={f'tag{i}':'value' for i in range(50)})
    error('ValidationException',api.tag_resource,ResourceArn=arn('limits'),Tags={'extra':'no'})
    before=api.get_app_monitor(Name='limits')['AppMonitor']
    error('ValidationException',api.update_app_monitor,Name='limits',Domain='localhost',CustomEvents={'Status':'wrong'})
    assert api.get_app_monitor(Name='limits')['AppMonitor']==before
    assert len(api.list_tags_for_resource(ResourceArn=arn('limits'))['Tags'])==50


def test_s3_paths_and_module_removal(emulator):
    mixed=os.environ.get('AWS_MOCK_RUM_MIXED_BINARY');s3_only=os.environ.get('AWS_MOCK_S3_BINARY')
    if not mixed or not s3_only:pytest.skip('Set AWS_MOCK_RUM_MIXED_BINARY (cli,rum,s3) and AWS_MOCK_S3_BINARY')
    process,endpoint,_=emulator(executable=mixed);api=client(endpoint)
    api.create_app_monitor(Name='application',Domain='localhost',Tags={'team':'app'})
    before=api.get_app_monitor(Name='application')['AppMonitor']
    s3=boto3.client('s3',endpoint_url=endpoint,aws_access_key_id=ACCOUNT,aws_secret_access_key='test',region_name='us-east-1',
        config=Config(s3={'addressing_style':'path'},signature_version='s3v4',retries={'max_attempts':0}))
    objects=[('appmonitor','application'),('tags',arn('application')),('appmonitors','data')]
    for bucket,key in objects:s3.create_bucket(Bucket=bucket);s3.put_object(Bucket=bucket,Key=key,Body=b'object')
    for bucket,key in objects:assert s3.get_object(Bucket=bucket,Key=key)['Body'].read()==b'object'
    assert api.get_app_monitor(Name='application')['AppMonitor']==before
    assert api.list_tags_for_resource(ResourceArn=arn('application'))['Tags']=={'team':'app'}
    process.terminate();assert process.wait(timeout=15)==0
    process,_,_=emulator(executable=s3_only)
    for bucket,key in objects:assert s3.get_object(Bucket=bucket,Key=key)['Body'].read()==b'object'
    process.terminate();assert process.wait(timeout=15)==0;emulator(executable=mixed)
    assert api.get_app_monitor(Name='application')['AppMonitor']==before
    for bucket,key in objects:s3.delete_object(Bucket=bucket,Key=key);s3.delete_bucket(Bucket=bucket)
    assert api.list_app_monitors()['AppMonitorSummaries'][0]['Name']=='application'


def test_wire_errors_and_empty_update_delete_responses(rum):
    _,api,_=rum;endpoint=api.meta.endpoint_url
    headers={'Authorization':f'AWS4-HMAC-SHA256 Credential={ACCOUNT}/20261204/us-east-1/rum/aws4_request'}
    for body in ['not JSON','[]','null']:
        response=requests.post(endpoint+'/appmonitor',data=body,headers=headers,timeout=3)
        assert response.status_code==400 and response.json()['__type']=='ValidationException'
    for query in ['maxResults=0','maxResults=101','maxResults=text','nextToken=garbage']:
        response=requests.post(endpoint+'/appmonitors?'+query,headers=headers,timeout=3)
        assert response.status_code==400 and response.json()['__type']=='ValidationException'
    api.create_app_monitor(Name='wire',Domain='localhost')
    for method in ['PATCH','DELETE']:
        response=requests.request(method,endpoint+'/appmonitor/wire',headers=headers,json={},timeout=3)
        assert response.status_code==200 and response.content==b''
    response=requests.get(endpoint+'/appmonitor/wire',headers=headers,timeout=3)
    assert response.status_code==404 and response.json()['resourceName']=='wire' and response.json()['resourceType']=='AppMonitor'
    response=requests.post(endpoint+'/appmonitors/01234567-89ab-cdef-0123-456789abcdef/',headers=headers,json={},timeout=3)
    assert response.status_code==501  # No fake success for unimplemented telemetry ingestion.


def test_standalone_stack_restarts_with_same_endpoint(tmp_path,monkeypatch):
    binary=os.environ.get('AWS_MOCK_RUM_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_RUM_BINARY to cli,rum')
    monkeypatch.setenv('DOCKER_HOST','unix:///nonexistent-rum-docker.sock')
    published=tmp_path/'endpoints.json';endpoint=None;identifier=None
    for restart in [False,True]:
        with (tmp_path/'launcher.log').open('a') as output:
            process=subprocess.Popen([binary,'stack','--data-dir',str(tmp_path),'--service','rum='+binary],stdout=output,stderr=output)
        try:
            deadline=time.monotonic()+15
            while True:
                assert process.poll() is None,(tmp_path/'launcher.log').read_text()
                document=json.loads(published.read_text()) if published.exists() else {}
                if document.get('pid')==process.pid:break
                assert time.monotonic()<deadline,(tmp_path/'launcher.log').read_text()
                time.sleep(.05)
            assert set(document['services'])=={'rum'}
            discovered=document['services']['rum']
            if restart:assert discovered==endpoint
            endpoint=discovered
            assert requests.get(endpoint+'/health',timeout=3).json()['services']=={'rum':'running'}
            api=client(endpoint)
            if not restart:identifier=api.create_app_monitor(Name='independent',Domain='localhost')['Id']
            assert api.get_app_monitor(Name='independent')['AppMonitor']['Id']==identifier
            with sqlite3.connect(tmp_path/'rum'/'state.sqlite') as db:
                assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('s3_buckets','logs_groups','oam_sinks')").fetchall()
            if restart:api.delete_app_monitor(Name='independent')
        finally:
            process.terminate()
            try:assert process.wait(timeout=20)==0
            except subprocess.TimeoutExpired:
                process.kill();process.wait(timeout=5);raise
        assert not published.exists()
