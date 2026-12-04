"""AMP control-plane interoperability, durable receipts and independent operation."""
from concurrent.futures import ThreadPoolExecutor
import base64
import json
import os
import sqlite3
import subprocess
import time
from urllib.parse import quote

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
import pytest
import requests

from test_oam import error
from test_logs_cli import cli

ACCOUNT='111111111111'
RULES=b'groups:\n- name: application\n  rules:\n  - record: requests:sum\n    expr: sum(http_requests_total)\n'


def client(endpoint,account=ACCOUNT,region='us-east-1'):
    return boto3.client('amp',endpoint_url=endpoint,aws_access_key_id=account,aws_secret_access_key='test',region_name=region,
        config=Config(retries={'max_attempts':0},connect_timeout=3,read_timeout=10))


@pytest.fixture
def aps(emulator):
    process,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_APS_BINARY'))
    return process,client(endpoint),database


def body(response):return {key:value for key,value in response.items() if key!='ResponseMetadata'}


def test_workspace_namespace_logging_lifecycle_and_restart(aps,emulator):
    process,api,_=aps
    created=api.create_workspace(alias='  app-dev  ',tags={'team':'app'},kmsKeyArn=f'arn:aws:kms:us-east-1:{ACCOUNT}:key/01234567-89ab-cdef-0123-456789abcdef')
    assert created['ResponseMetadata']['HTTPStatusCode']==202 and created['status']['statusCode']=='ACTIVE'
    wid=created['workspaceId'];arn=created['arn']
    workspace=api.describe_workspace(workspaceId=wid)['workspace']
    assert workspace['alias']=='app-dev' and workspace['prometheusEndpoint']==api.meta.endpoint_url+'/workspaces/'+wid+'/'
    assert workspace['kmsKeyArn']==created['kmsKeyArn'] and workspace['tags']=={'team':'app'}
    assert api.update_workspace_alias(workspaceId=wid,alias=' updated ')['ResponseMetadata']['HTTPStatusCode']==204
    rule=api.create_rule_groups_namespace(workspaceId=wid,name='rules',data=RULES,tags={'type':'recording'})
    narn=rule['arn'];assert rule['ResponseMetadata']['HTTPStatusCode']==202
    original=api.describe_rule_groups_namespace(workspaceId=wid,name='rules')['ruleGroupsNamespace']
    assert original['data']==RULES and original['createdAt']==original['modifiedAt']
    assert 'data' not in api.list_rule_groups_namespaces(workspaceId=wid)['ruleGroupsNamespaces'][0]
    api.tag_resource(resourceArn=narn,tags={'type':'updated','keep':'yes'});api.untag_resource(resourceArn=narn,tagKeys=['type','absent'])
    assert api.list_tags_for_resource(resourceArn=narn)['tags']=={'keep':'yes'}
    binary=b'\x00\xff\x80'+RULES
    api.put_rule_groups_namespace(workspaceId=wid,name='rules',data=binary)
    assert api.describe_rule_groups_namespace(workspaceId=wid,name='rules')['ruleGroupsNamespace']['data']==binary
    log=f'arn:aws:logs:us-east-1:{ACCOUNT}:log-group:/aws/prometheus/app:*'
    error('ResourceNotFoundException',api.describe_logging_configuration,workspaceId=wid)
    assert api.create_logging_configuration(workspaceId=wid,logGroupArn=log)['status']['statusCode']=='ACTIVE'
    first=api.describe_logging_configuration(workspaceId=wid)['loggingConfiguration']
    error('ConflictException',api.create_logging_configuration,workspaceId=wid,logGroupArn=log)
    api.update_logging_configuration(workspaceId=wid,logGroupArn=log.replace('/app:','/updated:'))
    changed=api.describe_logging_configuration(workspaceId=wid)['loggingConfiguration']
    assert changed['createdAt']==first['createdAt'] and changed['workspace']==wid
    process.kill();process.wait(timeout=15);emulator(executable=os.environ.get('AWS_MOCK_APS_BINARY'))
    assert api.describe_workspace(workspaceId=wid)['workspace']['alias']=='updated'
    assert api.describe_rule_groups_namespace(workspaceId=wid,name='rules')['ruleGroupsNamespace']['data']==binary
    assert api.describe_logging_configuration(workspaceId=wid)['loggingConfiguration']==changed
    assert api.delete_logging_configuration(workspaceId=wid)['ResponseMetadata']['HTTPStatusCode']==202
    error('ResourceNotFoundException',api.describe_logging_configuration,workspaceId=wid)
    api.delete_rule_groups_namespace(workspaceId=wid,name='rules')
    error('ResourceNotFoundException',api.describe_rule_groups_namespace,workspaceId=wid,name='rules')
    api.delete_workspace(workspaceId=wid)
    error('ResourceNotFoundException',api.describe_workspace,workspaceId=wid)


def test_token_receipt_is_immutable_through_edits_restart_and_deletion(aps,emulator):
    process,api,_=aps
    request={'alias':'original','tags':{'team':'one'},'clientToken':'same-token'}
    created=api.create_workspace(**request);wid=created['workspaceId']
    api.update_workspace_alias(workspaceId=wid,alias='updated');api.tag_resource(resourceArn=created['arn'],tags={'team':'two'})
    assert body(api.create_workspace(**request))==body(created)
    assert api.describe_workspace(workspaceId=wid)['workspace']['tags']=={'team':'two'}
    for change in [{'alias':'different'},{'tags':{'team':'different'}},{'kmsKeyArn':f'arn:aws:kms:us-east-1:{ACCOUNT}:key/01234567-89ab-cdef-0123-456789abcdef'}]:
        error('ConflictException',api.create_workspace,**(request|change))
    assert body(api.create_workspace(**(request|{'alias':' original '})))==body(created)
    process.kill();process.wait(timeout=15);emulator(executable=os.environ.get('AWS_MOCK_APS_BINARY'))
    assert body(api.create_workspace(**request))==body(created)
    api.delete_workspace(workspaceId=wid)
    assert body(api.create_workspace(**request))==body(created)
    error('ResourceNotFoundException',api.describe_workspace,workspaceId=wid)
    assert api.list_workspaces()['workspaces']==[]


@pytest.mark.parametrize('token',['','with space','line\nbreak','é','a'*65])
def test_invalid_tokens_do_not_create_workspaces(aps,token):
    _,api,_=aps
    response=requests.post(api.meta.endpoint_url+'/workspaces',json={'clientToken':token},headers={'Authorization':f'AWS4-HMAC-SHA256 Credential={ACCOUNT}/20261204/us-east-1/aps/aws4_request'},timeout=3)
    assert response.status_code==400 and response.json()['__type']=='ValidationException'
    assert api.list_workspaces()['workspaces']==[]


def test_concurrent_tokens_and_receipt_failures_are_atomic(aps):
    _,api,database=aps
    for table in ['aps_workspaces','aps_receipts']:
        with sqlite3.connect(database) as db:db.execute(f"CREATE TRIGGER reject_create BEFORE INSERT ON {table} BEGIN SELECT RAISE(ABORT,'injected failure'); END")
        error('InternalServerException',api.create_workspace,alias='atomic',clientToken='retry')
        with sqlite3.connect(database) as db:
            assert db.execute('SELECT count(*) FROM aps_workspaces').fetchone()[0]==0
            assert db.execute('SELECT count(*) FROM aps_receipts').fetchone()[0]==0
            db.execute('DROP TRIGGER reject_create')
    with ThreadPoolExecutor(max_workers=8) as pool:
        created=list(pool.map(lambda _:api.create_workspace(alias='atomic',clientToken='retry'),range(8)))
    assert len({v['workspaceId'] for v in created})==1 and len(api.list_workspaces()['workspaces'])==1
    token='A'*64
    a=api.create_workspace(clientToken=token);assert body(api.create_workspace(clientToken=token))==body(a)
    assert api.create_workspace(clientToken=token.lower())['workspaceId']!=a['workspaceId']


@pytest.mark.parametrize('region,partition',[('us-east-1','aws'),('cn-north-1','aws-cn'),('us-gov-west-1','aws-us-gov')])
def test_accounts_regions_partitions_and_tokens_are_isolated(aps,region,partition):
    _,base,_=aps;api=client(base.meta.endpoint_url,region=region)
    created=api.create_workspace(clientToken='scope');wid=created['workspaceId']
    assert created['arn'].startswith(f'arn:{partition}:aps:{region}:{ACCOUNT}:workspace/')
    rule=api.create_rule_groups_namespace(workspaceId=wid,name='scoped',data=RULES)
    for foreign in [client(base.meta.endpoint_url,'222222222222',region),client(base.meta.endpoint_url,region='eu-west-1')]:
        assert foreign.list_workspaces()['workspaces']==[]
        error('ResourceNotFoundException',foreign.describe_workspace,workspaceId=wid)
        error('ResourceNotFoundException',foreign.create_rule_groups_namespace,workspaceId=wid,name='scoped',data=RULES)
        error('ValidationException',foreign.list_tags_for_resource,resourceArn=created['arn'])
        error('ValidationException',foreign.tag_resource,resourceArn=rule['arn'],tags={'foreign':'yes'})
        assert foreign.create_workspace(clientToken='scope')['workspaceId']!=wid


def test_scoped_pagination_filters_and_restart(aps,emulator):
    process,api,_=aps
    created=[api.create_workspace(alias=value)['workspaceId'] for value in ['app-one','app-two','other','app-three','App-four']]
    expected=sorted([created[0],created[1],created[3]])
    first=api.list_workspaces(alias=' app- ',maxResults=1);token=first['nextToken']
    assert first['workspaces'][0]['workspaceId']==expected[0]
    assert 'prometheusEndpoint' not in first['workspaces'][0]
    api.delete_workspace(workspaceId=expected[0])
    process.kill();process.wait(timeout=15);emulator(executable=os.environ.get('AWS_MOCK_APS_BINARY'))
    assert [v['workspaceId'] for v in api.list_workspaces(alias='app-',nextToken=token)['workspaces']]==expected[1:]
    error('ValidationException',api.list_workspaces,nextToken=token,alias='other')
    error('ValidationException',client(api.meta.endpoint_url,'222222222222').list_workspaces,nextToken=token,alias='app-')
    wid=expected[1]
    for name in ['a','c','b','different']:api.create_rule_groups_namespace(workspaceId=wid,name=name,data=RULES)
    pages=list(api.get_paginator('list_rule_groups_namespaces').paginate(workspaceId=wid,PaginationConfig={'PageSize':2}))
    assert [v['name'] for p in pages for v in p['ruleGroupsNamespaces']]==['a','b','c','different']
    token=pages[0]['nextToken'];api.delete_rule_groups_namespace(workspaceId=wid,name='b')
    assert [v['name'] for v in api.list_rule_groups_namespaces(workspaceId=wid,nextToken=token)['ruleGroupsNamespaces']]==['c','different']
    error('ValidationException',api.list_rule_groups_namespaces,workspaceId=expected[2],nextToken=token)


def test_namespace_cascade_deletion_and_failed_writes(aps):
    _,api,database=aps;wid=api.create_workspace()['workspaceId']
    created=api.create_rule_groups_namespace(workspaceId=wid,name='rules',data=RULES,tags={'team':'original'})
    error('ConflictException',api.create_rule_groups_namespace,workspaceId=wid,name='rules',data=b'different')
    original=api.describe_rule_groups_namespace(workspaceId=wid,name='rules')['ruleGroupsNamespace']
    for statement,call in [('UPDATE',lambda:api.put_rule_groups_namespace(workspaceId=wid,name='rules',data=b'new')),('UPDATE',lambda:api.tag_resource(resourceArn=created['arn'],tags={'team':'new'})),('DELETE',lambda:api.delete_workspace(workspaceId=wid))]:
        with sqlite3.connect(database) as db:db.execute(f"CREATE TRIGGER reject_namespace BEFORE {statement} ON aps_namespaces BEGIN SELECT RAISE(ABORT,'injected failure'); END")
        error('InternalServerException',call)
        with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_namespace')
        assert api.describe_rule_groups_namespace(workspaceId=wid,name='rules')['ruleGroupsNamespace']==original
        assert api.describe_workspace(workspaceId=wid)['workspace']['workspaceId']==wid
    api.create_logging_configuration(workspaceId=wid,logGroupArn=f'arn:aws:logs:us-east-1:{ACCOUNT}:log-group:app:*')
    api.delete_workspace(workspaceId=wid)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM aps_namespaces').fetchone()[0]==0
        assert db.execute('SELECT count(*) FROM aps_logging').fetchone()[0]==0
    error('ResourceNotFoundException',api.describe_rule_groups_namespace,workspaceId=wid,name='rules')


def test_cli_tags_namespace_bytes_and_wire_routes(aps):
    _,api,_=aps;endpoint=api.meta.endpoint_url
    created=json.loads(cli(endpoint,'amp','create-workspace','--alias','cli-workspace'))
    cli(endpoint,'amp','tag-resource','--resource-arn',created['arn'],'--tags','{"team":"cli"}')
    assert json.loads(cli(endpoint,'amp','list-tags-for-resource','--resource-arn',created['arn']))['tags']=={'team':'cli'}
    cli(endpoint,'amp','untag-resource','--resource-arn',created['arn'],'--tag-keys','team')
    assert json.loads(cli(endpoint,'amp','list-tags-for-resource','--resource-arn',created['arn']))['tags']=={}
    cli(endpoint,'amp','delete-workspace','--workspace-id',created['workspaceId'])
    created=api.create_workspace();headers={'Authorization':f'AWS4-HMAC-SHA256 Credential={ACCOUNT}/20261204/us-east-1/aps/aws4_request'}
    for path in ['/tags/'+created['arn'],'/tags']:
        response=requests.post(endpoint+path,headers=headers,json={'resourceArn':created['arn'],'tags':{'bad':'write'}},timeout=3)
        assert response.status_code==400
    response=requests.post(endpoint+'/tags/'+quote(created['arn'],safe=''),headers=headers,json={'tags':{'good':'write'}},timeout=3)
    assert response.status_code==200 and response.content==b''
    response=requests.post(endpoint+'/workspaces/'+created['workspaceId']+'/alias',headers=headers,json={},timeout=3)
    assert response.status_code==204 and response.content==b''
    response=requests.get(endpoint+'/workspaces/'+created['workspaceId']+'/api/v1/query?query=up',headers=headers,timeout=3)
    assert response.status_code==501


def test_mixed_s3_paths_and_module_removal(emulator):
    mixed=os.environ.get('AWS_MOCK_APS_COMBINED_BINARY');s3_only=os.environ.get('AWS_MOCK_S3_BINARY')
    if not mixed or not s3_only:pytest.skip('Set AWS_MOCK_APS_COMBINED_BINARY and AWS_MOCK_S3_BINARY')
    process,endpoint,_=emulator(executable=mixed);api=client(endpoint)
    created=api.create_workspace(alias='preserved',clientToken='preserved',tags={'owner':'app'});wid=created['workspaceId']
    api.create_rule_groups_namespace(workspaceId=wid,name='rules',data=RULES)
    s3=boto3.client('s3',endpoint_url=endpoint,aws_access_key_id=ACCOUNT,aws_secret_access_key='test',region_name='us-east-1',config=Config(s3={'addressing_style':'path'},signature_version='s3v4',retries={'max_attempts':0}))
    objects=[('workspaces',wid),('tags',created['arn'])]
    for bucket,key in objects:s3.create_bucket(Bucket=bucket);s3.put_object(Bucket=bucket,Key=key,Body=b'S3 object')
    assert api.describe_workspace(workspaceId=wid)['workspace']['tags']=={'owner':'app'}
    assert api.list_tags_for_resource(resourceArn=created['arn'])['tags']=={'owner':'app'}
    process.terminate();assert process.wait(timeout=15)==0
    process,_,_=emulator(executable=s3_only)
    for bucket,key in objects:assert s3.get_object(Bucket=bucket,Key=key)['Body'].read()==b'S3 object'
    process.terminate();assert process.wait(timeout=15)==0;emulator(executable=mixed)
    assert body(api.create_workspace(alias='preserved',clientToken='preserved',tags={'owner':'app'}))==body(created)
    assert api.describe_rule_groups_namespace(workspaceId=wid,name='rules')['ruleGroupsNamespace']['data']==RULES
    for bucket,key in objects:s3.delete_object(Bucket=bucket,Key=key);s3.delete_bucket(Bucket=bucket)
    assert api.describe_workspace(workspaceId=wid)['workspace']['workspaceId']==wid


def test_standalone_stack_has_only_amp_and_preserves_listener(tmp_path,monkeypatch):
    binary=os.environ.get('AWS_MOCK_APS_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_APS_BINARY to cli,aps')
    monkeypatch.setenv('DOCKER_HOST','unix:///nonexistent-aps-docker.sock')
    published=tmp_path/'endpoints.json';endpoint=None;wid=None
    for restart in [False,True]:
        with (tmp_path/'launcher.log').open('a') as output:
            process=subprocess.Popen([binary,'stack','--data-dir',str(tmp_path),'--service','aps='+binary],stdout=output,stderr=output)
        try:
            deadline=time.monotonic()+15
            while True:
                assert process.poll() is None,(tmp_path/'launcher.log').read_text()
                document=json.loads(published.read_text()) if published.exists() else {}
                if document.get('pid')==process.pid:break
                assert time.monotonic()<deadline,(tmp_path/'launcher.log').read_text()
                time.sleep(.05)
            assert set(document['services'])=={'aps'}
            discovered=document['services']['aps']
            if restart:assert discovered==endpoint
            endpoint=discovered;api=client(endpoint)
            assert requests.get(endpoint+'/health',timeout=3).json()['services']=={'aps':'running'}
            if not restart:wid=api.create_workspace(alias='independent')['workspaceId']
            assert api.describe_workspace(workspaceId=wid)['workspace']['alias']=='independent'
            with sqlite3.connect(tmp_path/'aps'/'state.sqlite') as db:
                assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('iam_resources','s3_buckets','logs_groups')").fetchall()
            if restart:api.delete_workspace(workspaceId=wid)
        finally:
            process.terminate()
            try:assert process.wait(timeout=20)==0
            except subprocess.TimeoutExpired:process.kill();process.wait(timeout=5);raise
        assert not published.exists()
