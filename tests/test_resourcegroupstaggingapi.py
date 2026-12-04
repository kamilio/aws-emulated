"""Authoritative tags across combined and independently owned service catalogs."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
import sqlite3
import subprocess

import pytest
from botocore.exceptions import ClientError

from test_discovered_logs import services
from test_discovered_credentials import api, ACCOUNT
from test_lambda import deployment
from test_iam_authorization import policy, grant

OWNERS = ['s3', 'sqs', 'logs', 'lambda', 'apigateway']


@pytest.fixture(params=[False, True], ids=['combined', 'independent'])
def catalogs(request, emulator, services):
    if request.param:
        processes = {name: services(name) for name in ['resourcegroupstaggingapi', *OWNERS, 'iam', 'sts']}
    else:
        process, endpoint, db = emulator()
        processes = {name: (process, endpoint, db) for name in ['resourcegroupstaggingapi', *OWNERS, 'iam', 'sts']}
    def client(name, **kw): return api(name, processes[name][1], **kw)
    def restart(name):
        p, _, _ = processes[name]; p.kill(); p.wait(timeout=10)
        if request.param: processes[name] = services(name)
        else:
            value = emulator()
            for name in processes: processes[name] = value
    return dict(client=client, processes=processes, tagging=client('resourcegroupstaggingapi'), independent=request.param, restart=restart)


def make(catalogs, service, name='tagged', tags=None, **scope):
    tags = {'Team': 'platform', 'Env': 'dev'} if tags is None else tags
    client = catalogs['client'](service, **scope)
    region = scope.get('region', 'us-east-1'); account = scope.get('account', ACCOUNT)
    partition = 'aws-cn' if region.startswith('cn-') else 'aws-us-gov' if region.startswith('us-gov-') else 'aws'
    root = f'arn:{partition}:{service}:{region}:{account}:'
    if service == 'sqs':
        url = client.create_queue(QueueName=name, tags=tags)['QueueUrl']
        arn = client.get_queue_attributes(QueueUrl=url, AttributeNames=['QueueArn'])['Attributes']['QueueArn']
        read = lambda: client.list_queue_tags(QueueUrl=url).get('Tags', {})
        write = lambda value: client.tag_queue(QueueUrl=url, Tags=value)
        delete = lambda: client.delete_queue(QueueUrl=url)
    elif service == 'logs':
        client.create_log_group(logGroupName=name, tags=tags); arn = root+'log-group:'+name
        read = lambda: client.list_tags_for_resource(resourceArn=arn)['tags']
        write = lambda value: client.tag_resource(resourceArn=arn, tags=value)
        delete = lambda: client.delete_log_group(logGroupName=name)
    elif service == 's3':
        args = {} if region == 'us-east-1' else {'CreateBucketConfiguration': {'LocationConstraint': region}}
        client.create_bucket(Bucket=name, **args); arn = f'arn:{partition}:s3:::{name}'
        if tags: client.put_bucket_tagging(Bucket=name, Tagging={'TagSet': [{'Key':k,'Value':v} for k,v in tags.items()]})
        def read():
            try: return {v['Key']:v['Value'] for v in client.get_bucket_tagging(Bucket=name)['TagSet']}
            except ClientError as e:
                assert e.response['Error']['Code']=='NoSuchTagSet'; return {}
        write = lambda value: client.put_bucket_tagging(Bucket=name, Tagging={'TagSet': [{'Key':k,'Value':v} for k,v in (read()|value).items()]})
        delete = lambda: client.delete_bucket(Bucket=name)
    elif service == 'lambda':
        arn = client.create_function(FunctionName=name,Runtime='python3.11',Role=f'arn:{partition}:iam::{account}:role/lambda-role',Handler='app.handler',Code={'ZipFile':deployment()},Tags=tags)['FunctionArn']
        read = lambda: client.list_tags(Resource=arn)['Tags']
        write = lambda value: client.tag_resource(Resource=arn,Tags=value)
        delete = lambda: client.delete_function(FunctionName=name)
    else:
        created=client.create_api_key(name=name,enabled=True,tags=tags)
        arn=f'arn:{partition}:apigateway:{region}::/apikeys/'+created['id']
        read=lambda: client.get_api_key(apiKey=created['id'])['tags']
        write=lambda value: client.tag_resource(resourceArn=arn,tags=value)
        delete=lambda: client.delete_api_key(apiKey=created['id'])
    return arn, read, write, delete


def mappings(tagging, **kw):
    return {row['ResourceARN']:{tag['Key']:tag['Value'] for tag in row['Tags']} for page in tagging.get_paginator('get_resources').paginate(**kw) for row in page['ResourceTagMappingList']}


@pytest.mark.parametrize('owner', OWNERS)
def test_live_owner_reads_writes_restart_and_deletion(catalogs, owner):
    tagging=catalogs['tagging']; arn,read,write,delete=make(catalogs,owner)
    assert mappings(tagging,ResourceTypeFilters=[owner],TagFilters=[{'Key':'Team','Values':['platform']},{'Key':'Env','Values':['prod','dev']}])=={arn:read()}
    assert tagging.tag_resources(ResourceARNList=[arn],Tags={'Owner':'compat','Env':'stage'})['FailedResourcesMap']=={}
    assert read()=={'Team':'platform','Env':'stage','Owner':'compat'}
    write({'Owner':'direct'})
    assert mappings(tagging,ResourceARNList=[arn])[arn]==read()
    assert tagging.untag_resources(ResourceARNList=[arn],TagKeys=['Team','absent'])['FailedResourcesMap']=={}
    catalogs['restart'](owner)
    assert mappings(tagging,ResourceTypeFilters=[owner])=={arn:read()}
    delete(); assert mappings(tagging,ResourceTypeFilters=[owner])=={}
    failed=tagging.tag_resources(ResourceARNList=[arn],Tags={'No':'ghost'})['FailedResourcesMap']
    assert failed[arn]['ErrorCode']=='ResourceNotFoundException'
    assert mappings(tagging,ResourceTypeFilters=[owner])=={}


def test_filters_keys_values_and_cli(catalogs):
    tagging=catalogs['tagging']
    for name,owner in enumerate(OWNERS): make(catalogs,owner,name=f'resource-{name}',tags={'Team':'platform','Env':str(name),'Empty':''})
    assert len(mappings(tagging,ResourcesPerPage=1))==5
    assert mappings(tagging,TagFilters=[{'Key':'Team','Values':['other']}])=={}
    assert len(mappings(tagging,TagFilters=[{'Key':'Empty','Values':['']}]))==5
    assert tagging.get_tag_keys()['TagKeys']==['Empty','Env','Team']
    values=[v for page in tagging.get_paginator('get_tag_values').paginate(Key='Env') for v in page['TagValues']]
    assert values==['0','1','2','3','4']
    env=dict(os.environ,AWS_ACCESS_KEY_ID=ACCOUNT,AWS_SECRET_ACCESS_KEY='local',AWS_DEFAULT_REGION='us-east-1',AWS_PAGER='')
    result=subprocess.run(['aws','--endpoint-url',tagging.meta.endpoint_url,'resourcegroupstaggingapi','get-resources','--resource-type-filters','sqs:queue','--output','json'],env=env,capture_output=True,text=True,timeout=30)
    assert result.returncode==0,result.stderr
    assert len(json.loads(result.stdout)['ResourceTagMappingList'])==1
    if catalogs['independent']:
        with sqlite3.connect(catalogs['processes']['resourcegroupstaggingapi'][2]) as db:
            assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('queues','logs_groups','s3_buckets','lambda_functions','rest_gateway_apis')").fetchall()
            assert all('platform' not in str(row) for row in db.execute('SELECT * FROM tagging_sources'))


def test_pagination_survives_deletion_restart_and_rejects_scope_changes(catalogs):
    tagging=catalogs['tagging']; resources=[make(catalogs,'sqs',name=f'q-{i}') for i in range(4)]
    first=tagging.get_resources(ResourceTypeFilters=['sqs:queue'],ResourcesPerPage=1)
    token=first['PaginationToken']; resources[0][3](); catalogs['restart']('resourcegroupstaggingapi')
    second=tagging.get_resources(ResourceTypeFilters=['sqs:queue'],ResourcesPerPage=1,PaginationToken=token)
    assert second['ResourceTagMappingList'][0]['ResourceARN']==resources[1][0]
    for args in [dict(ResourceTypeFilters=['s3']),dict(ResourceTypeFilters=['sqs:queue'],TagFilters=[{'Key':'Env'}])]:
        with pytest.raises(ClientError,match='InvalidParameterException'):tagging.get_resources(PaginationToken=token,**args)
    with pytest.raises(ClientError,match='InvalidParameterException'):
        catalogs['client']('resourcegroupstaggingapi',account='999988887777').get_resources(PaginationToken=token,ResourceTypeFilters=['sqs:queue'])
    with sqlite3.connect(catalogs['processes']['resourcegroupstaggingapi'][2]) as db: db.execute('UPDATE tagging_pages SET expires=0')
    with pytest.raises(ClientError,match='PaginationTokenExpiredException'):tagging.get_resources(PaginationToken=token,ResourceTypeFilters=['sqs:queue'])


@pytest.mark.parametrize('region',['eu-west-1','cn-north-1','us-gov-west-1'])
def test_account_region_partition_scope(catalogs,region):
    arn,*_=make(catalogs,'sqs',region=region)
    assert mappings(catalogs['tagging'])=={}
    assert list(mappings(catalogs['client']('resourcegroupstaggingapi',region=region)))==[arn]
    assert mappings(catalogs['client']('resourcegroupstaggingapi',region=region,account='999988887777'))=={}
    with pytest.raises(ClientError,match='InvalidParameterException'):catalogs['tagging'].tag_resources(ResourceARNList=[arn],Tags={'X':'Y'})


def test_partial_failures_and_atomic_region_validation(catalogs):
    tagging=catalogs['tagging'];arn,read,*_=make(catalogs,'sqs')
    missing=arn+'-missing'; foreign=arn.replace(ACCOUNT,'999988887777')
    failed=tagging.tag_resources(ResourceARNList=[arn,missing,foreign],Tags={'Team':'updated'})['FailedResourcesMap']
    assert set(failed)=={missing,foreign} and failed[foreign]['StatusCode']==403
    assert read()['Team']=='updated'
    with pytest.raises(ClientError,match='InvalidParameterException'):
        tagging.tag_resources(ResourceARNList=[arn,arn.replace('us-east-1','eu-west-1')],Tags={'Team':'bad'})
    assert read()['Team']=='updated'


@pytest.mark.parametrize('owner',OWNERS)
def test_concurrent_merges_and_owner_rejection(catalogs,owner):
    tagging=catalogs['tagging'];arn,read,_,_=make(catalogs,owner,tags={})
    def tag(i): return tagging.tag_resources(ResourceARNList=[arn],Tags={f'Key{i}':str(i)})['FailedResourcesMap']
    with ThreadPoolExecutor(max_workers=8) as pool: assert all(not v for v in pool.map(tag,range(20)))
    assert read()=={f'Key{i}':str(i) for i in range(20)}
    failure=tagging.tag_resources(ResourceARNList=[arn],Tags={f'Extra{i}':'value' for i in range(40)})['FailedResourcesMap']
    assert arn in failure and len(read())==20


def test_owner_outage_does_not_return_incomplete_inventory(catalogs):
    if not catalogs['independent']: pytest.skip('Independent owner outage')
    tagging=catalogs['tagging'];arn,read,*_=make(catalogs,'sqs');make(catalogs,'logs')
    assert len(mappings(tagging))==2
    process=catalogs['processes']['sqs'][0];process.kill();process.wait(timeout=10)
    with pytest.raises(ClientError):tagging.get_resources()
    assert len(mappings(tagging,ResourceTypeFilters=['logs']))==1
    assert arn in tagging.tag_resources(ResourceARNList=[arn],Tags={'Team':'lost'})['FailedResourcesMap']


def test_logs_permission_checks_use_original_iam_and_sts_caller(catalogs):
    tagging=catalogs['tagging'];arn,read,*_=make(catalogs,'logs')
    iam=catalogs['client']('iam');iam.create_user(UserName='tagger')
    key=iam.create_access_key(UserName='tagger')['AccessKey']
    caller=catalogs['client']('resourcegroupstaggingapi',credentials=key)
    failed=caller.tag_resources(ResourceARNList=[arn],Tags={'Owner':'denied'})['FailedResourcesMap']
    assert failed[arn]['ErrorCode']=='AccessDeniedException' and 'Owner' not in read()
    iam.put_user_policy(UserName='tagger',PolicyName='tags',PolicyDocument=policy(grant(['logs:TagResource','logs:UntagResource'],arn,{'StringLike':{'aws:UserAgent':'*Botocore*'}})))
    assert caller.tag_resources(ResourceARNList=[arn],Tags={'Owner':'user'})['FailedResourcesMap']=={}
    temporary=catalogs['client']('sts',credentials=key).get_session_token()['Credentials']
    session=catalogs['client']('resourcegroupstaggingapi',credentials=temporary)
    assert session.untag_resources(ResourceARNList=[arn],TagKeys=['Owner'])['FailedResourcesMap']=={}
    iam.put_user_policy(UserName='tagger',PolicyName='deny',PolicyDocument=policy(grant('logs:TagResource',arn,effect='Deny')))
    assert session.tag_resources(ResourceARNList=[arn],Tags={'Owner':'denied'})['FailedResourcesMap'][arn]['ErrorCode']=='AccessDeniedException'
    assert 'Owner' not in read()


def test_key_value_and_owner_catalog_pagination(catalogs):
    tagging=catalogs['tagging']
    for i in range(105):make(catalogs,'sqs',name=f'page-{i:03d}',tags={'Shared':f'{i:03d}',f'Key{i:03d}':'value'})
    assert len(mappings(tagging,ResourcesPerPage=17))==105
    keys=[v for page in tagging.get_paginator('get_tag_keys').paginate() for v in page['TagKeys']]
    values=[v for page in tagging.get_paginator('get_tag_values').paginate(Key='Shared') for v in page['TagValues']]
    assert keys==[f'Key{i:03d}' for i in range(105)]+['Shared']
    assert values==[f'{i:03d}' for i in range(105)]


def test_tag_page_limit_and_untagged_explicit_lookup(catalogs):
    tagging=catalogs['tagging']; tags={f'k{i}':'v' for i in range(40)}
    resources=[make(catalogs,'sqs',name=f'tags-{i}',tags=tags) for i in range(4)]
    page=tagging.get_resources(TagsPerPage=100)
    assert len(page['ResourceTagMappingList'])==2 and page['PaginationToken']
    assert len(mappings(tagging,TagsPerPage=100))==4
    arn,*_=make(catalogs,'sqs',name='untagged',tags={})
    assert arn not in mappings(tagging)
    assert mappings(tagging,ResourceARNList=[arn])=={arn:{}}


def test_validation_and_failed_owner_write_leave_tags_intact(catalogs):
    tagging=catalogs['tagging'];arn,read,*_=make(catalogs,'sqs')
    before=read()
    for args in [dict(ResourcesPerPage=101),dict(TagsPerPage=99),dict(ResourceARNList=[arn],ResourcesPerPage=1),dict(PaginationToken='invalid')]:
        with pytest.raises(ClientError,match='InvalidParameterException'):tagging.get_resources(**args)
    with pytest.raises(ClientError,match='NotImplemented'):tagging.get_resources(IncludeComplianceDetails=True)
    dbpath=catalogs['processes']['sqs'][2]
    with sqlite3.connect(dbpath) as db:db.execute("CREATE TRIGGER reject_tag_write BEFORE UPDATE OF tags ON queues BEGIN SELECT RAISE(ABORT,'test tag write failure'); END")
    failed=tagging.tag_resources(ResourceARNList=[arn],Tags={'Failed':'write'})['FailedResourcesMap']
    assert arn in failed and read()==before
    assert mappings(tagging,ResourceARNList=[arn])=={arn:before}
    with sqlite3.connect(dbpath) as db:db.execute('DROP TRIGGER reject_tag_write')
    assert tagging.tag_resources(ResourceARNList=[arn],Tags={'Recovered':'yes'})['FailedResourcesMap']=={}


def test_local_owner_module_removal_and_restoration(emulator):
    binary=os.environ.get('AWS_MOCK_RESOURCEGROUPSTAGGINGAPI_BINARY')
    if not binary:pytest.skip('Standalone Tagging executable is required')
    process,endpoint,_=emulator();sqs=api('sqs',endpoint);tagging=api('resourcegroupstaggingapi',endpoint)
    url=sqs.create_queue(QueueName='retained',tags={'Owner':'local'})['QueueUrl']
    arn=sqs.get_queue_attributes(QueueUrl=url,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    assert mappings(tagging,ResourceTypeFilters=['sqs'])=={arn:{'Owner':'local'}}
    process.kill();process.wait(timeout=10)
    process,_,_=emulator(executable=binary)
    with pytest.raises(ClientError,match='ServiceDisabled'):tagging.get_resources(ResourceTypeFilters=['sqs'])
    assert tagging.tag_resources(ResourceARNList=[arn],Tags={'Owner':'lost'})['FailedResourcesMap'][arn]['ErrorCode']=='ServiceDisabled'
    process.kill();process.wait(timeout=10);emulator()
    assert mappings(tagging,ResourceTypeFilters=['sqs'])=={arn:{'Owner':'local'}}


def test_gateway_apis_stages_and_usage_plans(catalogs):
    gateway=catalogs['client']('apigateway'); tagging=catalogs['tagging']; tags={'Scope':'gateway'}
    rest=gateway.create_rest_api(name='tag-catalog',tags=tags)['id']
    root=gateway.get_resources(restApiId=rest)['items'][0]['id']
    gateway.put_method(restApiId=rest,resourceId=root,httpMethod='GET',authorizationType='NONE')
    gateway.put_integration(restApiId=rest,resourceId=root,httpMethod='GET',type='MOCK')
    deployment=gateway.create_deployment(restApiId=rest)['id']
    gateway.create_stage(restApiId=rest,stageName='dev',deploymentId=deployment,tags=tags)
    plan=gateway.create_usage_plan(name='tag-plan',tags=tags)['id']
    prefix='arn:aws:apigateway:us-east-1::/'
    arns=[prefix+'restapis/'+rest,prefix+'restapis/'+rest+'/stages/dev',prefix+'usageplans/'+plan]
    assert set(mappings(tagging,ResourceTypeFilters=['apigateway']))==set(arns)
    assert set(mappings(tagging,ResourceTypeFilters=['apigateway:restapis/stages']))=={arns[1]}
    assert tagging.tag_resources(ResourceARNList=arns,Tags={'Owner':'catalog'})['FailedResourcesMap']=={}
    assert gateway.get_stage(restApiId=rest,stageName='dev')['tags']['Owner']=='catalog'
    assert gateway.get_rest_api(restApiId=rest)['tags']['Owner']=='catalog'
    assert gateway.get_usage_plan(usagePlanId=plan)['tags']['Owner']=='catalog'
    assert tagging.untag_resources(ResourceARNList=arns,TagKeys=['Scope'])['FailedResourcesMap']=={}
    assert all(v=={'Owner':'catalog'} for v in mappings(tagging).values())


def test_s3_xml_tag_values_roundtrip(catalogs):
    tagging=catalogs['tagging'];arn,read,*_=make(catalogs,'s3')
    value='a&<b>\r\n\t"🦊'
    assert tagging.tag_resources(ResourceARNList=[arn],Tags={'special':value})['FailedResourcesMap']=={}
    assert read()['special']==value
    assert mappings(tagging,ResourceARNList=[arn])[arn]['special']==value


def test_remote_owner_binding_survives_adding_a_local_module(catalogs):
    if not catalogs['independent']: pytest.skip('Independent binding upgrade')
    from test_discovered_logs import until
    tagging=catalogs['tagging'];arn,read,*_=make(catalogs,'sqs')
    assert mappings(tagging,ResourceTypeFilters=['sqs'])=={arn:read()}
    old,endpoint,db=catalogs['processes']['resourcegroupstaggingapi']
    old.kill();old.wait(timeout=10)
    publication=db.parent/'endpoint.json'
    with (db.parent/'upgrade.log').open('w') as log:
        process=subprocess.Popen([os.environ['AWS_MOCK_BINARY'],'--bind',endpoint.removeprefix('http://'),'--data',str(db),'--endpoint-file',str(publication),'--service-endpoints',str(db.parent.parent/'endpoints.json')],stdout=log,stderr=log)
        try:
            def ready():
                assert process.poll() is None,(db.parent/'upgrade.log').read_text()
                return publication.exists() and json.loads(publication.read_text())['pid']==process.pid
            until(ready)
            local=api('sqs',endpoint);url=local.create_queue(QueueName='tagged',tags={'Owner':'shadow'})['QueueUrl']
            assert mappings(tagging,ResourceTypeFilters=['sqs'])=={arn:read()}
            assert tagging.tag_resources(ResourceARNList=[arn],Tags={'Owner':'remote'})['FailedResourcesMap']=={}
            assert read()['Owner']=='remote' and local.list_queue_tags(QueueUrl=url)['Tags']=={'Owner':'shadow'}
            owner=catalogs['processes']['sqs'][0];owner.kill();owner.wait(timeout=10)
            with pytest.raises(ClientError):tagging.get_resources(ResourceTypeFilters=['sqs'])
        finally:
            process.terminate();process.wait(timeout=20)


def test_malformed_discovery_fails_without_binding_or_hiding_resources(services,tmp_path):
    _,endpoint,db=services('resourcegroupstaggingapi');tagging=api('resourcegroupstaggingapi',endpoint)
    _,endpoint,_=services('sqs');sqs=api('sqs',endpoint)
    sqs.create_queue(QueueName='visible',tags={'Team':'local'})
    publication=tmp_path/'endpoints.json';saved=publication.read_text()
    publication.write_text('{"services":[]}')
    with pytest.raises(ClientError,match='InternalError'):tagging.get_resources()
    with sqlite3.connect(db) as connection:assert connection.execute('SELECT * FROM tagging_sources').fetchall()==[]
    publication.write_text(saved)
    assert len(mappings(tagging))==1
