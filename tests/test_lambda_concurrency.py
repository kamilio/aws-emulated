import concurrent.futures
import json
import sqlite3
import time
from pathlib import Path

import pytest
from botocore.exceptions import ClientError

from test_lambda_native import native, native_create, directories, gone
from test_lambda_runtime import deployment, invoke

SOURCE='''import os,time
counter=0
def handler(event,context):
 global counter
 counter+=1
 while event.get('hold') and not os.path.exists(os.environ['RELEASE']): time.sleep(.01)
 if event.get('exit'): os._exit(17)
 return {'pid':os.getpid(),'counter':counter,'version':context.function_version,'arn':context.invoked_function_arn,'initialization':os.environ['AWS_LAMBDA_INITIALIZATION_TYPE']}
'''


def ready(api,name,qualifier,count=1):
    deadline=time.monotonic()+15
    while True:
        value=api.get_provisioned_concurrency_config(FunctionName=name,Qualifier=qualifier)
        assert value['Status']!='FAILED',value
        if value['Status']=='READY':
            assert value['AllocatedProvisionedConcurrentExecutions']==count,value
            return value
        assert time.monotonic()<deadline,value
        time.sleep(.05)


def until(predicate):
    deadline=time.monotonic()+15
    while not predicate():
        assert time.monotonic()<deadline
        time.sleep(.05)


def test_provisioned_real_initialization_parallel_calls_reserved_limits_and_spillover(native,name,tmp_path):
    _,api,database=native
    release=tmp_path/'release'
    created=native_create(api,name,SOURCE,Publish=True,Environment={'Variables':{'RELEASE':str(release)}})
    api.create_alias(FunctionName=name,Name='live',FunctionVersion=created['Version'])
    api.put_function_concurrency(FunctionName=name,ReservedConcurrentExecutions=2)
    put=api.put_provisioned_concurrency_config(FunctionName=name,Qualifier='live',ProvisionedConcurrentExecutions=2)
    assert put['ResponseMetadata']['HTTPStatusCode']==202
    assert put['RequestedProvisionedConcurrentExecutions']==2
    status=ready(api,name,'live',2)
    assert status['AvailableProvisionedConcurrentExecutions']==2
    assert status['LastModified']==put['LastModified']
    assert len(directories(database))==2
    with concurrent.futures.ThreadPoolExecutor() as pool:
        first=pool.submit(invoke,api,name,{'hold':True},Qualifier='live')
        second=pool.submit(invoke,api,name,{'hold':True},Qualifier='live')
        until(lambda:api.get_provisioned_concurrency_config(FunctionName=name,Qualifier='live')['AvailableProvisionedConcurrentExecutions']==0)
        with pytest.raises(ClientError,match='TooManyRequestsException') as error:invoke(api,name,Qualifier='live')
        assert error.value.response['ResponseMetadata']['HTTPStatusCode']==429
        assert api.get_function_concurrency(FunctionName=name)['ReservedConcurrentExecutions']==2
        api.delete_function_concurrency(FunctionName=name)
        assert 'ReservedConcurrentExecutions' not in api.get_function_concurrency(FunctionName=name)
        _,spilled=invoke(api,name,Qualifier='live')
        assert spilled['initialization']=='on-demand'
        release.touch()
        results=[first.result(timeout=10)[1],second.result(timeout=10)[1]]
    assert len({v['pid'] for v in results})==2
    assert all(v['initialization']=='provisioned-concurrency' and v['counter']==1 for v in results)
    assert all(v['arn']==created['FunctionArn'].rsplit(':',1)[0]+':live' for v in results)
    assert spilled['pid'] not in {v['pid'] for v in results}
    unchanged=api.put_provisioned_concurrency_config(FunctionName=name,Qualifier='live',ProvisionedConcurrentExecutions=2)
    assert unchanged['LastModified']==put['LastModified']
    assert invoke(api,name,Qualifier='live')[1]['pid'] in {v['pid'] for v in results}
    api.delete_provisioned_concurrency_config(FunctionName=name,Qualifier='live')
    until(lambda:len(directories(database))==1)
    api.delete_function(FunctionName=name)
    assert directories(database)==[]


def test_provisioned_alias_conflicts_pagination_retarget_and_restart(native,emulator,name):
    process,api,database=native
    first=native_create(api,name,SOURCE,Publish=True)['Version']
    api.create_alias(FunctionName=name,Name='live',FunctionVersion=first)
    api.update_function_configuration(FunctionName=name,Description='second')
    second=api.publish_version(FunctionName=name)['Version']
    for qualifier in ['live',second]:
        api.put_provisioned_concurrency_config(FunctionName=name,Qualifier=qualifier,ProvisionedConcurrentExecutions=1)
        ready(api,name,qualifier)
    pages=list(api.get_paginator('list_provisioned_concurrency_configs').paginate(FunctionName=name,PaginationConfig={'PageSize':1}))
    assert len(pages)==2
    assert {v['FunctionArn'].rsplit(':',1)[1] for p in pages for v in p['ProvisionedConcurrencyConfigs']}=={'live',second}
    previous=api.get_alias(FunctionName=name,Name='live')
    with pytest.raises(ClientError,match='ResourceConflictException'):
        api.update_alias(FunctionName=name,Name='live',FunctionVersion=second,Description='must not persist')
    assert api.get_alias(FunctionName=name,Name='live')['RevisionId']==previous['RevisionId']
    with pytest.raises(ClientError,match='ResourceConflictException'):
        api.put_provisioned_concurrency_config(FunctionName=name,Qualifier=first,ProvisionedConcurrentExecutions=1)
    api.delete_provisioned_concurrency_config(FunctionName=name,Qualifier=second)
    before=invoke(api,name,Qualifier='live')[1]
    api.update_alias(FunctionName=name,Name='live',FunctionVersion=second)
    ready(api,name,'live')
    after=invoke(api,name,Qualifier='live')[1]
    assert before['pid']!=after['pid'] and after['version']==second
    gone(before['pid'])
    process.kill();process.wait(timeout=10)
    gone(after['pid'])
    emulator()
    ready(api,name,'live')
    recovered=invoke(api,name,Qualifier='live')[1]
    assert recovered['pid']!=after['pid'] and recovered['initialization']=='provisioned-concurrency'
    api.delete_alias(FunctionName=name,Name='live')
    api.create_alias(FunctionName=name,Name='live',FunctionVersion=second)
    with pytest.raises(ClientError,match='ProvisionedConcurrencyConfigNotFoundException'):
        api.get_provisioned_concurrency_config(FunctionName=name,Qualifier='live')
    until(lambda:directories(database)==[])
    api.delete_function(FunctionName=name)


def test_provisioned_initialization_failure_retry_and_pool_replenishment(native,name,tmp_path):
    _,api,database=native
    allow=tmp_path/'allow'
    source='''import os
if not os.path.exists(os.environ['ALLOW']): raise RuntimeError('prewarm initialization failed')
'''+SOURCE
    version=native_create(api,name,source,Publish=True,Environment={'Variables':{'ALLOW':str(allow)}})['Version']
    api.put_provisioned_concurrency_config(FunctionName=name,Qualifier=version,ProvisionedConcurrentExecutions=1)
    until(lambda:api.get_provisioned_concurrency_config(FunctionName=name,Qualifier=version)['Status']=='FAILED')
    status=api.get_provisioned_concurrency_config(FunctionName=name,Qualifier=version)
    assert status['AllocatedProvisionedConcurrentExecutions']==0
    assert 'prewarm initialization failed' in status['StatusReason']
    assert directories(database)==[]
    allow.touch()
    api.put_provisioned_concurrency_config(FunctionName=name,Qualifier=version,ProvisionedConcurrentExecutions=1)
    ready(api,name,version)
    before=invoke(api,name,Qualifier=version)[1]
    response,error=invoke(api,name,{'exit':True},Qualifier=version)
    assert response['FunctionError']=='Unhandled' and error['errorType']=='Runtime.ExitError'
    ready(api,name,version)
    after=invoke(api,name,Qualifier=version)[1]
    assert after['pid']!=before['pid'] and after['initialization']=='provisioned-concurrency'
    api.delete_function(FunctionName=name,Qualifier=version)
    until(lambda:directories(database)==[])
    with pytest.raises(ClientError,match='ResourceNotFoundException'):
        api.get_provisioned_concurrency_config(FunctionName=name,Qualifier=version)


def test_concurrency_validation_and_failed_writes_are_atomic(native,name):
    _,api,database=native
    version=native_create(api,name,SOURCE,Publish=True)['Version']
    api.create_alias(FunctionName=name,Name='live',FunctionVersion=version)
    api.put_function_concurrency(FunctionName=name,ReservedConcurrentExecutions=2)
    api.put_provisioned_concurrency_config(FunctionName=name,Qualifier='live',ProvisionedConcurrentExecutions=2)
    ready(api,name,'live',2)
    with pytest.raises(ClientError,match='InvalidParameterValueException'):
        api.put_function_concurrency(FunctionName=name,ReservedConcurrentExecutions=1)
    with pytest.raises(ClientError,match='InvalidParameterValueException'):
        api.put_provisioned_concurrency_config(FunctionName=name,Qualifier='live',ProvisionedConcurrentExecutions=3)
    assert api.get_function_concurrency(FunctionName=name)['ReservedConcurrentExecutions']==2
    api.update_function_configuration(FunctionName=name,Description='second')
    second=api.publish_version(FunctionName=name)['Version']
    previous=api.get_alias(FunctionName=name,Name='live')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_alias BEFORE UPDATE ON lambda_aliases BEGIN SELECT RAISE(FAIL,'injected alias write failure'); END")
    with pytest.raises(ClientError):api.update_alias(FunctionName=name,Name='live',FunctionVersion=second)
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_alias')
    assert api.get_alias(FunctionName=name,Name='live')['RevisionId']==previous['RevisionId']
    assert invoke(api,name,Qualifier='live')[1]['version']==version
    api.delete_function(FunctionName=name)
    native_create(api,name,SOURCE,Publish=True)
    assert 'ReservedConcurrentExecutions' not in api.get_function_concurrency(FunctionName=name)
    assert api.list_provisioned_concurrency_configs(FunctionName=name)['ProvisionedConcurrencyConfigs']==[]
    api.put_function_concurrency(FunctionName=name,ReservedConcurrentExecutions=0)
    with pytest.raises(ClientError,match='TooManyRequestsException'):invoke(api,name)
    api.delete_function_concurrency(FunctionName=name)
    assert invoke(api,name)[1]['initialization']=='on-demand'
    api.delete_function(FunctionName=name)


def test_provisioned_shutdown_during_initialization_reaps_children_and_files(native,name,tmp_path):
    process,api,database=native
    marker=tmp_path/'initializing.json'
    source='''import json,os,subprocess,time
child=subprocess.Popen(['sleep','60'])
with open(os.environ['MARKER'],'w') as output: json.dump([os.getpid(),child.pid],output)
print('initialization-in-progress',flush=True)
time.sleep(60)
def handler(event,context): return 1
'''
    version=native_create(api,name,source,Publish=True,Environment={'Variables':{'MARKER':str(marker)}})['Version']
    api.put_provisioned_concurrency_config(FunctionName=name,Qualifier=version,ProvisionedConcurrentExecutions=1)
    until(lambda:marker.exists() and marker.stat().st_size>0)
    state=api.get_provisioned_concurrency_config(FunctionName=name,Qualifier=version)
    assert state['Status']=='IN_PROGRESS' and state['AllocatedProvisionedConcurrentExecutions']==0
    process.terminate();process.wait(timeout=15)
    for pid in json.loads(marker.read_text()):gone(pid)
    assert directories(database)==[]


def test_reserved_concurrency_runs_on_demand_calls_in_parallel(native,name,tmp_path):
    _,api,database=native
    release=tmp_path/'release'
    native_create(api,name,SOURCE,Environment={'Variables':{'RELEASE':str(release)}})
    api.put_function_concurrency(FunctionName=name,ReservedConcurrentExecutions=2)
    assert api.get_function(FunctionName=name)['Concurrency']=={'ReservedConcurrentExecutions':2}
    with concurrent.futures.ThreadPoolExecutor() as pool:
        first=pool.submit(invoke,api,name,{'hold':True})
        second=pool.submit(invoke,api,name,{'hold':True})
        until(lambda:len(directories(database))==2)
        with pytest.raises(ClientError,match='TooManyRequestsException'):invoke(api,name)
        release.touch()
        values=[first.result(timeout=10)[1],second.result(timeout=10)[1]]
    assert len({v['pid'] for v in values})==2
    assert all(v['initialization']=='on-demand' for v in values)
    api.delete_function(FunctionName=name)
    assert directories(database)==[]


def test_provisioned_delete_drains_busy_calls_before_cleanup(native,name,tmp_path):
    _,api,database=native
    release=tmp_path/'release'
    version=native_create(api,name,SOURCE,Publish=True,Environment={'Variables':{'RELEASE':str(release)}})['Version']
    api.put_provisioned_concurrency_config(FunctionName=name,Qualifier=version,ProvisionedConcurrentExecutions=1)
    ready(api,name,version)
    with concurrent.futures.ThreadPoolExecutor() as pool:
        running=pool.submit(invoke,api,name,{'hold':True},Qualifier=version)
        until(lambda:api.get_provisioned_concurrency_config(FunctionName=name,Qualifier=version)['AvailableProvisionedConcurrentExecutions']==0)
        api.delete_provisioned_concurrency_config(FunctionName=name,Qualifier=version)
        time.sleep(.3)
        assert not running.done()
        release.touch()
        response,value=running.result(timeout=10)
    assert 'FunctionError' not in response and value['initialization']=='provisioned-concurrency'
    until(lambda:directories(database)==[])
    gone(value['pid'])
    api.delete_function(FunctionName=name)


def test_provisioned_failed_control_and_status_writes_preserve_or_retry_state(native,name,tmp_path):
    _,api,database=native
    allowed=tmp_path/'allow'
    version=native_create(api,name,'import os\nif not os.path.exists(os.environ["ALLOW"]): raise ValueError("init failed")\n'+SOURCE,Publish=True,Environment={'Variables':{'ALLOW':str(allowed)}})['Version']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_pc_status BEFORE UPDATE ON lambda_provisioned_concurrency WHEN json_extract(NEW.document,'$.Status')='FAILED' BEGIN SELECT RAISE(FAIL,'injected status failure'); END")
    api.put_provisioned_concurrency_config(FunctionName=name,Qualifier=version,ProvisionedConcurrentExecutions=1)
    until(lambda:api.get_provisioned_concurrency_config(FunctionName=name,Qualifier=version)['Status']=='FAILED')
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_pc_status')
    allowed.touch()
    api.put_provisioned_concurrency_config(FunctionName=name,Qualifier=version,ProvisionedConcurrentExecutions=1)
    before=ready(api,name,version)
    original=invoke(api,name,Qualifier=version)[1]
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_pc_put BEFORE INSERT ON lambda_provisioned_concurrency BEGIN SELECT RAISE(FAIL,'injected config failure'); END")
    with pytest.raises(ClientError):api.put_provisioned_concurrency_config(FunctionName=name,Qualifier=version,ProvisionedConcurrentExecutions=2)
    assert ready(api,name,version)['LastModified']==before['LastModified']
    assert invoke(api,name,Qualifier=version)[1]['pid']==original['pid']
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_pc_put')
    api.delete_function(FunctionName=name)


def test_provisioned_weighted_alias_validation_does_not_change_existing_allocation(native,name):
    _,api,_=native
    first=native_create(api,name,SOURCE,Publish=True)['Version']
    api.update_function_configuration(FunctionName=name,Description='second')
    second=api.publish_version(FunctionName=name)['Version']
    api.create_alias(FunctionName=name,Name='weighted',FunctionVersion=first,RoutingConfig={'AdditionalVersionWeights':{second:.5}})
    with pytest.raises(ClientError,match='InvalidParameterValueException'):
        api.put_provisioned_concurrency_config(FunctionName=name,Qualifier='weighted',ProvisionedConcurrentExecutions=1)
    api.update_alias(FunctionName=name,Name='weighted',RoutingConfig={'AdditionalVersionWeights':{}})
    api.put_provisioned_concurrency_config(FunctionName=name,Qualifier='weighted',ProvisionedConcurrentExecutions=1)
    ready(api,name,'weighted')
    before=api.get_alias(FunctionName=name,Name='weighted')
    with pytest.raises(ClientError,match='InvalidParameterValueException'):
        api.update_alias(FunctionName=name,Name='weighted',RoutingConfig={'AdditionalVersionWeights':{second:.5}},Description='must not persist')
    assert api.get_alias(FunctionName=name,Name='weighted')['RevisionId']==before['RevisionId']
    api.delete_function(FunctionName=name)


def test_reserved_and_provisioned_capacity_limits_are_account_and_region_scoped(native,name):
    import boto3
    _,api,_=native
    clients=[api,boto3.client('lambda',endpoint_url=api.meta.endpoint_url,region_name='us-west-2',aws_access_key_id='test',aws_secret_access_key='test'),boto3.client('lambda',endpoint_url=api.meta.endpoint_url,region_name='us-east-1',aws_access_key_id='123456789012',aws_secret_access_key='test')]
    for index,client in enumerate(clients):
        account='123456789012' if index==2 else '000000000000'
        for function in [name,name+'-extra']:
            client.create_function(FunctionName=function,Runtime='python3.12',Handler='app.handler',Role=f'arn:aws:iam::{account}:role/test',Code={'ZipFile':deployment(SOURCE)})
        client.put_function_concurrency(FunctionName=name,ReservedConcurrentExecutions=900)
        with pytest.raises(ClientError,match='LimitExceededException'):
            client.put_function_concurrency(FunctionName=name+'-extra',ReservedConcurrentExecutions=1)
        version=client.publish_version(FunctionName=name+'-extra')['Version']
        with pytest.raises(ClientError,match='InvalidParameterValueException'):
            client.put_provisioned_concurrency_config(FunctionName=name+'-extra',Qualifier=version,ProvisionedConcurrentExecutions=1)
    for client in clients:
        for function in [name,name+'-extra']:client.delete_function(FunctionName=function)


def test_reserved_zero_async_discards_without_starting_runtime(native,name):
    from test_lambda_async import sqs_client,destination,event,receive,event_row
    _,api,database=native
    native_create(api,name,SOURCE,Publish=True)
    api.create_alias(FunctionName=name,Name='live',FunctionVersion='1')
    sqs=sqs_client(api.meta.endpoint_url)
    queue=destination(api,sqs,name,qualifier='live')
    api.put_function_concurrency(FunctionName=name,ReservedConcurrentExecutions=0)
    with pytest.raises(ClientError,match='TooManyRequestsException'):
        invoke(api,name,Qualifier='live')
    event(api,name,{'discarded':True},Qualifier='live')
    result=receive(sqs,queue)
    assert result['requestContext']['approximateInvokeCount']==0
    assert result['requestContext']['condition']=='RetriesExhausted'
    assert result['responseContext']['statusCode']==429
    assert result['responseContext']['executedVersion']=='1'
    assert result['responsePayload']['errorType']=='TooManyRequestsException'
    assert result['requestPayload']=={'discarded':True}
    assert directories(database)==[]
    assert event_row(database,lambda row:row is None) is None
    api.delete_function(FunctionName=name)
    sqs.delete_queue(QueueUrl=queue)


def test_async_temporary_throttle_does_not_consume_an_attempt(native,name,tmp_path):
    from test_lambda_async import sqs_client,destination,event,receive,event_row
    _,api,database=native
    release=tmp_path/'release'
    entered=tmp_path/'entered'
    source=SOURCE.replace("while event.get('hold')", "if event.get('hold'): open(os.environ['ENTERED'],'w').close()\n while event.get('hold')")
    native_create(api,name,source,Environment={'Variables':{'RELEASE':str(release),'ENTERED':str(entered)}})
    api.update_function_configuration(FunctionName=name,Timeout=15)
    api.put_function_concurrency(FunctionName=name,ReservedConcurrentExecutions=1)
    sqs=sqs_client(api.meta.endpoint_url)
    queue=destination(api,sqs,name)
    with concurrent.futures.ThreadPoolExecutor() as pool:
        held=pool.submit(invoke,api,name,{'hold':True})
        try:
            until(entered.exists)
            event(api,name,{'queued':True})
            row=event_row(database,lambda row:row is not None and not row['claimed'] and row['available']>time.time()+1)
            assert row['attempts']==0 and row['failures']==0
        finally:
            release.touch()
        assert 'FunctionError' not in held.result(timeout=10)[0]
    with sqlite3.connect(database) as db:
        db.execute('UPDATE lambda_events SET available=?',(time.time()-1,))
    result=receive(sqs,queue)
    assert result['requestContext']['approximateInvokeCount']==1
    assert result['requestContext']['condition']=='Success'
    assert result['responsePayload']['counter']==2
    api.delete_function(FunctionName=name)
    sqs.delete_queue(QueueUrl=queue)


def test_concurrency_error_identity_and_atomic_invalid_requests(native,name):
    import requests
    _,api,_=native
    native_create(api,name,SOURCE,Publish=True)
    api.put_function_concurrency(FunctionName=name,ReservedConcurrentExecutions=1)
    for capacity in [901,2147483647]:
        with pytest.raises(ClientError,match='LimitExceededException') as error:
            api.put_function_concurrency(FunctionName=name,ReservedConcurrentExecutions=capacity)
        assert error.value.response['ResponseMetadata']['HTTPStatusCode']==400
        assert 'UnreservedConcurrentExecution' in error.value.response['Error']['Message']
        assert api.get_function_concurrency(FunctionName=name)['ReservedConcurrentExecutions']==1
    for count,kind in [('1','STRING_VALUE'),(True,'TRUE_VALUE'),(False,'FALSE_VALUE')]:
        response=requests.put(api.meta.endpoint_url+'/2019-09-30/functions/'+name+'/provisioned-concurrency?Qualifier=1',json={'ProvisionedConcurrentExecutions':count},timeout=5)
        assert response.status_code==400,response.text
        assert 'SerializationException' in response.text and kind in response.text
    assert api.list_provisioned_concurrency_configs(FunctionName=name)['ProvisionedConcurrencyConfigs']==[]
    api.delete_function(FunctionName=name)


def test_account_settings_tracks_version_usage_reservations_and_scope(emulator,name):
    import boto3
    from test_lambda_runtime import client
    process,endpoint,_=emulator()
    api=client(endpoint)
    expected_limits={'TotalCodeSize':80530636800,'CodeSizeUnzipped':262144000,'CodeSizeZipped':52428800,'ConcurrentExecutions':1000,'UnreservedConcurrentExecutions':1000}
    def usage(count,size,unreserved=1000):
        result=api.get_account_settings()
        assert result['AccountUsage']=={'TotalCodeSize':size,'FunctionCount':count}
        assert result['AccountLimit']=={**expected_limits,'UnreservedConcurrentExecutions':unreserved}
    usage(0,0)
    original=native_create(api,name,SOURCE,Publish=True)
    size=original['CodeSize']
    usage(1,2*size)
    api.create_alias(FunctionName=name,Name='live',FunctionVersion='1')
    api.update_function_configuration(FunctionName=name,Description='second')
    api.publish_version(FunctionName=name)
    api.put_function_concurrency(FunctionName=name,ReservedConcurrentExecutions=25)
    usage(1,3*size,975)
    second=native_create(api,name+'-other',SOURCE)
    usage(2,3*size+second['CodeSize'],975)
    for region,account in [('us-west-2','000000000000'),('us-east-1','123456789012')]:
        other=boto3.client('lambda',endpoint_url=endpoint,region_name=region,aws_access_key_id=account,aws_secret_access_key='test')
        assert other.get_account_settings()['AccountUsage']=={'TotalCodeSize':0,'FunctionCount':0}
        other.create_function(FunctionName=name,Runtime='python3.12',Handler='app.handler',Role=f'arn:aws:iam::{account}:role/test',Code={'ZipFile':deployment(SOURCE)})
        other.put_function_concurrency(FunctionName=name,ReservedConcurrentExecutions=5)
        assert other.get_account_settings()['AccountLimit']['UnreservedConcurrentExecutions']==995
    usage(2,3*size+second['CodeSize'],975)
    updated=api.update_function_code(FunctionName=name,ZipFile=deployment('def handler(event,context): return 1'))
    assert updated['CodeSize']!=size
    total=2*size+updated['CodeSize']+second['CodeSize']
    usage(2,total,975)
    layer=api.publish_layer_version(LayerName=name,Content={'ZipFile':deployment(SOURCE)})
    layer_size=layer['Content']['CodeSize']
    usage(2,total+layer_size,975)
    next_layer=api.publish_layer_version(LayerName=name,Content={'ZipFile':deployment(SOURCE)})
    total+=layer_size+next_layer['Content']['CodeSize']
    usage(2,total,975)
    process.kill();process.wait(timeout=10);emulator()
    usage(2,total,975)
    api.delete_layer_version(LayerName=name,VersionNumber=layer['Version'])
    total-=layer_size
    usage(2,total,975)
    api.delete_function(FunctionName=name,Qualifier='2')
    total-=size
    usage(2,total,975)
    api.delete_alias(FunctionName=name,Name='live')
    api.delete_function(FunctionName=name,Qualifier='1')
    total-=size
    usage(2,total,975)
    api.delete_function_concurrency(FunctionName=name)
    usage(2,total)
    api.put_function_concurrency(FunctionName=name,ReservedConcurrentExecutions=900)
    api.delete_function(FunctionName=name)
    usage(1,second['CodeSize']+next_layer['Content']['CodeSize'])
    api.delete_function(FunctionName=name+'-other')
    usage(0,next_layer['Content']['CodeSize'])
    api.delete_layer_version(LayerName=name,VersionNumber=next_layer['Version'])
    usage(0,0)


@pytest.mark.parametrize('change',['code','configuration','delete','delete_provisioned'])
def test_function_changes_finish_while_old_invocation_drains(native,name,tmp_path,change):
    _,api,database=native
    entered=tmp_path/'entered'
    release=tmp_path/'release'
    source=SOURCE.replace("while event.get('hold')", "if event.get('hold'): open(os.environ['ENTERED'],'w').close()\n while event.get('hold')")
    native_create(api,name,source,Environment={'Variables':{'ENTERED':str(entered),'RELEASE':str(release)}})
    api.update_function_configuration(FunctionName=name,Timeout=30)
    options={}
    if change=='delete_provisioned':
        version=api.publish_version(FunctionName=name)['Version']
        api.put_provisioned_concurrency_config(FunctionName=name,Qualifier=version,ProvisionedConcurrentExecutions=1)
        ready(api,name,version)
        options={'Qualifier':version}
    def mutate():
        if change=='code':api.update_function_code(FunctionName=name,ZipFile=deployment('def handler(event,context): return "updated"'))
        elif change=='configuration':api.update_function_configuration(FunctionName=name,Description='updated')
        else:api.delete_function(FunctionName=name)
    with concurrent.futures.ThreadPoolExecutor() as pool:
        held=pool.submit(invoke,api,name,{'hold':True},**options)
        try:
            until(entered.exists)
            pool.submit(mutate).result(timeout=1)
            assert not held.done()
            if change=='code':assert invoke(api,name)[1]=='updated'
        finally:
            release.touch()
        response,value=held.result(timeout=10)
    assert 'FunctionError' not in response,value
    gone(value['pid'])
    if change.startswith('delete'):
        until(lambda:directories(database)==[])
    else:
        api.delete_function(FunctionName=name)
        assert directories(database)==[]


def test_disconnected_invocation_is_cleaned_after_function_deletion(native,name,tmp_path):
    import requests
    _,api,database=native
    entered=tmp_path/'entered'
    release=tmp_path/'release'
    source=SOURCE.replace("while event.get('hold')", "if event.get('hold'):\n  with open(os.environ['ENTERED'],'w') as output: output.write(str(os.getpid()))\n while event.get('hold')")
    native_create(api,name,source,Environment={'Variables':{'ENTERED':str(entered),'RELEASE':str(release)}})
    api.update_function_configuration(FunctionName=name,Timeout=30)
    with pytest.raises(requests.exceptions.ReadTimeout):
        requests.post(api.meta.endpoint_url+'/2015-03-31/functions/'+name+'/invocations',json={'hold':True},timeout=(2,.3))
    until(lambda:entered.exists() and entered.stat().st_size>0)
    try:
        with concurrent.futures.ThreadPoolExecutor() as pool:
            pool.submit(api.delete_function,FunctionName=name).result(timeout=1)
    finally:
        release.touch()
    gone(int(entered.read_text()))
    until(lambda:directories(database)==[])


def test_code_storage_limit_rolls_back_publication_and_releases_deleted_layers(native, name):
    _, api, database = native
    code = deployment(SOURCE)
    layer = api.publish_layer_version(LayerName=name, Content={'ZipFile': code})
    limit = api.get_account_settings()['AccountLimit']['TotalCodeSize']
    # Seed the size metadata instead of writing 75 GiB of fixtures.
    with sqlite3.connect(database) as db:
        db.execute("""UPDATE lambda_layers SET document=json_set(document,'$.Content.CodeSize',?)
                      WHERE name=?""", (limit - len(code), name))

    def exceeds(operation, **kwargs):
        with pytest.raises(api.exceptions.CodeStorageExceededException) as error:
            operation(**kwargs)
        assert error.value.response['ResponseMetadata']['HTTPStatusCode'] == 400

    exceeds(native_create, api=api, name=name, source=SOURCE, Publish=True)
    assert api.get_account_settings()['AccountUsage']['FunctionCount'] == 0
    original = native_create(api, name, SOURCE)
    assert api.get_account_settings()['AccountUsage']['TotalCodeSize'] == limit
    exceeds(api.publish_version, FunctionName=name)
    exceeds(api.publish_layer_version, LayerName=name, Content={'ZipFile': code})
    exceeds(api.update_function_code, FunctionName=name, ZipFile=deployment(SOURCE + '# larger archive'))
    smaller = deployment(SOURCE.replace(",'arn':context.invoked_function_arn", ''))
    assert len(smaller) < len(code) < 2 * len(smaller)
    exceeds(api.update_function_code, FunctionName=name, ZipFile=smaller, Publish=True)
    assert api.get_function(FunctionName=name)['Configuration']['RevisionId'] == original['RevisionId']
    assert [v['Version'] for v in api.list_versions_by_function(FunctionName=name)['Versions']] == ['$LATEST']
    assert [v['Version'] for v in api.list_layer_versions(LayerName=name)['LayerVersions']] == [1]
    api.delete_layer_version(LayerName=name, VersionNumber=layer['Version'])
    assert api.publish_version(FunctionName=name)['Version'] == '1'
    assert api.publish_layer_version(LayerName=name, Content={'ZipFile': code})['Version'] == 2
    assert api.get_account_settings()['AccountUsage']['TotalCodeSize'] == 3 * len(code)
