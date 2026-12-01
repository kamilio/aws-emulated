import json
import os
import sqlite3
import time

import pytest
import requests
from botocore.exceptions import ClientError

from test_lambda_async import event
from test_lambda_concurrency import until
from test_lambda_destinations import SOURCE
from test_lambda_native import native, native_create
from test_lambda_runtime import deployment
from test_sns import client, queue, messages


def pending(database,*tables):
    with sqlite3.connect(database) as db:
        return sum(db.execute('SELECT COUNT(*) FROM '+table).fetchone()[0] for table in tables)


def test_recursion_configuration_lifecycle_scope_and_atomic_validation(native,emulator,name):
    process,api,_=native
    created=native_create(api,name,SOURCE,Publish=True)
    api.create_alias(FunctionName=name,Name='live',FunctionVersion='1')
    assert api.get_function_recursion_config(FunctionName=name)['RecursiveLoop']=='Terminate'
    assert api.put_function_recursion_config(FunctionName=created['FunctionArn'].rsplit(':',1)[0],RecursiveLoop='Allow')['RecursiveLoop']=='Allow'
    assert api.get_function_recursion_config(FunctionName=name+':live')['RecursiveLoop']=='Allow'
    endpoint=api.meta.endpoint_url+'/2024-08-31/functions/'+name+'/recursion-config'
    assert requests.get(endpoint,timeout=5).json()=={'RecursiveLoop':'Allow'}
    for body in [{},{'RecursiveLoop':None},{'RecursiveLoop':True},{'RecursiveLoop':'Sometimes'}]:
        response=requests.put(endpoint,json=body,timeout=5)
        assert response.status_code==400 and 'recursiveLoop' in response.text
        assert api.get_function_recursion_config(FunctionName=name)['RecursiveLoop']=='Allow'
    response=requests.put(endpoint,data=b'{invalid',headers={'Content-Type':'application/json'},timeout=5)
    assert response.status_code==400 and 'InvalidRequestContentException' in response.text
    assert api.get_function_recursion_config(FunctionName=name)['RecursiveLoop']=='Allow'
    for region,account in [('us-west-2','000000000000'),('us-east-1','111122223333')]:
        other=client(api.meta.endpoint_url,'lambda',account=account,region=region)
        other.create_function(FunctionName=name,Runtime='python3.12',Handler='app.handler',Role=f'arn:aws:iam::{account}:role/test',Code={'ZipFile':deployment(SOURCE)})
        assert other.get_function_recursion_config(FunctionName=name)['RecursiveLoop']=='Terminate'
    with pytest.raises(ClientError,match='ResourceNotFoundException'):
        api.get_function_recursion_config(FunctionName='no-such-function')
    api.update_function_configuration(FunctionName=name,Description='updated')
    process.kill();process.wait(timeout=10);emulator(executable=os.environ.get("AWS_MOCK_NATIVE_LAMBDA_BINARY"))
    assert api.get_function_recursion_config(FunctionName=name)['RecursiveLoop']=='Allow'
    api.delete_function(FunctionName=name)
    native_create(api,name,SOURCE)
    assert api.get_function_recursion_config(FunctionName=name)['RecursiveLoop']=='Terminate'


LOOP_SOURCE='''import os
def handler(event,context):
 with open(os.environ['MARKER'],'a') as output: output.write('invoked\\n')
 return {'ran':True}
'''


def test_lambda_destination_loop_stops_at_sixteen_and_allow_applies_to_published_alias(native,name,tmp_path):
    _,api,database=native
    marker=tmp_path/'calls'
    native_create(api,name,LOOP_SOURCE,Publish=True,Environment={'Variables':{'MARKER':str(marker)}})
    alias=api.create_alias(FunctionName=name,Name='live',FunctionVersion='1')['AliasArn']
    api.put_function_event_invoke_config(FunctionName=name,Qualifier='live',MaximumRetryAttempts=0,DestinationConfig={'OnSuccess':{'Destination':alias}})
    event(api,name,{'initial':True},Qualifier='live')
    count=lambda:len(marker.read_text().splitlines()) if marker.exists() else 0
    until(lambda:count()>=16)
    until(lambda:pending(database,'lambda_events')==0)
    assert count()==16
    api.put_function_recursion_config(FunctionName=name,RecursiveLoop='Allow')
    event(api,name,{'allow':True},Qualifier='live')
    try:
        until(lambda:count()>=36)
    finally:
        api.delete_function_event_invoke_config(FunctionName=name,Qualifier='live')
    until(lambda:pending(database,'lambda_events')==0)
    assert count()>=36
    api.put_function_recursion_config(FunctionName=name,RecursiveLoop='Terminate')
    assert api.get_function_recursion_config(FunctionName=name)['RecursiveLoop']=='Terminate'


@pytest.mark.parametrize('kind',['sns','events'])
def test_chain_depth_survives_destination_queue_and_emulator_restart(native,emulator,name,tmp_path,kind):
    process,api,database=native
    marker=tmp_path/'calls'
    native_create(api,name,LOOP_SOURCE,Publish=True,Environment={'Variables':{'MARKER':str(marker)}})
    alias=api.create_alias(FunctionName=name,Name='live',FunctionVersion='1')['AliasArn']
    sqs=client(api.meta.endpoint_url,'sqs')
    url,queue_arn=queue(sqs,name+'-audit')
    if kind=='sns':
        service=client(api.meta.endpoint_url,'sns')
        arn=service.create_topic(Name=name)['TopicArn']
        service.subscribe(TopicArn=arn,Protocol='lambda',Endpoint=alias)
        service.subscribe(TopicArn=arn,Protocol='sqs',Endpoint=queue_arn,Attributes={'RawMessageDelivery':'true'})
        table='sns_deliveries'
    else:
        service=client(api.meta.endpoint_url,'events')
        arn=service.create_event_bus(Name=name)['EventBusArn']
        service.put_rule(Name='loop',EventBusName=name,EventPattern='{"source":["lambda"]}')
        # Input transformation removes the invocation record; depth must remain
        # separate from the event that the function receives.
        assert service.put_targets(Rule='loop',EventBusName=name,Targets=[{'Id':'function','Arn':alias,'Input':'{}'},{'Id':'audit','Arn':queue_arn}])['FailedEntryCount']==0
        table='eventbridge_deliveries'
    api.put_function_event_invoke_config(FunctionName=name,Qualifier='live',MaximumRetryAttempts=0,DestinationConfig={'OnSuccess':{'Destination':arn}})
    with sqlite3.connect(database) as db:
        db.execute('CREATE TRIGGER hold_initial AFTER INSERT ON lambda_events BEGIN UPDATE lambda_events SET available=available+10000 WHERE id=NEW.id; END')
        db.execute(f'CREATE TRIGGER hold_destination AFTER INSERT ON {table} BEGIN UPDATE {table} SET available=available+10000000 WHERE id=NEW.id; END')
    event(api,name,{'initial':True},Qualifier='live')
    with sqlite3.connect(database) as db:
        # Resume an event that has already passed through fifteen invocations.
        db.execute('UPDATE lambda_events SET chain_depth=15,available=0')
        db.execute('DROP TRIGGER hold_initial')
    until(lambda:pending(database,table)==2 and pending(database,'lambda_events')==0)
    with sqlite3.connect(database) as db:assert db.execute(f'SELECT DISTINCT chain_depth FROM {table}').fetchall()==[(16,)]
    assert marker.read_text().splitlines()==['invoked']
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER hold_destination')
        db.execute(f'UPDATE {table} SET available=0')
    emulator(executable=os.environ.get("AWS_MOCK_NATIVE_LAMBDA_BINARY"))
    received=messages(sqs,url,wait=10);assert len(received)==1
    record=json.loads(received[0]['Body'])
    if kind=='events':record=record['detail']
    assert record['requestPayload']=={'initial':True}
    assert set(record)=={'version','timestamp','requestContext','requestPayload','responseContext','responsePayload'}
    until(lambda:pending(database,'lambda_events',table)==0)
    assert marker.read_text().splitlines()==['invoked']
