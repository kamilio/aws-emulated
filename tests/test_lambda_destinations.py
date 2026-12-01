import json
import os
import re
import sqlite3
import time
from pathlib import Path

import pytest
import requests

from test_lambda_async import event, event_row
from test_lambda_concurrency import until
from test_lambda_native import native, native_create, directories
from test_lambda_runtime import deployment
from test_sns import client, queue, messages

SOURCE='''def handler(event,context):
 if event.get('fail'): raise ValueError(event.get('message','requested failure'))
 return {'event':event,'version':context.function_version,'request_id':context.aws_request_id}
'''


def sink(endpoint,name,kind,account='test',region='us-east-1'):
    sqs=client(endpoint,'sqs',account=account,region=region)
    url,queue_arn=queue(sqs,name+'-result')
    if kind=='sqs':return queue_arn,sqs,url
    if kind=='sns':
        sns=client(endpoint,'sns',account=account,region=region)
        arn=sns.create_topic(Name=name)['TopicArn']
        sns.subscribe(TopicArn=arn,Protocol='sqs',Endpoint=queue_arn,Attributes={'RawMessageDelivery':'true'})
    elif kind=='events':
        api=client(endpoint,'events',account=account,region=region)
        arn=api.create_event_bus(Name=name)['EventBusArn']
        api.put_rule(Name='results',EventBusName=name,EventPattern=json.dumps({'source':['lambda']}))
        assert api.put_targets(Rule='results',EventBusName=name,Targets=[{'Id':'queue','Arn':queue_arn}])['FailedEntryCount']==0
    elif kind=='lambda':
        api=client(endpoint,'lambda',account=account,region=region)
        owner='000000000000' if account=='test' else account
        created=api.create_function(FunctionName=name+'-receiver',Runtime='python3.12',Handler='app.handler',Role=f'arn:aws:iam::{owner}:role/test',Code={'ZipFile':deployment(SOURCE)},Publish=True)
        arn=api.create_alias(FunctionName=name+'-receiver',Name='sink',FunctionVersion=created['Version'])['AliasArn']
        api.put_function_event_invoke_config(FunctionName=name+'-receiver',Qualifier='sink',MaximumRetryAttempts=0,DestinationConfig={'OnSuccess':{'Destination':queue_arn}})
    else:raise AssertionError(kind)
    return arn,sqs,url


@pytest.mark.parametrize('kind',['sns','events','lambda'])
@pytest.mark.parametrize('failure',[False,True])
def test_native_async_destinations_route_success_and_failure_records(native,name,kind,failure):
    _,api,database=native
    native_create(api,name,SOURCE,Publish=True)
    alias=api.create_alias(FunctionName=name,Name='live',FunctionVersion='1')['AliasArn']
    arn,sqs,url=sink(api.meta.endpoint_url,name,kind)
    api.put_function_event_invoke_config(FunctionName=name,Qualifier='live',MaximumRetryAttempts=0,DestinationConfig={side:{'Destination':arn} for side in ['OnSuccess','OnFailure']})
    payload={'probe':'real-native-runtime','fail':failure}
    event(api,name,payload,Qualifier='live')
    received=messages(sqs,url,wait=10);assert len(received)==1
    envelope=json.loads(received[0]['Body'])
    if kind=='events':
        assert envelope['source']=='lambda'
        assert envelope['detail-type']=='Lambda Function Invocation Result - '+('Failure' if failure else 'Success')
        assert envelope['resources']==[alias,arn]
        record=envelope['detail']
    elif kind=='lambda':
        assert envelope['requestContext']['condition']=='Success'
        assert envelope['responsePayload']['event']==envelope['requestPayload']
        assert envelope['responsePayload']['version']=='1'
        record=envelope['requestPayload']
    else:record=envelope
    assert record['requestPayload']==payload
    assert record['requestContext']['functionArn']==alias
    assert record['requestContext']['condition']==('RetriesExhausted' if failure else 'Success')
    assert record['requestContext']['approximateInvokeCount']==1
    assert record['responseContext']['executedVersion']=='1'
    assert re.fullmatch(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z',record['timestamp'])
    if failure:
        assert record['responseContext']['functionError']=='Unhandled'
        assert record['responsePayload']['errorMessage']=='requested failure'
    else:
        assert 'functionError' not in record['responseContext']
        assert record['responsePayload']['event']==payload
        assert record['responsePayload']['request_id']==record['requestContext']['requestId']
    assert event_row(database,lambda row:row is None) is None


@pytest.mark.parametrize('kind',['sqs','sns','events','lambda'])
def test_async_destination_resolves_its_own_account_and_region(native,name,kind):
    _,api,_=native
    native_create(api,name,SOURCE)
    arn,sqs,url=sink(api.meta.endpoint_url,name,kind,account='111122223333',region='us-west-2')
    api.put_function_event_invoke_config(FunctionName=name,MaximumRetryAttempts=0,DestinationConfig={'OnSuccess':{'Destination':arn}})
    event(api,name,{'cross-account':True})
    received=messages(sqs,url,wait=10);assert len(received)==1
    record=json.loads(received[0]['Body'])
    if kind=='events':record=record['detail']
    elif kind=='lambda':record=record['requestPayload']
    assert record['requestPayload']=={'cross-account':True}
    assert ':us-east-1:000000000000:' in record['requestContext']['functionArn']


@pytest.mark.parametrize('kind',['sqs','sns'])
def test_legacy_dead_letter_keeps_original_bytes_attributes_and_published_settings(native,name,tmp_path,kind):
    _,api,_=native
    arn,sqs,url=sink(api.meta.endpoint_url,name,kind,account='111122223333',region='us-west-2')
    marker=tmp_path/'request-id'
    source='''import os
def handler(event,context):
 with open(os.environ['MARKER'],'w') as output: output.write(context.aws_request_id)
 raise ValueError(event['message'])
'''
    native_create(api,name,source,Publish=True,DeadLetterConfig={'TargetArn':arn},Environment={'Variables':{'MARKER':str(marker)}})
    api.put_function_event_invoke_config(FunctionName=name,Qualifier='1',MaximumRetryAttempts=0)
    api.update_function_configuration(FunctionName=name,DeadLetterConfig={})
    assert api.get_function_configuration(FunctionName=name)['DeadLetterConfig']=={}
    assert api.get_function_configuration(FunctionName=name,Qualifier='1')['DeadLetterConfig']=={'TargetArn':arn}
    payload=b'{ "message": "'+('雪'*600).encode()+b'", "probe": 1 }'
    assert api.invoke(FunctionName=name,Qualifier='1',InvocationType='Event',Payload=payload)['StatusCode']==202
    received=messages(sqs,url,wait=10);assert len(received)==1
    message=received[0]
    assert message['Body'].encode()==payload
    attrs=message['MessageAttributes']
    assert attrs['RequestID']=={'DataType':'String','StringValue':marker.read_text()}
    assert attrs['ErrorCode']=={'DataType':'Number','StringValue':'200'}
    assert attrs['ErrorMessage']=={'DataType':'String','StringValue':'雪'*341}
    assert len(attrs['ErrorMessage']['StringValue'].encode())<=1024


def test_failure_destination_takes_precedence_over_dead_letter_and_invalid_updates_are_atomic(native,name):
    _,api,_=native
    dlq,sqs,dlq_url=sink(api.meta.endpoint_url,name+'-dead','sqs')
    target,_,target_url=sink(api.meta.endpoint_url,name+'-result','sns')
    native_create(api,name,SOURCE,DeadLetterConfig={'TargetArn':dlq})
    previous=api.get_function_configuration(FunctionName=name)
    for bad in [target+'.fifo','arn:aws:lambda:us-east-1:000000000000:function:no-such-function',123]:
        # Raw HTTP also checks malformed JSON types that the SDK refuses locally.
        response=requests.put(api.meta.endpoint_url+'/2015-03-31/functions/'+name+'/configuration',json={'DeadLetterConfig':{'TargetArn':bad}},timeout=5)
        assert response.status_code==400,response.text
    assert api.get_function_configuration(FunctionName=name)['RevisionId']==previous['RevisionId']
    api.put_function_event_invoke_config(FunctionName=name,MaximumRetryAttempts=0,DestinationConfig={'OnFailure':{'Destination':target}})
    event(api,name,{'fail':True})
    received=messages(sqs,target_url,wait=10);assert len(received)==1
    assert json.loads(received[0]['Body'])['responsePayload']['errorType']=='ValueError'
    assert messages(sqs,dlq_url,wait=1)==[]
    api.update_function_event_invoke_config(FunctionName=name,DestinationConfig={'OnFailure':{'Destination':''}})
    event(api,name,{'fail':True})
    assert json.loads(messages(sqs,dlq_url,wait=10)[0]['Body'])=={'fail':True}


@pytest.mark.parametrize('kind',['sns','events','lambda'])
def test_destination_transfer_rolls_back_with_parent_acknowledgement(native,name,kind):
    _,api,database=native
    native_create(api,name,SOURCE)
    arn,sqs,url=sink(api.meta.endpoint_url,name,kind)
    api.put_function_event_invoke_config(FunctionName=name,MaximumRetryAttempts=0,DestinationConfig={'OnSuccess':{'Destination':arn}})
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_event_ack BEFORE DELETE ON lambda_events BEGIN SELECT RAISE(FAIL,'injected acknowledgement failure'); END")
    event(api,name,{'atomic':True})
    row=event_row(database,lambda row:row is not None and row['terminal']=='Success' and not row['claimed'])
    request_id=row['id']
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT COUNT(*) FROM lambda_events').fetchone()[0]==1
        if kind!='lambda':assert db.execute('SELECT COUNT(*) FROM '+('sns_deliveries' if kind=='sns' else 'eventbridge_deliveries')).fetchone()[0]==0
        db.execute('DROP TRIGGER reject_event_ack')
        db.execute('UPDATE lambda_events SET available=?',(time.time()-1,))
    received=messages(sqs,url,wait=10);assert len(received)==1
    record=json.loads(received[0]['Body'])
    if kind=='events':record=record['detail']
    elif kind=='lambda':record=record['requestPayload']
    assert record['requestContext']['requestId']==request_id
    assert record['requestContext']['approximateInvokeCount']==1
    assert record['responsePayload']['request_id']==request_id
    assert event_row(database,lambda row:row is None) is None


def test_expired_event_reaches_dead_letter_without_starting_a_runtime(native,emulator,name):
    process,api,database=native
    arn,sqs,url=sink(api.meta.endpoint_url,name,'sqs')
    native_create(api,name,SOURCE,DeadLetterConfig={'TargetArn':arn})
    api.put_function_event_invoke_config(FunctionName=name,MaximumEventAgeInSeconds=60)
    with sqlite3.connect(database) as db:
        db.execute('CREATE TRIGGER delay_event AFTER INSERT ON lambda_events BEGIN UPDATE lambda_events SET available=available+10000 WHERE id=NEW.id; END')
    event(api,name,{'expired':True})
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:db.execute('UPDATE lambda_events SET created=?',(time.time()-120,))
    emulator(executable=os.environ.get("AWS_MOCK_NATIVE_LAMBDA_BINARY"))
    result=messages(sqs,url,wait=10);assert len(result)==1
    assert json.loads(result[0]['Body'])=={'expired':True}
    assert result[0]['MessageAttributes']['ErrorCode']['StringValue']=='200'
    assert 'expired' in result[0]['MessageAttributes']['ErrorMessage']['StringValue']
    assert directories(database)==[]


@pytest.mark.parametrize('dead_letter',[False,True])
def test_pending_destination_survives_removing_its_service_module(native,emulator,name,tmp_path,dead_letter):
    stripped=os.environ.get('AWS_MOCK_NATIVE_LAMBDA_ONLY_BINARY')
    if not stripped:pytest.skip('Set AWS_MOCK_NATIVE_LAMBDA_ONLY_BINARY for module removal')
    process,api,database=native
    target,sqs,url=sink(api.meta.endpoint_url,name,'sns')
    marker=tmp_path/'calls'
    source='''import os
def handler(event,context):
 with open(os.environ['MARKER'],'a') as output: output.write(context.aws_request_id+'\\n')
 if event.get('fail'): raise ValueError('failed')
 return 'once'
'''
    native_create(api,name,source,Environment={'Variables':{'MARKER':str(marker)}},**({'DeadLetterConfig':{'TargetArn':target}} if dead_letter else {}))
    api.put_function_event_invoke_config(FunctionName=name,MaximumRetryAttempts=0,**({} if dead_letter else {'DestinationConfig':{'OnSuccess':{'Destination':target}}}))
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_event_ack BEFORE DELETE ON lambda_events BEGIN SELECT RAISE(FAIL,'hold completed event'); END")
    event(api,name,{'fail':dead_letter})
    saved=event_row(database,lambda row:row is not None and row['terminal'] is not None and not row['claimed'])
    process.terminate();process.wait(timeout=20)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_event_ack')
        db.execute('UPDATE lambda_events SET available=0')
    reduced,_,_=emulator(executable=stripped)
    held=event_row(database,lambda row:row is not None and not row['claimed'] and row['available']>time.time()+2)
    assert held['terminal']==saved['terminal'] and held['attempts']==1
    assert marker.read_text().splitlines()==[saved['id']]
    assert directories(database)==[]
    reduced.terminate();reduced.wait(timeout=20)
    with sqlite3.connect(database) as db:db.execute('UPDATE lambda_events SET available=0')
    emulator(executable=os.environ.get('AWS_MOCK_NATIVE_LAMBDA_BINARY'))
    received=messages(sqs,url,wait=10);assert len(received)==1
    message=received[0]
    if dead_letter:
        assert json.loads(message['Body'])=={'fail':True}
        assert message['MessageAttributes']['RequestID']['StringValue']==saved['id']
    else:
        record=json.loads(message['Body'])
        assert record['responsePayload']=='once' and record['requestContext']['requestId']==saved['id']
    assert marker.read_text().splitlines()==[saved['id']]
    assert event_row(database,lambda row:row is None) is None


def test_old_delivery_schemas_migrate_without_losing_accepted_work(native,emulator,name):
    process,api,database=native
    sqs=client(api.meta.endpoint_url,'sqs')
    url,arn=queue(sqs,name+'-all')
    sns=client(api.meta.endpoint_url,'sns')
    topic=sns.create_topic(Name=name)['TopicArn']
    sns.subscribe(TopicArn=topic,Protocol='sqs',Endpoint=arn,Attributes={'RawMessageDelivery':'true'})
    events=client(api.meta.endpoint_url,'events')
    events.put_rule(Name=name,EventPattern='{"source":["legacy"]}')
    assert events.put_targets(Rule=name,Targets=[{'Id':'queue','Arn':arn}])['FailedEntryCount']==0
    native_create(api,name,SOURCE)
    api.put_function_event_invoke_config(FunctionName=name,MaximumRetryAttempts=0,DestinationConfig={'OnSuccess':{'Destination':arn}})
    with sqlite3.connect(database) as db:
        for table in ['lambda_events','sns_deliveries','eventbridge_deliveries']:
            db.execute(f'CREATE TRIGGER hold_{table} AFTER INSERT ON {table} BEGIN UPDATE {table} SET available=available+10000000 WHERE id=NEW.id; END')
    sns.publish(TopicArn=topic,Message='legacy-sns')
    events.put_events(Entries=[{'Source':'legacy','DetailType':'migration','Detail':'{"legacy":"events"}'}])
    event(api,name,{'legacy':'lambda'})
    process.terminate();process.wait(timeout=20)
    with sqlite3.connect(database) as db:
        for table in ['lambda_events','sns_deliveries','eventbridge_deliveries']:
            assert db.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0]==1
            db.execute(f'ALTER TABLE {table} DROP COLUMN chain_depth')
            db.execute(f'DROP TRIGGER hold_{table}')
        db.execute('ALTER TABLE lambda_events DROP COLUMN dead_letter')
        db.execute('DROP TABLE lambda_recursion_configs')
    emulator(executable=os.environ.get('AWS_MOCK_NATIVE_LAMBDA_BINARY'))
    with sqlite3.connect(database) as db:
        for table in ['lambda_events','sns_deliveries','eventbridge_deliveries']:
            assert db.execute(f'SELECT chain_depth FROM {table}').fetchall()==[(0,)]
            db.execute(f'UPDATE {table} SET available=0')
    received=messages(sqs,url,count=3,wait=10)
    assert len(received)==3
    assert sum(message['Body']=='legacy-sns' for message in received)==1
    records=[json.loads(message['Body']) for message in received if message['Body']!='legacy-sns']
    assert any(record.get('detail')=={'legacy':'events'} for record in records)
    assert any(record.get('requestPayload')=={'legacy':'lambda'} for record in records)
    assert api.get_function_recursion_config(FunctionName=name)['RecursiveLoop']=='Terminate'


@pytest.mark.parametrize('kind',['sqs','sns'])
def test_reserved_zero_delivers_original_event_to_dead_letter_without_execution(native,name,kind):
    _,api,database=native
    arn,sqs,url=sink(api.meta.endpoint_url,name,kind)
    native_create(api,name,SOURCE,DeadLetterConfig={'TargetArn':arn})
    api.put_function_concurrency(FunctionName=name,ReservedConcurrentExecutions=0)
    payload=b'{ "must_not_execute": true }'
    assert api.invoke(FunctionName=name,InvocationType='Event',Payload=payload)['StatusCode']==202
    result=messages(sqs,url,wait=10);assert len(result)==1
    assert result[0]['Body'].encode()==payload
    assert result[0]['MessageAttributes']['ErrorCode']=={'DataType':'Number','StringValue':'429'}
    assert result[0]['MessageAttributes']['RequestID']['StringValue']
    assert directories(database)==[]


def test_missing_lambda_destination_qualifier_is_a_configuration_error(native,name):
    _,api,_=native
    native_create(api,name,SOURCE,Publish=True)
    endpoint=api.meta.endpoint_url+'/2019-09-25/functions/'+name+'/event-invoke-config'
    for target in ['no-such-function',name+':missing',name+':123']:
        arn='arn:aws:lambda:us-east-1:000000000000:function:'+target
        response=requests.put(endpoint,json={'DestinationConfig':{'OnSuccess':{'Destination':arn}}},timeout=5)
        assert response.status_code==400,response.text
        assert 'InvalidParameterValueException' in response.text
    assert api.list_function_event_invoke_configs(FunctionName=name)['FunctionEventInvokeConfigs']==[]
