import json
import os
import sqlite3
import time

import pytest
import requests
from test_lambda_runtime import client, create, invoke
from test_lambda_sqs import setup, arn, receive, runtime, wait_empty, SOURCE
from test_sns import client as service


def criteria(*patterns):return {'Filters':[{'Pattern':json.dumps(pattern)} for pattern in patterns]}


def test_lambda_sqs_filter_configuration_validation_persistence_and_removal(emulator,name):
    process,endpoint,_=emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_SQS_BINARY"));api,sqs,queue,_=setup(endpoint,name)
    filters=criteria({'body':{'kind':['order']}})
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn(sqs,queue),Enabled=False,FilterCriteria=filters)
    mid=mapping['UUID'];assert mapping['FilterCriteria']==filters
    invalid=[None,[],{'Filters':None},{'Filters':[{}]},criteria(*[{}]*6),{'Filters':[{'Pattern':'{'}]},criteria([]),criteria({'body':{'amount':[{'numeric':['>', 'text']}]}}),{'Filters':[{'Pattern':' '*4097}]}]
    for bad in invalid:
        response=requests.put(endpoint+'/2015-03-31/event-source-mappings/'+mid,json={'FilterCriteria':bad,'BatchSize':5},timeout=5)
        assert response.status_code==400,response.text
        state=api.get_event_source_mapping(UUID=mid);assert state['BatchSize']==10 and state['FilterCriteria']==filters
    api.update_event_source_mapping(UUID=mid,BatchSize=3)
    process.kill();process.wait(timeout=10);emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_SQS_BINARY"))
    assert api.get_event_source_mapping(UUID=mid)['FilterCriteria']==filters
    assert api.list_event_source_mappings()['EventSourceMappings'][0]['FilterCriteria']==filters
    assert 'FilterCriteria' not in api.update_event_source_mapping(UUID=mid,FilterCriteria={})
    api.update_event_source_mapping(UUID=mid,FilterCriteria=filters)
    assert 'FilterCriteria' not in api.update_event_source_mapping(UUID=mid,FilterCriteria={'Filters':[]})


def test_lambda_sqs_filters_json_metadata_arrays_and_delete_unmatched(emulator,name,runtime):
    _,endpoint,_=emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_SQS_BINARY"));api,sqs,queue,audit=setup(endpoint,name)
    filters=criteria({'body':{'kind':['order'],'amount':[{'numeric':['>',10,'<=',20]}],'tags':['priority']},'attributes':{'SenderId':['000000000000']},'awsRegion':['us-east-1']},{'body':{'kind':['urgent']}})
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn(sqs,queue),Enabled=False,FilterCriteria=filters)
    bodies=[json.dumps(v) for v in [{'kind':'order','amount':15,'tags':['ordinary','priority']},{'kind':'order','amount':25,'tags':['priority']},{'kind':'order','amount':15,'tags':['ordinary']},{'kind':'urgent'}]]+['not-json']
    ids=[sqs.send_message(QueueUrl=queue,MessageBody=body)['MessageId'] for body in bodies]
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    events=receive(sqs,audit)['records'];assert [r['messageId'] for r in events]==[ids[0],ids[3]]
    assert [r['body'] for r in events]==[bodies[0],bodies[3]]
    wait_empty(sqs,queue);assert sqs.receive_message(QueueUrl=audit).get('Messages',[])==[]
    api.delete_event_source_mapping(UUID=mapping['UUID'])


@pytest.mark.parametrize('pattern,bodies,expected',[
    ({'body':['plain']},['plain','other','{"kind":"plain"}','"plain"'],[0]),
    ({'body':{'missing':[{'exists':False}]}},['not-json','{}','{"missing":null}'],[1]),
    ({'$or':[{'body':{'missing':[{'exists':False}]}},{'messageAttributes':{'keep':{'stringValue':['yes']}}}]},['not-json','{}','{"missing":1}'],[0,1]),
    ({'body':{'number':[300]}},['{"number":300}','{"number":300.0}','{"number":3.0e2}','{"number":"300"}'],[0]),
])
def test_lambda_sqs_body_format_mismatch_and_or_branches(emulator,name,runtime,pattern,bodies,expected):
    _,endpoint,_=emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_SQS_BINARY"));api,sqs,queue,audit=setup(endpoint,name)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn(sqs,queue),Enabled=False,FilterCriteria=criteria(pattern))
    ids=[sqs.send_message(QueueUrl=queue,MessageBody=body,MessageAttributes={'keep':{'DataType':'String','StringValue':'yes' if i==0 else 'no'}})['MessageId'] for i,body in enumerate(bodies)]
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    events=receive(sqs,audit)['records'];assert [r['messageId'] for r in events]==[ids[i] for i in expected]
    wait_empty(sqs,queue);api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_sqs_unmatched_deletion_rolls_back_with_mapping_checkpoint(emulator,name):
    process,endpoint,database=emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_SQS_BINARY"));api,sqs,queue,audit=setup(endpoint,name)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn(sqs,queue),Enabled=False,FilterCriteria=criteria({'body':['keep']}))
    sqs.send_message(QueueUrl=queue,MessageBody='discard')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_filtered_checkpoint BEFORE UPDATE ON lambda_mappings WHEN NEW.next_poll>0 BEGIN SELECT RAISE(ABORT,'injected filter checkpoint failure'); END")
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    deadline=time.monotonic()+5;log=database.parent/'server.log'
    while time.monotonic()<deadline and 'injected filter checkpoint failure' not in log.read_text():time.sleep(.05)
    assert 'injected filter checkpoint failure' in log.read_text()
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM messages').fetchone()[0]==1
    assert sqs.receive_message(QueueUrl=audit).get('Messages',[])==[]
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER fail_filtered_checkpoint')
        db.execute('UPDATE messages SET available=0')
    emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_SQS_BINARY"));wait_empty(sqs,queue)
    api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_sqs_filter_window_survives_restart_and_updates_change_selection(emulator,name,runtime):
    process,endpoint,database=emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_SQS_BINARY"));api,sqs,queue,audit=setup(endpoint,name)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn(sqs,queue),BatchSize=10,MaximumBatchingWindowInSeconds=3,FilterCriteria=criteria({'body':['keep']}))
    first=sqs.send_message(QueueUrl=queue,MessageBody='keep')['MessageId']
    sqs.send_message(QueueUrl=queue,MessageBody='discard')
    deadline=time.monotonic()+5
    while time.monotonic()<deadline:
        with sqlite3.connect(database) as db:pending=json.loads(db.execute('SELECT pending FROM lambda_mappings WHERE id=?',[mapping['UUID']]).fetchone()[0])
        if pending:break
        time.sleep(.05)
    assert [m['MessageId'] for m in pending]==[first] and all('Body' not in m for m in pending)
    process.kill();process.wait(timeout=10);emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_SQS_BINARY"))
    assert [r['messageId'] for r in receive(sqs,audit)['records']]==[first]
    wait_empty(sqs,queue)
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=False,FilterCriteria=criteria({'body':['next']}),MaximumBatchingWindowInSeconds=0)
    sqs.send_message(QueueUrl=queue,MessageBody='keep');last=sqs.send_message(QueueUrl=queue,MessageBody='next')['MessageId']
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    assert [r['messageId'] for r in receive(sqs,audit)['records']]==[last]
    wait_empty(sqs,queue);api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_sqs_filtered_messages_do_not_return_with_partial_batch_failures(emulator,name,runtime):
    _,endpoint,_=emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_SQS_BINARY"));api,sqs,queue,audit=setup(endpoint,name,mode='partial')
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn(sqs,queue),Enabled=False,FilterCriteria=criteria({'body':['retry','healthy']}),FunctionResponseTypes=['ReportBatchItemFailures'])
    ids=[sqs.send_message(QueueUrl=queue,MessageBody=body)['MessageId'] for body in ['drop','retry','healthy','discard']]
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    assert [r['messageId'] for r in receive(sqs,audit)['records']]==ids[1:3]
    retried=receive(sqs,audit)['records'];assert [r['messageId'] for r in retried]==[ids[1]]
    assert retried[0]['attributes']['ApproximateReceiveCount']=='2'
    wait_empty(sqs,queue);api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_sqs_fifo_filter_deletes_rejected_head_and_delivers_successor(emulator,name,runtime):
    _,endpoint,_=emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_SQS_BINARY"));api,sqs,queue,audit=setup(endpoint,name,fifo=True)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn(sqs,queue),Enabled=False,BatchSize=1,FilterCriteria=criteria({'body':[{'prefix':'keep'}]}))
    ids=[sqs.send_message(QueueUrl=queue,MessageBody=body,MessageGroupId='ordered')['MessageId'] for body in ['drop','keep-first','discard','keep-second']]
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    assert [r['messageId'] for _ in range(2) for r in receive(sqs,audit)['records']]==[ids[1],ids[3]]
    wait_empty(sqs,queue);api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_sqs_filtering_works_without_eventbridge(emulator,name,runtime):
    binary=os.environ.get('AWS_MOCK_LAMBDA_SQS_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_LAMBDA_SQS_BINARY')
    _,endpoint,database=emulator(executable=binary);api,sqs,queue,audit=setup(endpoint,name)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn(sqs,queue),Enabled=False,FilterCriteria=criteria({'body':{'n':[300]}}))
    ids=[sqs.send_message(QueueUrl=queue,MessageBody=body)['MessageId'] for body in ['{"n":300}','{"n":300.0}','{"n":3.0e2}']]
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    assert [r['messageId'] for r in receive(sqs,audit)['records']]==ids[:1]
    wait_empty(sqs,queue)
    with sqlite3.connect(database) as db:
        tables={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert not {'eventbridge_buses','kinesis_streams','dynamodb_tables','s3_buckets'} & tables
    api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_sqs_filtered_payload_bytes_do_not_end_batching_window(emulator,name,runtime):
    _,endpoint,database=emulator(executable=os.environ.get("AWS_MOCK_LAMBDA_SQS_BINARY"));api,sqs,queue,audit=setup(endpoint,name,summary=True)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn(sqs,queue),Enabled=False,BatchSize=10,MaximumBatchingWindowInSeconds=4,FilterCriteria=criteria({'body':[{'prefix':'keep'}]}))
    wanted=sqs.send_message(QueueUrl=queue,MessageBody='keep'+'x'*800000)['MessageId']
    for _ in range(8):sqs.send_message(QueueUrl=queue,MessageBody='drop'+'x'*800000)
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    deadline=time.monotonic()+5
    while time.monotonic()<deadline:
        with sqlite3.connect(database) as db:row=db.execute('SELECT window_started,claimed FROM lambda_mappings WHERE id=?',[mapping['UUID']]).fetchone()
        if row and row[0] and not row[1]:break
        time.sleep(.02)
    assert row and row[0] and not row[1],row
    assert time.time()-row[0]<4
    result=receive(sqs,audit);assert result['ids']==[wanted]
    assert time.time()-row[0]>=4
    wait_empty(sqs,queue);api.delete_event_source_mapping(UUID=mapping['UUID'])
