import sqlite3
import time

import pytest
import requests
from test_lambda_kinesis import setup, write, settled
from test_lambda_sqs import runtime, receive


def state(database,mapping):
    with sqlite3.connect(database) as db:
        return db.execute('SELECT checkpoint,batch_end,failures FROM lambda_stream_shards WHERE mapping=? ORDER BY shard',[mapping]).fetchone()


def failed(database,mapping,attempts):
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        row=state(database,mapping)
        if row[2]==attempts:return row
        time.sleep(.02)
    raise AssertionError(row)


def test_lambda_kinesis_failure_configuration_rejects_invalid_values_atomically(emulator,name):
    _,endpoint,_=emulator();api,_,_,arn,_=setup(endpoint,name)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',Enabled=False,MaximumRetryAttempts=2,MaximumRecordAgeInSeconds=60)
    mid=mapping['UUID']
    for key,values in [('MaximumRetryAttempts',[-2,10001,1.5,True]),('MaximumRecordAgeInSeconds',[-2,0,59,604801,True]),('BisectBatchOnFunctionError',[0,1,'true'])]:
        for value in values:
            response=requests.put(endpoint+'/2015-03-31/event-source-mappings/'+mid,json={key:value,'BatchSize':4},timeout=5)
            assert response.status_code==400,response.text
            assert api.get_event_source_mapping(UUID=mid)['BatchSize']==100
    changed=api.update_event_source_mapping(UUID=mid,MaximumRetryAttempts=10000,MaximumRecordAgeInSeconds=604800)
    assert changed['MaximumRetryAttempts']==10000 and changed['MaximumRecordAgeInSeconds']==604800
    changed=api.update_event_source_mapping(UUID=mid,MaximumRetryAttempts=-1,MaximumRecordAgeInSeconds=-1)
    assert changed['MaximumRetryAttempts']==changed['MaximumRecordAgeInSeconds']==-1


@pytest.mark.parametrize('retries',[0,1,2])
def test_lambda_kinesis_retry_exhaustion_advances_without_deleting_records(emulator,name,runtime,retries):
    _,endpoint,database=emulator();api,kinesis,sqs,arn,audit=setup(endpoint,name,mode='invalid')
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',Enabled=False,BatchSize=2,MaximumRetryAttempts=retries,FunctionResponseTypes=['ReportBatchItemFailures'])
    ids=[write(kinesis,name,b'bad-one'),write(kinesis,name,b'bad-two')]
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    for attempt in range(retries+1):
        result=receive(sqs,audit)
        assert [r['kinesis']['sequenceNumber'] for r in result['records']]==ids
        assert result['attempts']==[attempt+1]*2
    settled(database,mapping['UUID'],ids[-1])
    assert state(database,mapping['UUID'])==(int(ids[-1]),None,0)
    assert 'MaximumRetryAttempts' in api.get_event_source_mapping(UUID=mapping['UUID'])['LastProcessingResult']
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM kinesis_records').fetchone()[0]==2
    api.update_function_configuration(FunctionName=name,Environment={'Variables':{'AUDIT':audit}})
    last=write(kinesis,name,b'healthy')
    assert [r['kinesis']['sequenceNumber'] for r in receive(sqs,audit)['records']]==[last]
    settled(database,mapping['UUID'],last);api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_kinesis_retry_allowance_survives_restart(emulator,name,runtime):
    process,endpoint,database=emulator();api,kinesis,sqs,arn,audit=setup(endpoint,name,mode='invalid')
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',MaximumRetryAttempts=1,FunctionResponseTypes=['ReportBatchItemFailures'])
    seq=write(kinesis,name,b'only-one-retry');receive(sqs,audit)
    assert failed(database,mapping['UUID'],1)==(0,int(seq),1)
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=False)
    process.kill();process.wait(timeout=10);emulator()
    assert state(database,mapping['UUID'])==(0,int(seq),1)
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    assert [r['kinesis']['sequenceNumber'] for r in receive(sqs,audit)['records']]==[seq]
    settled(database,mapping['UUID'],seq)
    assert 'MaximumRetryAttempts' in api.get_event_source_mapping(UUID=mapping['UUID'])['LastProcessingResult']
    api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_kinesis_age_discards_expired_records_without_invoking(emulator,name,runtime):
    _,endpoint,database=emulator();api,kinesis,sqs,arn,audit=setup(endpoint,name)
    old=[write(kinesis,name,b'expired') for _ in range(3)]
    with sqlite3.connect(database) as db:
        db.execute('UPDATE kinesis_records SET arrival=?',[time.time()-61])
    fresh=write(kinesis,name,b'fresh')
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',BatchSize=2,MaximumRecordAgeInSeconds=60)
    assert [r['kinesis']['sequenceNumber'] for r in receive(sqs,audit)['records']]==[fresh]
    settled(database,mapping['UUID'],fresh)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM kinesis_records WHERE seq<=?',[int(old[-1])]).fetchone()[0]==3
    api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_kinesis_retrying_records_age_out_before_new_arrivals(emulator,name,runtime):
    process,endpoint,database=emulator();api,kinesis,sqs,arn,audit=setup(endpoint,name,mode='invalid')
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',MaximumRecordAgeInSeconds=60,FunctionResponseTypes=['ReportBatchItemFailures'])
    seq=write(kinesis,name,b'becomes-too-old');receive(sqs,audit);failed(database,mapping['UUID'],1)
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=False)
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:db.execute('UPDATE kinesis_records SET arrival=?',[time.time()-61])
    emulator();api.update_function_configuration(FunctionName=name,Environment={'Variables':{'AUDIT':audit}})
    last=write(kinesis,name,b'new-batch')
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    assert [r['kinesis']['sequenceNumber'] for r in receive(sqs,audit)['records']]==[last]
    settled(database,mapping['UUID'],last);api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_kinesis_missing_target_does_not_spend_retry_allowance(emulator,name,runtime):
    _,endpoint,database=emulator();api,kinesis,sqs,arn,audit=setup(endpoint,name,publish=True)
    api.create_alias(FunctionName=name,Name='live',FunctionVersion='1')
    mapping=api.create_event_source_mapping(FunctionName=name+':live',EventSourceArn=arn,StartingPosition='TRIM_HORIZON',MaximumRetryAttempts=0,MaximumRecordAgeInSeconds=60)
    api.delete_alias(FunctionName=name,Name='live')
    seq=write(kinesis,name,b'wait-for-alias')
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        if 'PROBLEM' in api.get_event_source_mapping(UUID=mapping['UUID'])['LastProcessingResult']:break
        time.sleep(.02)
    else:raise AssertionError('Missing alias was not reported')
    assert state(database,mapping['UUID'])==(0,None,0)
    with sqlite3.connect(database) as db:db.execute('UPDATE kinesis_records SET arrival=?',[time.time()-61])
    settled(database,mapping['UUID'],seq)
    seq=write(kinesis,name,b'new-after-expiry')
    api.create_alias(FunctionName=name,Name='live',FunctionVersion='1')
    assert [r['kinesis']['sequenceNumber'] for r in receive(sqs,audit)['records']]==[seq]
    settled(database,mapping['UUID'],seq);api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_kinesis_retry_schema_migrates_existing_checkpoints(emulator,name):
    process,endpoint,database=emulator();api,kinesis,_,arn,_=setup(endpoint,name)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='LATEST',Enabled=False)
    seq=write(kinesis,name,b'pending');process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('ALTER TABLE lambda_stream_shards DROP COLUMN failures')
        db.execute('ALTER TABLE lambda_stream_shards DROP COLUMN pending')
        db.execute('ALTER TABLE lambda_stream_shards DROP COLUMN discard')
    emulator()
    assert state(database,mapping['UUID'])==(0,None,0)
    with sqlite3.connect(database) as db:assert db.execute('SELECT seq FROM kinesis_records').fetchone()[0]==int(seq)
    assert api.get_event_source_mapping(UUID=mapping['UUID'])['State']=='Disabled'


def test_lambda_kinesis_age_checks_each_record_when_arrival_times_are_unordered(emulator,name,runtime):
    _,endpoint,database=emulator();api,kinesis,sqs,arn,audit=setup(endpoint,name)
    first=write(kinesis,name,b'first');expired=write(kinesis,name,b'expired');last=write(kinesis,name,b'last')
    with sqlite3.connect(database) as db:db.execute('UPDATE kinesis_records SET arrival=? WHERE seq=?',[time.time()-61,int(expired)])
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',MaximumRecordAgeInSeconds=60)
    received=[r['kinesis']['sequenceNumber'] for _ in range(2) for r in receive(sqs,audit)['records']]
    assert received==[first,last]
    settled(database,mapping['UUID'],last);api.delete_event_source_mapping(UUID=mapping['UUID'])
