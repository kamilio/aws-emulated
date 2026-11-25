import sqlite3
import time

import pytest
from test_lambda_kinesis import SOURCE, setup, write, settled
from test_lambda_runtime import deployment
from test_lambda_sqs import runtime, receive


POISON=SOURCE.replace(' if mode=="fail-once"', ' if mode=="poison" and any(base64.b64decode(r["kinesis"]["data"])==b"poison" for r in records):raise ValueError("poison record")\n if mode=="fail-once"')


def setup_poison(endpoint,name,**env):
    api,kinesis,sqs,arn,audit=setup(endpoint,name,mode='poison',**env)
    api.update_function_code(FunctionName=name,ZipFile=deployment(POISON))
    return api,kinesis,sqs,arn,audit


@pytest.mark.parametrize('poison',[0,1,2,3,4])
def test_lambda_kinesis_bisection_isolates_one_record_without_spending_retries(emulator,name,runtime,poison):
    _,endpoint,database=emulator();api,kinesis,sqs,arn,audit=setup_poison(endpoint,name)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',Enabled=False,BatchSize=5,BisectBatchOnFunctionError=True,MaximumRetryAttempts=0)
    ids=[write(kinesis,name,b'poison' if i==poison else str(i).encode()) for i in range(5)]
    def expected(group):
        result=[group]
        if ids[poison] in group and len(group)>1:
            middle=len(group)//2
            result+=expected(group[:middle])+expected(group[middle:])
        return result
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    for group in expected(ids):
        assert [r['kinesis']['sequenceNumber'] for r in receive(sqs,audit)['records']]==group
    settled(database,mapping['UUID'],ids[-1]);api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_kinesis_bisected_suffix_survives_interrupted_invocation(emulator,name,runtime):
    process,endpoint,database=emulator();api,kinesis,sqs,arn,audit=setup_poison(endpoint,name)
    sleeping=POISON.replace(' mode=os.getenv(', ' if len(records)==2:time.sleep(6)\n mode=os.getenv(')
    api.update_function_code(FunctionName=name,ZipFile=deployment(sleeping))
    api.update_function_configuration(FunctionName=name,Timeout=10)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',Enabled=False,BatchSize=4,BisectBatchOnFunctionError=True,MaximumRetryAttempts=0)
    ids=[write(kinesis,name,value) for value in [b'good',b'poison',b'three',b'four']]
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    assert [r['kinesis']['sequenceNumber'] for r in receive(sqs,audit)['records']]==ids
    assert [r['kinesis']['sequenceNumber'] for r in receive(sqs,audit)['records']]==ids[:2]
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=False)
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        with sqlite3.connect(database) as db:
            row=db.execute('SELECT batch_end,pending FROM lambda_stream_shards WHERE mapping=?',[mapping['UUID']]).fetchone()
        if row==(int(ids[1]),'['+str(int(ids[-1]))+']'):break
        time.sleep(.02)
    else:raise AssertionError(row)
    process.kill();process.wait(timeout=10);emulator()
    api.update_function_code(FunctionName=name,ZipFile=deployment(POISON))
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    expected=[ids[:2],ids[:1],ids[1:2],ids[2:]]
    for group in expected:assert [r['kinesis']['sequenceNumber'] for r in receive(sqs,audit)['records']]==group
    settled(database,mapping['UUID'],ids[-1]);api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_kinesis_bisection_keeps_partial_failure_boundary(emulator,name,runtime):
    _,endpoint,database=emulator();api,kinesis,sqs,arn,audit=setup(endpoint,name,mode='partial')
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',Enabled=False,BatchSize=4,BisectBatchOnFunctionError=True,MaximumRetryAttempts=1,FunctionResponseTypes=['ReportBatchItemFailures'])
    ids=[write(kinesis,name,value) for value in [b'retry',b'two',b'three',b'four']]
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    for _ in range(2):assert [r['kinesis']['sequenceNumber'] for r in receive(sqs,audit)['records']]==ids
    settled(database,mapping['UUID'],ids[-1]);api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_kinesis_expired_split_keeps_saved_suffix_before_later_records(emulator,name,runtime):
    _,endpoint,database=emulator();api,kinesis,sqs,arn,audit=setup_poison(endpoint,name)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',Enabled=False,BatchSize=4,BisectBatchOnFunctionError=True,MaximumRetryAttempts=0)
    ids=[write(kinesis,name,value) for value in [b'poison',b'two',b'three',b'four']]
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    assert [r['kinesis']['sequenceNumber'] for r in receive(sqs,audit)['records']]==ids
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=False,MaximumRecordAgeInSeconds=60,BatchSize=10)
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        with sqlite3.connect(database) as db:
            row=db.execute('SELECT batch_end FROM lambda_stream_shards WHERE mapping=?',[mapping['UUID']]).fetchone()
        if row==(int(ids[1]),):break
        time.sleep(.02)
    else:raise AssertionError(row)
    with sqlite3.connect(database) as db:db.execute('UPDATE kinesis_records SET arrival=? WHERE seq<=?',[time.time()-61,int(ids[1])])
    later=write(kinesis,name,b'later')
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    assert [r['kinesis']['sequenceNumber'] for r in receive(sqs,audit)['records']]==ids[2:]
    assert [r['kinesis']['sequenceNumber'] for r in receive(sqs,audit)['records']]==[later]
    settled(database,mapping['UUID'],later);api.delete_event_source_mapping(UUID=mapping['UUID'])


def test_lambda_kinesis_failed_bisection_commit_retries_original_batch(emulator,name,runtime):
    _,endpoint,database=emulator();api,kinesis,sqs,arn,audit=setup_poison(endpoint,name)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',Enabled=False,BatchSize=2,BisectBatchOnFunctionError=True,MaximumRetryAttempts=0)
    ids=[write(kinesis,name,value) for value in [b'poison',b'healthy']]
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_stream_split BEFORE UPDATE OF pending ON lambda_stream_shards WHEN NEW.pending<>'[]' BEGIN SELECT RAISE(ABORT,'injected split failure'); END")
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    assert [r['kinesis']['sequenceNumber'] for r in receive(sqs,audit)['records']]==ids
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        if 'Database operation failed' in api.get_event_source_mapping(UUID=mapping['UUID'])['LastProcessingResult']:break
        time.sleep(.02)
    else:raise AssertionError('Split failure was not reported')
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=False)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT checkpoint,batch_end,pending,failures FROM lambda_stream_shards WHERE mapping=?',[mapping['UUID']]).fetchone()==(0,int(ids[-1]),'[]',0)
        db.execute('DROP TRIGGER fail_stream_split')
    api.update_event_source_mapping(UUID=mapping['UUID'],Enabled=True)
    for group in [ids,ids[:1],ids[1:]]:assert [r['kinesis']['sequenceNumber'] for r in receive(sqs,audit)['records']]==group
    settled(database,mapping['UUID'],ids[-1]);api.delete_event_source_mapping(UUID=mapping['UUID'])
