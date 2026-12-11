import concurrent.futures
import json
import os
import sqlite3
import time

import pytest
import requests
from botocore.exceptions import ClientError
from test_dynamodb import client, table
from test_dynamodb_streams import setup, records
from test_sns import client as service
from test_lambda_sqs import runtime


def ttl(ddb,name,enabled=True,attribute='expires'):
    return ddb.update_time_to_live(TableName=name,TimeToLiveSpecification={'Enabled':enabled,'AttributeName':attribute})['TimeToLiveSpecification']


def description(ddb,name):
    return ddb.describe_time_to_live(TableName=name)['TimeToLiveDescription']


def wait_items(database,count):
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        with sqlite3.connect(database) as db:
            rows=db.execute('SELECT item FROM dynamodb_items').fetchall()
        if len(rows)==count:return [json.loads(row[0]) for row in rows]
        time.sleep(.05)
    raise AssertionError(rows)


def test_dynamodb_ttl_configuration_arn_restart_and_table_recreation(emulator,name):
    process,endpoint,database=emulator();ddb=client(endpoint)
    arn=table(ddb,name)['TableArn']
    assert description(ddb,arn)=={'TimeToLiveStatus':'DISABLED'}
    assert ttl(ddb,arn,attribute='ttl.v2"[quoted]')=={'Enabled':True,'AttributeName':'ttl.v2"[quoted]'}
    process.kill();process.wait(timeout=10);emulator()
    assert description(ddb,name)=={'TimeToLiveStatus':'ENABLED','AttributeName':'ttl.v2"[quoted]'}
    assert 'TimeToLiveDescription' not in ddb.describe_table(TableName=name)['Table']
    for enabled,attribute in [(True,'ttl.v2"[quoted]'),(True,'other'),(False,'other')]:
        with pytest.raises(ClientError,match='ValidationException'):ttl(ddb,name,enabled,attribute)
    ttl(ddb,name,False,'ttl.v2"[quoted]')
    assert description(ddb,name)=={'TimeToLiveStatus':'DISABLED'}
    with pytest.raises(ClientError,match='ValidationException'):ttl(ddb,name,False)
    ttl(ddb,name,attribute='replacement')
    ddb.delete_table(TableName=name);table(ddb,name)
    assert description(ddb,name)=={'TimeToLiveStatus':'DISABLED'}
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM dynamodb_ttl').fetchone()[0]==0


def test_dynamodb_ttl_rejects_invalid_settings_and_isolates_accounts_and_regions(emulator,name):
    _,endpoint,_=emulator();ddb=client(endpoint);arn=table(ddb,name)['TableArn']
    for spec in [{},{'Enabled':True},{'Enabled':'true','AttributeName':'ttl'},{'Enabled':True,'AttributeName':''},{'Enabled':True,'AttributeName':'x'*256}]:
        response=requests.post(endpoint,headers={'X-Amz-Target':'DynamoDB_20120810.UpdateTimeToLive'},json={'TableName':name,'TimeToLiveSpecification':spec},timeout=5)
        assert response.status_code==400,response.text
        assert description(ddb,name)=={'TimeToLiveStatus':'DISABLED'}
    ttl(ddb,name,attribute='x'*255)
    for region,account in [('us-west-2','test'),('us-east-1','111111111111')]:
        other=service(endpoint,'dynamodb',region=region,account=account)
        expected='ResourceNotFoundException' if region!='us-east-1' else 'AccessDeniedException'
        with pytest.raises(ClientError,match=expected):description(other,arn)
        with pytest.raises(ClientError,match='ResourceNotFoundException'):ttl(other,name)
        table(other,name)
        assert description(other,name)=={'TimeToLiveStatus':'DISABLED'}
    assert description(ddb,name)['TimeToLiveStatus']=='ENABLED'


@pytest.mark.parametrize('view',['KEYS_ONLY','NEW_IMAGE','OLD_IMAGE','NEW_AND_OLD_IMAGES'])
def test_dynamodb_ttl_typed_eligibility_literal_attribute_and_service_stream_identity(emulator,name,view):
    _,endpoint,database=emulator();ddb,streams,arn,shard=setup(endpoint,name,view)
    attribute='ttl.v2"[quoted]';at=int(time.time())
    values={'past':{'N':str(at-30)},'fraction':{'N':str(at-30)+'.25'},'future':{'N':str(at+3600)},'milliseconds':{'N':str(at*1000)},'string':{'S':str(at-30)},'set':{'NS':[str(at-30)]},'missing':None,'ancient':{'N':'1'},'negative':{'N':'-1'},'old':{'N':str(at-6*366*86400)},'nested':{'M':{'N':{'S':str(at-30)}}}}
    for label,value in values.items():
        item={'pk':{'S':label}}
        if value is not None:item[attribute]=value
        ddb.put_item(TableName=name,Item=item)
    ttl(ddb,name,attribute=attribute)
    kept=wait_items(database,len(values)-2)
    assert {item['pk']['S'] for item in kept}==set(values)-{'past','fraction'}
    events=records(streams,arn,shard)
    removed=[r for r in events if r['eventName']=='REMOVE']
    assert {r['dynamodb']['Keys']['pk']['S'] for r in removed}=={'past','fraction'}
    for r in removed:
        assert r['userIdentity']=={'Type':'Service','PrincipalId':'dynamodb.amazonaws.com'}
        assert 'NewImage' not in r['dynamodb']
        assert ('OldImage' in r['dynamodb'])==(view in ['OLD_IMAGE','NEW_AND_OLD_IMAGES'])
    ddb.delete_item(TableName=name,Key={'pk':{'S':'future'}})
    assert 'userIdentity' not in records(streams,arn,shard)[-1]
    assert len([r for r in records(streams,arn,shard) if r['eventName']=='REMOVE'])==3


def test_dynamodb_ttl_stream_failure_rolls_back_all_deletes_and_recovers(emulator,name):
    _,endpoint,database=emulator();ddb,streams,arn,shard=setup(endpoint,name)
    for label in ['one','two']:
        ddb.put_item(TableName=name,Item={'pk':{'S':label},'expires':{'N':str(int(time.time())-10)}})
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_ttl_stream BEFORE INSERT ON dynamodb_stream_records WHEN (SELECT count(*) FROM dynamodb_stream_records)>=3 BEGIN SELECT RAISE(ABORT,'injected TTL stream failure'); END")
    ttl(ddb,name)
    with pytest.raises(ClientError):ddb.scan(TableName=name)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM dynamodb_items').fetchone()[0]==2
        assert db.execute('SELECT count(*) FROM dynamodb_stream_records').fetchone()[0]==2
        db.execute('DROP TRIGGER fail_ttl_stream')
    assert ddb.scan(TableName=name)['Items']==[]
    assert [r['eventName'] for r in records(streams,arn,shard)]==['INSERT','INSERT','REMOVE','REMOVE']


def test_dynamodb_ttl_disabled_and_refreshed_items_survive_restarts(emulator,name):
    process,endpoint,database=emulator();ddb=client(endpoint);table(ddb,name)
    at=int(time.time());item={'pk':{'S':'updated'},'expires':{'N':str(at+3600)}}
    ddb.put_item(TableName=name,Item=item);ttl(ddb,name)
    # Readers and writers run alongside the sweeper; future timestamps must remain live.
    def refresh(i):
        ddb.update_item(TableName=name,Key={'pk':{'S':'updated'}},UpdateExpression='SET expires=:value',ExpressionAttributeValues={':value':{'N':str(at+3600+i)}})
        assert ddb.get_item(TableName=name,Key={'pk':{'S':'updated'}})['Item']['pk']==item['pk']
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:list(pool.map(refresh,range(32)))
    ttl(ddb,name,False)
    ddb.put_item(TableName=name,Item={'pk':{'S':'disabled'},'expires':{'N':str(at-10)}})
    process.kill();process.wait(timeout=10);emulator()
    assert {i['pk']['S'] for i in ddb.scan(TableName=name)['Items']}=={'updated','disabled'}
    ttl(ddb,name);wait_items(database,1)
    assert ddb.scan(TableName=name)['Items'][0]['pk']=={'S':'updated'}


def test_dynamodb_ttl_worker_drains_multiple_pages_without_api_reads(emulator,name):
    _,endpoint,database=emulator();ddb=client(endpoint);table(ddb,name)
    for start in range(0,1025,25):
        ddb.batch_write_item(RequestItems={name:[{'PutRequest':{'Item':{'pk':{'S':str(i)},'expires':{'N':str(int(time.time())-10)}}}} for i in range(start,min(start+25,1025))]})
    ttl(ddb,name);wait_items(database,0)
    assert ddb.describe_table(TableName=name)['Table']['ItemCount']==0


def test_dynamodb_ttl_dynamodb_only_build_and_module_switching(emulator,name):
    binary=os.environ.get('AWS_MOCK_DYNAMODB_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_DYNAMODB_BINARY')
    process,endpoint,database=emulator(executable=binary);ddb,streams,arn,shard=setup(endpoint,name)
    ttl(ddb,name)
    ddb.put_item(TableName=name,Item={'pk':{'S':'standalone'},'expires':{'N':str(int(time.time())-10)}})
    wait_items(database,0)
    assert records(streams,arn,shard)[-1]['userIdentity']['Type']=='Service'
    process.kill();process.wait(timeout=10);process,_,_=emulator()
    assert description(ddb,name)['TimeToLiveStatus']=='ENABLED'
    ddb.put_item(TableName=name,Item={'pk':{'S':'full'},'expires':{'N':str(int(time.time())-10)}})
    wait_items(database,0)
    process.kill();process.wait(timeout=10);emulator(executable=binary)
    assert len([r for r in records(streams,arn,shard) if r['eventName']=='REMOVE'])==2


def test_dynamodb_ttl_lambda_filters_service_deletes_and_preserves_identity(emulator,name,runtime):
    from test_lambda_dynamodb import setup as lambda_setup
    from test_lambda_sqs import receive
    from test_lambda_kinesis import settled
    from test_lambda_sqs_filters import criteria
    process,endpoint,database=emulator();api,ddb,streams,sqs,arn,shard,audit=lambda_setup(endpoint,name)
    mapping=api.create_event_source_mapping(FunctionName=name,EventSourceArn=arn,StartingPosition='TRIM_HORIZON',FilterCriteria=criteria({'userIdentity':{'type':['Service'],'principalId':['dynamodb.amazonaws.com']}}))
    ttl(ddb,name)
    ddb.put_item(TableName=name,Item={'pk':{'S':'expire'},'expires':{'N':str(int(time.time())-10)}})
    delivered=receive(sqs,audit)['records']
    assert len(delivered)==1 and delivered[0]['eventName']=='REMOVE'
    assert delivered[0]['userIdentity']=={'type':'Service','principalId':'dynamodb.amazonaws.com'}
    settled(database,mapping['UUID'],delivered[0]['dynamodb']['SequenceNumber'])
    ddb.put_item(TableName=name,Item={'pk':{'S':'manual'}})
    ddb.delete_item(TableName=name,Key={'pk':{'S':'manual'}})
    last=records(streams,arn,shard)[-1]['dynamodb']['SequenceNumber']
    settled(database,mapping['UUID'],last)
    assert sqs.receive_message(QueueUrl=audit).get('Messages',[])==[]
    process.kill();process.wait(timeout=10);emulator()
    ddb.put_item(TableName=name,Item={'pk':{'S':'restarted'},'expires':{'N':str(int(time.time())-10)}})
    delivered=receive(sqs,audit)['records']
    assert delivered[0]['dynamodb']['Keys']['pk']['S']=='restarted'
    assert delivered[0]['userIdentity']=={'type':'Service','principalId':'dynamodb.amazonaws.com'}


def test_dynamodb_ttl_embedded_router_sweeps_on_stream_reads_without_other_modules(tmp_path,name):
    import subprocess
    binary=os.environ.get('AWS_MOCK_DYNAMODB_EMBEDDED')
    if not binary:pytest.skip('Set AWS_MOCK_DYNAMODB_EMBEDDED to the DynamoDB-only router harness')
    database=tmp_path/'embedded.sqlite'
    process=subprocess.Popen([binary,str(database)],stdout=subprocess.PIPE,text=True)
    try:
        endpoint=process.stdout.readline().strip()
        assert endpoint.startswith('http://127.0.0.1:'),endpoint
        ddb,streams,arn,shard=setup(endpoint,name)
        ddb.put_item(TableName=name,Item={'pk':{'S':'lazy'},'expires':{'N':str(int(time.time())-10)}})
        ttl(ddb,name)
        with sqlite3.connect(database) as db:
            assert db.execute('SELECT count(*) FROM dynamodb_items').fetchone()[0]==1
            tables={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            assert not {'queues','lambda_functions','s3_buckets','kinesis_streams'} & tables
        events=records(streams,arn,shard)
        assert [r['eventName'] for r in events]==['INSERT','REMOVE']
        assert events[-1]['userIdentity']=={'Type':'Service','PrincipalId':'dynamodb.amazonaws.com'}
        with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM dynamodb_items').fetchone()[0]==0
    finally:
        process.terminate();process.wait(timeout=10)
