import concurrent.futures
import json
import os
import sqlite3
import time

import pytest
import requests
from botocore.exceptions import ClientError
from test_dynamodb import client, table
from test_sns import client as service


def setup(endpoint,name,view='NEW_AND_OLD_IMAGES',**options):
    ddb=client(endpoint);streams=service(endpoint,'dynamodbstreams')
    description=table(ddb,name,StreamSpecification={'StreamEnabled':True,'StreamViewType':view},**options)
    arn=description['LatestStreamArn']
    shard=streams.describe_stream(StreamArn=arn)['StreamDescription']['Shards'][0]['ShardId']
    return ddb,streams,arn,shard


def iterator(streams,arn,shard,kind='TRIM_HORIZON',**options):
    return streams.get_shard_iterator(StreamArn=arn,ShardId=shard,ShardIteratorType=kind,**options)['ShardIterator']


def records(streams,arn,shard):
    token=iterator(streams,arn,shard);result=[]
    while token:
        page=streams.get_records(ShardIterator=token);result+=page['Records']
        token=page.get('NextShardIterator')
        if not page['Records']:break
    return result


@pytest.mark.parametrize('view',['KEYS_ONLY','NEW_IMAGE','OLD_IMAGE','NEW_AND_OLD_IMAGES'])
def test_dynamodb_stream_images_keys_noops_and_restart(emulator,name,view):
    process,endpoint,_=emulator();ddb,streams,arn,shard=setup(endpoint,name,view,kind='B',sort=True)
    key={'pk':{'B':b'\0\xff'},'sk':{'N':'1.00'}};canonical={'pk':{'B':b'\0\xff'},'sk':{'N':'1'}}
    first={**key,'body':{'M':{'blob':{'B':b'\xfe'},'empty':{'NULL':True}}},'n':{'N':'2'}}
    ddb.put_item(TableName=name,Item=first)
    ddb.put_item(TableName=name,Item=first)
    second=ddb.update_item(TableName=name,Key=key,UpdateExpression='SET n=:n',ExpressionAttributeValues={':n':{'N':'3'}},ReturnValues='ALL_NEW')['Attributes']
    ddb.delete_item(TableName=name,Key=key);ddb.delete_item(TableName=name,Key=key)
    token=iterator(streams,arn,shard);process.kill();process.wait(timeout=10);emulator()
    result=streams.get_records(ShardIterator=token)['Records']
    assert [r['eventName'] for r in result]==['INSERT','MODIFY','REMOVE']
    for r in result:
        assert r['eventID'] and r['eventVersion']=='1.1' and r['eventSource']=='aws:dynamodb' and r['awsRegion']=='us-east-1'
        assert 'userIdentity' not in r
        assert r['dynamodb']['Keys']==canonical and r['dynamodb']['StreamViewType']==view
        assert r['dynamodb']['SizeBytes']>0
    first={**first,**canonical}
    for r,old,new in zip(result,[None,first,second],[first,second,None]):
        assert r['dynamodb'].get('OldImage')==(old if view in ['OLD_IMAGE','NEW_AND_OLD_IMAGES'] else None)
        assert r['dynamodb'].get('NewImage')==(new if view in ['NEW_IMAGE','NEW_AND_OLD_IMAGES'] else None)
    seqs=[r['dynamodb']['SequenceNumber'] for r in result]
    assert seqs==sorted(seqs) and len(set(seqs))==3


def test_dynamodb_stream_disable_reenable_delete_and_recreate_keep_original_records(emulator,name):
    _,endpoint,_=emulator();ddb,streams,arn,shard=setup(endpoint,name)
    ddb.put_item(TableName=name,Item={'pk':{'S':'first'}})
    disabled=ddb.update_table(TableName=name,StreamSpecification={'StreamEnabled':False})['TableDescription']
    assert disabled['LatestStreamArn']==arn and disabled['StreamSpecification']['StreamEnabled'] is False
    ddb.put_item(TableName=name,Item={'pk':{'S':'not-streamed'}})
    response=streams.get_records(ShardIterator=iterator(streams,arn,shard))
    assert len(response['Records'])==1 and 'NextShardIterator' not in response
    assert streams.describe_stream(StreamArn=arn)['StreamDescription']['StreamStatus']=='DISABLED'
    new=ddb.update_table(TableName=name,StreamSpecification={'StreamEnabled':True,'StreamViewType':'KEYS_ONLY'})['TableDescription']['LatestStreamArn']
    assert new!=arn
    new_shard=streams.describe_stream(StreamArn=new)['StreamDescription']['Shards'][0]['ShardId']
    ddb.put_item(TableName=name,Item={'pk':{'S':'second'}})
    ddb.delete_table(TableName=name)
    assert [r['dynamodb']['Keys']['pk']['S'] for r in records(streams,new,new_shard)]==['second']
    recreated=table(ddb,name,StreamSpecification={'StreamEnabled':True,'StreamViewType':'NEW_IMAGE'})['LatestStreamArn']
    assert recreated not in [arn,new]
    ddb.put_item(TableName=name,Item={'pk':{'S':'third'}})
    assert [r['dynamodb']['Keys']['pk']['S'] for r in records(streams,arn,shard)]==['first']
    assert len(streams.list_streams(TableName=name)['Streams'])==3


def test_dynamodb_stream_configuration_and_transaction_failures_are_atomic(emulator,name):
    _,endpoint,database=emulator();ddb,streams,arn,shard=setup(endpoint,name)
    for spec in [{'StreamEnabled':True,'StreamViewType':'bad'},{'StreamEnabled':True},{'StreamEnabled':'true'}]:
        response=requests.post(endpoint,headers={'X-Amz-Target':'DynamoDB_20120810.UpdateTable'},json={'TableName':name,'StreamSpecification':spec,'DeletionProtectionEnabled':True},timeout=5)
        assert response.status_code==400,response.text
        assert not ddb.describe_table(TableName=name)['Table']['DeletionProtectionEnabled']
    with pytest.raises(ClientError):ddb.update_table(TableName=name,StreamSpecification={'StreamEnabled':True,'StreamViewType':'KEYS_ONLY'})
    actions=[{'Put':{'TableName':name,'Item':{'pk':{'S':'rollback'}}}},{'ConditionCheck':{'TableName':name,'Key':{'pk':{'S':'guard'}},'ConditionExpression':'attribute_exists(pk)'}}]
    with pytest.raises(ClientError):ddb.transact_write_items(TransactItems=actions)
    assert records(streams,arn,shard)==[] and ddb.scan(TableName=name)['Items']==[]
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_stream_record BEFORE INSERT ON dynamodb_stream_records BEGIN SELECT RAISE(ABORT,'injected stream failure'); END")
    with pytest.raises(ClientError):ddb.put_item(TableName=name,Item={'pk':{'S':'rollback'}})
    with pytest.raises(ClientError):ddb.update_item(TableName=name,Key={'pk':{'S':'update'}},UpdateExpression='SET n=:n',ExpressionAttributeValues={':n':{'N':'1'}})
    assert ddb.scan(TableName=name)['Items']==[]
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_stream_record')
    ddb.put_item(TableName=name,Item={'pk':{'S':'ok'}})
    assert len(records(streams,arn,shard))==1


def test_dynamodb_stream_batches_transaction_retry_and_conditions_emit_once(emulator,name):
    _,endpoint,_=emulator();ddb,streams,arn,shard=setup(endpoint,name)
    ddb.batch_write_item(RequestItems={name:[{'PutRequest':{'Item':{'pk':{'S':'one'}}}},{'PutRequest':{'Item':{'pk':{'S':'two'}}}}]})
    actions=[{'Update':{'TableName':name,'Key':{'pk':{'S':'one'}},'UpdateExpression':'SET n=:n','ExpressionAttributeValues':{':n':{'N':'1'}}}},{'Delete':{'TableName':name,'Key':{'pk':{'S':'two'}}}}]
    ddb.transact_write_items(TransactItems=actions,ClientRequestToken='stream-once')
    ddb.transact_write_items(TransactItems=actions,ClientRequestToken='stream-once')
    with pytest.raises(ClientError):ddb.put_item(TableName=name,Item={'pk':{'S':'one'}},ConditionExpression='attribute_not_exists(pk)')
    events=records(streams,arn,shard)
    assert [r['eventName'] for r in events]==['INSERT','INSERT','MODIFY','REMOVE']
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(lambda i:ddb.put_item(TableName=name,Item={'pk':{'S':str(i)}}),range(30)))
    events=records(streams,arn,shard)
    assert len(events)==34 and len({r['dynamodb']['SequenceNumber'] for r in events})==34


def test_dynamodb_stream_iterators_limits_pagination_and_isolation(emulator,name):
    _,endpoint,_=emulator();ddb,streams,arn,shard=setup(endpoint,name)
    latest=iterator(streams,arn,shard,'LATEST')
    for i in range(4):ddb.put_item(TableName=name,Item={'pk':{'S':str(i)}})
    first=streams.get_records(ShardIterator=latest,Limit=2)
    assert len(first['Records'])==2
    second=streams.get_records(ShardIterator=first['NextShardIterator'],Limit=2)
    seq=second['Records'][0]['dynamodb']['SequenceNumber']
    assert len(streams.get_records(ShardIterator=iterator(streams,arn,shard,'AT_SEQUENCE_NUMBER',SequenceNumber=seq))['Records'])==2
    assert len(streams.get_records(ShardIterator=iterator(streams,arn,shard,'AFTER_SEQUENCE_NUMBER',SequenceNumber=seq))['Records'])==1
    assert streams.get_records(ShardIterator=iterator(streams,arn,shard,'LATEST'))['Records']==[]
    for region,account in [('us-west-2','test'),('us-east-1','111111111111')]:
        other=service(endpoint,'dynamodbstreams',region=region,account=account)
        assert other.list_streams()['Streams']==[]
        for operation in [lambda:other.describe_stream(StreamArn=arn),lambda:other.get_records(ShardIterator=latest)]:
            with pytest.raises(ClientError):operation()
    for i in range(2):setup(endpoint,name+str(i))
    pages=[];start={}
    while True:
        page=streams.list_streams(Limit=1,**start);pages.append(page)
        if 'LastEvaluatedStreamArn' not in page:break
        start={'ExclusiveStartStreamArn':page['LastEvaluatedStreamArn']}
    assert len(pages)==3 and all(len(p['Streams'])==1 for p in pages)
    assert streams.describe_stream(StreamArn=arn,ExclusiveStartShardId=shard)['StreamDescription']['Shards']==[]


def test_dynamodb_stream_retention_iterator_expiry_and_disabled_stream_expiry(emulator,name):
    _,endpoint,database=emulator();ddb,streams,arn,shard=setup(endpoint,name)
    ddb.put_item(TableName=name,Item={'pk':{'S':'old'}})
    old=records(streams,arn,shard)[0]['dynamodb']['SequenceNumber']
    token=iterator(streams,arn,shard)
    with sqlite3.connect(database) as db:db.execute('UPDATE dynamodb_stream_records SET created=?',[time.time()-86401])
    ddb.put_item(TableName=name,Item={'pk':{'S':'fresh'}})
    with pytest.raises(ClientError,match='TrimmedDataAccessException'):streams.get_records(ShardIterator=token)
    assert [r['dynamodb']['Keys']['pk']['S'] for r in records(streams,arn,shard)]==['fresh']
    with pytest.raises(ClientError,match='TrimmedDataAccessException'):iterator(streams,arn,shard,'AT_SEQUENCE_NUMBER',SequenceNumber=old)
    token=iterator(streams,arn,shard)
    with sqlite3.connect(database) as db:db.execute('UPDATE dynamodb_stream_tokens SET expires=0')
    with pytest.raises(ClientError,match='ExpiredIteratorException'):streams.get_records(ShardIterator=token)
    ddb.update_table(TableName=name,StreamSpecification={'StreamEnabled':False})
    with sqlite3.connect(database) as db:db.execute('UPDATE dynamodb_streams SET closed=?',[time.time()-86401])
    assert streams.list_streams()['Streams']==[]
    with pytest.raises(ClientError):streams.describe_stream(StreamArn=arn)
    assert len(ddb.scan(TableName=name)['Items'])==2


def test_dynamodb_stream_read_pages_respect_one_mib(emulator,name):
    _,endpoint,_=emulator();ddb,streams,arn,shard=setup(endpoint,name)
    for i in range(4):ddb.put_item(TableName=name,Item={'pk':{'S':str(i)},'data':{'B':bytes([i])*300000}})
    response=streams.get_records(ShardIterator=iterator(streams,arn,shard),Limit=1000)
    assert len(response['Records'])==3
    assert sum(r['dynamodb']['SizeBytes'] for r in response['Records'])<=1024*1024
    assert len(streams.get_records(ShardIterator=response['NextShardIterator'])['Records'])==1


def test_dynamodb_streams_work_in_dynamodb_only_build(emulator,name):
    binary=os.environ.get('AWS_MOCK_DYNAMODB_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_DYNAMODB_BINARY')
    _,endpoint,database=emulator(executable=binary);ddb,streams,arn,shard=setup(endpoint,name)
    ddb.put_item(TableName=name,Item={'pk':{'S':'independent'}})
    assert records(streams,arn,shard)[0]['eventName']=='INSERT'
    with sqlite3.connect(database) as db:
        tables={r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        assert not {'s3_buckets','queues','kinesis_streams','lambda_functions'} & tables


def test_dynamodb_stream_semantically_identical_sets_do_not_emit_changes(emulator,name):
    _,endpoint,_=emulator();ddb,streams,arn,shard=setup(endpoint,name)
    first={'pk':{'S':'same'},'nested':{'M':{'sets':{'L':[{'SS':['a','b']},{'NS':['1.0','2.0']}]}}}}
    reordered={'pk':{'S':'same'},'nested':{'M':{'sets':{'L':[{'SS':['b','a']},{'NS':['2','1']}]}}}}
    ddb.put_item(TableName=name,Item=first);ddb.put_item(TableName=name,Item=reordered)
    ddb.update_item(TableName=name,Key={'pk':{'S':'same'}},UpdateExpression='SET nested=:value',ExpressionAttributeValues={':value':first['nested']})
    assert [r['eventName'] for r in records(streams,arn,shard)]==['INSERT']


def test_dynamodb_empty_stream_closes_with_valid_range_and_no_more_iterator(emulator,name):
    _,endpoint,_=emulator();ddb,streams,arn,shard=setup(endpoint,name)
    ddb.update_table(TableName=name,StreamSpecification={'StreamEnabled':False})
    bounds=streams.describe_stream(StreamArn=arn)['StreamDescription']['Shards'][0]['SequenceNumberRange']
    assert int(bounds['StartingSequenceNumber'])<=int(bounds['EndingSequenceNumber'])
    result=streams.get_records(ShardIterator=iterator(streams,arn,shard))
    assert result['Records']==[] and 'NextShardIterator' not in result


def test_dynamodb_stream_future_positions_and_out_of_order_expiry(emulator,name):
    _,endpoint,database=emulator();ddb,streams,arn,shard=setup(endpoint,name)
    ddb.put_item(TableName=name,Item={'pk':{'S':'fresh'}})
    ddb.put_item(TableName=name,Item={'pk':{'S':'expired'}})
    future=iterator(streams,arn,shard,'AT_SEQUENCE_NUMBER',SequenceNumber='9'*40)
    assert streams.get_records(ShardIterator=future)['Records']==[]
    with sqlite3.connect(database) as db:db.execute('UPDATE dynamodb_stream_records SET created=? WHERE seq=(SELECT max(seq) FROM dynamodb_stream_records)',[time.time()-86401])
    assert [r['dynamodb']['Keys']['pk']['S'] for r in records(streams,arn,shard)]==['fresh']
    ddb.update_table(TableName=name,StreamSpecification={'StreamEnabled':False})
    assert int(streams.describe_stream(StreamArn=arn)['StreamDescription']['Shards'][0]['SequenceNumberRange']['EndingSequenceNumber'])==2
    with pytest.raises(ClientError,match='ValidationException'):iterator(streams,arn,shard,'AT_SEQUENCE_NUMBER',SequenceNumber='9'*40)


def test_workflow_item_stream_and_checkpoint_commit_together(emulator,name):
    from test_stepfunctions import client as workflows, machine, start, finished, history
    process,endpoint,database=emulator();ddb,streams,arn,shard=setup(endpoint,name)
    api=workflows(endpoint)
    ddb.update_continuous_backups(TableName=name,PointInTimeRecoverySpecification={'PointInTimeRecoveryEnabled':True})
    state_machine=machine(api,{'Write':{'Type':'Task','Resource':'arn:aws:states:::dynamodb:putItem','Parameters':{'TableName':name,'Item':{'pk':{'S':'once'}}},'End':True}})['stateMachineArn']
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_workflow_checkpoint BEFORE UPDATE ON stepfunctions_executions BEGIN SELECT RAISE(ABORT,'injected workflow checkpoint failure'); END")
    execution=start(api,state_machine)
    log=database.parent/'server.log';deadline=time.monotonic()+5
    while time.monotonic()<deadline and 'injected workflow checkpoint failure' not in log.read_text():time.sleep(.05)
    assert 'injected workflow checkpoint failure' in log.read_text()
    assert ddb.scan(TableName=name)['Items']==[]
    assert records(streams,arn,shard)==[]
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM dynamodb_pitr_items').fetchone()[0]==0
    assert [e['type'] for e in history(api,execution)]==['ExecutionStarted']
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_workflow_checkpoint')
    emulator();finished(api,execution)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM dynamodb_pitr_items WHERE created IS NOT NULL').fetchone()[0]==1
    ddb.restore_table_to_point_in_time(SourceTableName=name,TargetTableName=name+'-restored',UseLatestRestorableTime=True)
    assert ddb.scan(TableName=name+'-restored')['Items']==[{'pk':{'S':'once'}}]
    assert ddb.scan(TableName=name)['Items']==[{'pk':{'S':'once'}}]
    events=records(streams,arn,shard)
    assert len(events)==1 and events[0]['eventName']=='INSERT'
    assert events[0]['dynamodb']['NewImage']=={'pk':{'S':'once'}}
