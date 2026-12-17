"""Native S3 imports, validation, counters and crash-safe resumable batches."""
import gzip
import json
import sqlite3
import time

import boto3
import pytest
from botocore.config import Config
from test_dynamodb import client
from test_rds import error


def setup(endpoint):
    s3=boto3.client('s3',endpoint_url=endpoint,aws_access_key_id='test',aws_secret_access_key='test',region_name='us-east-1',config=Config(retries={'max_attempts':0}))
    s3.create_bucket(Bucket='imports')
    return client(endpoint),s3


def parameters(name='records'):
    return dict(TableName=name,KeySchema=[dict(AttributeName='pk',KeyType='HASH')],AttributeDefinitions=[dict(AttributeName='pk',AttributeType='S')],BillingMode='PAY_PER_REQUEST')


def start(ddb,name='records',**kwargs):
    return ddb.import_table(**(dict(S3BucketSource=dict(S3Bucket='imports',S3KeyPrefix='data/'),InputFormat='DYNAMODB_JSON',TableCreationParameters=parameters(name))|kwargs))['ImportTableDescription']


def wait(ddb,job):
    deadline=time.monotonic()+30
    while time.monotonic()<deadline:
        doc=ddb.describe_import(ImportArn=job['ImportArn'])['ImportTableDescription']
        if doc['ImportStatus']!='IN_PROGRESS':return doc
        time.sleep(.03)
    raise AssertionError(doc)


def test_native_json_gzip_import_indexes_idempotency_listing_and_restart(emulator):
    process,endpoint,state=emulator();ddb,s3=setup(endpoint)
    rows=[dict(Item=dict(pk=dict(S=str(i)),group=dict(S='all'),number=dict(N=str(i)),nested=dict(M=dict(enabled=dict(BOOL=True))))) for i in range(700)]
    data=b'\n'.join(json.dumps(v).encode() for v in rows)+b'\n'
    s3.put_object(Bucket='imports',Key='data/items.gz',Body=gzip.compress(data))
    s3.put_object(Bucket='imports',Key='ignored',Body=b'invalid')
    table=parameters();table['AttributeDefinitions'].append(dict(AttributeName='group',AttributeType='S'))
    table['GlobalSecondaryIndexes']=[dict(IndexName='bygroup',KeySchema=[dict(AttributeName='group',KeyType='HASH')],Projection=dict(ProjectionType='ALL'))]
    request=dict(ClientToken='import.with:punctuation',InputCompressionType='GZIP',TableCreationParameters=table)
    job=start(ddb,**request)
    assert start(ddb,**request)['ImportArn']==job['ImportArn']
    error('IdempotentParameterMismatchException',start,ddb=ddb,**(request|dict(InputCompressionType='NONE')))
    done=wait(ddb,job)
    assert done['ImportStatus']=='COMPLETED',done
    assert (done['ProcessedItemCount'],done['ImportedItemCount'],done['ErrorCount'],done['ProcessedSizeBytes'])==(700,700,0,len(data))
    assert ddb.scan(TableName='records',Select='COUNT')['Count']==700
    assert ddb.query(TableName='records',IndexName='bygroup',KeyConditionExpression='#g=:g',ExpressionAttributeNames={'#g':'group'},ExpressionAttributeValues={':g':{'S':'all'}},Select='COUNT')['Count']==700
    assert client(endpoint,account='111122223333').list_imports()['ImportSummaryList']==[]
    error('ImportNotFoundException',client(endpoint,region='eu-west-1').describe_import,ImportArn=job['ImportArn'])
    process.kill();process.wait(timeout=10);emulator()
    assert ddb.describe_import(ImportArn=job['ImportArn'])['ImportTableDescription']==done
    assert start(ddb,**request)['ImportArn']==job['ImportArn']
    ddb.delete_table(TableName='records')
    assert ddb.list_imports(TableArn=done['TableArn'])['ImportSummaryList'][0]['ImportArn']==job['ImportArn']


def test_csv_headers_quotes_multiline_and_invalid_items_continue(emulator):
    _,endpoint,_=emulator();ddb,s3=setup(endpoint)
    s3.put_object(Bucket='imports',Key='data/one',Body=b'pk,body\na,"hello, world"\nb,"two\nlines"\n')
    done=wait(ddb,start(ddb,InputFormat='CSV'))
    assert done['ImportStatus']=='COMPLETED'
    assert ddb.get_item(TableName='records',Key={'pk':{'S':'b'}})['Item']['body']=={'S':'two\nlines'}
    s3.put_object(Bucket='imports',Key='bad/items',Body=b'{"Item":{"pk":{"S":"ok"}}}\n{"Item":{"wrong":{"S":"missing"}}}\nnot-json\n{"Item":{"pk":{"S":"after"}}}\n')
    done=wait(ddb,start(ddb,name='partial',S3BucketSource={'S3Bucket':'imports','S3KeyPrefix':'bad/'}))
    assert (done['ImportStatus'],done['FailureCode'],done['ProcessedItemCount'],done['ImportedItemCount'],done['ErrorCount'])==('FAILED','ItemValidationError',4,2,2)
    assert ddb.scan(TableName='partial',Select='COUNT')['Count']==2
    s3.put_object(Bucket='imports',Key='headerless/file',Body=b'c|first\nd|second\n')
    done=wait(ddb,start(ddb,name='headerless',InputFormat='CSV',InputFormatOptions={'Csv':{'Delimiter':'|','HeaderList':['pk','body']}},S3BucketSource={'S3Bucket':'imports','S3KeyPrefix':'headerless/'}))
    assert done['ImportedItemCount']==2
    first=ddb.list_imports(PageSize=1)
    import re
    assert re.fullmatch(r'([0-9a-f]{16})+',first['NextToken'])
    error('ValidationException',client(endpoint,region='eu-west-1').list_imports,NextToken=first['NextToken'])
    second=ddb.list_imports(PageSize=1,NextToken=first['NextToken'])
    third=ddb.list_imports(PageSize=1,NextToken=second['NextToken'])
    assert len({page['ImportSummaryList'][0]['ImportArn'] for page in [first,second,third]})==3
    assert 'NextToken' not in third


def test_import_checkpoint_rollback_and_restart(emulator):
    process,endpoint,state=emulator();ddb,s3=setup(endpoint)
    data=b'\n'.join(json.dumps({'Item':{'pk':{'S':str(i)}}}).encode() for i in range(1500))
    s3.put_object(Bucket='imports',Key='data/items',Body=data)
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_import BEFORE UPDATE ON dynamodb_imports WHEN json_extract(NEW.description,'$.ProcessedItemCount')>256 BEGIN SELECT RAISE(ABORT,'checkpoint unavailable'); END")
    job=start(ddb)
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        doc=ddb.describe_import(ImportArn=job['ImportArn'])['ImportTableDescription']
        if doc['ProcessedItemCount']==256:break
        time.sleep(.03)
    assert doc['ProcessedItemCount']==256
    assert ddb.describe_table(TableName='records')['Table']['TableStatus']=='CREATING'
    error('ResourceInUseException',ddb.put_item,TableName='records',Item={'pk':{'S':'external'}})
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM dynamodb_items').fetchone()[0]==256
        db.execute('DROP TRIGGER fail_import')
    emulator()
    done=wait(ddb,job)
    assert (done['ProcessedItemCount'],done['ImportedItemCount'],done['ProcessedSizeBytes'])==(1500,1500,len(data))
    assert ddb.scan(TableName='records',Select='COUNT')['Count']==1500
    with sqlite3.connect(state) as db:assert db.execute('SELECT count(*) FROM dynamodb_import_items').fetchone()[0]==0


def test_import_missing_source_and_option_validation(emulator):
    _,endpoint,_=emulator();ddb,_=setup(endpoint)
    error('NotImplemented',start,ddb=ddb,InputFormat='ION')
    error('ValidationException',start,ddb=ddb,InputFormat='CSV',InputFormatOptions={'Csv':{'HeaderList':['pk','pk']}})
    done=wait(ddb,start(ddb))
    assert done['ImportStatus']=='FAILED' and done['ErrorCount']==0
    assert ddb.describe_table(TableName='records')['Table']['TableStatus']=='ACTIVE'


def test_zstd_csv_and_changed_source_are_reported(emulator):
    from compression import zstd
    process,endpoint,state=emulator();ddb,s3=setup(endpoint)
    data=b'pk,body\none,zstd\n'
    s3.put_object(Bucket='imports',Key='zstd/items',Body=zstd.compress(data))
    done=wait(ddb,start(ddb,InputFormat='CSV',InputCompressionType='ZSTD',S3BucketSource={'S3Bucket':'imports','S3KeyPrefix':'zstd/'}))
    assert done['ImportStatus']=='COMPLETED' and done['ProcessedSizeBytes']==len(data)
    s3.put_object(Bucket='imports',Key='data/first',Body=b'\n'.join(json.dumps({'Item':{'pk':{'S':str(i)}}}).encode() for i in range(700)))
    s3.put_object(Bucket='imports',Key='data/second',Body=b'{"Item":{"pk":{"S":"original"}}}')
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_import BEFORE UPDATE ON dynamodb_imports WHEN json_extract(NEW.description,'$.ProcessedItemCount')>256 BEGIN SELECT RAISE(ABORT,'checkpoint unavailable'); END")
    job=start(ddb,name='changing')
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        if ddb.describe_import(ImportArn=job['ImportArn'])['ImportTableDescription']['ProcessedItemCount']==256:break
        time.sleep(.03)
    s3.put_object(Bucket='imports',Key='data/second',Body=b'{"Item":{"pk":{"S":"replacement"}}}')
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(state) as db:db.execute('DROP TRIGGER fail_import')
    emulator()
    done=wait(ddb,job)
    assert done['ImportStatus']=='FAILED' and done['ErrorCount']==0 and done['ImportedItemCount']==700
    assert 'changed' in done['FailureMessage']


def test_missing_bucket_does_not_leave_destination(emulator):
    _,endpoint,_=emulator();ddb,_=setup(endpoint)
    done=wait(ddb,start(ddb,S3BucketSource={'S3Bucket':'missing-source'}))
    assert done['ImportStatus']=='FAILED' and done['FailureCode']=='S3NoSuchBucket' and done['ErrorCount']==0
    error('ResourceNotFoundException',ddb.describe_table,TableName='records')


def test_logs_duplicate_counts_and_large_csv_checkpoint(emulator):
    import requests
    process,endpoint,state=emulator();ddb,s3=setup(endpoint)
    if 'logs' not in requests.get(endpoint+'/health',timeout=5).json()['services']:pytest.skip('Requires Logs feature')
    logs=boto3.client('logs',endpoint_url=endpoint,aws_access_key_id='test',aws_secret_access_key='test',region_name='us-east-1')
    s3.put_object(Bucket='imports',Key='data/items',Body=b'{"Item":{"pk":{"S":"same"}}}\n{"Item":{"pk":{"S":"same"}}}\nnot-json\n')
    done=wait(ddb,start(ddb))
    assert (done['ImportedItemCount'],done['ProcessedItemCount'],done['ErrorCount'])==(1,3,1)
    assert done['CloudWatchLogGroupArn'].endswith(':log-group:/aws-dynamodb/imports:*')
    stream=done['ImportArn'].rsplit('/',1)[1]+'/error'
    events=logs.get_log_events(logGroupName='/aws-dynamodb/imports',logStreamName=stream)['events']
    assert len(events)==1 and json.loads(events[0]['message'])['errorCode']=='ItemValidationError'
    # More than one staging batch, including embedded newlines across checkpoints.
    data='pk,body\n'+''.join(f'{i},"line one\nline two"\n' for i in range(5000))
    s3.put_object(Bucket='imports',Key='csv/items',Body=data.encode())
    with sqlite3.connect(state) as db:db.execute("CREATE TRIGGER fail_import BEFORE UPDATE ON dynamodb_imports WHEN json_extract(NEW.description,'$.ProcessedItemCount')>256 BEGIN SELECT RAISE(ABORT,'checkpoint unavailable'); END")
    job=start(ddb,name='csvdata',InputFormat='CSV',S3BucketSource={'S3Bucket':'imports','S3KeyPrefix':'csv/'})
    deadline=time.monotonic()+10
    while time.monotonic()<deadline:
        if ddb.describe_import(ImportArn=job['ImportArn'])['ImportTableDescription']['ProcessedItemCount']==256:break
        time.sleep(.03)
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM dynamodb_import_items').fetchone()[0]<=256
        assert db.execute('SELECT object_offset FROM dynamodb_imports WHERE arn=?',[job['ImportArn']]).fetchone()[0]>0
        db.execute('DROP TRIGGER fail_import')
    emulator();done=wait(ddb,job)
    assert done['ImportedItemCount']==5000 and done['ProcessedSizeBytes']==len(data.encode())
    assert ddb.get_item(TableName='csvdata',Key={'pk':{'S':'4999'}})['Item']['body']=={'S':'line one\nline two'}
    with sqlite3.connect(state) as db:assert db.execute('SELECT count(*) FROM dynamodb_import_objects').fetchone()[0]==0


def test_error_log_samples_are_bounded(emulator):
    import requests
    _,endpoint,state=emulator();ddb,s3=setup(endpoint)
    if 'logs' not in requests.get(endpoint+'/health',timeout=5).json()['services']:pytest.skip('Requires Logs feature')
    s3.put_object(Bucket='imports',Key='data/invalid',Body=b'not-json\n'*10003)
    done=wait(ddb,start(ddb))
    assert done['ErrorCount']==done['ProcessedItemCount']==10003 and done['ImportedItemCount']==0
    logs=boto3.client('logs',endpoint_url=endpoint,aws_access_key_id='test',aws_secret_access_key='test',region_name='us-east-1')
    stream=done['ImportArn'].rsplit('/',1)[1]+'/error'
    count=0;token=None
    while True:
        page=logs.get_log_events(logGroupName='/aws-dynamodb/imports',logStreamName=stream,startFromHead=True,**({'nextToken':token} if token else {}))
        count+=len(page['events'])
        if page['nextForwardToken']==token:break
        token=page['nextForwardToken']
    assert count==10000


def test_workflow_and_other_writes_cannot_mutate_importing_table(emulator):
    import requests
    from test_stepfunctions import client as states_client, machine, start as execute, finished
    _,endpoint,state=emulator();ddb,s3=setup(endpoint)
    if 'states' not in requests.get(endpoint+'/health',timeout=5).json()['services']:pytest.skip('Requires Step Functions feature')
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER pause_import BEFORE UPDATE ON dynamodb_imports WHEN json_extract(NEW.description,'$.ProcessedItemCount')>0 BEGIN SELECT RAISE(ABORT,'checkpoint unavailable'); END")
    s3.put_object(Bucket='imports',Key='data/items',Body=b'{"Item":{"pk":{"S":"original"}}}')
    job=start(ddb)
    assert ddb.describe_table(TableName='records')['Table']['TableStatus']=='CREATING'
    item={'pk':{'S':'injected'}}
    error('ResourceInUseException',ddb.batch_write_item,RequestItems={'records':[{'PutRequest':{'Item':item}}]})
    error('ResourceInUseException',ddb.transact_write_items,TransactItems=[{'Put':{'TableName':'records','Item':item}}])
    error('ResourceInUseException',ddb.execute_statement,Statement="INSERT INTO records VALUE {'pk':'injected'}")
    states=states_client(endpoint)
    for index,resource in enumerate(['dynamodb:updateItem','dynamodb:putItem','aws-sdk:dynamodb:updateItem']):
        arguments={'TableName':'records'}
        if resource.endswith('updateItem'):
            arguments.update(Key=item,UpdateExpression='SET body=:v',ExpressionAttributeValues={':v':{'S':'injected'}})
        else:arguments['Item']=item
        arn=machine(states,{'Write':{'Type':'Task','Resource':'arn:aws:states:::'+resource,'Parameters':arguments,'End':True}},name='import-writer-'+str(index))['stateMachineArn']
        result=finished(states,execute(states,arn),status='FAILED')
        assert result['error'].endswith('.ResourceInUseException'),result
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM dynamodb_items').fetchone()[0]==0
        db.execute('DROP TRIGGER pause_import')
    assert wait(ddb,job)['ImportedItemCount']==1
    assert ddb.scan(TableName='records')['Items']==[{'pk':{'S':'original'}}]
