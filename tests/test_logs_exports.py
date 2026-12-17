import gzip
import json
import sqlite3
import time

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError
from test_logs import client, setup


def s3client(endpoint, **kw):
    return boto3.client('s3', endpoint_url=endpoint, region_name=kw.get('region','us-east-1'),
        aws_access_key_id=kw.get('account','test'), aws_secret_access_key='test',
        config=Config(retries={'max_attempts':0},s3={'addressing_style':'path'}))


def task(api, task_id):
    return api.describe_export_tasks(taskId=task_id)['exportTasks'][0]


def wait(api, task_id, expected='COMPLETED'):
    deadline=time.monotonic()+20
    while time.monotonic()<deadline:
        value=task(api,task_id)
        if value['status']['code']==expected:return value
        assert value['status']['code'] not in ['FAILED','CANCELLED'],value
        time.sleep(.03)
    raise AssertionError(value)


def objects(s3,bucket,prefix=''):
    return [o for page in s3.get_paginator('list_objects_v2').paginate(Bucket=bucket,Prefix=prefix) for o in page.get('Contents',[])]


def contents(s3,bucket):
    result=[]
    for obj in objects(s3,bucket):
        value=s3.get_object(Bucket=bucket,Key=obj['Key'])
        assert value['ContentEncoding']=='gzip'
        result.extend(gzip.decompress(value['Body'].read()).decode().splitlines())
    return result


def create(api,name,bucket,start,end,**kw):
    return api.create_export_task(logGroupName=name,destination=bucket,**{'from':start,'to':end},**kw)['taskId']


def put(api,name,stream,events):
    # Every ingestion request must stay under the ordinary Logs 1 MiB limit.
    for i in range(0,len(events),400):
        api.put_log_events(logGroupName=name,logStreamName=stream,logEvents=events[i:i+400])


def test_export_gzip_boundaries_prefix_and_metadata(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);s3=s3client(endpoint)
    setup(api,name,('app/a','app/b','other'))
    s3.create_bucket(Bucket=name)
    at=int(time.time()*1000)+100
    for stream in ['app/a','app/b','other']:
        put(api,name,stream,[{'timestamp':at+i,'message':f'{stream}:{i} ☃'} for i in range(4)])
    id=create(api,name,name,at+1,at+2,taskName='selection',logStreamNamePrefix='app/',destinationPrefix='exports/日本')
    detail=wait(api,id)
    assert detail['taskName']=='selection'
    assert detail['executionInfo']['completionTime']>=detail['executionInfo']['creationTime']
    assert sorted(line.split(' ',1)[1] for line in contents(s3,name))==['app/a:1 ☃','app/a:2 ☃','app/b:1 ☃','app/b:2 ☃']
    keys=[o['Key'] for o in objects(s3,name)]
    assert len(keys)==2 and all(k.startswith(f'exports/日本/{id}/') and k.endswith('.gz') for k in keys)
    assert api.describe_export_tasks(statusCode='COMPLETED')['exportTasks'][0]['taskId']==id
    assert client(endpoint,account='111111111111').describe_export_tasks()['exportTasks']==[]
    assert client(endpoint,region='eu-west-1').describe_export_tasks()['exportTasks']==[]
    with pytest.raises(ClientError,match='InvalidOperationException'):api.cancel_export_task(taskId=id)


def test_export_durable_batches_same_timestamp_and_high_water(emulator,name):
    process,endpoint,database=emulator();api=client(endpoint);s3=s3client(endpoint)
    setup(api,name);s3.create_bucket(Bucket=name)
    s3.put_bucket_versioning(Bucket=name,VersioningConfiguration={'Status':'Enabled'})
    at=int(time.time()*1000)+100
    events=[{'timestamp':at,'message':f'{i:05d} '+('x'*1900)} for i in range(4000)]
    put(api,name,'app',events)
    id=create(api,name,name,at,at)
    deadline=time.monotonic()+5
    while time.monotonic()<deadline:
        with sqlite3.connect(database) as db:cursor,high=db.execute('SELECT cursor,high_water FROM logs_export_tasks WHERE id=?',(id,)).fetchone()
        if 0<cursor<high:break
        time.sleep(.005)
    assert 0<cursor<high
    put(api,name,'app',[{'timestamp':at,'message':'late-event'}])
    process.kill();process.wait(timeout=10);emulator()
    wait(api,id)
    lines=contents(s3,name)
    assert len(lines)==4000
    assert sorted(line.split(' ',1)[1] for line in lines)==[e['message'] for e in events]
    versions=[v for page in s3.get_paginator('list_object_versions').paginate(Bucket=name) for v in page.get('Versions',[])]
    assert len(versions)==len(objects(s3,name))
    assert all(v['IsLatest'] for v in versions)


def test_cancel_keeps_committed_objects_and_frees_slot(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);s3=s3client(endpoint)
    setup(api,name);s3.create_bucket(Bucket=name)
    at=int(time.time()*1000)+100
    put(api,name,'app',[{'timestamp':at,'message':str(i)} for i in range(4000)])
    id=create(api,name,name,at,at)
    with pytest.raises(ClientError,match='LimitExceededException'):create(api,name,name,at,at)
    deadline=time.monotonic()+5
    while time.monotonic()<deadline and not objects(s3,name):time.sleep(.01)
    api.cancel_export_task(taskId=id)
    wait(api,id,'CANCELLED')
    count=len(contents(s3,name));assert 0<count<4000
    time.sleep(.25)
    assert len(contents(s3,name))==count
    empty=create(api,name,name,at+1,at+2)
    wait(api,empty)
    assert len(contents(s3,name))==count


def test_destination_failure_recovers_and_pagination_validation(emulator,name):
    process,endpoint,database=emulator();api=client(endpoint);s3=s3client(endpoint)
    setup(api,name);s3.create_bucket(Bucket=name)
    at=int(time.time()*1000)+100
    put(api,name,'app',[{'timestamp':at,'message':str(i)} for i in range(4000)])
    id=create(api,name,name,at,at)
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('PRAGMA foreign_keys=ON')
        db.execute('DELETE FROM s3_buckets WHERE name=?',(name,))
    emulator()
    wait(api,id,'FAILED')
    assert 'bucket' in task(api,id)['status']['message'].lower()
    # Ingestion and subsequent exports still work after a destination failure.
    put(api,name,'app',[{'timestamp':at,'message':'after-failure'}])
    s3.create_bucket(Bucket=name)
    ids=[id]
    for i in range(3):
        id=create(api,name,name,at+1,at+2);wait(api,id);ids.append(id)
    pages=list(api.get_paginator('describe_export_tasks').paginate(PaginationConfig={'PageSize':2}))
    assert {v['taskId'] for p in pages for v in p['exportTasks']}==set(ids)
    assert api.describe_export_tasks(taskId='absent')['exportTasks']==[]
    with pytest.raises(ClientError,match='ResourceNotFoundException'):api.cancel_export_task(taskId='absent')
    for overrides in [{'from':at+2,'to':at},{'destination':'missing'},{'limit':0}]:
        with pytest.raises(ClientError):
            if 'limit' in overrides:api.describe_export_tasks(**overrides)
            else:api.create_export_task(**(dict(logGroupName=name,destination=name,**{'from':at,'to':at})|overrides))


def test_default_empty_prefix_and_input_contract(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);s3=s3client(endpoint)
    setup(api,name);s3.create_bucket(Bucket=name)
    at=int(time.time()*1000)+100
    put(api,name,'app',[{'timestamp':at,'message':'prefix'}])
    default=create(api,name,name,at,at);wait(api,default)
    empty=create(api,name,name,at,at,destinationPrefix='');wait(api,empty)
    keys=[o['Key'] for o in objects(s3,name)]
    assert any(k.startswith(f'exportedlogs/{default}/') for k in keys)
    assert any(k.startswith(f'{empty}/') for k in keys)
    assert all(not k.startswith('/') for k in keys)
    first=api.describe_export_tasks(limit=1)
    with pytest.raises(ClientError,match='InvalidParameterException'):
        api.describe_export_tasks(statusCode='COMPLETED',nextToken=first['nextToken'])
    with pytest.raises(ClientError,match='InvalidParameterException'):
        api.describe_export_tasks(statusCode='BOGUS')
    for override in [{'from':-1},{'to':0},{'destinationPrefix':'界'*400},{'logStreamNamePrefix':'*'}, {'taskName':''}]:
        with pytest.raises(ClientError,match='InvalidParameterException'):
            api.create_export_task(**(dict(logGroupName=name,destination=name,**{'from':at,'to':at})|override))
    api.create_log_group(logGroupName=name+'-ia',logGroupClass='INFREQUENT_ACCESS')
    with pytest.raises(ClientError,match='InvalidParameterException'):
        create(api,name+'-ia',name,at,at+1000)


def test_export_object_key_byte_boundary(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);s3=s3client(endpoint)
    setup(api,name);s3.create_bucket(Bucket=name)
    at=int(time.time()*1000)+100
    put(api,name,'app',[{'timestamp':at,'message':'maximum key'}])
    id=create(api,name,name,at,at,destinationPrefix='a'*926);wait(api,id)
    keys=[o['Key'] for o in objects(s3,name)]
    assert len(keys)==1 and len(keys[0].encode())==1024
    with pytest.raises(ClientError,match='InvalidParameterException'):
        create(api,name,name,at,at,destinationPrefix='a'*927)
