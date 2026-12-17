"""SDK ingestion and durable event queries, without external telemetry delivery."""
import json
import os
import time
import uuid

import pytest

from test_oam import error


def client(endpoint, **kwargs):
    from botocore.config import Config
    import boto3
    return boto3.client('rum', endpoint_url=endpoint, aws_access_key_id=kwargs.get('account','111111111111'),
        aws_secret_access_key='test', region_name=kwargs.get('region','us-east-1'),
        config=Config(inject_host_prefix=False,retries={'max_attempts':0},read_timeout=10))


@pytest.fixture
def rum_events(emulator):
    process,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_RUM_BINARY'))
    api=client(endpoint)
    monitor=api.create_app_monitor(Name='events',Domain='example.com')['Id']
    return process,api,monitor,database


def event(timestamp, browser='Chrome', kind='com.amazon.rum.page_view_event'):
    return dict(id=str(uuid.uuid4()), timestamp=timestamp, type=kind,
        details=json.dumps({'pageId':'/home'}), metadata=json.dumps({'browserName':browser,'pageId':'/home'}))


def put(api, monitor, events, **kwargs):
    return api.put_rum_events(Id=monitor,BatchId=str(uuid.uuid4()),
        AppMonitorDetails={'id':monitor,'name':'events','version':'1'},
        UserDetails={'userId':str(uuid.uuid4()),'sessionId':str(uuid.uuid4())},RumEvents=events,**kwargs)


def query(api, **kwargs):
    return api.get_app_monitor_data(Name='events',TimeRange={'After':0},**kwargs)


def test_ingestion_metadata_filters_and_time(rum_events):
    _,api,monitor,_=rum_events
    now=int(time.time())-20
    put(api,monitor,[event(now),event(now+1,'Firefox')],SessionMetadata=json.dumps({'browserName':'Safari','osName':'Linux','deviceType':'desktop','countryCode':'US'}))
    found=[json.loads(v) for v in query(api)['Events']]
    assert len(found)==2
    assert found[0]['metadata']=={'browserName':'Chrome','osName':'Linux','deviceType':'desktop','countryCode':'US','pageId':'/home'}
    assert found[0]['event_details']=={'pageId':'/home'}
    assert found[0]['event_timestamp']==now*1000
    assert found[0]['application_id']==monitor
    for name,value,count in [('Browser','Chrome',1),('OS','Linux',2),('Country','US',2),('Device','desktop',2),('Page','/home',2),('EventType','com.amazon.rum.page_view_event',2),('Invert','Chrome',1),('Browser','Safari',0)]:
        assert len(query(api,Filters=[{'Name':name,'Values':[value]}])['Events'])==count
    assert len(api.get_app_monitor_data(Name='events',TimeRange={'After':now,'Before':now})['Events'])==1
    assert query(api,Filters=[{'Name':'Browser','Values':['Chrome']},{'Name':'OS','Values':['Windows']}])['Events']==[]


def test_snapshot_pagination_restart_and_recreation(rum_events,emulator):
    process,api,monitor,database=rum_events
    now=int(time.time())-10
    originals=[event(now+i) for i in range(3)]
    put(api,monitor,originals)
    first=query(api,MaxResults=1)
    put(api,monitor,[event(now)])
    error('ValidationException',api.get_app_monitor_data,Name='events',TimeRange={'After':1},NextToken=first['NextToken'])
    process.kill();process.wait(timeout=15)
    emulator(executable=os.environ.get('AWS_MOCK_RUM_BINARY'))
    second=query(api,MaxResults=1,NextToken=first['NextToken'])
    third=query(api,MaxResults=1,NextToken=second['NextToken'])
    assert 'NextToken' not in third
    assert [json.loads(v)['event_id'] for page in [first,second,third] for v in page['Events']]==[v['id'] for v in originals]
    assert len(query(api)['Events'])==4
    api.delete_app_monitor(Name='events')
    replacement=api.create_app_monitor(Name='events',Domain='example.com')['Id']
    assert replacement!=monitor and query(api)['Events']==[]
    error('ResourceNotFoundException',put,api=api,monitor=monitor,events=[event(now)])
    error('ValidationException',query,api=api,NextToken=first['NextToken'])


def test_validation_atomicity_duplicates_and_scope(rum_events):
    _,api,monitor,_=rum_events
    now=int(time.time())-10
    good=event(now)
    put(api,monitor,[good]);put(api,monitor,[good])
    assert len(query(api)['Events'])==1
    for bad in [event(now)|{'id':'z'*36}, event(now)|{'metadata':'not-json'},event(now)|{'details':'[]'}]:
        error('ValidationException',put,api=api,monitor=monitor,events=[event(now),bad])
    assert len(query(api)['Events'])==1
    error('ValidationException',query,api=api,NextToken='garbage')
    error('ValidationException',query,api=api,Filters=[{'Name':'Bogus','Values':['x']}])
    error('ValidationException',api.get_app_monitor_data,Name='events',TimeRange={'After':10,'Before':1})
    for extra in [{'account':'222222222222'},{'region':'us-west-2'}]:
        other=client(api.meta.endpoint_url,**extra)
        other.create_app_monitor(Name='events',Domain='example.com')
        assert query(other)['Events']==[]
        error('ResourceNotFoundException',put,api=other,monitor=monitor,events=[event(now)])
