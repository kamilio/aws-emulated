"""Real local CloudWatch samples from RUM definitions and newly accepted events."""
import json
import os
import time

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
import pytest

from test_rum_events import client, event, put, query, rum_events
from test_oam import error


def destination(api):
    try:
        api.put_rum_metrics_destination(AppMonitorName='events',Destination='CloudWatch')
    except ClientError as exc:
        if exc.response['ResponseMetadata']['HTTPStatusCode']==501:
            pytest.skip('Local CloudWatch feature required')
        raise


def definitions(api, **kwargs):
    return api.batch_create_rum_metric_definitions(AppMonitorName='events',Destination='CloudWatch',**kwargs)


def get(api, **kwargs):
    return api.batch_get_rum_metric_definitions(AppMonitorName='events',Destination='CloudWatch',**kwargs)


def test_metric_definition_lifecycle_paging_partial_errors_and_restart(rum_events,emulator):
    process,api,monitor,_=rum_events
    destination(api)
    assert api.list_rum_metrics_destinations(AppMonitorName='events')['Destinations']==[{'Destination':'CloudWatch'}]
    first={'Name':'Visits','Namespace':'PageVisit','ValueKey':'event_details.visits','UnitLabel':'Count',
           'DimensionKeys':{'metadata.browserName':'Browser'},'EventPattern':json.dumps({'metadata':{'browserName':['Chrome']}})}
    created=definitions(api,MetricDefinitions=[first,{'Name':'Bad','Namespace':'AWS/Bad'}, {'Name':'Count','Namespace':'PageVisit'}])
    assert len(created['Errors'])==1 and created['Errors'][0]['ErrorCode']=='ValidationException'
    assert len(created['MetricDefinitions'])==2
    ids={d['MetricDefinitionId'] for d in created['MetricDefinitions']}
    page=get(api,MaxResults=1)
    assert page['NextToken']
    last=get(api,MaxResults=1,NextToken=page['NextToken'])
    assert 'NextToken' not in last
    assert {d['MetricDefinitionId'] for p in [page,last] for d in p['MetricDefinitions']}==ids
    metric=created['MetricDefinitions'][0]['MetricDefinitionId']
    changed=first|{'Name':'Updated'}
    api.update_rum_metric_definition(AppMonitorName='events',Destination='CloudWatch',MetricDefinitionId=metric,MetricDefinition=changed)
    process.kill();process.wait(timeout=15);emulator(executable=os.environ.get('AWS_MOCK_RUM_BINARY'))
    assert {d['Name'] for d in get(api)['MetricDefinitions']}=={'Updated','Count'}
    deleted=api.batch_delete_rum_metric_definitions(AppMonitorName='events',Destination='CloudWatch',MetricDefinitionIds=[metric,'missing'])
    assert deleted['MetricDefinitionIds']==[metric] and len(deleted['Errors'])==1
    api.delete_rum_metrics_destination(AppMonitorName='events',Destination='CloudWatch')
    assert api.list_rum_metrics_destinations(AppMonitorName='events')['Destinations']==[]
    destination(api)
    assert get(api)['MetricDefinitions']==[]
    error('ValidationException',get,api=api,NextToken='bad')
    error('NotImplemented',api.put_rum_metrics_destination,AppMonitorName='events',Destination='Evidently')


def test_metric_emission_numeric_patterns_dimensions_retry_and_update(rum_events):
    _,api,monitor,_=rum_events
    destination(api)
    cw=boto3.client('cloudwatch',endpoint_url=api.meta.endpoint_url,aws_access_key_id='111111111111',aws_secret_access_key='test',region_name='us-east-1',config=Config(retries={'max_attempts':0}))
    pattern={'event_type':['custom'], 'event_details':{'visits':[{'numeric':['>=',2]}]},'metadata':{'browserName':['Chrome']}}
    custom={'Name':'Visits','Namespace':'PageVisit','ValueKey':'event_details.visits','UnitLabel':'Count',
        'DimensionKeys':{'metadata.browserName':'Browser'},'EventPattern':json.dumps(pattern)}
    extended={'Name':'JsErrorCount','DimensionKeys':{'metadata.browserName':'BrowserName'},'EventPattern':json.dumps({'metadata':{'browserName':['Chrome']}})}
    created=definitions(api,MetricDefinitions=[custom,extended])
    assert created['Errors']==[]
    metric=created['MetricDefinitions'][0]['MetricDefinitionId']
    now=int(time.time())-20
    e=event(now,kind='custom')|{'details':json.dumps({'visits':3})}
    put(api,monitor,[e]);put(api,monitor,[e])
    error('ValidationException',put,api=api,monitor=monitor,events=[event(now,kind='custom')|{'details':json.dumps({'visits':100})},event(now)|{'id':'z'*36}])
    put(api,monitor,[event(now,kind='custom')|{'details':json.dumps({'visits':1})},event(now,kind='com.amazon.rum.js_error_event')])
    def samples(namespace,name,dimension,unit='Count'):
        return cw.get_metric_statistics(Namespace=namespace,MetricName=name,Dimensions=[{'Name':'application_name','Value':'events'},dimension],StartTime=now-60,EndTime=now+60,Period=60,Statistics=['Sum','SampleCount'],Unit=unit)['Datapoints']
    points=samples('RUM/CustomMetrics/PageVisit','Visits',{'Name':'Browser','Value':'Chrome'})
    assert sum(p['Sum'] for p in points)==3 and sum(p['SampleCount'] for p in points)==1
    assert sum(p['Sum'] for p in samples('AWS/RUM','JsErrorCount',{'Name':'BrowserName','Value':'Chrome'}))==1
    # Updating applies to new events, never replays stored events.
    api.update_rum_metric_definition(AppMonitorName='events',Destination='CloudWatch',MetricDefinitionId=metric,MetricDefinition=custom|{'Name':'NewVisits'})
    put(api,monitor,[e]);put(api,monitor,[event(now,kind='custom')|{'details':json.dumps({'visits':5})}])
    assert sum(p['Sum'] for p in samples('RUM/CustomMetrics/PageVisit','NewVisits',{'Name':'Browser','Value':'Chrome'}))==5
    # Unsupported metric values and old data remain queryable telemetry.
    put(api,monitor,[event(now-15*86400,kind='custom')|{'details':json.dumps({'visits':5})},event(now,kind='custom')|{'details':json.dumps({'visits':1e200})}])
    assert len(query(api)['Events'])==6
    assert sum(p['Sum'] for p in samples('RUM/CustomMetrics/PageVisit','NewVisits',{'Name':'Browser','Value':'Chrome'}))==5
    api.delete_rum_metrics_destination(AppMonitorName='events',Destination='CloudWatch')
    put(api,monitor,[event(now,kind='custom')|{'details':json.dumps({'visits':7})}])
    assert sum(p['Sum'] for p in samples('RUM/CustomMetrics/PageVisit','NewVisits',{'Name':'Browser','Value':'Chrome'}))==5


def test_metric_validation_and_scope(rum_events):
    _,api,monitor,_=rum_events
    destination(api)
    bad=[{'Name':'Unsupported'}, {'Name':'X','Namespace':'Custom','UnitLabel':'Weird'},
         {'Name':'X','Namespace':'Custom','EventPattern':'{"x":[{"madeup":1}]}'},
         {'Name':'X','Namespace':'Custom','DimensionKeys':{'metadata.browserName':'Browser'}},
         {'Name':'X','Namespace':'Custom','ValueKey':'event_details.items[0]'}]
    result=definitions(api,MetricDefinitions=bad)
    assert len(result['Errors'])==5 and result['MetricDefinitions']==[]
    definitions(api,MetricDefinitions=[{'Name':'X','Namespace':'Custom'}])
    for extra in [{'account':'222222222222'},{'region':'us-west-2'}]:
        other=client(api.meta.endpoint_url,**extra)
        other.create_app_monitor(Name='events',Domain='example.com')
        assert other.list_rum_metrics_destinations(AppMonitorName='events')['Destinations']==[]
        destination(other)
        assert get(other)['MetricDefinitions']==[]
    api.delete_app_monitor(Name='events');api.create_app_monitor(Name='events',Domain='example.com')
    assert api.list_rum_metrics_destinations(AppMonitorName='events')['Destinations']==[]
    destination(api)
    assert get(api)['MetricDefinitions']==[]


@pytest.mark.parametrize('name,kind,details,expected,unit',[
    ('PerformanceNavigationDuration','performance_navigation_event',{'duration':1200},1200,'Milliseconds'),
    ('PerformanceResourceDuration','performance_resource_event',{'duration':30},30,'Milliseconds'),
    ('NavigationSatisfiedTransaction','performance_navigation_event',{'duration':1999},1,'Count'),
    ('NavigationToleratedTransaction','performance_navigation_event',{'duration':2000},1,'Count'),
    ('NavigationFrustratedTransaction','performance_navigation_event',{'duration':8000},1,'Count'),
    ('WebVitalsCumulativeLayoutShift','cumulative_layout_shift_event',{'value':.25},.25,'None'),
    ('WebVitalsFirstInputDelay','first_input_delay_event',{'value':25},25,'Milliseconds'),
    ('WebVitalsLargestContentfulPaint','largest_contentful_paint_event',{'value':350},350,'Milliseconds'),
    ('HttpErrorCount','http_event',{'response':{'status':500}},1,'Count'),
    ('SessionCount','session_start_event',{},1,'Count'),
])
def test_extended_metric_values(rum_events,name,kind,details,expected,unit):
    _,api,monitor,_=rum_events
    destination(api)
    result=definitions(api,MetricDefinitions=[{'Name':name,'EventPattern':'{}'}])
    assert result['Errors']==[]
    now=int(time.time())-10
    put(api,monitor,[event(now,kind='com.amazon.rum.'+kind)|{'details':json.dumps(details)}])
    cw=boto3.client('cloudwatch',endpoint_url=api.meta.endpoint_url,aws_access_key_id='111111111111',aws_secret_access_key='test',region_name='us-east-1',config=Config(retries={'max_attempts':0}))
    points=cw.get_metric_statistics(Namespace='AWS/RUM',MetricName=name,Dimensions=[{'Name':'application_name','Value':'events'}],StartTime=now-60,EndTime=now+60,Period=60,Statistics=['Sum'],Unit=unit)['Datapoints']
    assert sum(p['Sum'] for p in points)==expected
