"""CloudTrail control contracts and SDK pagination across persisted local state."""
import time
import uuid

import pytest
import requests
from botocore.exceptions import ClientError

from test_sns import client


def invoke(endpoint, action, payload, account='000000000000', region='us-east-1'):
    return requests.post(endpoint,headers={
        'x-amz-target':'CloudTrail_20131101.'+action,
        'authorization':f'AWS4-HMAC-SHA256 Credential={account}/20261204/{region}/cloudtrail/aws4_request, Signature=local',
    },json=payload,timeout=10)


def test_valueless_tags_merge_remove_and_restart(emulator,name):
    process,endpoint,_=emulator();api=client(endpoint,'cloudtrail')
    arn=api.create_trail(Name=name,S3BucketName='audit-bucket',TagsList=[{'Key':'empty'},{'Key':'existing','Value':'old'}])['TrailARN']
    api.add_tags(ResourceId=arn,TagsList=[{'Key':'existing'},{'Key':'second','Value':'value'}])
    assert api.list_tags(ResourceIdList=[arn])['ResourceTagList'][0]['TagsList']==[{'Key':'empty'},{'Key':'existing'},{'Key':'second','Value':'value'}]
    response=invoke(endpoint,'AddTags',{'ResourceId':arn,'TagsList':[{'Key':'empty','Value':''}]})
    assert response.status_code==200,response.text
    response=invoke(endpoint,'AddTags',{'ResourceId':arn,'TagsList':[{'Key':'second','Value':None}]})
    assert response.status_code==200,response.text
    process.kill();process.wait(timeout=10);emulator()
    assert api.list_tags(ResourceIdList=[arn])['ResourceTagList'][0]['TagsList']==[{'Key':'empty','Value':''},{'Key':'existing'},{'Key':'second'}]
    api.remove_tags(ResourceId=arn,TagsList=[{'Key':'existing','Value':'ignored'},{'Key':'missing'}])
    assert api.list_tags(ResourceIdList=[arn])['ResourceTagList'][0]['TagsList']==[{'Key':'empty','Value':''},{'Key':'second'}]


def test_tag_limits_invalid_parameters_and_failed_changes_are_atomic(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint,'cloudtrail')
    tags=[{'Key':f'k{i:02}','Value':str(i)} for i in range(50)]
    arn=api.create_trail(Name=name,S3BucketName='audit-bucket',TagsList=tags)['TrailARN']
    for supplied,code in [
        ([{'Key':'extra','Value':'v'}],'TagsLimitExceededException'),
        (tags+[{'Key':'extra'}],'TagsLimitExceededException'),
        ([{'Key':'k00'},{'Key':'k00','Value':'duplicate'}],'InvalidTagParameterException'),
        ([{'Key':'aws:reserved'}],'InvalidTagParameterException'),
        ([{'Key':'x'*129}],'InvalidTagParameterException'),
        ([{'Key':'k00','Value':'x'*257}],'InvalidTagParameterException'),
        ([{'Value':'missing key'}],'InvalidTagParameterException'),
    ]:
        response=invoke(endpoint,'AddTags',{'ResourceId':arn,'TagsList':supplied})
        assert response.status_code==400 and response.json()['__type']==code,response.text
        assert api.list_tags(ResourceIdList=[arn])['ResourceTagList'][0]['TagsList']==tags
    api.add_tags(ResourceId=arn,TagsList=[{'Key':'k00','Value':'changed'}])
    assert len(api.list_tags(ResourceIdList=[arn])['ResourceTagList'][0]['TagsList'])==50
    response=invoke(endpoint,'CreateTrail',{'Name':name+'-bad','S3BucketName':'audit-bucket','TagsList':tags+[{'Key':'extra'}]})
    assert response.json()['__type']=='TagsLimitExceededException'
    assert len(api.list_trails()['Trails'])==1


@pytest.mark.parametrize('operation',['AddTags','RemoveTags','ListTags'])
def test_tag_resource_errors_scope_and_cross_region_reads(emulator,name,operation):
    _,endpoint,_=emulator();api=client(endpoint,'cloudtrail')
    arn=api.create_trail(Name=name,S3BucketName='audit-bucket')['TrailARN']
    def call(resource,**scope):
        payload={'ResourceIdList':[resource]} if operation=='ListTags' else {'ResourceId':resource,'TagsList':[{'Key':'key'}]}
        return invoke(endpoint,operation,payload,**scope)
    for resource in [name,'arn:aws:iam::000000000000:role/test','arn:aws:cloudtrail:us-east-1:000000000000:trail/']:
        response=call(resource)
        assert response.status_code==400 and response.json()['__type']=='CloudTrailARNInvalidException',response.text
    for resource,scope in [(arn+'-absent',{}),(arn,{'account':'111122223333'}),(arn,{'region':'cn-north-1'})]:
        response=call(resource,**scope)
        assert response.status_code==400 and response.json()['__type']=='ResourceNotFoundException',response.text
    assert call(arn,region='us-west-2').status_code==200


def test_trail_pages_are_account_wide_scoped_and_survive_restart_and_deletion(emulator,name):
    process,endpoint,_=emulator();api=client(endpoint,'cloudtrail')
    arns=[]
    for i in range(103):
        region='us-east-1' if i<52 else 'us-west-2'
        arns.append(client(endpoint,'cloudtrail',region=region).create_trail(Name=f'{name}-{i:03}',S3BucketName='audit-bucket')['TrailARN'])
    client(endpoint,'cloudtrail',account='111122223333').create_trail(Name=name,S3BucketName='other-account')
    client(endpoint,'cloudtrail',region='cn-north-1').create_trail(Name=name,S3BucketName='other-partition')
    assert len(api.describe_trails()['trailList'])==52
    page=api.list_trails();assert len(page['Trails'])==100
    token=page['NextToken'];first=[v['TrailARN'] for v in page['Trails']]
    for other in [client(endpoint,'cloudtrail',account='111122223333'),client(endpoint,'cloudtrail',region='us-west-2')]:
        with pytest.raises(ClientError,match='InvalidNextTokenException'):other.list_trails(NextToken=token)
    api.delete_trail(Name=first[-1]);process.kill();process.wait(timeout=10);emulator()
    last=api.list_trails(NextToken=token)
    assert 'NextToken' not in last and len(last['Trails'])==3
    assert first+[v['TrailARN'] for v in last['Trails']]==sorted(arns)
    all_trails=[v for p in api.get_paginator('list_trails').paginate() for v in p['Trails']]
    assert len(all_trails)==102
    for token in ['bad', '', 'e30']:
        with pytest.raises(ClientError,match='InvalidNextTokenException'):api.list_trails(NextToken=token)


@pytest.mark.parametrize('payload,code',[
    ({'MaxResults':0},'InvalidMaxResultsException'),
    ({'MaxResults':0.9},'InvalidMaxResultsException'),
    ({'MaxResults':'2'},'SerializationException'),
    ({'MaxResults':True},'SerializationException'),
    ({'LookupAttributes':{}},'SerializationException'),
    ({'LookupAttributes':[1]},'SerializationException'),
    ({'LookupAttributes':[{'AttributeKey':'ReadOnly','AttributeValue':'TRUE'}]},'InvalidLookupAttributesException'),
    ({'LookupAttributes':[{},{}]},'InvalidLookupAttributesException'),
    ({'EventCategory':[]},'SerializationException'),
    ({'EventCategory':'Management'},'InvalidEventCategoryException'),
    ({'StartTime':'today'},'SerializationException'),
    ({'EndTime':1e30},'SerializationException'),
    ({'StartTime':3,'EndTime':2},'InvalidTimeRangeException'),
])
def test_lookup_validation_uses_modeled_errors_without_recording_itself(emulator,payload,code):
    _,endpoint,_=emulator()
    response=invoke(endpoint,'LookupEvents',payload)
    assert response.status_code==400 and response.json()['__type']==code,response.text
    assert client(endpoint,'cloudtrail').lookup_events()['Events']==[]


def test_lookup_null_defaults_page_limits_timestamps_and_reporting_calls(emulator):
    _,endpoint,_=emulator();api=client(endpoint,'cloudtrail')
    assert api.lookup_events()['Events']==[]
    assert api.lookup_events()['Events']==[]
    seconds=int(time.time())-5
    records=[{'eventID':str(uuid.uuid4()),'recipientAccountId':'000000000000','awsRegion':'us-east-1','eventTime':time.strftime('%Y-%m-%dT%H:%M:%S',time.gmtime(seconds))+'.123Z','eventSource':'synthetic.amazonaws.com','eventName':'CreateResource','eventCategory':'Management','readOnly':False} for _ in range(51)]
    response=requests.post(endpoint,headers={'x-amz-target':'AwsEmulatedCloudTrail.RecordEvents'},json={'Events':records},timeout=10)
    assert response.status_code==200,response.text
    nulls={key:None for key in ['MaxResults','StartTime','EndTime','EventCategory','LookupAttributes','NextToken']}
    first=invoke(endpoint,'LookupEvents',nulls).json()
    assert len(first['Events'])==50 and first['NextToken']
    last=invoke(endpoint,'LookupEvents',{'NextToken':first['NextToken']}).json()
    assert len(last['Events'])==1 and 'NextToken' not in last
    assert len(invoke(endpoint,'LookupEvents',{'MaxResults':1000}).json()['Events'])==50
    assert len(invoke(endpoint,'LookupEvents',{'MaxResults':1.9}).json()['Events'])==1
    assert len(invoke(endpoint,'LookupEvents',{'StartTime':seconds+.123,'EndTime':seconds+.123}).json()['Events'])==50
    assert invoke(endpoint,'LookupEvents',{'StartTime':seconds+.124}).json()['Events']==[]
    assert invoke(endpoint,'LookupEvents',{'EndTime':seconds+.122}).json()['Events']==[]
    assert api.lookup_events(LookupAttributes=[{'AttributeKey':'EventName','AttributeValue':'LookupEvents'}])['Events']==[]


@pytest.mark.parametrize('operation,field,expected',[('CreateTrail','Name','InvalidTrailNameException'),('GetEventSelectors','TrailName','TrailNotFoundException'),('PutEventSelectors','TrailName','TrailNotFoundException')])
def test_missing_trail_names_return_service_errors(emulator,operation,field,expected):
    _,endpoint,_=emulator()
    for value in [{},{field:None},{field:''}]:
        response=invoke(endpoint,operation,value)
        assert response.status_code==400 and response.json()['__type']==expected,response.text
