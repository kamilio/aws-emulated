import base64
import os

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError
from test_instances import ec2_client


def error(code,api,**request):
    with pytest.raises(ClientError) as caught: api.describe_tags(**request)
    assert caught.value.response['Error']['Code']==code


def test_tag_key_filters_pagination_scope_and_restart(emulator):
    binary=os.environ.get('AWS_MOCK_EC2_BINARY')
    process,endpoint,_=emulator(executable=binary);api=ec2_client(endpoint)
    ids=[]
    for n in range(2):
        tags=[{'Key':'Owner','Value':f'Team{n}'},{'Key':'empty','Value':''}]+[{'Key':f'key-{i}','Value':f'value-{i}'} for i in range(6)]
        ids.append(api.create_vpc(CidrBlock=f'10.{106+n}.0.0/16',TagSpecifications=[{'ResourceType':'vpc','Tags':tags}])['Vpc']['VpcId'])
    filters=[{'Name':'resource-id','Values':ids}]
    all_tags=api.describe_tags(Filters=filters)['Tags'];assert len(all_tags)==16
    owner=api.describe_tags(Filters=filters+[{'Name':'tag:Owner','Values':['Team?']}])['Tags']
    assert len(owner)==2 and {t['Value'] for t in owner}=={'Team0','Team1'}
    assert api.describe_tags(Filters=filters+[{'Name':'key','Values':['Owner']},{'Name':'value','Values':['Team?']}])['Tags']==owner
    assert len(api.describe_tags(Filters=filters+[{'Name':'tag:empty','Values':['']}])['Tags'])==2
    assert api.describe_tags(Filters=filters+[{'Name':'tag:owner','Values':['*']}])['Tags']==[]
    assert api.describe_tags(Filters=filters+[{'Name':'tag:Owner','Values':['Team0']},{'Name':'tag:Owner','Values':['Team1']}])['Tags']==[]
    pages=list(api.get_paginator('describe_tags').paginate(Filters=filters,PaginationConfig={'PageSize':5}))
    assert [len(page['Tags']) for page in pages]==[5,5,5,1]
    assert [tag for page in pages for tag in page['Tags']]==all_tags
    token=pages[0]['NextToken']
    for changed in [[],[{'Name':'resource-id','Values':[ids[0]]}]]:
        error('InvalidNextToken',api,Filters=changed,NextToken=token,MaxResults=5)
    for account,region in [('test','us-west-2'),('999999999999','us-east-1')]:
        other=boto3.client('ec2',endpoint_url=endpoint,aws_access_key_id=account,aws_secret_access_key='local',region_name=region,config=Config(retries={'max_attempts':0}))
        error('InvalidNextToken',other,Filters=filters,NextToken=token,MaxResults=5)
        assert other.describe_tags(Filters=filters)['Tags']==[]
    for bad in ['not-a-token','0',base64.urlsafe_b64encode(b'{}').decode()]:
        error('InvalidNextToken',api,Filters=filters,NextToken=bad,MaxResults=5)
    for size in [0,4,1001,-1]:error('InvalidMaxResults',api,Filters=filters,MaxResults=size)
    error('InvalidParameterValue',api,Filters=[{'Name':'unsupported','Values':['x']}])
    error('InvalidParameterValue',api,Filters=[{'Name':'resource-id','Values':['[']}])
    exact=api.describe_tags(Filters=[{'Name':'resource-id','Values':[ids[0],ids[0],'vpc-fffffffffffffffff','unknown']}])['Tags']
    assert exact==[tag for tag in all_tags if tag['ResourceId']==ids[0]]
    assert api.describe_tags(Filters=filters+[{'Name':'resource-id','Values':[ids[0]]}])['Tags']==exact
    assert api.describe_tags(Filters=[{'Name':'resource-id','Values':[ids[0][:-1]+'?']}])['Tags']==exact
    process.terminate();process.wait(timeout=10);emulator(executable=binary)
    assert api.describe_tags(Filters=filters,NextToken=token,MaxResults=5)['Tags']==pages[1]['Tags']
    # Page size can change without changing the query's continuation scope.
    assert api.describe_tags(Filters=filters,NextToken=token,MaxResults=10)['Tags']==all_tags[5:15]
    for vpc in ids:api.delete_vpc(VpcId=vpc)


def test_default_tag_pages_return_every_tag_through_sdk_paginator(emulator):
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_EC2_BINARY'));api=ec2_client(endpoint)
    vpc=api.create_vpc(CidrBlock='10.105.0.0/16')['Vpc']['VpcId']
    groups=[]
    for n in range(21):
        groups.append(api.create_security_group(VpcId=vpc,GroupName=f'tags-{n}',Description='Default tag pages',TagSpecifications=[{'ResourceType':'security-group','Tags':[{'Key':f'key-{i}','Value':str(n)} for i in range(50)]}])['GroupId'])
    filters=[{'Name':'resource-id','Values':groups}]
    pages=list(api.get_paginator('describe_tags').paginate(Filters=filters))
    assert [len(page['Tags']) for page in pages]==[1000,50]
    rows=[tag for page in pages for tag in page['Tags']]
    assert len({(t['ResourceId'],t['Key']) for t in rows})==1050
    assert all(sum(t['ResourceId']==group for t in rows)==50 for group in groups)
    for group in groups:api.delete_security_group(GroupId=group)
    api.delete_vpc(VpcId=vpc)
