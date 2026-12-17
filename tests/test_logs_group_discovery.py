import json
import time

import pytest
from botocore.exceptions import ClientError
from test_logs import client, setup


def test_list_log_groups_filters_shape_pagination_and_scope(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    for name, klass, tags in [('/aws/lambda/orders', 'STANDARD', {'env':'ProdWest','team':'jobs'}),
                              ('discovery/jobs', 'INFREQUENT_ACCESS', {'env':'dev','team':'jobs'}),
                              ('other/discovery', 'STANDARD', {'env':'prod','team':'other'}),
                              ('unrelated', 'STANDARD', {})]:
        api.create_log_group(logGroupName=name, logGroupClass=klass, tags=tags)
    pages = [api.list_log_groups(logGroupNamePattern='^/aws/lambda|discovery', limit=1)]
    while pages[-1].get('nextToken'):
        pages.append(api.list_log_groups(logGroupNamePattern='^/aws/lambda|discovery', limit=1, nextToken=pages[-1]['nextToken']))
    assert [g['logGroupName'] for p in pages for g in p['logGroups']] == ['/aws/lambda/orders','discovery/jobs','other/discovery']
    assert all(set(g)=={'logGroupName','logGroupArn','logGroupClass'} for p in pages for g in p['logGroups'])
    assert all(not g['logGroupArn'].endswith(':*') for p in pages for g in p['logGroups'])
    assert [g['logGroupName'] for g in api.list_log_groups(logGroupNamePattern='discovery', logGroupClass='STANDARD')['logGroups']] == ['other/discovery']
    assert api.list_log_groups(logGroupNamePattern='DISCOVERY')['logGroups'] == []
    selected=api.list_log_groups(logGroupTags=[{'key':'env','values':['prod*']},{'key':'team','values':['jobs']}])['logGroups']
    assert [g['logGroupName'] for g in selected] == ['/aws/lambda/orders']
    assert len(api.list_log_groups(logGroupTags=[{'key':'env'}])['logGroups']) == 3
    assert [g['logGroupName'] for g in api.list_log_groups(logGroupTags=[{'key':'env','values':['!prod']}])['logGroups']] == ['/aws/lambda/orders','discovery/jobs']
    token=pages[0]['nextToken']
    for other in [client(endpoint,account='111222333444'),client(endpoint,region='us-west-2')]:
        assert other.list_log_groups()['logGroups'] == []
        with pytest.raises(ClientError):other.list_log_groups(logGroupNamePattern='^/aws/lambda|discovery',nextToken=token)
    with pytest.raises(ClientError):api.list_log_groups(nextToken=token)
    for params in [{'logGroupNamePattern':'ab'},{'logGroupNamePattern':'^abc|^def|ghi|jkl|mno|pqr'},
                   {'limit':1001},{'limit':0},{'logGroupTags':[]},{'includeLinkedAccounts':True},
                   {'fieldIndexNames':['jobId']},{'dataSources':[]}]:
        with pytest.raises(ClientError):api.list_log_groups(**params)
    for i in range(52):api.create_log_group(logGroupName=f'bulk-{i:03}')
    page=api.list_log_groups(logGroupNamePattern='^bulk')
    assert len(page['logGroups']) == 50 and page['nextToken']
    assert len(api.list_log_groups(logGroupNamePattern='^bulk',limit=1000)['logGroups']) == 52
    assert api.list_log_groups(logGroupClass='ESSENTIALS')['logGroups'] == []
    assert api.list_log_groups(dataSources=[{'name':'jobs'}])['logGroups'] == []
    assert len(api.list_log_groups(dataSources=[{'name':'Unknown','type':'Unknown'}],limit=1000)['logGroups']) == 56


def test_get_log_group_fields_uses_event_windows_nested_fields_and_pagination(emulator):
    process, endpoint, _ = emulator()
    api=client(endpoint);setup(api,'jobs',('first','second'))
    center=int(time.time())-1200
    base=center*1000
    api.put_log_events(logGroupName='jobs',logStreamName='first',logEvents=[
        {'timestamp':base-480001,'message':'{"outside":true}'},
        {'timestamp':base-480000,'message':'{"job":{"id":1},"items":[{"name":"a"}],"@custom":"yes"}'},
        {'timestamp':base,'message':'{"job":{"id":2},"failure":true}'},
        {'timestamp':base+480001,'message':'{"outside":true}'},
    ])
    api.put_log_events(logGroupName='jobs',logStreamName='second',logEvents=[
        {'timestamp':base+480000,'message':'plain message'},
    ])
    result=api.get_log_group_fields(logGroupName='jobs',time=center)['logGroupFields']
    fields={f['name']:f['percent'] for f in result}
    assert fields['job.id']==66 and fields['items.0.name']==33 and fields['@@custom']==33
    assert fields['failure']==33 and 'outside' not in fields
    assert all(fields[k]==100 for k in ['@timestamp','@message','@ingestionTime','@log','@logStream'])
    assert [f['percent'] for f in result] == sorted([f['percent'] for f in result],reverse=True)
    arn=api.describe_log_groups(logGroupNamePrefix='jobs')['logGroups'][0]['logGroupArn']
    assert api.get_log_group_fields(logGroupIdentifier=arn,time=center)['logGroupFields']==result
    recent=int(time.time()*1000)-1000
    large=json.dumps({'recent':True,'padding':'x'*12000})
    # More than the shared event reader's one-MiB page boundary.
    for start in [0,80,160]:
        api.put_log_events(logGroupName='jobs',logStreamName='second',logEvents=[
            {'timestamp':recent+i,'message':large if i<199 else '{"lastPageOnly":true}'} for i in range(start,min(start+80,200))])
    current={f['name']:f['percent'] for f in api.get_log_group_fields(logGroupName='jobs')['logGroupFields']}
    assert 'job.id' not in current
    assert current['recent'] == 98 and 'lastPageOnly' in current
    # Recent window includes the two events at center + 8 minutes (12 minutes ago).
    process.terminate();process.wait(timeout=30);emulator()
    assert api.get_log_group_fields(logGroupIdentifier=arn,time=center)['logGroupFields']==result
    assert api.get_log_group_fields(logGroupName='jobs',time=0)['logGroupFields']==[]
    for params in [{},{'logGroupName':'jobs','logGroupIdentifier':arn},{'logGroupName':'jobs','time':-1}]:
        with pytest.raises(ClientError):api.get_log_group_fields(**params)
    with pytest.raises(ClientError):client(endpoint,region='us-west-2').get_log_group_fields(logGroupIdentifier=arn)


def test_get_log_group_fields_reads_beyond_ten_thousand_events(emulator):
    _, endpoint, _ = emulator()
    api=client(endpoint);setup(api,'batch')
    timestamp=int(time.time()*1000)-1000
    api.put_log_events(logGroupName='batch',logStreamName='app',logEvents=[
        {'timestamp':timestamp,'message':'{"common":true}'} for _ in range(10000)])
    api.put_log_events(logGroupName='batch',logStreamName='app',logEvents=[
        {'timestamp':timestamp+1,'message':'{"tailOnly":true}'}])
    fields={f['name']:f['percent'] for f in api.get_log_group_fields(logGroupName='batch')['logGroupFields']}
    assert fields['common']==99 and fields['tailOnly']==0 and fields['@message']==100
