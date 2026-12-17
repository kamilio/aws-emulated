"""Log group aggregates use current categorization and durable bounded cursors."""
import base64
import json

import pytest
from botocore.exceptions import ClientError
from test_logs import client

GROUP='DATA_SOURCE_NAME_AND_TYPE'
FORMAT='DATA_SOURCE_NAME_TYPE_AND_FORMAT'


def create(api,name,source=None,kind=None,group_class='STANDARD'):
    tags={}
    if source is not None:tags['cw:datasource:name']=source
    if kind is not None:tags['cw:datasource:type']=kind
    api.create_log_group(logGroupName=name,tags=tags,logGroupClass=group_class)


def summaries(api,**kwargs):
    return api.list_aggregate_log_group_summaries(**{'groupBy':GROUP,**kwargs})


def counts(response):
    return {tuple((field['key'],field['value']) for field in row['groupingIdentifiers']):row['logGroupCount'] for row in response['aggregateLogGroupSummaries']}


def simple(response):
    return {tuple(field['value'] for field in row['groupingIdentifiers']):row['logGroupCount'] for row in response['aggregateLogGroupSummaries']}


def test_aggregate_groups_current_tags_formats_filters_and_list_consistency(emulator):
    _,endpoint,_=emulator();api=client(endpoint)
    assert summaries(api)['aggregateLogGroupSummaries']==[]
    create(api,'logs/api','poe','backend');create(api,'logs/jobs','poe','backend',group_class='INFREQUENT_ACCESS')
    create(api,'logs/audit','poe','audit');create(api,'Other/app','other','backend');create(api,'logs/plain');create(api,'logs/transformed')
    api.put_transformer(logGroupIdentifier='logs/transformed',transformerConfig=[{'parseJSON':{}}])
    assert simple(summaries(api))=={('poe','backend'):2,('poe','audit'):1,('other','backend'):1,('Unknown','Unknown'):2}
    assert simple(summaries(api,groupBy=FORMAT))=={('poe','backend','Custom'):2,('poe','audit','Custom'):1,('other','backend','Custom'):1,('Unknown','Unknown','Default'):1,('Unknown','Unknown','Custom'):1}
    for filters in [{'logGroupNamePattern':'^logs/'},{'logGroupClass':'INFREQUENT_ACCESS'},{'logGroupNamePattern':'^logs/api|audit','logGroupClass':'STANDARD'},{'dataSources':[{'name':'poe','type':'backend'}]},{'dataSources':[{'name':'poe','type':'audit'},{'name':'other','type':'backend'}]},{'dataSources':[{'name':'poe'},{'name':'other','type':'audit'}]}]:
        matching=api.list_log_groups(**filters)['logGroups']
        assert sum(simple(summaries(api,**filters)).values())==len(matching)
    assert simple(summaries(api,dataSources=[{'name':'poe','type':'backend'}]))=={('poe','backend'):2}
    assert simple(summaries(api,dataSources=[{'name':'p*','type':'b*'}]))=={('poe','backend'):2}
    # Names are ORed together, types are ORed together, then the two dimensions intersect.
    assert simple(summaries(api,dataSources=[{'name':'poe','type':'audit'},{'name':'other','type':'backend'}]))=={('poe','backend'):2,('poe','audit'):1,('other','backend'):1}
    assert simple(summaries(api,dataSources=[{'name':'poe'},{'name':'other','type':'audit'}]))=={('poe','audit'):1}
    assert simple(summaries(api,logGroupNamePattern='^LOG'))=={}
    assert simple(summaries(api,logGroupClass='ESSENTIALS'))=={}
    api.tag_log_group(logGroupName='logs/audit',tags={'cw:datasource:type':'backend'})
    assert simple(summaries(api))[('poe','backend')]==3
    api.delete_log_group(logGroupName='logs/jobs')
    assert simple(summaries(api))[('poe','backend')]==2
    for isolated in [client(endpoint,region='eu-west-1'),client(endpoint,account='123456789012')]:assert summaries(isolated)['aggregateLogGroupSummaries']==[]


def test_aggregate_pagination_default_order_restart_scope_and_expiry(emulator):
    process,endpoint,_=emulator();api=client(endpoint)
    for i in range(55):create(api,f'groups/{i:02}',f'source_{i:02}','events')
    first=summaries(api)
    assert len(first['aggregateLogGroupSummaries'])==50
    assert [next(iter(key))[1] for key in counts(first)]==[f'source_{i:02}' for i in range(50)]
    process.kill();process.wait(timeout=10);emulator()
    last=summaries(api,nextToken=first['nextToken'],limit=5)
    assert len(last['aggregateLogGroupSummaries'])==5 and 'nextToken' not in last
    assert [next(iter(key))[1] for key in counts(last)]==[f'source_{i:02}' for i in range(50,55)]
    for change in [{'groupBy':FORMAT},{'logGroupClass':'STANDARD'},{'dataSources':[{'name':'source_*'}]}]:
        with pytest.raises(ClientError,match='InvalidParameterException'):summaries(api,nextToken=first['nextToken'],**change)
    with pytest.raises(ClientError):summaries(client(endpoint,region='eu-west-1'),nextToken=first['nextToken'])
    token=json.loads(base64.urlsafe_b64decode(first['nextToken']+'==='));token['expires']=0
    expired=base64.urlsafe_b64encode(json.dumps(token).encode()).decode().rstrip('=')
    with pytest.raises(ClientError):summaries(api,nextToken=expired)


def test_aggregate_validation_and_explicit_linked_account_limit(emulator):
    _,endpoint,_=emulator();api=client(endpoint)
    for changes in [{'groupBy':'wrong'},{'limit':0},{'limit':51},{'logGroupNamePattern':'ab'},{'logGroupNamePattern':'a'*25},{'logGroupNamePattern':'abc|def|ghi|jkl|mno|pqr'},{'logGroupClass':'wrong'},{'dataSources':[]},{'dataSources':[{}]},{'dataSources':[{'name':'x'}]*6},{'dataSources':[{'name':'x','type':4}]},{'includeLinkedAccounts':'true'},{'nextToken':'broken'}]:
        with pytest.raises(ClientError,match='InvalidParameterException'):summaries(api,**changes)
    for changes in [{'includeLinkedAccounts':True},{'accountIdentifiers':['123456789012']}]:
        with pytest.raises(ClientError,match='NotImplemented'):summaries(api,**changes)
