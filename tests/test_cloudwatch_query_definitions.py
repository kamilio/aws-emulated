"""Saved CloudWatch expressions retain identity and execute through GetMetricData."""
import datetime as dt
import sqlite3

import pytest
import requests
from botocore.exceptions import ClientError
from test_cloudwatch_metrics import client, timestamp


def save(api,path='team/requests',expression='m1 * 2',kind='METRIC_MATH',**extra):
    return api.put_metric_data_query_definition(Path=path,Expression=expression,Type=kind,**extra)


def test_saved_query_lifecycle_tags_isolation_and_restart(emulator):
    process,endpoint,_=emulator();api=client(endpoint)
    created=save(api,Tags=[{'Key':'team','Value':'local'}]);identifier=created['Id'];arn=created['Arn']
    assert arn==f'arn:aws:cloudwatch:us-east-1:000000000000:metric-query-definition/{identifier}'
    assert created['CreatedAt'].tzinfo is not None and created['UpdatedAt']==created['CreatedAt']
    assert api.get_metric_data_query_definition(Id=identifier)['Expression']=='m1 * 2'
    updated=save(api,path='team/renamed',expression='not a valid query',kind='PROMQL',Id=identifier,Tags=[{'Key':'ignored','Value':'yes'}])
    assert updated['CreatedAt']==created['CreatedAt'] and updated['UpdatedAt']>=created['UpdatedAt']
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags']==[{'Key':'team','Value':'local'}]
    api.tag_resource(ResourceARN=arn,Tags=[{'Key':'owner','Value':'developer'}]);api.untag_resource(ResourceARN=arn,TagKeys=['team'])
    for isolated in [client(endpoint,'eu-west-1'),client(endpoint,account='123456789012')]:
        assert isolated.list_metric_data_query_definitions()['Items']==[]
        with pytest.raises(ClientError,match='ResourceNotFoundException'):isolated.get_metric_data_query_definition(Id=identifier)
        with pytest.raises(ClientError,match='ResourceNotFoundException'):isolated.list_tags_for_resource(ResourceARN=arn)
    process.kill();process.wait(timeout=10);emulator()
    fetched=api.get_metric_data_query_definition(Id=identifier)
    assert fetched['Expression']=='not a valid query' and fetched['CreatedAt']==created['CreatedAt']
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags']==[{'Key':'owner','Value':'developer'}]
    api.delete_metric_data_query_definition(Id=identifier);api.delete_metric_data_query_definition(Id=identifier)
    with pytest.raises(ClientError,match='ResourceNotFoundException'):api.get_metric_data_query_definition(Id=identifier)


def test_saved_definition_pagination_restart_and_validation(emulator):
    process,endpoint,_=emulator();api=client(endpoint)
    saved=[save(api,path=f'team/{i}') for i in range(5)]
    first=api.list_metric_data_query_definitions(MaxResults=2)
    assert len(first['Items'])==2 and all('Expression' not in item for item in first['Items'])
    process.kill();process.wait(timeout=10);emulator()
    rest=api.list_metric_data_query_definitions(MaxResults=3,NextToken=first['NextToken'])
    assert len(rest['Items'])==3 and 'NextToken' not in rest
    assert {item['Id'] for item in first['Items']+rest['Items']}=={item['Id'] for item in saved}
    with pytest.raises(ClientError):client(endpoint,'eu-west-1').list_metric_data_query_definitions(NextToken=first['NextToken'])
    with pytest.raises(ClientError):api.list_metric_data_query_definitions(NextToken='malformed')
    with pytest.raises(ClientError,match='ConflictException') as collision:save(api,path='team/0')
    assert collision.value.response['ResponseMetadata']['HTTPStatusCode']==409
    with pytest.raises(ClientError,match='ConflictException'):save(api,path='team/1',Id=saved[0]['Id'])
    assert api.get_metric_data_query_definition(Id=saved[0]['Id'])['Path']=='team/0'
    with pytest.raises(ClientError,match='ResourceNotFoundException') as missing:save(api,Id='missing')
    assert missing.value.response['ResponseMetadata']['HTTPStatusCode']==404
    for path in ['/start','end/','empty//folder','bad\npath','é'*508]:
        with pytest.raises(ClientError):save(api,path=path)
    unicode=save(api,path='é'*507)
    assert len(unicode['Path'].encode())==1014
    for kind in ['OTHER','sql']:
        with pytest.raises(ClientError):save(api,path='bad',kind=kind)


def test_saved_sql_and_math_execute_existing_metric_engine(emulator):
    _,endpoint,_=emulator();api=client(endpoint);at=timestamp()
    api.put_metric_data(Namespace='SavedQueries',MetricData=[{'MetricName':'Requests','Timestamp':at,'Value':7}])
    sql=save(api,path='team/sql',expression='SELECT SUM(Requests) FROM "SavedQueries"',kind='SQL')
    math=save(api,path='team/math',expression='m1 * 2')
    expression=api.get_metric_data_query_definition(Id=sql['Id'])['Expression']
    request=dict(StartTime=at,EndTime=at+dt.timedelta(minutes=1))
    result=api.get_metric_data(**request,MetricDataQueries=[{'Id':'q','Expression':expression,'Period':60}])
    assert result['MetricDataResults'][0]['Values']==[7]
    expression=api.get_metric_data_query_definition(Id=math['Id'])['Expression']
    result=api.get_metric_data(**request,MetricDataQueries=[
        {'Id':'m1','MetricStat':{'Metric':{'Namespace':'SavedQueries','MetricName':'Requests'},'Period':60,'Stat':'Sum'},'ReturnData':False},
        {'Id':'q','Expression':expression}])
    assert result['MetricDataResults'][0]['Values']==[14]


def test_definition_quota_atomicity_and_query_protocol(emulator):
    _,endpoint,state=emulator();api=client(endpoint)
    original=save(api)
    with sqlite3.connect(state) as db:
        row=db.execute('SELECT account,region,document,tags FROM cloudwatch_query_definitions').fetchone()
        db.executemany('INSERT INTO cloudwatch_query_definitions(account,region,id,path,document,tags) VALUES(?,?,?,?,?,?)',[(row[0],row[1],f'quota-{i}',f'quota/{i}',row[2],row[3]) for i in range(999)])
    with pytest.raises(ClientError,match='LimitExceededException'):save(api,path='overflow')
    save(api,Id=original['Id'],path='renamed')
    response=requests.post(endpoint,data={'Action':'GetMetricDataQueryDefinition','Version':'2010-08-01','Id':original['Id']},headers={'Authorization':'AWS4-HMAC-SHA256 Credential=test/20261217/us-east-1/monitoring/aws4_request, SignedHeaders=host, Signature=local'},timeout=5)
    assert response.status_code==200,response.text
    assert '<CreatedAt>' in response.text and 'T' in response.text.split('<CreatedAt>')[1].split('</CreatedAt>')[0]
    assert '<Path>renamed</Path>' in response.text
