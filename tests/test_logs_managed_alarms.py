"""Log alarm queries use the native scheduled Insights queue and managed lifecycle."""
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_logs import client, setup
from test_logs_insights import execute, put, rows
from test_logs_scheduled_delivery import history, query_role, service, trigger
from test_logs_scheduled_lookup import next_history

ROLE='arn:aws:iam::000000000000:role/query'


def request(name, **changes):
    result=dict(AlarmName=name, ScheduledQueryConfiguration={
        'QueryString':'fields latency, host', 'LogGroupIdentifiers':[name],
        'ScheduledQueryRoleARN':ROLE, 'ScheduleConfiguration':{
            'ScheduleExpression':'rate(1 minute)', 'StartTimeOffset':3600},
        'AggregationExpression':'avg(latency) by host | sort desc',
        'Tags':[{'Key':'owner','Value':'alarm'}]},
        QueryResultsToEvaluate=1,QueryResultsToAlarm=1,Threshold=10,
        ComparisonOperator='GreaterThanThreshold')
    result.update(changes)
    return result


def alarm_query(cw,name):
    alarm=cw.describe_alarms(AlarmNames=[name],AlarmTypes=['LogAlarm'])['LogAlarms'][0]
    return alarm['ScheduledQueryConfiguration']['QueryARN']


def test_log_alarm_owns_real_scheduled_query_and_lifecycle(emulator,name):
    _,endpoint,database=emulator();api=client(endpoint);cw=service(endpoint,'cloudwatch')
    setup(api,name);put(api,name,[{'latency':2,'host':'a'},{'latency':6,'host':'a'},{'latency':-1.5,'host':'b'}])
    query_role(api)
    definition=request(name);cw.put_log_alarm(**definition)
    arn=alarm_query(cw,name)
    query=api.get_scheduled_query(identifier=arn)
    assert query['scheduleType']=='AWS_MANAGED'
    assert query['queryString']=='fields latency, host'
    assert query['scheduleExpression']=='rate(1 minute)'
    assert api.list_tags_for_resource(resourceArn=arn)['tags']=={'owner':'alarm'}
    assert [item['scheduledQueryArn'] for item in api.list_scheduled_queries(scheduleType='AWS_MANAGED')['scheduledQueries']]==[arn]
    assert not api.list_scheduled_queries(scheduleType='CUSTOMER_MANAGED')['scheduledQueries']
    with pytest.raises(ClientError,match='AWS-managed'):
        api.delete_scheduled_query(identifier=arn)
    with pytest.raises(ClientError,match='AWS-managed'):
        api.update_scheduled_query(identifier=arn,queryLanguage='CWLI',queryString='fields host',
            scheduleExpression='cron(* * * * ? *)',executionRoleArn=ROLE)
    trigger(database);run=history(api,arn)
    assert run['executionStatus']=='Complete',run
    result=rows(api.get_query_results(queryId=run['queryId']))
    assert sorted(result,key=lambda row:row['host'])==[{'alarmValue':'4','host':'a'},{'alarmValue':'-1.5','host':'b'}]
    with sqlite3.connect(database) as db:
        next_before=db.execute('SELECT next_run FROM logs_scheduled_queries').fetchone()[0]
    definition['Threshold']=100;cw.put_log_alarm(**definition)
    assert alarm_query(cw,name)==arn
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT next_run FROM logs_scheduled_queries').fetchone()[0]==next_before
    definition['ScheduledQueryConfiguration']['AggregationExpression']='sum(latency) by host'
    cw.put_log_alarm(**definition)
    assert alarm_query(cw,name)==arn
    assert api.get_scheduled_query(identifier=arn)['queryString']=='fields latency, host'
    trigger(database);updated=next_history(api,arn,run['queryId'])
    assert updated['executionStatus']=='Complete'
    assert sorted(rows(api.get_query_results(queryId=updated['queryId'])),key=lambda row:row['host'])==[{'alarmValue':'8','host':'a'},{'alarmValue':'-1.5','host':'b'}]
    cw.delete_alarms(AlarmNames=[name])
    assert not api.list_scheduled_queries(scheduleType='AWS_MANAGED')['scheduledQueries']
    with pytest.raises(ClientError,match='ResourceNotFound'):
        api.get_scheduled_query_history(identifier=arn,startTime=0,endTime=int(time.time()*1000)+60000)


def test_insights_numeric_aggregates_and_empty_numeric_fields(emulator,name):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,name)
    put(api,name,[{'n':-2.5,'group':'a'},{'n':1,'group':'a'},{'n':12.25,'group':'b'},
        {'n':'nonnumeric','group':'missing'},{'group':'missing'}])
    result=execute(api,name,'stats avg(n) as average, sum(n) as total, min(n) as minimum, max(n) as maximum by group | sort average desc')
    assert result==[
        {'average':'12.25','total':'12.25','minimum':'12.25','maximum':'12.25','group':'b'},
        {'average':'-0.75','total':'-1.5','minimum':'-2.5','maximum':'1','group':'a'},
        {'average':'','total':'','minimum':'','maximum':'','group':'missing'}]
    assert execute(api,name,"filter group = 'absent' | stats avg(n) as average, count(*) as total")==[{'average':'','total':'0'}]


@pytest.mark.parametrize('source',['fields latency | limit 1','stats count(*) as total','fields latency | dedup latency'])
def test_managed_query_rejects_unsupported_aggregation_stage_order(emulator,name,source):
    _,endpoint,_=emulator();api=client(endpoint);cw=service(endpoint,'cloudwatch')
    query_role(api)
    definition=request(name);definition['ScheduledQueryConfiguration']['QueryString']=source
    with pytest.raises(ClientError,match='stats stage order'):
        cw.put_log_alarm(**definition)
    assert not api.list_scheduled_queries(scheduleType='AWS_MANAGED')['scheduledQueries']
    assert not cw.describe_alarms(AlarmNames=[name],AlarmTypes=['LogAlarm'])['LogAlarms']
