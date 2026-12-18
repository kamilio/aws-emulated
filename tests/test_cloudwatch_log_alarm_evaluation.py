"""Native scheduled-query log alarms, scalar aggregation and independent contributors."""
import json
import sqlite3
import time

import pytest
from test_cloudwatch_metrics import client
from test_logs import client as logs_client, setup
from test_logs_insights import put
from test_logs_scheduled_delivery import query_role
from test_sns import client as service, queue, messages


def request(name, expression='count(*)', **changes):
    result = dict(AlarmName=name, ScheduledQueryConfiguration={
        'QueryString':'fields latency, host', 'LogGroupIdentifiers':[name],
        'ScheduledQueryRoleARN':'arn:aws:iam::000000000000:role/query',
        'AggregationExpression':expression,
        'ScheduleConfiguration':{'ScheduleExpression':'rate(1 minute)','StartTimeOffset':3600}},
        QueryResultsToEvaluate=1, QueryResultsToAlarm=1, Threshold=5,
        ComparisonOperator='GreaterThanThreshold')
    result.update(changes)
    return result


def info(api,name):
    return api.describe_alarms(AlarmNames=[name],AlarmTypes=['LogAlarm'])['LogAlarms'][0]


def wait_state(api,name,state):
    deadline=time.monotonic()+15
    while time.monotonic()<deadline:
        alarm=info(api,name)
        if alarm['StateValue']==state:return alarm
        time.sleep(.05)
    raise AssertionError(alarm)


def run(api,logs,database,name,events):
    query_role(api)
    logs.delete_log_stream(logGroupName=name,logStreamName='app')
    logs.create_log_stream(logGroupName=name,logStreamName='app')
    if events:put(logs,name,events)
    arn=info(api,name)['ScheduledQueryConfiguration']['QueryARN'];identifier=arn.rsplit(':',1)[-1]
    with sqlite3.connect(database) as db:
        previous=json.loads(db.execute('SELECT document FROM cloudwatch_alarms WHERE name=?',(name,)).fetchone()[0])['Local'].get('LogAlarmEvaluationFingerprint')
        stamp=int(time.time()*1000)
        db.execute('UPDATE logs_scheduled_queries SET next_run=? WHERE id=?',(stamp,identifier))
    deadline=time.monotonic()+20
    while time.monotonic()<deadline:
        with sqlite3.connect(database) as db:
            row=db.execute('SELECT runtime,document FROM logs_scheduled_query_history WHERE scheduled_query_id=? AND triggered=?',(identifier,stamp)).fetchone()
            alarm=json.loads(db.execute('SELECT document FROM cloudwatch_alarms WHERE name=?',(name,)).fetchone()[0])
        if row and alarm['Local'].get('LogAlarmEvaluationFingerprint')!=previous:
            runtime,history=map(json.loads,row)
            if 'logAlarmValues' in runtime or history['executionStatus']!='Complete' and alarm.get('EvaluationState') in ['EVALUATION_ERROR','EVALUATION_FAILURE']:
                return info(api,name)
        time.sleep(.05)
    raise AssertionError((row,alarm))


@pytest.mark.parametrize('expression,expected',[('count(*)',3),('avg(latency)',6),('sum(latency)',18),('min(latency)',2),('max(latency)',10)])
def test_log_alarm_numeric_aggregation(emulator,name,expression,expected):
    _,endpoint,database=emulator();api=client(endpoint);logs=logs_client(endpoint);setup(logs,name)
    api.put_log_alarm(**request(name,expression))
    alarm=run(api,logs,database,name,[{'latency':2},{'latency':6},{'latency':10}])
    assert alarm['StateValue']==('ALARM' if expected>5 else 'OK')
    assert json.loads(alarm['StateReasonData'])['results'][0]['value']==expected


def test_log_alarm_m_of_n_threshold_update_and_restart(emulator,name):
    process,endpoint,database=emulator();api=client(endpoint);logs=logs_client(endpoint);setup(logs,name)
    config=request(name,'avg(latency)',QueryResultsToEvaluate=3,QueryResultsToAlarm=2)
    api.put_log_alarm(**config)
    assert run(api,logs,database,name,[{'latency':9}])['StateValue']=='INSUFFICIENT_DATA'
    assert run(api,logs,database,name,[{'latency':1}])['StateValue']=='INSUFFICIENT_DATA'
    assert run(api,logs,database,name,[{'latency':9}])['StateValue']=='ALARM'
    config['Threshold']=10;api.put_log_alarm(**config);wait_state(api,name,'OK')
    process.kill();process.wait(timeout=15);emulator();assert info(api,name)['StateValue']=='OK'
    config['Threshold']=5;api.put_log_alarm(**config);wait_state(api,name,'ALARM')
    assert run(api,logs,database,name,[{'latency':1}])['StateValue']=='OK'


@pytest.mark.parametrize('policy,expected',[('missing','INSUFFICIENT_DATA'),('breaching','ALARM'),('notBreaching','OK'),('ignore','ALARM')])
def test_log_alarm_missing_and_empty_count(emulator,name,policy,expected):
    _,endpoint,database=emulator();api=client(endpoint);logs=logs_client(endpoint);setup(logs,name)
    config=request(name,'avg(latency)',TreatMissingData=policy);api.put_log_alarm(**config)
    assert run(api,logs,database,name,[{'latency':9}])['StateValue']=='ALARM'
    assert run(api,logs,database,name,[])['StateValue']==expected
    config['ScheduledQueryConfiguration']['AggregationExpression']='count(*)';api.put_log_alarm(**config)
    assert run(api,logs,database,name,[])['StateValue']=='OK'


def test_log_alarm_contributor_sns_history_and_disappearance(emulator,name):
    _,endpoint,database=emulator();api=client(endpoint);logs=logs_client(endpoint);setup(logs,name)
    sns=service(endpoint,'sns');sqs=service(endpoint,'sqs');topic=sns.create_topic(Name=name)['TopicArn'];url,queue_arn=queue(sqs,name)
    sns.subscribe(TopicArn=topic,Protocol='sqs',Endpoint=queue_arn)
    api.put_log_alarm(**request(name,'avg(latency) by host | sort desc',AlarmActions=[topic]))
    assert run(api,logs,database,name,[{'host':'a','latency':9},{'host':'b','latency':1}])['StateValue']=='ALARM'
    contributors=api.describe_alarm_contributors(AlarmName=name)['AlarmContributors'];assert len(contributors)==1
    contributor=contributors[0];assert len(contributor['ContributorId'])<=16 and contributor['ContributorAttributes']=={'host':'a'}
    received=messages(sqs,url,wait=1);assert len(received)==1
    notification=json.loads(json.loads(received[0]['Body'])['Message']);assert notification['AlarmContributorId']==contributor['ContributorId']
    history=api.describe_alarm_history(AlarmName=name,AlarmTypes=['LogAlarm'],AlarmContributorId=contributor['ContributorId'],HistoryItemType='AlarmContributorStateUpdate')['AlarmHistoryItems']
    assert history and all(h['AlarmContributorId']==contributor['ContributorId'] for h in history)
    assert run(api,logs,database,name,[{'host':'b','latency':1}])['StateValue']=='OK'
    assert api.describe_alarm_contributors(AlarmName=name)['AlarmContributors']==[]


def test_log_alarm_warmup_early_completion_and_no_restart(emulator,name):
    _,endpoint,database=emulator();api=client(endpoint);logs=logs_client(endpoint);setup(logs,name)
    config=request(name,'avg(latency)',WarmUpConfiguration={'WarmUpPeriodDurationInMinutes':10})
    api.put_log_alarm(**config);assert info(api,name)['StateValue']=='INSUFFICIENT_DATA'
    assert run(api,logs,database,name,[{'latency':9}])['StateValue']=='ALARM'
    config['WarmUpConfiguration']['OnlyStartEvaluatingAfterWarmUpPeriodEnds']=True
    api.put_log_alarm(**config);assert wait_state(api,name,'ALARM')['StateValue']=='ALARM'


def test_log_alarm_strict_warmup_deadline_without_new_query(emulator,name):
    _,endpoint,database=emulator();api=client(endpoint);logs=logs_client(endpoint);setup(logs,name)
    api.put_log_alarm(**request(name,'avg(latency)',WarmUpConfiguration={'WarmUpPeriodDurationInMinutes':10,'OnlyStartEvaluatingAfterWarmUpPeriodEnds':True}))
    assert run(api,logs,database,name,[{'latency':9}])['StateValue']=='INSUFFICIENT_DATA'
    with sqlite3.connect(database) as db:
        db.execute("UPDATE cloudwatch_alarms SET document=json_set(document,'$.Local.LogAlarmCreated',?) WHERE name=?",(time.time()-601,name))
    assert wait_state(api,name,'ALARM')['StateValue']=='ALARM'


def test_log_alarm_partial_contributors_sorted_before_cutoff(emulator,name):
    _,endpoint,database=emulator();api=client(endpoint);logs=logs_client(endpoint);setup(logs,name)
    api.put_log_alarm(**request(name,'max(latency) by host | sort desc'))
    events=[{'host':f'h{i:04d}','latency':1} for i in range(510)]+[{'host':'zz-highest','latency':100}]
    alarm=run(api,logs,database,name,events)
    assert alarm['StateValue']=='ALARM' and alarm['EvaluationState']=='PARTIAL_DATA'
    assert api.describe_alarm_contributors(AlarmName=name)['AlarmContributors'][0]['ContributorAttributes']=={'host':'zz-highest'}
    assert len(alarm['StateReasonData'])<=4000


def test_log_alarm_m_of_n_is_independent_per_contributor(emulator,name):
    _,endpoint,database=emulator();api=client(endpoint);logs=logs_client(endpoint);setup(logs,name)
    api.put_log_alarm(**request(name,'avg(latency) by host',QueryResultsToEvaluate=2,QueryResultsToAlarm=2))
    assert run(api,logs,database,name,[{'host':'a','latency':9},{'host':'b','latency':1}])['StateValue']=='INSUFFICIENT_DATA'
    assert run(api,logs,database,name,[{'host':'a','latency':1},{'host':'b','latency':9}])['StateValue']=='OK'
    assert run(api,logs,database,name,[{'host':'a','latency':1},{'host':'b','latency':9}])['StateValue']=='ALARM'
    assert [c['ContributorAttributes'] for c in api.describe_alarm_contributors(AlarmName=name)['AlarmContributors']]==[{'host':'b'}]


def test_log_alarm_failed_execution_clears_contributors_and_recovers(emulator,name):
    _,endpoint,database=emulator();api=client(endpoint);logs=logs_client(endpoint);setup(logs,name)
    api.put_log_alarm(**request(name,'avg(latency) by host'))
    assert run(api,logs,database,name,[{'host':'a','latency':9}])['StateValue']=='ALARM'
    identifier=info(api,name)['ScheduledQueryConfiguration']['QueryARN'].rsplit(':',1)[-1]
    logs.delete_log_group(logGroupName=name)
    with sqlite3.connect(database) as db:db.execute('UPDATE logs_scheduled_queries SET next_run=? WHERE id=?',(int(time.time()*1000),identifier))
    assert wait_state(api,name,'INSUFFICIENT_DATA')['EvaluationState']=='EVALUATION_ERROR'
    assert api.describe_alarm_contributors(AlarmName=name)['AlarmContributors']==[]
    setup(logs,name)
    assert run(api,logs,database,name,[{'host':'a','latency':1}])['StateValue']=='OK'


def test_log_alarm_tracks_at_most_100_breaching_contributors(emulator,name):
    _,endpoint,database=emulator();api=client(endpoint);logs=logs_client(endpoint);setup(logs,name)
    api.put_log_alarm(**request(name,'max(latency) by host'))
    alarm=run(api,logs,database,name,[{'host':f'h{i:03d}','latency':9} for i in range(120)])
    assert alarm['StateValue']=='ALARM'
    assert len(api.describe_alarm_contributors(AlarmName=name)['AlarmContributors'])==100


def test_log_alarm_missing_value_is_not_a_disappeared_contributor(emulator,name):
    _,endpoint,database=emulator();api=client(endpoint);logs=logs_client(endpoint);setup(logs,name)
    api.put_log_alarm(**request(name,'avg(latency) by host',TreatMissingData='breaching'))
    assert run(api,logs,database,name,[{'host':'a','latency':9}])['StateValue']=='ALARM'
    assert run(api,logs,database,name,[{'host':'a'}])['StateValue']=='ALARM'
    assert api.describe_alarm_contributors(AlarmName=name)['AlarmContributors'][0]['ContributorAttributes']=={'host':'a'}
    assert run(api,logs,database,name,[])['StateValue']=='OK'
