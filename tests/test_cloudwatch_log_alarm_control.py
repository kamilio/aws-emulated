"""Log alarms reuse typed alarm lifecycle and own a managed scheduled query."""
import datetime
import json
import os
import sqlite3
import time

import botocore.model
import pytest
from botocore.exceptions import ClientError

from test_cloudwatch_metrics import client
from test_cloudwatch_alarms import request as metric_request
from test_logs import client as logs_client


ROLE = 'arn:aws:iam::123456789012:role/local-log-alarm'


def request(name='log_alarm', **changes):
    value = dict(AlarmName=name, ScheduledQueryConfiguration={
        'QueryString': 'fields @message', 'LogGroupIdentifiers': ['/log-alarms'],
        'ScheduledQueryRoleARN': ROLE,
        'ScheduleConfiguration': {'ScheduleExpression': 'rate(5 minutes)', 'StartTimeOffset': 360},
        'AggregationExpression': 'count(*)'},
        QueryResultsToEvaluate=2, QueryResultsToAlarm=1, Threshold=5,
        ComparisonOperator='GreaterThanThreshold', TreatMissingData='ignore')
    value.update(changes)
    return value


def info(api, name='log_alarm'):
    return api.describe_alarms(AlarmNames=[name], AlarmTypes=['LogAlarm'])['LogAlarms'][0]


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_BINARY'))


@pytest.mark.parametrize('protocol', ['json', 'query', 'smithy-rpc-v2-cbor'])
def test_log_alarm_typed_lifecycle_managed_query_protocols_and_restart(emulator, monkeypatch, protocol):
    monkeypatch.setattr(botocore.model, 'PRIORITY_ORDERED_SUPPORTED_PROTOCOLS', [protocol, *botocore.model.PRIORITY_ORDERED_SUPPORTED_PROTOCOLS])
    process, endpoint, state = start(emulator)
    api, logs = client(endpoint), logs_client(endpoint)
    api.put_log_alarm(**request(Tags=[{'Key':'team','Value':'local'}]))
    alarm = info(api)
    assert alarm['StateValue'] == 'INSUFFICIENT_DATA'
    assert isinstance(alarm['AlarmConfigurationUpdatedTimestamp'], datetime.datetime)
    assert alarm['ActionLogLineCount'] == 0 and alarm['QueryResultsToEvaluate'] == 2
    assert alarm['ScheduledQueryConfiguration']['ScheduleConfiguration']['EndTimeOffset'] == 0
    query = alarm['ScheduledQueryConfiguration']['QueryARN']
    assert logs.get_scheduled_query(identifier=query)['scheduleType'] == 'AWS_MANAGED'
    assert [row['scheduledQueryArn'] for row in logs.list_scheduled_queries(scheduleType='AWS_MANAGED')['scheduledQueries']] == [query]
    assert api.describe_alarms()['MetricAlarms'] == []
    assert api.describe_alarms()['LogAlarms'] == []
    assert api.describe_alarms_for_metric(Namespace='not-metrics', MetricName='anything')['MetricAlarms'] == []
    assert api.list_tags_for_resource(ResourceARN=alarm['AlarmArn'])['Tags'] == [{'Key':'team','Value':'local'}]
    api.tag_resource(ResourceARN=alarm['AlarmArn'], Tags=[{'Key':'owner','Value':'developer'}])
    api.untag_resource(ResourceARN=alarm['AlarmArn'], TagKeys=['team'])
    api.disable_alarm_actions(AlarmNames=['log_alarm'])
    assert not info(api)['ActionsEnabled']
    api.enable_alarm_actions(AlarmNames=['log_alarm'])
    api.set_alarm_state(AlarmName='log_alarm', StateValue='ALARM', StateReason='manual local state')
    assert info(api)['StateValue'] == 'ALARM'
    with sqlite3.connect(state) as db:
        saved = json.loads(db.execute('SELECT document FROM cloudwatch_alarms').fetchone()[0])
        due = db.execute('SELECT next_run FROM logs_scheduled_queries').fetchone()[0]
    api.put_log_alarm(**request(Threshold=10, Tags=[{'Key':'ignored_update','Value':'ignored'}]))
    assert info(api)['StateValue'] == 'ALARM'
    assert info(api)['ScheduledQueryConfiguration']['QueryARN'] == query
    with sqlite3.connect(state) as db:
        updated = json.loads(db.execute('SELECT document FROM cloudwatch_alarms').fetchone()[0])
        assert updated['Local']['LogAlarmSince'] == saved['Local']['LogAlarmSince']
        assert updated['Local']['LogAlarmCreated'] == saved['Local']['LogAlarmCreated']
        assert db.execute('SELECT next_run FROM logs_scheduled_queries').fetchone()[0] == due
    assert api.list_tags_for_resource(ResourceARN=alarm['AlarmArn'])['Tags'] == [{'Key':'owner','Value':'developer'}]
    history = api.describe_alarm_history(AlarmName='log_alarm', AlarmTypes=['LogAlarm'])['AlarmHistoryItems']
    assert history and {row['AlarmType'] for row in history} == {'LogAlarm'}
    assert all('Local' not in json.loads(row['HistoryData']).get('updatedAlarm', {}) for row in history)
    process.kill(); process.wait(timeout=15); start(emulator)
    assert info(api)['ScheduledQueryConfiguration']['QueryARN'] == query
    api.delete_alarms(AlarmNames=['log_alarm'])
    assert api.describe_alarms(AlarmTypes=['LogAlarm'])['LogAlarms'] == []
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        logs.get_scheduled_query(identifier=query)
    deleted = api.describe_alarm_history(AlarmName='log_alarm', AlarmTypes=['LogAlarm'])['AlarmHistoryItems']
    assert any(json.loads(row['HistoryData']).get('type') == 'Delete' for row in deleted)


def test_log_alarm_query_change_resets_evaluation_and_composite_children(emulator):
    _, endpoint, state = start(emulator)
    api = client(endpoint)
    api.put_log_alarm(**request())
    api.put_composite_alarm(AlarmName='parent', AlarmRule='ALARM(log_alarm)')
    api.set_alarm_state(AlarmName='log_alarm', StateValue='ALARM', StateReason='manual')
    assert api.describe_alarms(AlarmNames=['parent'], AlarmTypes=['CompositeAlarm'])['CompositeAlarms'][0]['StateValue'] == 'ALARM'
    assert [a['AlarmName'] for a in api.describe_alarms(ChildrenOfAlarmName='parent')['LogAlarms']] == ['log_alarm']
    original = info(api)
    with sqlite3.connect(state) as db:
        saved = json.loads(db.execute("SELECT document FROM cloudwatch_alarms WHERE name='log_alarm'").fetchone()[0])
    changed = request()
    changed['ScheduledQueryConfiguration']['QueryString'] = 'fields @timestamp, @message'
    time.sleep(.01)
    api.put_log_alarm(**changed)
    assert info(api)['StateValue'] == 'INSUFFICIENT_DATA'
    assert info(api)['ScheduledQueryConfiguration']['QueryARN'] == original['ScheduledQueryConfiguration']['QueryARN']
    assert api.describe_alarms(AlarmNames=['parent'], AlarmTypes=['CompositeAlarm'])['CompositeAlarms'][0]['StateValue'] == 'OK'
    with sqlite3.connect(state) as db:
        current = json.loads(db.execute("SELECT document FROM cloudwatch_alarms WHERE name='log_alarm'").fetchone()[0])
    assert current['Local']['LogAlarmSince'] > saved['Local']['LogAlarmSince']
    assert current['Local']['LogAlarmCreated'] == saved['Local']['LogAlarmCreated']
    assert api.describe_alarm_contributors(AlarmName='log_alarm')['AlarmContributors'] == []


def test_log_alarm_validation_is_atomic_and_types_do_not_replace_each_other(emulator):
    _, endpoint, _ = start(emulator)
    api, logs = client(endpoint), logs_client(endpoint)
    api.put_log_alarm(**request())
    original = info(api)
    for changes in [{'QueryResultsToEvaluate':101}, {'QueryResultsToAlarm':3}, {'TreatMissingData':'invalid'},
                    {'WarmUpConfiguration':{'WarmUpPeriodDurationInMinutes':2881}},
                    {'AlarmActions':['arn:aws:lambda:us-east-1:123456789012:function:unsupported']},
                    {'ActionLogLineCount':1, 'ActionLogLineRoleArn':ROLE}]:
        with pytest.raises(ClientError):
            api.put_log_alarm(**request(**changes))
        assert info(api)['Threshold'] == original['Threshold']
    changed = request()
    changed['ScheduledQueryConfiguration']['AggregationExpression'] = 'unsupported(@message)'
    with pytest.raises(ClientError): api.put_log_alarm(**changed)
    changed = request()
    changed['ScheduledQueryConfiguration']['QueryARN'] = 'arn:aws:logs:us-east-1:123456789012:scheduled-query:unrelated'
    with pytest.raises(ClientError): api.put_log_alarm(**changed)
    with pytest.raises(ClientError): api.put_metric_alarm(**metric_request('log_alarm'))
    api.put_metric_alarm(**metric_request('metric'))
    with pytest.raises(ClientError): api.put_log_alarm(**request('metric'))
    assert len(logs.list_scheduled_queries(scheduleType='AWS_MANAGED')['scheduledQueries']) == 1
    api.put_log_alarm(**request(WarmUpConfiguration={'WarmUpPeriodDurationInMinutes':1, 'OnlyStartEvaluatingAfterWarmUpPeriodEnds':True}))
    assert info(api)['WarmUpConfiguration']['OnlyStartEvaluatingAfterWarmUpPeriodEnds']


def test_native_query_drives_parent_and_typed_scalar_and_contributor_actions(emulator):
    from test_cloudwatch_log_alarm_evaluation import request as native_request, run
    from test_logs import setup
    from test_sns import client as service, queue, messages
    _, endpoint, database = start(emulator)
    api, logs = client(endpoint), logs_client(endpoint)
    setup(logs, 'native_log')
    sns, sqs = service(endpoint, 'sns'), service(endpoint, 'sqs')
    topic = sns.create_topic(Name='native_log')['TopicArn']
    url, queue_arn = queue(sqs, 'native_log')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=queue_arn)
    api.put_log_alarm(**native_request('native_log', 'avg(latency)', AlarmActions=[topic]))
    api.put_composite_alarm(AlarmName='native_parent', AlarmRule='ALARM(native_log)')
    assert run(api, logs, database, 'native_log', [{'host':'a','latency':9}])['StateValue'] == 'ALARM'
    assert api.describe_alarms(AlarmNames=['native_parent'], AlarmTypes=['CompositeAlarm'])['CompositeAlarms'][0]['StateValue'] == 'ALARM'
    received = messages(sqs, url, wait=1)
    assert len(received) == 1
    payload = json.loads(json.loads(received[0]['Body'])['Message'])
    assert 'ScheduledQueryConfiguration' in payload['Trigger']
    assert 'StatisticType' not in payload['Trigger'] and 'Dimensions' not in payload['Trigger']
    history = api.describe_alarm_history(AlarmName='native_log', AlarmTypes=['LogAlarm'], HistoryItemType='Action')['AlarmHistoryItems']
    assert len(history) == 1 and history[0]['AlarmType'] == 'LogAlarm'
    api.put_log_alarm(**native_request('native_log', 'avg(latency) by host | sort desc', AlarmActions=[topic]))
    assert run(api, logs, database, 'native_log', [{'host':'a','latency':9}])['StateValue'] == 'ALARM'
    received = messages(sqs, url, wait=1)
    assert len(received) == 1
    payload = json.loads(json.loads(received[0]['Body'])['Message'])
    contributor = payload['AlarmContributorId']
    history = api.describe_alarm_history(AlarmName='native_log', AlarmTypes=['LogAlarm'],
        AlarmContributorId=contributor, HistoryItemType='AlarmContributorAction')['AlarmHistoryItems']
    assert len(history) == 1
    assert history[0]['AlarmContributorId'] == contributor
    assert history[0]['AlarmContributorAttributes'] == {'host':'a'}


def test_log_alarm_schedule_boundaries_reject_updates_atomically(emulator):
    import copy
    import boto3
    import requests
    from botocore.config import Config
    _, endpoint, database = start(emulator)
    api = boto3.client('cloudwatch', endpoint_url=endpoint, region_name='us-east-1',
        aws_access_key_id='test', aws_secret_access_key='test',
        config=Config(retries={'max_attempts':0}, parameter_validation=False))
    configuration = request()
    for begin, end in [(1, 0), (2592000, 2591999)]:
        configuration['ScheduledQueryConfiguration']['ScheduleConfiguration'].update(StartTimeOffset=begin, EndTimeOffset=end)
        api.put_log_alarm(**configuration)
        assert info(api)['ScheduledQueryConfiguration']['ScheduleConfiguration']['StartTimeOffset'] == begin
    saved_alarm = "SELECT json_extract(document,'$.ScheduledQueryConfiguration'),json_extract(document,'$.AlarmConfigurationUpdatedTimestamp'),json_extract(document,'$.Local.LogAlarmSince') FROM cloudwatch_alarms"
    with sqlite3.connect(database) as db:
        original = db.execute(saved_alarm).fetchone()
        query = db.execute('SELECT document,next_run FROM logs_scheduled_queries').fetchone()
    for changes in [dict(StartTimeOffset=0), dict(StartTimeOffset=2592001),
                    dict(EndTimeOffset=-1), dict(EndTimeOffset=2592000),
                    dict(ScheduleExpression='x'*257)]:
        invalid = copy.deepcopy(configuration)
        invalid['ScheduledQueryConfiguration']['ScheduleConfiguration'].update(changes)
        with pytest.raises(ClientError):
            api.put_log_alarm(**invalid)
        with sqlite3.connect(database) as db:
            assert db.execute(saved_alarm).fetchone() == original
            assert db.execute('SELECT document,next_run FROM logs_scheduled_queries').fetchone() == query
    # Unknown fields cannot be serialized by Botocore, so exercise the JSON wire shape.
    invalid = copy.deepcopy(configuration)
    invalid['ScheduledQueryConfiguration']['ScheduleConfiguration']['Unknown'] = 'value'
    response = requests.post(endpoint, headers={'X-Amz-Target':'GraniteServiceVersion20100801.PutLogAlarm',
        'Content-Type':'application/x-amz-json-1.1'}, json=invalid, timeout=10)
    assert response.status_code == 400 and 'Unknown ScheduleConfiguration member' in response.text
    with sqlite3.connect(database) as db:
        assert db.execute(saved_alarm).fetchone() == original
        assert db.execute('SELECT document,next_run FROM logs_scheduled_queries').fetchone() == query
