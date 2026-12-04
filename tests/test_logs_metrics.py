import datetime as dt
import json
import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_logs import client, setup
from test_cloudwatch_metrics import client as metrics
from test_cloudwatch_alarms import recent, state
from test_sns import client as service, queue, messages


def definition(group='application', name='errors', pattern='ERROR', **transform):
    return dict(logGroupName=group, filterName=name, filterPattern=pattern,
        metricTransformations=[dict(metricName='Errors', metricNamespace='Application', metricValue='1', **transform)])


def put(api, values, at=None, group='application'):
    at = at or int(recent().timestamp()*1000)
    return api.put_log_events(logGroupName=group, logStreamName='app', logEvents=[{'timestamp':at+i, 'message':value} for i,value in enumerate(values)])


def points(api, name='Errors', dimensions=None, unit=None):
    args = dict(Namespace='Application', MetricName=name, StartTime=dt.datetime.now(dt.timezone.utc)-dt.timedelta(minutes=10),
        EndTime=dt.datetime.now(dt.timezone.utc)+dt.timedelta(minutes=1), Period=60, Statistics=['Sum','SampleCount','Minimum','Maximum'], Dimensions=dimensions or [])
    if unit: args['Unit'] = unit
    return api.get_metric_statistics(**args)['Datapoints']


def test_filters_create_update_pagination_scope_and_group_deletion(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    for group in ['application', 'other']: setup(api, group)
    for name in ['c', 'a', 'b']: api.put_metric_filter(**definition(name=name))
    api.put_metric_filter(**definition(group='other',name='a'))
    assert api.describe_log_groups(logGroupNamePrefix='application')['logGroups'][0]['metricFilterCount'] == 3
    pages = list(api.get_paginator('describe_metric_filters').paginate(logGroupName='application',PaginationConfig={'PageSize':1}))
    assert [f['filterName'] for p in pages for f in p['metricFilters']] == ['a','b','c']
    with pytest.raises(ClientError): api.describe_metric_filters(logGroupName='other',nextToken=pages[0]['nextToken'])
    assert len(api.describe_metric_filters(metricNamespace='Application',metricName='Errors')['metricFilters']) == 4
    assert api.describe_metric_filters(metricNamespace='Other',metricName='Errors')['metricFilters'] == []
    first = pages[0]['metricFilters'][0]['creationTime']
    api.put_metric_filter(**definition(name='a',pattern='WARN'))
    saved = api.describe_metric_filters(logGroupName='application',filterNamePrefix='a')['metricFilters'][0]
    assert saved['creationTime'] == first and saved['filterPattern'] == 'WARN'
    for other in [client(endpoint,region='eu-west-1'),client(endpoint,account='123456789012')]:
        assert other.describe_metric_filters()['metricFilters'] == []
        with pytest.raises(ClientError): other.delete_metric_filter(logGroupName='application',filterName='a')
    process.kill();process.wait(timeout=10);emulator()
    assert len(api.describe_metric_filters()['metricFilters']) == 4
    api.delete_metric_filter(logGroupName='application',filterName='a')
    api.delete_log_group(logGroupName='application')
    assert len(api.describe_metric_filters()['metricFilters']) == 1
    with pytest.raises(ClientError): api.delete_metric_filter(logGroupName='other',filterName='missing')


def test_ingested_logs_create_metrics_and_alarm_notifications(emulator):
    process, endpoint, _ = emulator()
    api, cw = client(endpoint), metrics(endpoint)
    setup(api,'application')
    put(api,['ERROR before filter creation'])
    api.put_metric_filter(**definition())
    sns, sqs = service(endpoint,'sns'),service(endpoint,'sqs')
    topic = sns.create_topic(Name='log-alarms')['TopicArn']
    url, arn = queue(sqs,'log-alarms')
    sns.subscribe(TopicArn=topic,Protocol='sqs',Endpoint=arn)
    cw.put_metric_alarm(AlarmName='errors',Namespace='Application',MetricName='Errors',Statistic='Sum',Period=60,
        EvaluationPeriods=1,ComparisonOperator='GreaterThanThreshold',Threshold=1,AlarmActions=[topic])
    put(api,['INFO healthy','ERROR first','ERROR second'])
    result = points(cw)
    assert len(result) == 1 and result[0]['Sum'] == 2 and result[0]['SampleCount'] == 2
    state(cw,'ALARM','errors')
    delivered = messages(sqs,url,wait=5)
    assert len(delivered) == 1 and json.loads(json.loads(delivered[0]['Body'])['Message'])['AlarmName'] == 'errors'
    process.kill();process.wait(timeout=10);emulator()
    assert points(cw)[0]['Sum'] == 2
    assert messages(sqs,url,wait=1) == []
    api.delete_log_group(logGroupName='application')
    assert points(cw)[0]['Sum'] == 2


@pytest.mark.parametrize('pattern,expression,dimension,logs',[
    ('{ $.level = "ERROR" && $.amount = * && $.region = * }','$.amount','$.region',[
        '{"level":"ERROR","amount":3,"region":"eu"}', '{"level":"ERROR","amount":"2.5","region":"eu"}',
        '{"level":"ERROR","amount":"bad","region":"eu"}', '{"level":"INFO","amount":99,"region":"eu"}',
        '{"level":"ERROR","amount":1,"region":{}}']),
    ('[level = ERROR, amount, region]','$amount','$region',['ERROR 3 eu','ERROR 2.5 eu','ERROR bad eu','INFO 99 eu']),
    ('[level = ERROR, amount, region]','$2','$3',['ERROR 3 eu','ERROR 2.5 eu','ERROR bad eu','INFO 99 eu']),
    ("{ $.['level.name'] = ERROR && $.values[0] = * && $.region = * }",'$.values[0]','$.region',[
        '{"level.name":"ERROR","values":[3],"region":"eu"}', '{"level.name":"ERROR","values":[2.5],"region":"eu"}']),
])
def test_structured_extraction_dimensions_and_units(emulator,pattern,expression,dimension,logs):
    _, endpoint, _ = emulator(); api,cw = client(endpoint),metrics(endpoint); setup(api,'application')
    config = definition(pattern=pattern,dimensions={'Region':dimension},unit='Count')
    config['metricTransformations'][0]['metricValue'] = expression
    api.put_metric_filter(**config)
    put(api,logs)
    result = points(cw,dimensions=[{'Name':'Region','Value':'eu'}],unit='Count')
    assert len(result) == 1 and result[0]['Sum'] == 5.5 and result[0]['SampleCount'] == 2
    assert points(cw) == []
    assert points(cw,dimensions=[{'Name':'Region','Value':'eu'}],unit='Bytes') == []


def test_defaults_rejected_events_and_invalid_filters_are_atomic(emulator):
    _, endpoint, _ = emulator(); api,cw = client(endpoint),metrics(endpoint); setup(api,'application')
    api.put_metric_filter(**definition(defaultValue=0))
    put(api,['INFO normal','ERROR bad'])
    result = points(cw)[0]
    assert result['Sum'] == 1 and result['Minimum'] == 0 and result['SampleCount'] == 2
    rejected = put(api,['ERROR expired'],at=int((time.time()-15*86400)*1000))
    assert 'rejectedLogEventsInfo' in rejected
    assert points(cw)[0]['Sum'] == 1
    invalids = [definition(pattern='{'), definition(dimensions={'Region':'$.region'}),definition(defaultValue=0,dimensions={'Region':'$.region'}),
        definition(unit='invalid'),dict(definition(),metricTransformations=[{'metricNamespace':'bad\nnamespace','metricName':'Errors','metricValue':'1'}]),dict(definition(),metricTransformations=[]),dict(definition(),applyOnTransformedLogs=True)]
    for config in invalids:
        with pytest.raises(ClientError): api.put_metric_filter(**config)
        assert api.describe_metric_filters()['metricFilters'][0]['filterPattern'] == 'ERROR'
    with pytest.raises(ClientError): api.describe_metric_filters(metricName='Errors')


def test_log_and_metric_writes_rollback_together(emulator):
    process,endpoint,state_file=emulator();api,cw=client(endpoint),metrics(endpoint);setup(api,'application')
    api.put_metric_filter(**definition())
    with sqlite3.connect(state_file) as db:
        db.execute("CREATE TRIGGER fail_metric BEFORE INSERT ON cloudwatch_samples BEGIN SELECT RAISE(ABORT,'injected sample write failure'); END")
    with pytest.raises(ClientError): put(api,['ERROR rollback'])
    assert api.get_log_events(logGroupName='application',logStreamName='app')['events'] == []
    assert points(cw) == []
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(state_file) as db:
        assert db.execute('SELECT count(*) FROM logs_metric_pending').fetchone()[0] == 0
        db.execute('DROP TRIGGER fail_metric')
    emulator();put(api,['ERROR retry'])
    assert points(cw)[0]['Sum'] == 1


def test_logs_only_retains_pending_metrics_across_restart_and_deletion(emulator):
    binary=os.environ.get('AWS_MOCK_LOGS_ONLY_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_LOGS_ONLY_BINARY')
    process,endpoint,state_file=emulator(executable=binary);api=client(endpoint);setup(api,'application')
    api.put_metric_filter(**definition())
    put(api,['ERROR queued'])
    process.kill();process.wait(timeout=10)
    process,_,_=emulator(executable=binary)
    api.delete_log_group(logGroupName='application')
    with sqlite3.connect(state_file) as db:
        assert db.execute('SELECT count(*) FROM logs_metric_pending').fetchone()[0] == 1
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='cloudwatch_samples'").fetchall()
    process.terminate();process.wait(timeout=15)
    process,_,_=emulator();cw=metrics(endpoint)
    deadline=time.monotonic()+5
    while not points(cw) and time.monotonic()<deadline: time.sleep(.05)
    assert points(cw)[0]['Sum'] == 1
    process.kill();process.wait(timeout=10);emulator()
    assert points(cw)[0]['Sum'] == 1


def test_defaults_and_matches_each_contribute_across_batches_and_restart(emulator):
    process,endpoint,_=emulator();api,cw=client(endpoint),metrics(endpoint);setup(api,'application')
    api.put_metric_filter(**definition(defaultValue=7))
    at=int(recent().timestamp()*1000)
    put(api,['INFO first','INFO second'],at=at)
    put(api,['INFO third'],at=at+3)
    assert points(cw)[0]['Sum'] == 21 and points(cw)[0]['SampleCount'] == 3
    process.kill();process.wait(timeout=10);emulator()
    put(api,['ERROR later'],at=at+4)
    assert points(cw)[0]['Sum'] == 22 and points(cw)[0]['SampleCount'] == 4
    put(api,['INFO after match'],at=at+5)
    assert points(cw)[0]['Sum'] == 29 and points(cw)[0]['SampleCount'] == 5
    put(api,['ERROR another'],at=at+6)
    assert points(cw)[0]['Sum'] == 30 and points(cw)[0]['SampleCount'] == 6


def test_logs_only_preserves_an_already_published_default(emulator):
    binary=os.environ.get('AWS_MOCK_LOGS_ONLY_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_LOGS_ONLY_BINARY')
    process,endpoint,_=emulator();api,cw=client(endpoint),metrics(endpoint);setup(api,'application')
    api.put_metric_filter(**definition(defaultValue=7))
    at=int(recent().timestamp()*1000)
    put(api,['INFO default'],at=at)
    assert points(cw)[0]['Sum']==7
    process.kill();process.wait(timeout=10)
    process,_,_=emulator(executable=binary)
    put(api,['ERROR measured'],at=at+1)
    process.kill();process.wait(timeout=10)
    emulator()
    deadline=time.monotonic()+5
    while points(cw)[0]['Sum']!=8 and time.monotonic()<deadline:time.sleep(.05)
    assert points(cw)[0]['Sum']==8 and points(cw)[0]['SampleCount']==2


def test_regex_filter_quota_and_declared_fields(emulator):
    _,endpoint,_=emulator();api=client(endpoint);setup(api,'application')
    for index in range(5):api.put_metric_filter(**definition(name=str(index),pattern='%ERROR%'))
    with pytest.raises(ClientError,match='LimitExceededException'):api.put_metric_filter(**definition(name='sixth',pattern='%WARN%'))
    api.put_metric_filter(**definition(name='0',pattern='%WARN%'))
    api.delete_metric_filter(logGroupName='application',filterName='1')
    api.put_metric_filter(**definition(name='sixth',pattern='%WARN%'))
    config=definition(name='json',pattern='{ $.level = ERROR }')
    config['metricTransformations'][0]['metricValue']='$.undeclared'
    with pytest.raises(ClientError):api.put_metric_filter(**config)
    assert len(api.describe_metric_filters()['metricFilters'])==5


def test_missing_extracted_value_uses_default_per_event_but_invalid_numbers_are_skipped(emulator):
    _,endpoint,_=emulator();api,cw=client(endpoint),metrics(endpoint);setup(api,'application')
    at=int(recent().timestamp()*1000)
    config=definition(pattern='{ $.amount = * || $.message = * }',defaultValue=7)
    config['metricTransformations'][0]['metricValue']='$.amount'
    api.put_metric_filter(**config)
    put(api,['{"message":"missing amount"}','{"message":"still missing"}'],at=at)
    assert points(cw)[0]['Sum']==14 and points(cw)[0]['SampleCount']==2
    put(api,['{"amount":"invalid"}'],at=at)
    assert points(cw)[0]['Sum']==14
    put(api,['{"amount":3}'],at=at)
    assert points(cw)[0]['Sum']==17 and points(cw)[0]['SampleCount']==3


def test_system_dimensions_validation_updates_and_restart(emulator):
    process,endpoint,_=emulator();api,cw=client(endpoint),metrics(endpoint);setup(api,'application')
    at=int(recent().timestamp()*1000)
    config=dict(definition(defaultValue=7),emitSystemFieldDimensions=['@aws.region','@aws.account'])
    api.put_metric_filter(**config)
    saved=api.describe_metric_filters()['metricFilters'][0]
    assert saved['emitSystemFieldDimensions']==config['emitSystemFieldDimensions']
    invalids=[dict(config,emitSystemFieldDimensions=['@aws.account','@aws.account']),
        dict(config,emitSystemFieldDimensions=['@aws.unknown']),
        dict(definition(pattern='{ $.a = * || $.b = * }',dimensions={'A':'$.a','B':'$.b'}),emitSystemFieldDimensions=['@aws.account','@aws.region']),
        dict(definition(pattern='{ $.a = * }',dimensions={'@aws.account':'$.a'}),emitSystemFieldDimensions=['@aws.account'])]
    for invalid in invalids:
        with pytest.raises(ClientError,match='InvalidParameterException'):api.put_metric_filter(**invalid)
        assert api.describe_metric_filters()['metricFilters'][0]==saved
    put(api,['ERROR scoped','INFO default'],at=at)
    dimensions=[{'Name':'@aws.account','Value':'000000000000'},{'Name':'@aws.region','Value':'us-east-1'}]
    assert points(cw,dimensions=dimensions)[0]['Sum']==1
    assert points(cw)[0]['Sum']==7
    process.kill();process.wait(timeout=10);emulator()
    assert api.describe_metric_filters()['metricFilters'][0]==saved
    put(api,['ERROR after restart'],at=at)
    assert points(cw,dimensions=list(reversed(dimensions)))[0]['SampleCount']==2
    api.put_metric_filter(**dict(config,emitSystemFieldDimensions=['@aws.region']))
    put(api,['ERROR after update'],at=at)
    assert points(cw,dimensions=[dimensions[1]])[0]['Sum']==1
    api.put_metric_filter(**definition(defaultValue=7))
    assert 'emitSystemFieldDimensions' not in api.describe_metric_filters()['metricFilters'][0]
    put(api,['ERROR no dimensions'],at=at)
    assert points(cw)[0]['Sum']==8 and points(cw)[0]['SampleCount']==2


def test_system_dimensions_with_extraction_fallback_and_incomplete_ordinary_dimensions(emulator):
    _,endpoint,_=emulator();api,cw=client(endpoint),metrics(endpoint);setup(api,'application')
    at=int(recent().timestamp()*1000)
    config=dict(definition(pattern='{ $.amount = * || $.message = * }',defaultValue=7),emitSystemFieldDimensions=['@aws.region'])
    config['metricTransformations'][0]['metricValue']='$.amount'
    api.put_metric_filter(**config)
    put(api,['{"message":"matching but missing value"}','{"message":"matching null","amount":null}','{"amount":"invalid"}','{"unmatched":true}'],at=at)
    region=[{'Name':'@aws.region','Value':'us-east-1'}]
    assert points(cw,dimensions=region)[0]['Sum']==14 and points(cw,dimensions=region)[0]['SampleCount']==2
    assert points(cw)[0]['Sum']==7
    config=dict(definition(pattern='{ $.a = * || $.b = * }',dimensions={'A':'$.a','B':'$.b'}),emitSystemFieldDimensions=['@aws.region'])
    api.put_metric_filter(**config)
    put(api,['{"a":"one","b":"two"}','{"a":"one"}','{"b":"two"}'],at=at)
    assert points(cw,dimensions=region)[0]['Sum']==16 and points(cw,dimensions=region)[0]['SampleCount']==4
    assert points(cw,dimensions=[{'Name':'B','Value':'two'},*region,{'Name':'A','Value':'one'}])[0]['Sum']==1
    assert points(cw,dimensions=[*region,{'Name':'A','Value':'one'}])==[]


def test_legacy_local_replacement_queue_survives_upgrade(emulator):
    legacy=os.environ.get('AWS_MOCK_METRICS_LEGACY_BINARY')
    logs_only=os.environ.get('AWS_MOCK_LOGS_LEGACY_BINARY')
    if not legacy or not logs_only:pytest.skip('Set legacy metrics and Logs executables')
    process,endpoint,db=emulator(executable=legacy);api,cw=client(endpoint),metrics(endpoint);setup(api,'application')
    api.put_metric_filter(**definition(defaultValue=7))
    at=int(recent().timestamp()*1000);put(api,['INFO old default'],at=at)
    assert points(cw)[0]['Sum']==7
    process.kill();process.wait(timeout=10)
    process,_,_=emulator(executable=logs_only);put(api,['ERROR old replacement'],at=at+1)
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(db) as sql:
        queued=[json.loads(row[0]) for row in sql.execute('SELECT document FROM logs_metric_pending ORDER BY id')]
    assert len(queued)==2 and 'RemoveSample' in queued[0]
    emulator()
    deadline=time.monotonic()+5
    while points(cw)[0]['Sum']!=1 and time.monotonic()<deadline:time.sleep(.05)
    assert points(cw)[0]['Sum']==1 and points(cw)[0]['SampleCount']==1
    put(api,['INFO new default'],at=at+2)
    assert points(cw)[0]['Sum']==8 and points(cw)[0]['SampleCount']==2
