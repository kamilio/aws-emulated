"""Cron-driven Insights uses durable accepted query/config snapshots."""
import json
import sqlite3
import time

import pytest

from test_logs import client, setup
from test_logs_insights import put, rows
from test_logs_scheduled_delivery import history, trigger


def create(api, name, query="fields text | sort text asc"):
    return api.create_scheduled_query(name=name, queryLanguage="CWLI", queryString=query,
        logGroupIdentifiers=[name], scheduleExpression="cron(* * * * ? *)",
        executionRoleArn="arn:aws:iam::000000000000:role/query")["scheduledQueryArn"]


def test_scheduled_query_window_and_summary(emulator, name):
    _, endpoint, database = emulator()
    api = client(endpoint); setup(api, name)
    clock = int(time.time()) * 1000
    put(api, name, [{'text':'old'}], clock-100000)
    put(api, name, [{'text':'inside'}], clock-45000)
    put(api, name, [{'text':'new'}], clock-5000)
    arn = api.create_scheduled_query(name=name, queryLanguage='CWLI', queryString='fields text',
        logGroupIdentifiers=[name], scheduleExpression='cron(* * * * ? *)', startTimeOffset=60, endTimeOffset=30,
        executionRoleArn='arn:aws:iam::000000000000:role/query')['scheduledQueryArn']
    trigger(database)
    done = history(api, arn)
    assert done['executionStatus'] == 'Complete' and not done.get('destinations')
    assert [row['text'] for row in rows(api.get_query_results(queryId=done['queryId']))] == ['inside']
    detail = api.get_scheduled_query(identifier=arn)
    assert detail['lastExecutionStatus'] == 'Complete' and detail['lastTriggeredTime'] == done['triggeredTimestamp']
    listed = api.list_scheduled_queries()['scheduledQueries'][0]
    assert listed['lastExecutionStatus'] == 'Complete'
    with sqlite3.connect(database) as db:
        expires, created = db.execute('SELECT expires,created FROM logs_queries WHERE id=?', (done['queryId'],)).fetchone()
        assert expires-created >= 30*86400000
        assert json.loads(db.execute('SELECT runtime FROM logs_scheduled_query_history').fetchone()[0]) == {'phase':'done'}
        assert db.execute('SELECT next_run FROM logs_scheduled_queries').fetchone()[0] > int(time.time()*1000)


def test_accepted_scheduled_query_survives_restart_and_update(emulator, name):
    process, endpoint, database = emulator(); api = client(endpoint)
    setup(api, name); put(api, name, [{'text':'original'}])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER pause_insights BEFORE UPDATE OF status ON logs_queries WHEN NEW.status='Running' BEGIN SELECT RAISE(ABORT,'paused for restart'); END")
    arn = create(api, name)
    trigger(database)
    deadline = time.monotonic()+15
    while time.monotonic()<deadline:
        with sqlite3.connect(database) as db:
            accepted = db.execute('SELECT id FROM logs_scheduled_query_history').fetchone()
        if accepted: break
        time.sleep(.05)
    assert accepted
    api.update_scheduled_query(identifier=arn, state='DISABLED', queryLanguage='CWLI', queryString='fields @message',
        scheduleExpression='cron(* * * * ? *)', executionRoleArn='arn:aws:iam::000000000000:role/query')
    put(api, name, [{'text':'too-late'}])
    process.kill(); process.wait(timeout=15)
    with sqlite3.connect(database) as db: db.execute('DROP TRIGGER pause_insights')
    emulator()
    done=history(api,arn)
    assert done['queryId']==accepted[0] and done['executionStatus']=='Complete'
    assert [row['text'] for row in rows(api.get_query_results(queryId=accepted[0]))]==['original']
    assert api.get_scheduled_query(identifier=arn)['state']=='DISABLED'
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM logs_scheduled_query_history').fetchone()[0]==1
        assert db.execute('SELECT count(*) FROM logs_queries').fetchone()[0]==1


@pytest.mark.parametrize('query,group_exists', [('not_a_real_operator x',True), ('fields text',False), ('fields @message | unmask',True)])
def test_failed_scheduled_query_is_visible_and_does_not_block_others(emulator,name,query,group_exists):
    _,endpoint,database=emulator(); api=client(endpoint)
    if group_exists: setup(api,name)
    bad=create(api,name,query)
    setup(api,name+'-good'); put(api,name+'-good',[{'text':'ok'}])
    good=create(api,name+'-good')
    trigger(database)
    failed=history(api,bad);done=history(api,good)
    assert failed['executionStatus'] in ['Failed','InvalidQuery'] and failed['errorMessage']
    assert done['executionStatus']=='Complete'
    assert api.get_scheduled_query(identifier=bad)['lastExecutionStatus']==failed['executionStatus']
    listed={v['name']:v for v in api.list_scheduled_queries()['scheduledQueries']}
    assert listed[name]['lastExecutionStatus']==failed['executionStatus']
    assert listed[name+'-good']['lastExecutionStatus']=='Complete'


def test_scheduled_matched_count_precedes_result_limit(emulator, name):
    _, endpoint, database = emulator(); api = client(endpoint)
    setup(api, name)
    put(api, name, [{'level':'ERROR' if i % 2 else 'INFO', 'text':str(i)} for i in range(42)])
    arn = create(api, name, 'fields text | filter level = "ERROR" | limit 7')
    trigger(database)
    done = history(api, arn)
    result = api.get_query_results(queryId=done['queryId'])
    assert len(result['results']) == 7
    assert result['statistics']['recordsScanned'] == 42
    assert result['statistics']['recordsMatched'] == 21
