"""Suppression clocks and notification admission across separately running services."""
import json
import os
import sqlite3
import time

import pytest

from test_discovered_logs import services, until
from test_cloudwatch_suppression import setup, phase, payload, assert_empty
from test_cloudwatch_composite import set_state, info, history
from test_cloudwatch_discovered_alarms import pending, resume, decoded
from test_service_discovery import publish
from test_sns import messages


def stack(services,**options):
    _,sqs_endpoint,_=services('sqs');target,sns_endpoint,_=services('sns')
    process,endpoint,db=services('cloudwatch')
    s=setup(endpoint,endpoints={'sns':sns_endpoint,'sqs':sqs_endpoint},**options)
    return s,process,target,db


@pytest.mark.parametrize('fifo',[False,True])
def test_expired_extension_admission_survives_outage_and_independent_restarts(services,tmp_path,fifo):
    s,source,target,db=stack(services,wait=0,extension=2,fifo=fifo)
    set_state(s.api,'mute','ALARM');phase(s,'Alarm');set_state(s.api,'leaf','ALARM')
    assert not pending(db)
    set_state(s.api,'mute','OK');phase(s,'ExtensionPeriod')
    publish(tmp_path,{'cloudwatch':s.api.meta.endpoint_url})
    source.kill();source.wait(timeout=10);target.kill();target.wait(timeout=10)
    time.sleep(2.1);services('cloudwatch')
    until(lambda:pending(db) and pending(db)[0][2]>0)
    saved=pending(db)[0][4]
    with sqlite3.connect(db) as sql:
        assert sql.execute('SELECT pending_old FROM cloudwatch_alarm_suppression WHERE name="parent"').fetchone()[0] is None
    services('sns');resume(db)
    item,=decoded(s.sqs,s.url);assert item['Message']==saved
    assert json.loads(saved)['NewStateValue']=='ALARM'
    until(lambda:not pending(db));assert_empty(s)
    assert phase(s,None)['StateValue']=='ALARM'


@pytest.mark.parametrize('fifo',[False,True])
def test_released_action_ack_failure_replays_without_restarting_suppression(services,fifo):
    s,source,target,db=stack(services,wait=1,extension=1,fifo=fifo)
    with sqlite3.connect(db) as sql:sql.execute("CREATE TRIGGER refuse BEFORE DELETE ON cloudwatch_alarm_actions BEGIN SELECT RAISE(ABORT,'ack failed'); END")
    set_state(s.api,'leaf','ALARM');phase(s,'WaitPeriod');first,=decoded(s.sqs,s.url)
    until(lambda:pending(db) and pending(db)[0][2]>0)
    with sqlite3.connect(db) as sql:
        assert sql.execute('SELECT pending_old FROM cloudwatch_alarm_suppression WHERE name="parent"').fetchone()[0] is None
    # Once admitted, a notification keeps its payload and identity through a later maintenance window.
    set_state(s.api,'mute','ALARM');phase(s,'Alarm')
    source.kill();source.wait(timeout=10);target.kill();target.wait(timeout=10)
    with sqlite3.connect(db) as sql:sql.execute('DROP TRIGGER refuse')
    services('sns');services('cloudwatch');resume(db)
    until(lambda:not pending(db))
    if fifo:assert messages(s.sqs,s.url,wait=1)==[]
    else:
        item,=decoded(s.sqs,s.url);assert item['Message']==first['Message']
    assert phase(s,'Alarm')['StateValue']=='ALARM'
    assert sum(json.loads(v['HistoryData'])['actionState']=='Suppressed' for v in history(s.api,'parent',HistoryItemType='Action'))==1


def test_timer_release_failure_and_held_state_survive_restart(services):
    s,source,_,db=stack(services,wait=1,extension=1)
    with sqlite3.connect(db) as sql:sql.execute("CREATE TRIGGER refuse BEFORE INSERT ON cloudwatch_alarm_actions BEGIN SELECT RAISE(ABORT,'outbox failed'); END")
    set_state(s.api,'leaf','ALARM');phase(s,'WaitPeriod');time.sleep(2.1)
    source.kill();source.wait(timeout=10)
    with sqlite3.connect(db) as sql:
        assert sql.execute('SELECT pending_old FROM cloudwatch_alarm_suppression WHERE name="parent"').fetchone()[0]=='OK'
        sql.execute('DROP TRIGGER refuse')
    services('cloudwatch');phase(s,None);assert payload(s)['NewStateValue']=='ALARM'
    until(lambda:not pending(db));assert_empty(s)


def test_existing_unsuppressed_composite_upgrade_retains_pending_notifications(services,monkeypatch,tmp_path):
    legacy=os.environ.get('AWS_MOCK_LEGACY_COMPOSITE_BINARY')
    if not legacy:pytest.skip('Set AWS_MOCK_LEGACY_COMPOSITE_BINARY to exercise the actual pre-suppression upgrade')
    current=os.environ['AWS_MOCK_CLOUDWATCH_BINARY']
    monkeypatch.setenv('AWS_MOCK_CLOUDWATCH_BINARY',legacy)
    _,sqs_endpoint,_=services('sqs');_,sns_endpoint,_=services('sns');source,endpoint,db=services('cloudwatch')
    from test_sns import client
    from test_cloudwatch_discovered_alarms import topic
    from test_cloudwatch_composite import put,metric
    api=client(endpoint,'cloudwatch');sns=client(sns_endpoint,'sns');sqs=client(sqs_endpoint,'sqs');arn,url=topic(sns,sqs,'upgrade')
    publish(tmp_path,{'cloudwatch':endpoint});put(api,'parent','TRUE',AlarmActions=[arn]);until(lambda:pending(db) and pending(db)[0][2]>0)
    original=pending(db)[0][4];before=info(api,'parent')
    source.kill();source.wait(timeout=10)
    with sqlite3.connect(db) as sql:assert not sql.execute("SELECT 1 FROM sqlite_master WHERE name='cloudwatch_alarm_suppression'").fetchone()
    monkeypatch.setenv('AWS_MOCK_CLOUDWATCH_BINARY',current);services('cloudwatch');resume(db)
    assert decoded(sqs,url)[0]['Message']==original and info(api,'parent')==before
    metric(api,'mute');set_state(api,'mute','ALARM')
    put(api,'parent','TRUE',AlarmActions=[arn],ActionsSuppressor='mute',ActionsSuppressorWaitPeriod=0,ActionsSuppressorExtensionPeriod=0)
    assert info(api,'parent')['ActionsSuppressedBy']=='Alarm'
