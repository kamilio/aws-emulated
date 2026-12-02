"""Composite alarm notifications retain their original identity across process boundaries."""
import json
import os
import sqlite3
from pathlib import Path

import pytest

from test_autoscaling_discovered_ec2 import independent, group
from test_cloudwatch_discovered_autoscaling import scaling, policy
from test_cloudwatch_alarms import request
from test_discovered_logs import services, until
from test_cloudwatch_composite import put, info, metric, set_state, history
from test_cloudwatch_discovered_alarms import topic, pending, resume, decoded
from test_sns import client, messages
from test_sns_signatures import verify
from test_service_discovery import publish
from test_firehose_discovered_s3 import rows


def stack(services, fifo):
    _,endpoint,_=services('sqs');sqs=client(endpoint,'sqs')
    target,endpoint,_=services('sns');sns=client(endpoint,'sns')
    arn,url=topic(sns,sqs,'composite.fifo' if fifo else 'composite')
    source,endpoint,db=services('cloudwatch');api=client(endpoint,'cloudwatch')
    metric(api,'leaf')
    return source,target,api,sqs,db,arn,url


@pytest.mark.parametrize('fifo',[False,True])
def test_outage_restart_delete_recreate_preserve_notification_type(services,tmp_path,fifo):
    source,target,api,sqs,db,arn,url=stack(services,fifo)
    publish(tmp_path,{'cloudwatch':api.meta.endpoint_url})
    put(api,'parent','ALARM(leaf)',AlarmActions=[arn],OKActions=[arn])
    set_state(api,'leaf','ALARM')
    until(lambda:len(pending(db))==2 and pending(db)[0][2]>0)
    saved=[p[4] for p in pending(db)]
    api.delete_alarms(AlarmNames=['parent']);metric(api,'parent')
    source.kill();source.wait(timeout=10);target.kill();target.wait(timeout=10)
    services('sns');services('cloudwatch');resume(db)
    received=decoded(sqs,url,count=2)
    assert [r['Message'] for r in received]==saved
    for r in received:verify(r)
    assert [json.loads(r['Message'])['NewStateValue'] for r in received]==['OK','ALARM']
    assert json.loads(received[1]['Message'])['TriggeringChildren'][0]['State']['Value']=='ALARM'
    until(lambda:not pending(db))
    records=history(api,'parent',HistoryItemType='Action')
    assert sum(json.loads(r['HistoryData'])['actionState']=='Succeeded' for r in records)==2
    assert all(r['AlarmType']=='CompositeAlarm' for r in records)
    assert api.describe_alarm_history(AlarmName='parent',HistoryItemType='Action')['AlarmHistoryItems']==[]
    assert not rows(db,"SELECT 1 FROM sqlite_master WHERE name IN ('sns_topics','queues')")


@pytest.mark.parametrize('fifo',[False,True])
def test_failed_ack_retry_keeps_child_snapshot_and_original_type(services,fifo):
    source,target,api,sqs,db,arn,url=stack(services,fifo)
    with sqlite3.connect(db) as sql:sql.execute("CREATE TRIGGER refuse BEFORE DELETE ON cloudwatch_alarm_actions BEGIN SELECT RAISE(ABORT,'ack unavailable'); END")
    put(api,'parent','TRUE',AlarmActions=[arn])
    first,=decoded(sqs,url);until(lambda:pending(db) and pending(db)[0][2]>0)
    set_state(api,'leaf','ALARM');api.delete_alarms(AlarmNames=['parent'])
    metric(api,'parent')
    source.kill();source.wait(timeout=10);target.kill();target.wait(timeout=10)
    with sqlite3.connect(db) as sql:sql.execute('DROP TRIGGER refuse')
    services('sns');services('cloudwatch');resume(db)
    until(lambda:not pending(db))
    result=decoded(sqs,url) if not fifo else messages(sqs,url,wait=1)
    if fifo:assert result==[]
    else:assert result[0]['Message']==first['Message']
    records=history(api,'parent',HistoryItemType='Action')
    assert json.loads(records[0]['HistoryData'])['actionState']=='Succeeded'
    assert all(r['AlarmType']=='CompositeAlarm' for r in records)


def test_remote_binding_survives_adding_sns_and_removing_discovery(services,tmp_path):
    source,target,api,sqs,db,arn,url=stack(services,False)
    publish(tmp_path,{'cloudwatch':api.meta.endpoint_url})
    put(api,'parent','FALSE',OKActions=[arn])
    until(lambda:pending(db) and pending(db)[0][2]>0)
    source.kill();source.wait(timeout=10)
    binary=Path(os.environ['AWS_MOCK_BINARY']).resolve()
    # Use the combined executable directly: the services helper intentionally accepts one advertised service.
    import subprocess
    with (tmp_path/'combined.log').open('w') as output:
        process=subprocess.Popen([str(binary),'--bind',api.meta.endpoint_url.removeprefix('http://'),'--data',str(db)],stdout=output,stderr=output)
    try:
        until(lambda:healthy(api))
        assert rows(db,'SELECT remote_sns FROM cloudwatch_alarms WHERE name="parent"')==[(1,)]
        assert len(pending(db))==1
        put(api,'parent','TRUE',AlarmActions=[arn])
        assert len(pending(db))==2
    finally:process.terminate();process.wait(timeout=15)
    services('cloudwatch');resume(db)
    assert [json.loads(v['Message'])['NewStateValue'] for v in decoded(sqs,url,count=2)]==['OK','ALARM']


def healthy(api):
    try:return bool(api.describe_alarms(AlarmTypes=['CompositeAlarm'])['CompositeAlarms'])
    except Exception:return False


def test_actual_legacy_metric_history_upgrade(services,monkeypatch):
    configured=os.environ.get('AWS_MOCK_LEGACY_CLOUDWATCH_BINARY')
    if not configured:pytest.skip('Set AWS_MOCK_LEGACY_CLOUDWATCH_BINARY to test the real schema upgrade')
    legacy=Path(configured).resolve()
    assert legacy.is_file()
    current=os.environ['AWS_MOCK_CLOUDWATCH_BINARY']
    monkeypatch.setenv('AWS_MOCK_CLOUDWATCH_BINARY',str(legacy))
    source,endpoint,db=services('cloudwatch');api=client(endpoint,'cloudwatch')
    metric(api,'old');set_state(api,'old','ALARM')
    before=api.describe_alarm_history(AlarmName='old')['AlarmHistoryItems']
    source.kill();source.wait(timeout=10)
    assert 'alarm_type' not in [r[1] for r in rows(db,'PRAGMA table_info(cloudwatch_alarm_history)')]
    monkeypatch.setenv('AWS_MOCK_CLOUDWATCH_BINARY',current);services('cloudwatch')
    assert api.describe_alarm_history(AlarmName='old')['AlarmHistoryItems']==before
    put(api,'parent','ALARM(old)');assert info(api,'parent')['StateValue']=='ALARM'
    assert history(api,'old')==[]
    assert history(api,'parent')[0]['AlarmType']=='CompositeAlarm'



def test_metric_scaling_action_retains_type_after_composite_recreation(scaling,services,emulator):
    s=scaling;arn=policy(s)
    s.process.kill();s.process.wait(timeout=10)
    s.cw.put_metric_alarm(**request('reused',TreatMissingData='ignore',AlarmActions=[arn]))
    set_state(s.cw,'reused','ALARM')
    until(lambda:pending(s.cd) and pending(s.cd)[0][2]>0)
    s.cw.delete_alarms(AlarmNames=['reused']);put(s.cw,'reused','TRUE')
    # Retry while the destination is still unavailable, after the name has changed type.
    with sqlite3.connect(s.cd) as sql:sql.execute('UPDATE cloudwatch_alarm_actions SET available=0,last_error=NULL')
    until(lambda:pending(s.cd)[0][2]>=2)
    assert history(s.cw,'reused',HistoryItemType='Action')==[]
    emulator(*s.args,executable=s.binary);resume(s.cd)
    until(lambda:not pending(s.cd))
    assert group(s.api)['DesiredCapacity']==1
    records=s.cw.describe_alarm_history(AlarmName='reused',HistoryItemType='Action')['AlarmHistoryItems']
    assert json.loads(records[0]['HistoryData'])['actionState']=='Succeeded'
    assert all(r['AlarmType']=='MetricAlarm' for r in records)
    assert history(s.cw,'reused',HistoryItemType='Action')==[]
