"""Real-time composite suppression, following the six AWS monitoring guide examples."""
import json
import sqlite3
import time
from types import SimpleNamespace

import botocore.model
import pytest
from botocore.exceptions import ClientError

from test_cloudwatch_composite import info, metric, set_state, history, put
from test_cloudwatch_discovered_alarms import decoded, topic
from test_discovered_logs import until
from test_sns import client, messages


def setup(endpoint, *, endpoints=None, wait=2, extension=3, fifo=False):
    endpoints=endpoints or {}
    api=client(endpoint,'cloudwatch');sns=client(endpoints.get('sns',endpoint),'sns');sqs=client(endpoints.get('sqs',endpoint),'sqs')
    arn,url=topic(sns,sqs,'suppression.fifo' if fifo else 'suppression')
    metric(api,'leaf');metric(api,'mute');set_state(api,'leaf','OK');set_state(api,'mute','OK')
    config=dict(AlarmName='parent',AlarmRule='ALARM(leaf)',ActionsSuppressor='mute',ActionsSuppressorWaitPeriod=wait,ActionsSuppressorExtensionPeriod=extension,
        AlarmActions=[arn],OKActions=[arn],InsufficientDataActions=[arn])
    api.put_composite_alarm(**config,ActionsEnabled=False)
    api.enable_alarm_actions(AlarmNames=['parent'])
    return SimpleNamespace(api=api,sns=sns,sqs=sqs,arn=arn,url=url,config=config)


def phase(s, expected, timeout=8):
    def check():
        alarm=info(s.api,'parent')
        return alarm if alarm.get('ActionsSuppressedBy')==expected else None
    return until(check,timeout)


def payload(s):
    item,=decoded(s.sqs,s.url)
    return json.loads(item['Message'])


def assert_empty(s):
    assert messages(s.sqs,s.url,wait=0)==[]


@pytest.mark.parametrize('protocol',['json','query','smithy-rpc-v2-cbor'])
def test_wait_expiry_cli_shape_and_zero_periods(emulator,monkeypatch,protocol):
    monkeypatch.setattr(botocore.model,'PRIORITY_ORDERED_SUPPORTED_PROTOCOLS',[protocol,*botocore.model.PRIORITY_ORDERED_SUPPORTED_PROTOCOLS])
    _,endpoint,_=emulator();s=setup(endpoint)
    set_state(s.api,'leaf','ALARM');alarm=phase(s,'WaitPeriod')
    assert alarm['StateValue']=='ALARM' and 'wait period' in alarm['ActionsSuppressedReason']
    assert alarm['ActionsSuppressorWaitPeriod']==2 and alarm['ActionsSuppressorExtensionPeriod']==3
    assert_empty(s)
    phase(s,None);message=payload(s)
    assert message['NewStateValue']=='ALARM' and message['OldStateValue']=='OK'
    changed=alarm['StateTransitionedTimestamp'].timestamp()
    from datetime import datetime
    assert abs(datetime.fromisoformat(message['StateChangeTime']).timestamp()-changed)<.002
    actions=history(s.api,'parent',HistoryItemType='Action')
    assert [json.loads(a['HistoryData'])['actionState'] for a in actions]==['Succeeded','Suppressed']
    before=info(s.api,'parent');time.sleep(1.05);assert info(s.api,'parent')==before;assert_empty(s)
    s.config.update(ActionsSuppressorWaitPeriod=0,ActionsSuppressorExtensionPeriod=0)
    s.api.put_composite_alarm(**s.config)
    set_state(s.api,'leaf','OK');assert phase(s,None)['StateValue']=='OK'
    assert payload(s)['NewStateValue']=='OK'
    set_state(s.api,'mute','ALARM');phase(s,'Alarm');set_state(s.api,'leaf','ALARM');assert_empty(s)
    set_state(s.api,'mute','OK');phase(s,None);assert payload(s)['NewStateValue']=='ALARM'


def test_wait_restarts_on_ok_and_only_current_state_is_released(emulator):
    _,endpoint,db=emulator();s=setup(endpoint,wait=3)
    set_state(s.api,'leaf','ALARM');phase(s,'WaitPeriod')
    time.sleep(1.2);set_state(s.api,'leaf','OK');phase(s,'WaitPeriod')
    with sqlite3.connect(db) as sql:started=sql.execute('SELECT started FROM cloudwatch_alarm_suppression WHERE name="parent"').fetchone()[0]
    assert abs(started-info(s.api,'parent')['StateTransitionedTimestamp'].timestamp())<.001
    time.sleep(1.9);phase(s,'WaitPeriod');assert_empty(s)
    phase(s,None);message=payload(s)
    assert message['NewStateValue']=='OK' and message['OldStateValue']=='ALARM'
    assert_empty(s)


def test_alarm_extension_and_state_change_replaces_extension(emulator):
    _,endpoint,_=emulator();s=setup(endpoint,wait=2,extension=30)
    set_state(s.api,'leaf','ALARM');phase(s,'WaitPeriod')
    set_state(s.api,'mute','ALARM');phase(s,'Alarm');time.sleep(2.1);assert_empty(s)
    # Composite state continues to change while its actions are muted.
    set_state(s.api,'leaf','OK');assert phase(s,'Alarm')['StateValue']=='OK'
    set_state(s.api,'leaf','ALARM');phase(s,'Alarm')
    set_state(s.api,'mute','OK');phase(s,'ExtensionPeriod')
    set_state(s.api,'leaf','OK');phase(s,'WaitPeriod');assert_empty(s)
    phase(s,None);assert payload(s)['NewStateValue']=='OK'
    assert_empty(s)


def test_extension_expiry_and_reentering_alarm_discard_old_deadline(emulator):
    _,endpoint,_=emulator();s=setup(endpoint,wait=0,extension=2)
    set_state(s.api,'mute','ALARM');phase(s,'Alarm');set_state(s.api,'leaf','ALARM');assert_empty(s)
    set_state(s.api,'mute','OK');phase(s,'ExtensionPeriod')
    time.sleep(.8);set_state(s.api,'mute','ALARM');phase(s,'Alarm');time.sleep(1.4);assert_empty(s)
    set_state(s.api,'mute','INSUFFICIENT_DATA');phase(s,'ExtensionPeriod')
    phase(s,None);assert payload(s)['NewStateValue']=='ALARM'
    # A later maintenance period without a composite transition does not repeat the action.
    set_state(s.api,'mute','ALARM');phase(s,'Alarm');set_state(s.api,'mute','OK');phase(s,'ExtensionPeriod')
    phase(s,None);assert_empty(s)


def test_wait_survives_restart_and_identical_updates_do_not_extend_it(emulator):
    process,endpoint,db=emulator();s=setup(endpoint,wait=3)
    set_state(s.api,'leaf','ALARM');phase(s,'WaitPeriod')
    with sqlite3.connect(db) as sql:before=sql.execute('SELECT phase,started,pending_old FROM cloudwatch_alarm_suppression WHERE name="parent"').fetchone()
    s.api.put_composite_alarm(**s.config)
    with sqlite3.connect(db) as sql:assert sql.execute('SELECT phase,started,pending_old FROM cloudwatch_alarm_suppression WHERE name="parent"').fetchone()==before
    process.kill();process.wait(timeout=10);time.sleep(3.1);emulator()
    phase(s,None);assert payload(s)['NewStateValue']=='ALARM'
    assert_empty(s)


def test_configuration_replaces_suppressor_periods_and_current_actions(emulator):
    _,endpoint,_=emulator();s=setup(endpoint,wait=60)
    metric(s.api,'second');set_state(s.api,'second','OK')
    set_state(s.api,'leaf','ALARM');phase(s,'WaitPeriod')
    second_arn=s.api.describe_alarms(AlarmNames=['second'])['MetricAlarms'][0]['AlarmArn']
    s.config['ActionsSuppressor']=second_arn;s.api.put_composite_alarm(**s.config)
    phase(s,None);assert payload(s)['NewStateValue']=='ALARM'
    set_state(s.api,'leaf','OK');phase(s,'WaitPeriod')
    # Updating a duration uses its original start, so shortening to zero releases promptly.
    s.config['ActionsSuppressorWaitPeriod']=0;s.api.put_composite_alarm(**s.config)
    phase(s,None);assert payload(s)['NewStateValue']=='OK'
    s.config['ActionsSuppressorWaitPeriod']=60;s.api.put_composite_alarm(**s.config)
    set_state(s.api,'leaf','ALARM');phase(s,'WaitPeriod')
    new_topic,new_url=topic(s.sns,s.sqs,'updated')
    s.config.update(AlarmActions=[new_topic]);s.api.put_composite_alarm(**s.config)
    # Removing suppression releases the current action configuration once.
    for field in ['ActionsSuppressor','ActionsSuppressorWaitPeriod','ActionsSuppressorExtensionPeriod']:s.config.pop(field)
    s.api.put_composite_alarm(**s.config);phase(s,None)
    assert json.loads(decoded(s.sqs,new_url)[0]['Message'])['NewStateValue']=='ALARM';assert_empty(s)
    assert 'ActionsSuppressor' not in info(s.api,'parent')


def test_disabling_or_deleting_cancels_held_actions(emulator):
    _,endpoint,db=emulator();s=setup(endpoint,wait=60)
    set_state(s.api,'leaf','ALARM');phase(s,'WaitPeriod')
    s.api.disable_alarm_actions(AlarmNames=['parent'])
    s.config['ActionsSuppressorWaitPeriod']=0;s.api.put_composite_alarm(**s.config,ActionsEnabled=False)
    phase(s,None);s.api.enable_alarm_actions(AlarmNames=['parent']);assert_empty(s)
    set_state(s.api,'leaf','OK');phase(s,None);assert payload(s)['NewStateValue']=='OK'
    s.config['ActionsSuppressorWaitPeriod']=60;s.api.put_composite_alarm(**s.config)
    set_state(s.api,'leaf','ALARM');phase(s,'WaitPeriod')
    s.api.delete_alarms(AlarmNames=['parent']);put(s.api,'parent','TRUE',AlarmActions=[s.arn])
    assert payload(s)['NewStateValue']=='ALARM'
    with sqlite3.connect(db) as sql:assert sql.execute('SELECT count(*) FROM cloudwatch_alarm_suppression').fetchone()[0]==0
    assert_empty(s)


def test_batch_settles_suppressor_before_action_admission(emulator):
    _,endpoint,_=emulator();s=setup(endpoint,wait=0,extension=0)
    # Name the suppressor last in dependency order. Both change in the same child batch.
    put(s.api,'z-mute','ALARM(leaf)')
    s.config['ActionsSuppressor']='z-mute';s.api.put_composite_alarm(**s.config)
    set_state(s.api,'leaf','ALARM');assert info(s.api,'z-mute')['StateValue']=='ALARM'
    assert phase(s,'Alarm')['StateValue']=='ALARM';assert_empty(s)
    set_state(s.api,'leaf','OK');phase(s,None);assert payload(s)['NewStateValue']=='OK'


@pytest.mark.parametrize('changes',[
    {'ActionsSuppressor':'missing'}, {'ActionsSuppressor':''},
    {'ActionsSuppressor':'arn:aws:cloudwatch:eu-west-1:000000000000:alarm:mute'},
    {'ActionsSuppressor':'arn:aws:cloudwatch:us-east-1:111111111111:alarm:mute'},
    {'ActionsSuppressorWaitPeriod':None}, {'ActionsSuppressorExtensionPeriod':None},
    {'ActionsSuppressorWaitPeriod':-1}, {'ActionsSuppressorExtensionPeriod':-1},
    {'ActionsSuppressorWaitPeriod':2147483648}, {'ActionsSuppressorExtensionPeriod':.5},
    {'ActionsSuppressorWaitPeriod':True},
])
def test_suppression_validation_is_atomic(emulator,changes):
    _,endpoint,db=emulator();s=setup(endpoint,wait=60)
    set_state(s.api,'leaf','ALARM');phase(s,'WaitPeriod');before=info(s.api,'parent')
    with sqlite3.connect(db) as sql:held=sql.execute('SELECT * FROM cloudwatch_alarm_suppression').fetchall()
    config=dict(s.config,**changes);config={k:v for k,v in config.items() if v is not None}
    import requests
    response=requests.post(endpoint,json=config,headers={'X-Amz-Target':'GraniteServiceVersion20100801.PutCompositeAlarm','Content-Type':'application/x-amz-json-1.1'},timeout=10)
    assert response.status_code==400,response.text
    assert info(s.api,'parent')==before
    with sqlite3.connect(db) as sql:assert sql.execute('SELECT * FROM cloudwatch_alarm_suppression').fetchall()==held
    assert_empty(s)


def test_suppressor_deletion_and_late_admission_failure_are_atomic(emulator):
    _,endpoint,db=emulator();s=setup(endpoint,wait=1)
    for names in [['mute'],['parent','mute']]:
        with pytest.raises(ClientError):s.api.delete_alarms(AlarmNames=names)
    with sqlite3.connect(db) as sql:sql.execute("CREATE TRIGGER refuse BEFORE INSERT ON cloudwatch_alarm_actions BEGIN SELECT RAISE(ABORT,'outbox unavailable'); END")
    set_state(s.api,'leaf','ALARM');phase(s,'WaitPeriod');time.sleep(2.1);assert_empty(s)
    with sqlite3.connect(db) as sql:
        assert sql.execute('SELECT pending_old FROM cloudwatch_alarm_suppression WHERE name="parent"').fetchone()[0]=='OK'
        sql.execute('DROP TRIGGER refuse')
    phase(s,None);assert payload(s)['NewStateValue']=='ALARM'
    assert_empty(s)


def test_removing_suppression_with_a_rule_change_releases_only_the_new_state(emulator):
    _,endpoint,_=emulator();s=setup(endpoint,wait=60)
    set_state(s.api,'leaf','ALARM');phase(s,'WaitPeriod');assert_empty(s)
    config={k:v for k,v in s.config.items() if not k.startswith('ActionsSuppressor')}
    config['AlarmRule']='FALSE';s.api.put_composite_alarm(**config)
    phase(s,None);message=payload(s)
    assert message['NewStateValue']=='OK' and message['OldStateValue']=='ALARM'
    assert_empty(s)


def test_name_to_arn_update_keeps_timer_and_scopes_are_independent(emulator):
    _,endpoint,db=emulator();s=setup(endpoint,wait=60)
    set_state(s.api,'leaf','ALARM');phase(s,'WaitPeriod')
    with sqlite3.connect(db) as sql:before=sql.execute('SELECT phase,started,pending_old FROM cloudwatch_alarm_suppression WHERE name="parent"').fetchone()
    s.config['ActionsSuppressor']=s.api.describe_alarms(AlarmNames=['mute'])['MetricAlarms'][0]['AlarmArn']
    s.api.put_composite_alarm(**s.config)
    with sqlite3.connect(db) as sql:assert sql.execute('SELECT phase,started,pending_old FROM cloudwatch_alarm_suppression WHERE name="parent"').fetchone()==before
    for account,region in [('111111111111','us-east-1'),('000000000000','eu-west-1')]:
        other=client(endpoint,'cloudwatch',account=account,region=region)
        metric(other,'mute');set_state(other,'mute','ALARM')
        put(other,'parent','TRUE',ActionsSuppressor='mute',ActionsSuppressorWaitPeriod=0,ActionsSuppressorExtensionPeriod=0)
        assert info(other,'parent')['ActionsSuppressedBy']=='Alarm'
    assert phase(s,'WaitPeriod')['StateValue']=='ALARM';assert_empty(s)


def test_failed_suppression_history_rolls_back_child_and_parent_transition(emulator):
    _,endpoint,db=emulator();s=setup(endpoint,wait=60)
    before=info(s.api,'parent')
    with sqlite3.connect(db) as sql:sql.execute("CREATE TRIGGER refuse BEFORE INSERT ON cloudwatch_alarm_history WHEN NEW.kind='Action' BEGIN SELECT RAISE(ABORT,'suppression history unavailable'); END")
    with pytest.raises(ClientError):set_state(s.api,'leaf','ALARM')
    assert info(s.api,'parent')==before
    assert s.api.describe_alarms(AlarmNames=['leaf'])['MetricAlarms'][0]['StateValue']=='OK'
    with sqlite3.connect(db) as sql:
        assert sql.execute('SELECT pending_old FROM cloudwatch_alarm_suppression WHERE name="parent"').fetchone()[0] is None
        sql.execute('DROP TRIGGER refuse')
    set_state(s.api,'leaf','ALARM');assert phase(s,'WaitPeriod')['StateValue']=='ALARM';assert_empty(s)


def test_aws_cli_configures_and_reads_suppression(emulator):
    from test_logs_cli import cli
    _,endpoint,_=emulator();s=setup(endpoint,wait=0,extension=0)
    config=dict(s.config,ActionsSuppressorWaitPeriod=1,ActionsSuppressorExtensionPeriod=1)
    cli(endpoint,'cloudwatch','put-composite-alarm','--cli-input-json',json.dumps(config))
    cli(endpoint,'cloudwatch','set-alarm-state','--alarm-name','mute','--state-value','ALARM','--state-reason','maintenance')
    alarms=json.loads(cli(endpoint,'cloudwatch','describe-alarms','--alarm-names','parent','--alarm-types','CompositeAlarm'))['CompositeAlarms']
    assert len(alarms)==1 and alarms[0]['ActionsSuppressedBy']=='Alarm'
    assert alarms[0]['ActionsSuppressorWaitPeriod']==1 and alarms[0]['ActionsSuppressorExtensionPeriod']==1
    set_state(s.api,'leaf','ALARM');assert_empty(s)
    cli(endpoint,'cloudwatch','set-alarm-state','--alarm-name','mute','--state-value','OK','--state-reason','maintenance complete')
    phase(s,None);assert payload(s)['NewStateValue']=='ALARM'
