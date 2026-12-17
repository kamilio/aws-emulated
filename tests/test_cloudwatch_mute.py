import datetime as dt
import json
import sqlite3
import time

import botocore.model
import pytest
from botocore.exceptions import ClientError
from test_cloudwatch_metrics import client
from test_cloudwatch_alarms import request, info, datapoint, state, recent
from test_sns import client as service, queue, messages


def schedule():
    start = dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=2)
    return {'Schedule': {'Expression': start.strftime('at(%Y-%m-%dT%H:%M)'), 'Duration': 'PT1H'}}


def setup(emulator):
    process, endpoint, database = emulator()
    api, sns, sqs = client(endpoint), service(endpoint, 'sns'), service(endpoint, 'sqs')
    topic = sns.create_topic(Name='muted')['TopicArn']
    url, arn = queue(sqs, 'muted')
    sns.subscribe(TopicArn=topic, Protocol='sqs', Endpoint=arn)
    datapoint(api, 0)
    api.put_metric_alarm(**request(AlarmActions=[topic], OKActions=[topic]))
    state(api, 'OK')
    messages(sqs, url, wait=1)
    return process, endpoint, database, api, sqs, url


def put(api, name='maintenance', **kw):
    api.put_alarm_mute_rule(Name=name, Rule=schedule(), MuteTargets={'AlarmNames':['requests']}, **kw)


def test_mute_overlap_restart_delete_and_tags(emulator):
    process, endpoint, database, api, sqs, url = setup(emulator)
    put(api, Tags=[{'Key':'owner','Value':'local'}])
    rule = api.get_alarm_mute_rule(AlarmMuteRuleName='maintenance')
    assert rule['Status'] == 'ACTIVE'
    assert rule['MuteType'] == 'ONE_TIME'
    arn = rule['AlarmMuteRuleArn']
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags'] == [{'Key':'owner','Value':'local'}]
    api.tag_resource(ResourceARN=arn, Tags=[{'Key':'other','Value':'yes'}])
    api.untag_resource(ResourceARN=arn, TagKeys=['owner'])
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags'] == [{'Key':'other','Value':'yes'}]
    put(api)
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags'] == [{'Key':'other','Value':'yes'}]
    put(api, 'overlap')
    datapoint(api, 20)
    state(api, 'ALARM')
    assert messages(sqs,url,wait=1) == []
    process.kill(); process.wait(timeout=10); emulator()
    assert api.get_alarm_mute_rule(AlarmMuteRuleName='maintenance')['Status'] == 'ACTIVE'
    assert messages(sqs,url,wait=1) == []
    api.delete_alarm_mute_rule(AlarmMuteRuleName='maintenance')
    assert messages(sqs,url,wait=1) == []
    api.delete_alarm_mute_rule(AlarmMuteRuleName='overlap')
    received=messages(sqs,url,wait=5)
    assert len(received)==1
    assert json.loads(json.loads(received[0]['Body'])['Message'])['NewStateValue']=='ALARM'
    api.delete_alarm_mute_rule(AlarmMuteRuleName='overlap')
    assert messages(sqs,url,wait=1)==[]


def test_expiration_updates_and_disabled_actions(emulator):
    _, _, database, api, sqs, url = setup(emulator)
    put(api, ExpireDate=dt.datetime.now(dt.timezone.utc)+dt.timedelta(seconds=3))
    datapoint(api,20)
    state(api,'ALARM')
    assert messages(sqs,url,wait=1)==[]
    assert len(messages(sqs,url,wait=5))==1
    assert api.get_alarm_mute_rule(AlarmMuteRuleName='maintenance')['Status']=='EXPIRED'
    put(api)
    api.disable_alarm_actions(AlarmNames=['requests'])
    api.delete_alarm_mute_rule(AlarmMuteRuleName='maintenance')
    assert messages(sqs,url,wait=1)==[]
    api.enable_alarm_actions(AlarmNames=['requests'])
    put(api)
    api.put_alarm_mute_rule(Name='maintenance',Rule=schedule(),MuteTargets={'AlarmNames':[]})
    assert len(messages(sqs,url,wait=5))==1


@pytest.mark.parametrize('protocol', ['json', 'query', 'smithy-rpc-v2-cbor'])
def test_list_validation_and_isolation(emulator, monkeypatch, protocol):
    monkeypatch.setattr(botocore.model, 'PRIORITY_ORDERED_SUPPORTED_PROTOCOLS', [protocol, *botocore.model.PRIORITY_ORDERED_SUPPORTED_PROTOCOLS])
    _, endpoint, _, api, _, _ = setup(emulator)
    start=dt.datetime.now(dt.timezone.utc)-dt.timedelta(days=1)
    expiry=start+dt.timedelta(days=2)
    for name in ['a','b','c']: put(api,name,StartDate=start,ExpireDate=expiry)
    detail=api.get_alarm_mute_rule(AlarmMuteRuleName='a')
    assert abs(detail['StartDate'].timestamp()-start.timestamp())<.001
    assert abs(detail['ExpireDate'].timestamp()-expiry.timestamp())<.001
    page=api.list_alarm_mute_rules(AlarmName='requests',Statuses=['ACTIVE'],MaxRecords=2)
    assert len(page['AlarmMuteRuleSummaries'])==2
    assert 'Name' not in page['AlarmMuteRuleSummaries'][0]
    other=api.list_alarm_mute_rules(AlarmName='requests',Statuses=['ACTIVE'],MaxRecords=2,NextToken=page['NextToken'])
    assert len(other['AlarmMuteRuleSummaries'])==1
    assert api.list_alarm_mute_rules(AlarmName='absent')['AlarmMuteRuleSummaries']==[]
    assert service(endpoint,'cloudwatch',region='eu-west-1').list_alarm_mute_rules()['AlarmMuteRuleSummaries']==[]
    assert service(endpoint,'cloudwatch',account='111111111111').list_alarm_mute_rules()['AlarmMuteRuleSummaries']==[]
    gov=service(endpoint,'cloudwatch',region='us-gov-west-1')
    gov.put_alarm_mute_rule(Name='gov',Rule=schedule())
    assert gov.get_alarm_mute_rule(AlarmMuteRuleName='gov')['AlarmMuteRuleArn'].startswith('arn:aws-us-gov:cloudwatch:')
    for expression, duration in [('at(wrong)','PT1H'),('cron(* * * * * *)','PT1H'),('at(2026-12-17T00:00)','P16D')]:
        with pytest.raises(ClientError):
            api.put_alarm_mute_rule(Name='bad',Rule={'Schedule':{'Expression':expression,'Duration':duration}})
    with pytest.raises(ClientError):
        api.put_alarm_mute_rule(Name='bad',Rule=schedule(),MuteTargets={'AlarmNames':['absent']})


def test_expiry_and_alarm_transition_same_tick(emulator):
    process, _, database, api, sqs, url = setup(emulator)
    put(api)
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        row=db.execute('SELECT document FROM cloudwatch_mute_rules').fetchone()
        rule=json.loads(row[0]); rule['ExpireDate']=time.time()-1
        db.execute('UPDATE cloudwatch_mute_rules SET document=?',(json.dumps(rule),))
        db.execute('UPDATE cloudwatch_samples SET sum=10,minimum=10,maximum=10')
        db.execute('UPDATE cloudwatch_alarms SET evaluated_boundary=0')
    emulator()
    state(api,'ALARM')
    assert len(messages(sqs,url,wait=5))==1
    assert messages(sqs,url,wait=1)==[]


def test_composite_actions_are_muted_and_release_once(emulator):
    _, _, _, api, sqs, url=setup(emulator)
    topic=info(api)['AlarmActions'][0]
    api.put_composite_alarm(AlarmName='parent',AlarmRule='ALARM("requests")',AlarmActions=[topic])
    api.put_alarm_mute_rule(Name='both',Rule=schedule(),MuteTargets={'AlarmNames':['parent','requests']})
    datapoint(api,20)
    state(api,'ALARM')
    assert api.describe_alarms(AlarmNames=['parent'],AlarmTypes=['CompositeAlarm'])['CompositeAlarms'][0]['StateValue']=='ALARM'
    assert messages(sqs,url,wait=1)==[]
    api.delete_alarm_mute_rule(AlarmMuteRuleName='both')
    received=messages(sqs,url,wait=5)
    # Queue polling may return before both independent SNS deliveries land.
    if len(received)<2: received+=messages(sqs,url,wait=5)
    assert sorted(json.loads(json.loads(m['Body'])['Message'])['AlarmName'] for m in received)==['parent','requests']
    assert messages(sqs,url,wait=1)==[]


def test_mute_release_respects_composite_suppressor(emulator):
    _, _, _, api, sqs, url=setup(emulator)
    topic=info(api)['AlarmActions'][0]
    api.put_metric_alarm(**dict(request('blocker',TreatMissingData='ignore'),MetricName='Blocker'))
    api.set_alarm_state(AlarmName='blocker',StateValue='ALARM',StateReason='maintenance')
    api.put_composite_alarm(AlarmName='parent',AlarmRule='ALARM("requests")',AlarmActions=[topic],
        ActionsSuppressor='blocker',ActionsSuppressorWaitPeriod=0,ActionsSuppressorExtensionPeriod=0)
    api.put_alarm_mute_rule(Name='both',Rule=schedule(),MuteTargets={'AlarmNames':['parent','requests']})
    datapoint(api,20)
    state(api,'ALARM')
    assert messages(sqs,url,wait=1)==[]
    api.delete_alarm_mute_rule(AlarmMuteRuleName='both')
    received=messages(sqs,url,wait=5)
    assert len(received)==1
    assert json.loads(json.loads(received[0]['Body'])['Message'])['AlarmName']=='requests'
    assert messages(sqs,url,wait=1)==[]
    api.set_alarm_state(AlarmName='blocker',StateValue='OK',StateReason='done')
    received=messages(sqs,url,wait=5)
    assert len(received)==1
    assert json.loads(json.loads(received[0]['Body'])['Message'])['AlarmName']=='parent'


def test_recreated_composite_stays_muted(emulator):
    _, _, _, api, sqs, url=setup(emulator)
    topic=info(api)['AlarmActions'][0]
    api.put_composite_alarm(AlarmName='parent',AlarmRule='FALSE',AlarmActions=[topic])
    api.put_alarm_mute_rule(Name='parent-only',Rule=schedule(),MuteTargets={'AlarmNames':['parent']})
    api.delete_alarms(AlarmNames=['parent'])
    api.put_composite_alarm(AlarmName='parent',AlarmRule='TRUE',AlarmActions=[topic])
    assert messages(sqs,url,wait=1)==[]
    api.delete_alarm_mute_rule(AlarmMuteRuleName='parent-only')
    assert len(messages(sqs,url,wait=5))==1
