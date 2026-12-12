"""Composite alarm behavior, including Floci's dependency and manual-state semantics."""
import json
import sqlite3
import time

import botocore.model
import pytest
from botocore.exceptions import ClientError
from botocore.config import Config
import boto3

from test_cloudwatch_alarms import request, datapoint, recent, state as metric_state
from test_cloudwatch_metrics import client
from test_sns import client as service, queue, messages


def info(api, name):
    return api.describe_alarms(AlarmNames=[name], AlarmTypes=['CompositeAlarm'])['CompositeAlarms'][0]


def set_state(api, name, value):
    api.set_alarm_state(AlarmName=name, StateValue=value, StateReason='manual')


def metric(api, name):
    api.put_metric_alarm(**request(name, TreatMissingData='ignore'))


def put(api, name, rule, **values):
    api.put_composite_alarm(AlarmName=name, AlarmRule=rule, **values)


def history(api, name, **values):
    return api.describe_alarm_history(AlarmName=name, AlarmTypes=['CompositeAlarm'], **values)['AlarmHistoryItems']


@pytest.mark.parametrize('protocol', ['json', 'query', 'smithy-rpc-v2-cbor'])
def test_nested_rules_relationships_tags_history_and_restart(emulator, monkeypatch, protocol):
    monkeypatch.setattr(botocore.model, 'PRIORITY_ORDERED_SUPPORTED_PROTOCOLS', [protocol, *botocore.model.PRIORITY_ORDERED_SUPPORTED_PROTOCOLS])
    process, endpoint, _ = emulator(); api = client(endpoint)
    metric(api, 'leaf'); metric(api, 'other')
    arn = api.describe_alarms(AlarmNames=['leaf'])['MetricAlarms'][0]['AlarmArn']
    put(api, 'middle', f'ALARM("{arn}") OR OK(other)', Tags=[{'Key':'Owner','Value':'local'}])
    put(api, 'root', 'NOT (OK(middle) OR INSUFFICIENT_DATA(middle)) AND NOT NOT TRUE')
    assert [info(api,n)['StateValue'] for n in ['middle','root']] == ['OK','OK']
    set_state(api,'leaf','ALARM')
    assert [info(api,n)['StateValue'] for n in ['middle','root']] == ['ALARM','ALARM']
    data = json.loads(info(api,'middle')['StateReasonData'])['triggeringAlarms']
    assert len(data)==1 and data[0]['arn']==arn and data[0]['state']['value']=='ALARM'
    assert data[0]['state']['timestamp'].endswith('+0000')
    assert info(api,'middle')['StateReason'].startswith(arn+' transitioned to ALARM at ')
    assert {a['AlarmName'] for a in api.describe_alarms()['MetricAlarms']} == {'leaf','other'}
    assert api.describe_alarms()['CompositeAlarms'] == []
    assert len(api.describe_alarms_for_metric(Namespace='AlarmTests',MetricName='Requests')['MetricAlarms'])==2
    children=api.describe_alarms(ChildrenOfAlarmName='middle')
    assert {a['AlarmName'] for a in children['MetricAlarms']}=={'leaf','other'}
    assert [a['AlarmName'] for a in api.describe_alarms(ParentsOfAlarmName='middle')['CompositeAlarms']]==['root']
    assert [a['AlarmName'] for a in api.describe_alarms(ChildrenOfAlarmName='root')['CompositeAlarms']]==['middle']
    assert api.describe_alarms(ChildrenOfAlarmName='absent')['CompositeAlarms']==[]
    with pytest.raises(ClientError): api.describe_alarms(ChildrenOfAlarmName='root',AlarmTypes=['CompositeAlarm'])
    pages=list(api.get_paginator('describe_alarms').paginate(AlarmTypes=['MetricAlarm','CompositeAlarm'],PaginationConfig={'PageSize':1}))
    assert sum(len(p['MetricAlarms'])+len(p['CompositeAlarms']) for p in pages)==4
    assert all(not p['MetricAlarms'] or not p['CompositeAlarms'] for p in pages)
    for other in [client(endpoint,'eu-west-1'),client(endpoint,account='123456789012')]:
        assert other.describe_alarms(AlarmTypes=['CompositeAlarm'])['CompositeAlarms']==[]
        with pytest.raises(ClientError): put(other,'scoped',f'ALARM("{arn}")')
    owned=info(api,'middle')['AlarmArn']
    api.tag_resource(ResourceARN=owned,Tags=[{'Key':'Extra','Value':'yes'}])
    put(api,'middle',f'ALARM("{arn}")',Tags=[{'Key':'Owner','Value':'ignored'}])
    assert {t['Key']:t['Value'] for t in api.list_tags_for_resource(ResourceARN=owned)['Tags']}=={'Owner':'local','Extra':'yes'}
    api.untag_resource(ResourceARN=owned,TagKeys=['Extra'])
    before=info(api,'middle'); process.kill();process.wait(timeout=10);emulator()
    assert info(api,'middle')==before
    pages=list(api.get_paginator('describe_alarm_history').paginate(AlarmName='middle',AlarmTypes=['CompositeAlarm'],PaginationConfig={'PageSize':1}))
    records=[r for p in pages for r in p['AlarmHistoryItems']]
    assert len(records)==4 and all(r['AlarmType']=='CompositeAlarm' for r in records)
    assert api.describe_alarm_history(AlarmName='middle')['AlarmHistoryItems']==[]
    api.delete_alarms(AlarmNames=['root']);api.delete_alarms(AlarmNames=['middle']);api.delete_alarms(AlarmNames=['leaf','other'])
    assert history(api,'middle')[0]['HistorySummary']=='Alarm deleted'


def test_manual_states_unchanged_children_and_update_propagation(emulator):
    _, endpoint, _=emulator();api=client(endpoint)
    metric(api,'child');metric(api,'unrelated')
    put(api,'middle','ALARM(child)');put(api,'top','ALARM(middle)')
    set_state(api,'middle','ALARM'); before=info(api,'middle');top=info(api,'top')
    set_state(api,'child','INSUFFICIENT_DATA');set_state(api,'unrelated','OK')
    metric(api,'child');put(api,'constant','TRUE')
    time.sleep(1.1)
    assert info(api,'middle')==before and info(api,'top')==top
    set_state(api,'child','OK')
    assert info(api,'middle')['StateValue']=='OK' and info(api,'top')['StateValue']=='OK'
    put(api,'middle','TRUE')
    assert info(api,'top')['StateValue']=='ALARM'
    assert 'was updated and its new alarm rule evaluates to ALARM' in info(api,'middle')['StateReason']
    top=info(api,'top');put(api,'middle','TRUE OR FALSE');assert info(api,'top')==top


def test_cycles_all_members_short_circuit_and_external_parents(emulator):
    _,endpoint,_=emulator();api=client(endpoint)
    metric(api,'leaf')
    for name in ['a','b','c','d']: put(api,name,'FALSE')
    put(api,'a','ALARM(b) OR ALARM(d)')
    put(api,'b','ALARM(c)');put(api,'c','TRUE OR ALARM(a)');put(api,'d','TRUE OR ALARM(b)')
    # All four are in one SCC, including d, whose edge points to an already visited branch.
    assert all(info(api,n)['StateValue']=='OK' for n in ['a','b','c','d'])
    put(api,'parent','ALARM(a) OR ALARM(leaf)')
    set_state(api,'a','ALARM')
    assert info(api,'parent')['StateValue']=='ALARM'
    assert all(info(api,n)['StateValue']=='OK' for n in ['b','c','d'])
    with pytest.raises(ClientError): api.delete_alarms(AlarmNames=['a'])
    put(api,'c','FALSE');put(api,'d','FALSE')
    set_state(api,'c','ALARM')
    assert info(api,'b')['StateValue']=='ALARM'
    put(api,'self','FALSE');put(api,'self','TRUE OR ALARM(self)')
    assert info(api,'self')['StateValue']=='OK'
    put(api,'self','TRUE');assert info(api,'self')['StateValue']=='ALARM'


@pytest.mark.parametrize('rule', ['', ' ', 'true', 'TRUE garbage', 'NOT', 'ALARM()', 'ALARM("missing")', 'ALARM("bad\\n")', 'TRUE AND', '(FALSE', 'TRUE '*2, 'NOT '*2600+'TRUE', '('*251+'TRUE'+')'*251])
def test_invalid_rules_are_atomic(emulator,rule):
    _,endpoint,_=emulator();api=boto3.client('cloudwatch',endpoint_url=endpoint,region_name='us-east-1',aws_access_key_id='test',aws_secret_access_key='test',config=Config(parameter_validation=False,retries={'max_attempts':0}))
    put(api,'stable','TRUE');before=info(api,'stable');records=history(api,'stable')
    with pytest.raises(ClientError): put(api,'stable',rule)
    assert info(api,'stable')==before and history(api,'stable')==records


def test_deep_rules_accept_the_element_limit_without_exhausting_the_worker_stack(emulator):
    _,endpoint,_=emulator();api=client(endpoint)
    for name,rule,state in [
        ('nested','('*249+'TRUE'+')'*249,'ALARM'),
        ('negated','NOT ('*249+'TRUE'+')'*249,'OK'),
        ('flat',' OR '.join(['FALSE']*499+['TRUE']),'ALARM'),
    ]:
        put(api,name,rule)
        assert info(api,name)['StateValue']==state
        before=info(api,name)
        with pytest.raises(ClientError):put(api,name,'('*250+'TRUE'+')'*250)
        assert info(api,name)==before


def test_atomic_delete_type_conflicts_and_storage_failure(emulator):
    _,endpoint,db=emulator();api=client(endpoint)
    metric(api,'leaf');metric(api,'spare');put(api,'parent','ALARM(leaf)');put(api,'other','FALSE')
    for names in [['spare','leaf'],['parent','leaf'],['other','parent']]:
        with pytest.raises(ClientError): api.delete_alarms(AlarmNames=names)
        assert len(api.describe_alarms()['MetricAlarms'])==2 and len(api.describe_alarms(AlarmTypes=['CompositeAlarm'])['CompositeAlarms'])==2
    with pytest.raises(ClientError): put(api,'leaf','TRUE')
    with pytest.raises(ClientError): metric(api,'parent')
    before=info(api,'parent')
    with sqlite3.connect(db) as sql: sql.execute("CREATE TRIGGER refuse BEFORE INSERT ON cloudwatch_alarm_history WHEN NEW.name='parent' AND NEW.kind='StateUpdate' BEGIN SELECT RAISE(ABORT,'history unavailable'); END")
    with pytest.raises(ClientError): set_state(api,'leaf','ALARM')
    assert info(api,'parent')==before
    assert api.describe_alarms(AlarmNames=['leaf'])['MetricAlarms'][0]['StateValue']=='INSUFFICIENT_DATA'
    with sqlite3.connect(db) as sql:sql.execute('DROP TRIGGER refuse')
    set_state(api,'leaf','ALARM');assert info(api,'parent')['StateValue']=='ALARM'


def test_real_metric_evaluation_and_sns_payload(emulator):
    _,endpoint,_=emulator();api=client(endpoint);sns=service(endpoint,'sns');sqs=service(endpoint,'sqs')
    topic=sns.create_topic(Name='composite')['TopicArn'];url,arn=queue(sqs,'composite');sns.subscribe(TopicArn=topic,Protocol='sqs',Endpoint=arn)
    metric(api,'leaf');put(api,'parent','ALARM(leaf)',AlarmActions=[topic],OKActions=[topic])
    first,=messages(sqs,url,wait=5);payload=json.loads(json.loads(first['Body'])['Message'])
    assert payload['NewStateValue']=='OK' and payload['TriggeringChildren'][0]['State']['Value']=='INSUFFICIENT_DATA' and 'Trigger' not in payload
    at=recent();datapoint(api,10,at);metric_state(api,'ALARM','leaf')
    item,=messages(sqs,url,wait=5);payload=json.loads(json.loads(item['Body'])['Message'])
    assert payload['AlarmRule']=='ALARM(leaf)' and payload['NewStateValue']=='ALARM'
    assert payload['TriggeringChildren'][0]['Arn'].endswith(':alarm:leaf')
    api.disable_alarm_actions(AlarmNames=['parent']);datapoint(api,-30,at);metric_state(api,'OK','leaf')
    assert info(api,'parent')['StateValue']=='OK' and messages(sqs,url,wait=1)==[]
    api.enable_alarm_actions(AlarmNames=['parent']);set_state(api,'parent','ALARM')
    assert len(messages(sqs,url,wait=5))==1


def test_negation_precedence_quotas_and_bounded_reason_data(emulator):
    _,endpoint,_=emulator();api=client(endpoint)
    metric(api,'quoted "name\\');set_state(api,'quoted "name\\','ALARM')
    put(api,'quoted','ALARM("quoted \\"name\\\\") AND NOT FALSE OR FALSE')
    assert info(api,'quoted')['StateValue']=='ALARM'
    for index in range(101):metric(api,'child-'+str(index))
    rule=' OR '.join('INSUFFICIENT_DATA(child-'+str(i)+')' for i in range(100))
    put(api,'wide',rule)
    data=info(api,'wide')['StateReasonData'];assert len(data)<=4000 and 0<len(json.loads(data)['triggeringAlarms'])<100
    with pytest.raises(ClientError) as error: put(api,'too-wide',rule+' OR ALARM(child-100)')
    assert error.value.response['Error']['Code']=='LimitExceeded'
    for index in range(149):put(api,'owner-'+str(index),'ALARM(child-0)')
    arn=api.describe_alarms(AlarmNames=['child-0'])['MetricAlarms'][0]['AlarmArn']
    with pytest.raises(ClientError) as error:put(api,'too-many',f'ALARM("{arn}")')
    assert error.value.response['Error']['Code']=='LimitExceeded'
    put(api,'owner-0','TRUE')
    put(api,'allowed',f'ALARM("{arn}") OR ALARM(child-0)')


def test_tick_evaluates_all_metric_children_before_their_parent(emulator):
    _,endpoint,_=emulator();api=client(endpoint)
    api.put_metric_alarm(**request('a'))
    api.put_metric_alarm(**dict(request('b'), ComparisonOperator='LessThanOrEqualToThreshold'))
    at=recent();datapoint(api,10,at);metric_state(api,'ALARM','a');metric_state(api,'OK','b')
    put(api,'parent','ALARM(a) OR ALARM(b)');before=info(api,'parent')
    datapoint(api,-100,at);metric_state(api,'OK','a');metric_state(api,'ALARM','b')
    assert info(api,'parent')==before
    assert len(history(api,'parent',HistoryItemType='StateUpdate'))==1


def test_unicode_rule_and_alarm_names_and_aws_cli(emulator):
    from test_logs_cli import cli
    _,endpoint,_=emulator();api=client(endpoint)
    name='🔥'*255
    metric(api,name)
    rule='ALARM('+json.dumps(name,ensure_ascii=False)+')'
    cli(endpoint,'cloudwatch','put-composite-alarm','--alarm-name','unicode','--alarm-rule',rule)
    set_state(api,name,'ALARM')
    found=json.loads(cli(endpoint,'cloudwatch','describe-alarms','--alarm-types','CompositeAlarm'))['CompositeAlarms']
    assert len(found)==1 and found[0]['AlarmRule']==rule and found[0]['StateValue']=='ALARM'
    with pytest.raises(ClientError):put(api,'🔥'*256,'TRUE')
    assert api.describe_alarms(ChildrenOfAlarmName='unicode')['MetricAlarms'][0]['AlarmName']==name


def test_reason_children_follow_transition_order_and_manual_reason_limits(emulator):
    _,endpoint,db=emulator();api=client(endpoint)
    metric(api,'a');metric(api,'b')
    put(api,'both','ALARM(a) AND ALARM(b)')
    def triggers():
        return [(c['arn'].rsplit(':',1)[1],c['state']['value']) for c in json.loads(info(api,'both')['StateReasonData'])['triggeringAlarms']]
    assert triggers()==[('b','INSUFFICIENT_DATA'),('a','INSUFFICIENT_DATA')]
    set_state(api,'a','ALARM');set_state(api,'b','ALARM')
    assert triggers()==[('b','ALARM'),('a','ALARM')]
    set_state(api,'a','OK');assert triggers()==[('a','OK')]
    reason='🔥'*1023;data=json.dumps({'why':'🔥'*3900},ensure_ascii=False)
    api.set_alarm_state(AlarmName='both',StateValue='ALARM',StateReason=reason,StateReasonData=data)
    assert info(api,'both')['StateReason']==reason and info(api,'both')['StateReasonData']==data
    api.set_alarm_state(AlarmName='both',StateValue='OK',StateReason='')
    assert info(api,'both')['StateReason']==''
    # A restored dependency can be absent in legacy/imported state. Its later creation must evaluate parents.
    put(api,'late-parent','FALSE')
    with sqlite3.connect(db) as sql:sql.execute("UPDATE cloudwatch_alarms SET document=json_set(document,'$.AlarmRule','INSUFFICIENT_DATA(late)') WHERE name='late-parent'")
    metric(api,'late')
    assert info(api,'late-parent')['StateValue']=='ALARM'


def test_local_delayed_notifications_keep_composite_history_after_recreation(emulator):
    from test_cloudwatch_discovered_alarms import pending, resume
    from test_discovered_logs import until
    _,endpoint,db=emulator();api=client(endpoint);sns=service(endpoint,'sns');sqs=service(endpoint,'sqs')
    topic='arn:aws:sns:us-east-1:000000000000:later'
    put(api,'parent','TRUE',AlarmActions=[topic])
    until(lambda:pending(db) and pending(db)[0][2]>0)
    api.delete_alarms(AlarmNames=['parent']);metric(api,'parent')
    sns.create_topic(Name='later');url,arn=queue(sqs,'later');sns.subscribe(TopicArn=topic,Protocol='sqs',Endpoint=arn)
    resume(db);assert len(messages(sqs,url,wait=5))==1
    until(lambda:not pending(db))
    assert json.loads(history(api,'parent',HistoryItemType='Action')[0]['HistoryData'])['actionState']=='Succeeded'
    assert api.describe_alarm_history(AlarmName='parent',HistoryItemType='Action')['AlarmHistoryItems']==[]
