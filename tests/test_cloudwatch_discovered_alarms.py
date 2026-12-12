"""CloudWatch alarm transitions reach independently running SNS and SQS services."""
import json
import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError

from test_discovered_logs import services, until
from test_cloudwatch_alarms import request, datapoint, recent, state, info
from test_sns import client, queue, messages
from test_sns_signatures import verify
from test_service_discovery import publish
from test_firehose_discovered_s3 import rows
from test_secretsmanager_discovered_writes import delayed_kms


def topic(sns,sqs,name='alarms'):
    arn=sns.create_topic(Name=name,**({'Attributes':{'FifoTopic':'true'}} if name.endswith('.fifo') else {}))['TopicArn']
    url,qarn=queue(sqs,name);sns.subscribe(TopicArn=arn,Protocol='sqs',Endpoint=qarn)
    return arn,url


def stack(services,fifo=False):
    _,endpoint,_=services('sqs');sqs=client(endpoint,'sqs')
    target,endpoint,sdb=services('sns');sns=client(endpoint,'sns')
    arn,url=topic(sns,sqs,'alarms.fifo' if fifo else 'alarms')
    source,endpoint,db=services('cloudwatch');cw=client(endpoint,'cloudwatch')
    cw.put_metric_alarm(**request(TreatMissingData='ignore',AlarmActions=[arn],OKActions=[arn],InsufficientDataActions=[arn]))
    return source,target,cw,sns,sqs,db,sdb,arn,url


def pending(db):return rows(db,'SELECT id,event_id,attempts,last_error,message FROM cloudwatch_alarm_actions ORDER BY id')
def resume(db):
    with sqlite3.connect(db) as sql:sql.execute('UPDATE cloudwatch_alarm_actions SET available=0')
def transition(cw,value='ALARM',reason='manual change'):
    cw.set_alarm_state(AlarmName='requests',StateValue=value,StateReason=reason)
def decoded(sqs,url,count=1):return [json.loads(v['Body']) for v in messages(sqs,url,count=count,wait=5)]


@pytest.mark.parametrize('fifo',[False,True])
def test_real_metric_transitions_payload_history_and_independent_restart(services,fifo):
    source,target,cw,sns,sqs,db,sdb,arn,url=stack(services,fifo)
    at=recent();datapoint(cw,10,at);state(cw,'ALARM')
    first,=decoded(sqs,url);verify(first)
    payload=json.loads(first['Message']);assert payload['AlarmName']=='requests' and payload['AlarmArn']==info(cw)['AlarmArn']
    assert payload['OldStateValue']=='INSUFFICIENT_DATA' and payload['NewStateValue']=='ALARM'
    assert payload['Trigger']['MetricName']=='Requests' and first['Subject']=='ALARM: "requests" in us-east-1'
    datapoint(cw,-10,at);state(cw,'OK');second,=decoded(sqs,url)
    assert json.loads(second['Message'])['OldStateValue']=='ALARM'
    until(lambda:not pending(db))
    history=cw.describe_alarm_history(AlarmName='requests',HistoryItemType='Action')['AlarmHistoryItems']
    assert [json.loads(v['HistoryData'])['actionState'] for v in history]==['Succeeded','Succeeded']
    assert not rows(db,"SELECT 1 FROM sqlite_master WHERE name IN ('sns_topics','queues')")
    source.kill();source.wait(timeout=10);target.kill();target.wait(timeout=10)
    services('sns');services('cloudwatch');assert info(cw)['StateValue']=='OK'
    assert messages(sqs,url,wait=1)==[]
    cw.put_metric_alarm(**dict(request(InsufficientDataActions=[arn]),MetricName='Absent'))
    state(cw,'INSUFFICIENT_DATA');third,=decoded(sqs,url)
    assert json.loads(third['Message'])['NewStateValue']=='INSUFFICIENT_DATA'


def test_missing_discovery_delete_disable_and_restart_retain_original_notifications(services,tmp_path):
    source,target,cw,sns,sqs,db,_,arn,url=stack(services)
    publish(tmp_path,{'cloudwatch':cw.meta.endpoint_url})
    transition(cw,reason='before delete');until(lambda:pending(db) and pending(db)[0][2]>0)
    saved=pending(db)[0]
    cw.disable_alarm_actions(AlarmNames=['requests']);transition(cw,'OK','disabled')
    assert len(pending(db))==1
    cw.delete_alarms(AlarmNames=['requests'])
    source.kill();source.wait(timeout=10);target.kill();target.wait(timeout=10)
    process,_,_=services('cloudwatch',discovery=False)
    assert pending(db)[0][1]==saved[1]
    process.kill();process.wait(timeout=10);services('sns');services('cloudwatch');resume(db)
    item,=decoded(sqs,url)
    assert item['Message']==saved[4] and json.loads(item['Message'])['NewStateReason']=='before delete'
    until(lambda:not pending(db));assert cw.describe_alarms()['MetricAlarms']==[]


@pytest.mark.parametrize('fifo',[False,True])
def test_lost_source_ack_replays_standard_and_deduplicates_fifo(services,fifo):
    source,target,cw,sns,sqs,db,_,_,url=stack(services,fifo)
    with sqlite3.connect(db) as sql:sql.execute("CREATE TRIGGER refuse BEFORE DELETE ON cloudwatch_alarm_actions BEGIN SELECT RAISE(ABORT,'source acknowledgement unavailable'); END")
    transition(cw);first,=decoded(sqs,url);until(lambda:pending(db) and pending(db)[0][2]>0)
    saved=pending(db)[0]
    transition(cw,'OK','next transition')
    source.kill();source.wait(timeout=10);target.kill();target.wait(timeout=10)
    with sqlite3.connect(db) as sql:sql.execute('DROP TRIGGER refuse')
    services('sns');services('cloudwatch');resume(db)
    result=decoded(sqs,url,count=1 if fifo else 2)
    assert [json.loads(v['Message'])['NewStateValue'] for v in result]==(['OK'] if fifo else ['ALARM','OK'])
    if not fifo:
        assert result[0]['Message']==saved[4]==first['Message']
        assert result[0]['MessageId']!=first['MessageId']
    until(lambda:not pending(db))


def test_sns_admission_and_source_transition_failures_are_atomic(services):
    _,_,cw,sns,sqs,db,sdb,_,url=stack(services)
    with sqlite3.connect(db) as sql:sql.execute("CREATE TRIGGER refuse BEFORE INSERT ON cloudwatch_alarm_actions BEGIN SELECT RAISE(ABORT,'queue admission'); END")
    with pytest.raises(ClientError):transition(cw)
    assert info(cw)['StateValue']=='INSUFFICIENT_DATA' and not pending(db)
    with sqlite3.connect(db) as sql:sql.execute('DROP TRIGGER refuse')
    with sqlite3.connect(sdb) as sql:sql.execute("CREATE TRIGGER refuse BEFORE INSERT ON sns_deliveries BEGIN SELECT RAISE(ABORT,'SNS admission'); END")
    transition(cw);until(lambda:pending(db) and pending(db)[0][2]>0)
    assert not rows(sdb,'SELECT id FROM sns_deliveries')
    with sqlite3.connect(sdb) as sql:sql.execute('DROP TRIGGER refuse')
    resume(db);item,=decoded(sqs,url);assert json.loads(item['Message'])['NewStateValue']=='ALARM'
    until(lambda:not pending(db))


def test_missing_topic_retries_without_blocking_healthy_target_and_validates_scope(services):
    _,_,cw,sns,sqs,db,_,arn,url=stack(services)
    missing=arn.rsplit(':',1)[0]+':later'
    cw.put_metric_alarm(**request(TreatMissingData='ignore',AlarmActions=[missing,arn]))
    for bad in [arn.replace('000000000000','invalid-account'),arn.replace('us-east-1','eu-west-1'),arn.replace('arn:aws:', 'arn:aws-cn:')]:
        with pytest.raises(ClientError):cw.put_metric_alarm(**request(AlarmActions=[bad]))
    transition(cw);decoded(sqs,url)
    until(lambda:len(pending(db))==1 and pending(db)[0][2]>0)
    assert len(cw.describe_alarm_history(AlarmName='requests',HistoryItemType='Action')['AlarmHistoryItems'])==2
    other,url2=topic(sns,sqs,'later');assert other==missing
    resume(db);decoded(sqs,url2);until(lambda:not pending(db))


def test_inflight_action_keeps_original_target_and_allows_concurrent_updates(services,tmp_path):
    _,_,cw,sns,sqs,db,_,arn,url=stack(services)
    second,url2=topic(sns,sqs,'new-topic')
    with delayed_kms(services,tmp_path,sns.meta.endpoint_url,action='PublishServiceEvent',service='sns') as (accepted,release):
        transition(cw,reason='old configuration');assert accepted.wait(5)
        cw.put_metric_alarm(**request(TreatMissingData='ignore',OKActions=[second]))
        transition(cw,'OK','new configuration')
        cw.tag_resource(ResourceARN=info(cw)['AlarmArn'],Tags=[{'Key':'concurrent','Value':'saved'}])
        release.set()
    one,=decoded(sqs,url);two,=decoded(sqs,url2)
    assert json.loads(one['Message'])['NewStateReason']=='old configuration'
    assert json.loads(two['Message'])['NewStateReason']=='new configuration'
    until(lambda:not pending(db))


def test_independent_cloudwatch_databases_have_distinct_fifo_event_ids(emulator,services,tmp_path):
    _,_,cw,sns,sqs,db,_,arn,url=stack(services,True)
    _,endpoint,second=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_CLOUDWATCH_BINARY'])
    other=client(endpoint,'cloudwatch');other.put_metric_alarm(**request(TreatMissingData='ignore',AlarmActions=[arn]))
    transition(cw,reason='first database');transition(other,reason='second database')
    items=decoded(sqs,url,2)
    assert {json.loads(v['Message'])['NewStateReason'] for v in items}=={'first database','second database'}
    until(lambda:not pending(db) and not pending(second))


def test_logs_metrics_alarms_sns_sqs_chain_uses_five_independent_processes(services):
    _,_,cw,sns,sqs,db,_,_,url=stack(services)
    _,endpoint,_=services('logs');logs=client(endpoint,'logs')
    from test_logs import setup
    from test_logs_metrics import definition,put
    setup(logs,'application');config=definition()
    config['metricTransformations'][0].update(metricNamespace='AlarmTests',metricName='Requests',metricValue='10')
    logs.put_metric_filter(**config);put(logs,['INFO skip','ERROR trigger'])
    state(cw,'ALARM');item,=decoded(sqs,url)
    assert json.loads(item['Message'])['Trigger']['Namespace']=='AlarmTests'
    until(lambda:not pending(db))


def test_remote_alarm_and_pending_actions_stay_remote_after_adding_sns(emulator,services,tmp_path):
    full=os.environ.get('AWS_MOCK_ALARM_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_ALARM_FULL_BINARY')
    _,endpoint,_=services('sqs');sqs=client(endpoint,'sqs')
    _,endpoint,_=services('sns');sns=client(endpoint,'sns');arn,url=topic(sns,sqs)
    process,endpoint,db=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_CLOUDWATCH_BINARY'])
    cw=client(endpoint,'cloudwatch');config=request(TreatMissingData='ignore',AlarmActions=[arn],OKActions=[arn]);cw.put_metric_alarm(**config)
    publish(tmp_path,{})
    transition(cw);until(lambda:pending(db) and pending(db)[0][2]>0)
    process.kill();process.wait(timeout=10);emulator(executable=full)
    local_sns,local_sqs=client(endpoint,'sns'),client(endpoint,'sqs');_,local_url=topic(local_sns,local_sqs)
    cw.put_metric_alarm(**config);transition(cw,'OK')
    publish(tmp_path,services.endpoints);resume(db)
    assert [json.loads(v['Message'])['NewStateValue'] for v in decoded(sqs,url,2)]==['ALARM','OK']
    assert messages(local_sqs,local_url,wait=1)==[]
    assert rows(db,'SELECT remote_sns FROM cloudwatch_alarms')==[(1,)]


def test_legacy_local_fifo_action_stays_local_when_sns_is_removed(emulator,services,tmp_path):
    full=os.environ.get('AWS_MOCK_ALARM_FULL_BINARY');legacy=os.environ.get('AWS_MOCK_ALARM_LEGACY_BINARY')
    if not full or not legacy:pytest.skip('Set full and legacy executables')
    _,endpoint,_=services('sqs');remote_sqs=client(endpoint,'sqs')
    _,endpoint,_=services('sns');remote_sns=client(endpoint,'sns');arn,remote_url=topic(remote_sns,remote_sqs,'alarms.fifo')
    # Keep the legacy process's SNS fanout paused while exposing remote SNS for the alarm.
    discovery=tmp_path/'source-endpoints.json';discovery.write_text(json.dumps({'services':{'sns':remote_sns.meta.endpoint_url}}))
    process,endpoint,db=emulator('--service-endpoints',str(discovery),executable=legacy)
    cw,sns,sqs=[client(endpoint,v) for v in ['cloudwatch','sns','sqs']];_,url=topic(sns,sqs,'alarms.fifo')
    config=request(TreatMissingData='ignore',AlarmActions=[arn]);cw.put_metric_alarm(**config)
    with sqlite3.connect(db) as sql:sql.execute("CREATE TRIGGER refuse BEFORE DELETE ON cloudwatch_alarm_actions BEGIN SELECT RAISE(ABORT,'hold old action'); END")
    transition(cw)
    until(lambda:rows(db,'SELECT count(*) FROM cloudwatch_alarm_actions')==[(1,)])
    process.kill();process.wait(timeout=10)
    with sqlite3.connect(db) as sql:sql.execute('DROP TRIGGER refuse')
    process,_,_=emulator(executable=os.environ['AWS_MOCK_CLOUDWATCH_BINARY'])
    cw.put_metric_alarm(**config);resume(db)
    assert rows(db,'SELECT remote_sns,event_id FROM cloudwatch_alarm_actions')==[(0,'')]
    assert messages(remote_sqs,remote_url,wait=1)==[]
    process.kill();process.wait(timeout=10);emulator(executable=full)
    until(lambda:not pending(db))
    assert rows(db,'SELECT count(*) FROM sns_deliveries')==[(1,)]
    assert messages(remote_sqs,remote_url,wait=1)==[]


def test_failed_history_commit_retains_action_for_replay(services):
    source,_,cw,sns,sqs,db,_,_,url=stack(services)
    with sqlite3.connect(db) as sql:sql.execute("CREATE TRIGGER refuse BEFORE INSERT ON cloudwatch_alarm_history WHEN NEW.kind='Action' AND NEW.data LIKE '%Succeeded%' BEGIN SELECT RAISE(ABORT,'history checkpoint'); END")
    transition(cw);first,=decoded(sqs,url);until(lambda:pending(db) and pending(db)[0][2]>0)
    source.kill();source.wait(timeout=10)
    with sqlite3.connect(db) as sql:sql.execute('DROP TRIGGER refuse')
    services('cloudwatch');resume(db);second,=decoded(sqs,url)
    assert first['Message']==second['Message']
    until(lambda:not pending(db))
    success=[v for v in cw.describe_alarm_history(AlarmName='requests',HistoryItemType='Action')['AlarmHistoryItems'] if json.loads(v['HistoryData'])['actionState']=='Succeeded']
    assert len(success)==1


@pytest.mark.parametrize('protocol',['json','smithy-rpc-v2-cbor'])
def test_independent_alarm_scope_and_protocols(services,monkeypatch,protocol):
    import botocore.model
    monkeypatch.setattr(botocore.model,'PRIORITY_ORDERED_SUPPORTED_PROTOCOLS',[protocol,*botocore.model.PRIORITY_ORDERED_SUPPORTED_PROTOCOLS])
    account,region='111122223333','cn-north-1'
    _,endpoint,_=services('sqs');sqs=client(endpoint,'sqs',account=account,region=region)
    _,endpoint,_=services('sns');sns=client(endpoint,'sns',account=account,region=region);arn,url=topic(sns,sqs)
    _,endpoint,db=services('cloudwatch');cw=client(endpoint,'cloudwatch',account=account,region=region)
    cw.put_metric_alarm(**request(TreatMissingData='ignore',AlarmActions=[arn]))
    transition(cw);item,=decoded(sqs,url);verify(item)
    payload=json.loads(item['Message'])
    assert payload['AWSAccountId']==account and payload['Region']==region
    assert payload['AlarmArn']==f'arn:aws-cn:cloudwatch:{region}:{account}:alarm:requests'
    assert client(endpoint,'cloudwatch').describe_alarms()['MetricAlarms']==[]
    until(lambda:not pending(db))
