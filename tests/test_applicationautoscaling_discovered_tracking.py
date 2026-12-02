"""Managed Application Auto Scaling alarms across separate CloudWatch databases."""
import copy
import json
import os
import sqlite3
import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest
from botocore.exceptions import ClientError

from test_applicationautoscaling_discovered_alarms import scaling, rows, rpc, entry
from test_discovered_logs import services, until
from test_applicationautoscaling import SCOPE, count
from test_applicationautoscaling_policy import policies, activities, repeat
from test_applicationautoscaling_schedule import wait
from test_applicationautoscaling_policy_runtime import expire
from test_applicationautoscaling_tracking_runtime import replace
from test_ecs_services import settled
from test_ecs_service_runtime import running
from test_ecs_runtime import docker, empty
from test_applicationautoscaling_tracking import tracking as put_tracking, custom, points, pair
from test_autoscaling_discovered_tracking import cw_delay, cw_rpc
from test_ec2_discovered_metrics import delayed
from test_cloudwatch_alarms import request
from test_sns import client


def tracking(s,name='track',metric='Requests',target=50,**changes):
    configuration=dict(TargetValue=target,CustomizedMetricSpecification=custom(metric))
    configuration.update(changes.pop('configuration',{}));configuration.update(changes)
    return put_tracking(s.api,name,**configuration)


def test_owned_alarm_lifecycle_validation_and_restart(scaling,services,emulator):
    s=scaling;result=tracking(s);arn=result['PolicyARN'];original=pair(s.cw,arn)
    assert len(result['Alarms'])==2
    assert original['high']['Threshold']==50 and original['low']['Threshold']==45
    assert original['high']['EvaluationPeriods']==3 and original['low']['EvaluationPeriods']==15
    assert tracking(s,target=60,DisableScaleIn=True)['PolicyARN']==arn
    assert pair(s.cw,arn).keys()=={'high'}
    assert pair(s.cw,arn)['high']['AlarmName']==original['high']['AlarmName']
    tracking(s,DisableScaleIn=False)
    before=policies(s.api)
    with pytest.raises(ClientError):tracking(s,name='duplicate')
    with pytest.raises(ClientError):tracking(s,name='invalid',CustomizedMetricSpecification=dict(custom('Bad'),Unit='not-a-unit'))
    assert policies(s.api)==before and rows(s.database,'application_scaling_alarm_updates')==0
    for account,region in [('111111111111','us-east-1'),('000000000000','eu-west-1')]:
        assert not policies(client(s.endpoint,'application-autoscaling',account=account,region=region))
    s.cp.kill();s.cp.wait(timeout=15);s.cp,_,_=services('cloudwatch')
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=s.binary)
    assert policies(s.api)==before
    low=original['low']['AlarmName']
    s.cw.delete_alarms(AlarmNames=[low]);s.cw.put_metric_alarm(**request(low))
    before=policies(s.api)
    with pytest.raises(ClientError):tracking(s,target=80)
    assert policies(s.api)==before and pair(s.cw,arn)['high']['Threshold']==50
    s.cw.put_metric_alarm(**request('user',AlarmActions=[arn]))
    s.api.delete_scaling_policy(**SCOPE,PolicyName='track')
    until(lambda:rows(s.database,'application_scaling_alarm_cleanup')==0)
    remaining=s.cw.describe_alarms()['MetricAlarms']
    assert {a['AlarmName'] for a in remaining}=={low,'user'} and all(a['AlarmActions']==[] for a in remaining)
    with sqlite3.connect(s.database) as db:assert not db.execute("SELECT name FROM sqlite_master WHERE name='cloudwatch_alarms'").fetchall()
    with sqlite3.connect(s.cd) as db:assert not db.execute("SELECT name FROM sqlite_master WHERE name='application_scaling_policies'").fetchall()


@pytest.mark.parametrize('failure',['lost-reply','source-crash','source-checkpoint','destination-checkpoint'])
def test_policy_update_recovery(scaling,services,emulator,failure):
    s=scaling;arn=tracking(s)['PolicyARN']
    before=policies(s.api)
    database=s.database if failure=='source-checkpoint' else s.cd
    if failure in ['source-checkpoint','destination-checkpoint']:
        table='application_scaling_policies' if failure=='source-checkpoint' else 'cloudwatch_tracking_updates'
        with sqlite3.connect(database) as db:db.execute(f"CREATE TRIGGER fail_tracking BEFORE INSERT ON {table} BEGIN SELECT RAISE(ABORT,'failed tracking checkpoint'); END")
        with pytest.raises(ClientError):tracking(s,target=75)
        assert rows(s.database,'application_scaling_alarm_updates')==1
        assert policies(s.api)[0]['TargetTrackingScalingPolicyConfiguration']==before[0]['TargetTrackingScalingPolicyConfiguration']
        assert pair(s.cw,arn)['high']['Threshold']==(75 if failure=='source-checkpoint' else 50)
        s.process.kill();s.process.wait(timeout=15)
        with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_tracking')
        s.process,_,_=emulator(*s.args,executable=s.binary)
    else:
        with cw_delay(s,services,lose=failure=='lost-reply') as (entered,release,calls):
            with ThreadPoolExecutor() as pool:
                future=pool.submit(tracking,s,target=75)
                assert entered.wait(5)
                assert rows(s.database,'application_scaling_alarm_updates')==1
                assert policies(s.api)[0]['TargetTrackingScalingPolicyConfiguration']==before[0]['TargetTrackingScalingPolicyConfiguration']
                assert pair(s.cw,arn)['high']['Threshold']==75
                with pytest.raises(ClientError) as error:tracking(s,name='concurrent',metric='Other')
                assert error.value.response['Error']['Code']=='ResourceContention'
                if failure=='source-crash':s.process.kill();s.process.wait(timeout=15)
                release.set()
                with pytest.raises(Exception):future.result(timeout=15)
        if failure=='source-crash':s.process,_,_=emulator(*s.args,executable=s.binary)
    until(lambda:rows(s.database,'application_scaling_alarm_updates')==0)
    assert policies(s.api)[0]['TargetTrackingScalingPolicyConfiguration']['TargetValue']==75
    assert pair(s.cw,arn)['high']['Threshold']==75
    assert pair(s.cw,arn)['low']['Threshold']==67.5
    assert rows(s.cd,'cloudwatch_tracking_updates')==2


@pytest.mark.parametrize('remove_group',[False,True])
def test_delete_during_unaccepted_update_cannot_resurrect_alarms(scaling,services,remove_group):
    s=scaling
    with cw_delay(s,services,before=True) as (entered,release,calls):
        with ThreadPoolExecutor() as pool:
            future=pool.submit(tracking,s)
            assert entered.wait(5)
            arn=calls[0]['PolicyARN']
            if remove_group:s.api.deregister_scalable_target(**SCOPE)
            else:s.api.delete_scaling_policy(**SCOPE,PolicyName='track')
            until(lambda:rows(s.cd,'cloudwatch_deleted_scaling_policies')==1)
            release.set()
            with pytest.raises(ClientError):future.result(timeout=15)
    assert not policies(s.api) and not s.cw.describe_alarms()['MetricAlarms']
    assert cw_rpc(s,'PutAutoScalingPolicyAlarms',dict(calls[0],UpdateId=str(uuid.uuid4()))).json()['Error']['Code']=='ResourceContention'
    assert not s.cw.describe_alarms()['MetricAlarms']


def test_metric_scaling_replay_and_deleted_policy_receipts(scaling,services):
    s=scaling;arn=tracking(s)['PolicyARN']
    with delayed(s,services,'application-autoscaling',lose=True) as (entered,release,calls):
        points(s.cw,100);assert entered.wait(5);assert count(s.ecs)==1;release.set()
    until(lambda:rows(s.cd,'cloudwatch_alarm_actions')==0)
    assert rows(s.database,'application_scaling_alarm_receipts')==1 and len(activities(s.api))==1
    payload=copy.deepcopy(calls[0])
    s.api.delete_scaling_policy(**SCOPE,PolicyName='track')
    until(lambda:rows(s.database,'application_scaling_alarm_cleanup')==0)
    s.cp.kill();s.cp.wait(timeout=15)
    assert rpc(s,payload['BatchId'],payload['Actions']).status_code==200
    changed=copy.deepcopy(payload);changed['Actions'][0]['Event']['Alarm']['Threshold']=1
    assert rpc(s,changed['BatchId'],changed['Actions']).status_code==400
    assert count(s.ecs)==1 and len(activities(s.api))==1


def test_policy_change_during_alarm_lookup_rejects_stale_action(scaling,services):
    s=scaling;arn=tracking(s)['PolicyARN']
    with cw_delay(s,services,'GetAutoScalingTrackingAlarms') as (entered,release,calls):
        points(s.cw,100);assert entered.wait(5);assert count(s.ecs)==0
        tracking(s,target=200);release.set()
    until(lambda:rows(s.cd,'cloudwatch_alarm_actions')==0)
    assert count(s.ecs)==0 and not activities(s.api)


def test_user_alarm_and_stale_revision_cannot_execute_tracking(scaling):
    s=scaling;arn=tracking(s)['PolicyARN'];action=entry(arn)
    action['Event']['TrackingRevision']=str(uuid.uuid4())
    response=rpc(s,str(uuid.uuid4()),[action]);assert response.status_code==200
    assert response.json()['Results']==[{'Id':action['Id']}] and not activities(s.api)
    # An ordinary user alarm referencing the policy does not become a managed alarm.
    action=entry(arn);response=rpc(s,str(uuid.uuid4()),[action]);assert response.status_code==200
    assert count(s.ecs)==0


def test_remote_binding_survives_combined_upgrade(scaling,services,emulator):
    s=scaling;arn=tracking(s)['PolicyARN']
    full=os.environ.get('AWS_MOCK_APPLICATION_SCALING_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_APPLICATION_SCALING_FULL_BINARY')
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=full)
    assert tracking(s,target=60)['PolicyARN']==arn and pair(s.cw,arn)['high']['Threshold']==60
    other=tracking(s,name='other',metric='Other')['PolicyARN']
    assert len(pair(s.cw,other))==2
    with sqlite3.connect(s.database) as db:assert db.execute('SELECT count(*) FROM cloudwatch_alarms').fetchone()[0]==0
    points(s.cw,120);until(lambda:count(s.ecs)==1)
    s.cp.kill();s.cp.wait(timeout=15);s.cp,_,_=services('cloudwatch')
    assert len(policies(s.api)[0]['Alarms'])==2


def test_update_receipts_are_scoped_immutable_and_do_not_reapply_old_alarms(scaling):
    s=scaling;arn=tracking(s)['PolicyARN']
    with sqlite3.connect(s.cd) as db:
        saved=json.loads(db.execute('SELECT document FROM cloudwatch_tracking_updates').fetchone()[0])
    tracking(s,target=75)
    assert cw_rpc(s,'PutAutoScalingPolicyAlarms',saved).status_code==200
    assert pair(s.cw,arn)['high']['Threshold']==75
    changed=copy.deepcopy(saved);changed['Alarms'][0]['Alarm']['Threshold']=1
    assert cw_rpc(s,'PutAutoScalingPolicyAlarms',changed).status_code==400
    assert cw_rpc(s,'PutAutoScalingPolicyAlarms',saved,account='111111111111').status_code==400
    assert cw_rpc(s,'GetAutoScalingTrackingAlarms',{'PolicyARNs':[arn]},region='eu-west-1').status_code==400
    assert pair(s.cw,arn)['high']['Threshold']==75


def test_staging_failure_and_user_alarm_replacement_preserve_ownership(scaling):
    s=scaling
    with sqlite3.connect(s.database) as db:
        db.execute("CREATE TRIGGER reject_staging BEFORE INSERT ON application_scaling_alarm_updates BEGIN SELECT RAISE(ABORT,'failed staging'); END")
    with pytest.raises(ClientError):tracking(s)
    assert not policies(s.api) and not s.cw.describe_alarms()['MetricAlarms']
    assert rows(s.cd,'cloudwatch_tracking_updates')==0
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER reject_staging')
    arn=tracking(s)['PolicyARN'];high=pair(s.cw,arn)['high']
    s.cw.delete_alarms(AlarmNames=[high['AlarmName']])
    fields=['AlarmName','Namespace','MetricName','Dimensions','Statistic','Period','EvaluationPeriods','Threshold','ComparisonOperator','AlarmActions']
    s.cw.put_metric_alarm(**{key:high[key] for key in fields})
    s.cw.set_alarm_state(AlarmName=high['AlarmName'],StateValue='ALARM',StateReason='user replacement',StateReasonData=json.dumps({'recentDatapoints':[100]}))
    until(lambda:rows(s.database,'application_scaling_alarm_receipts')>0)
    assert count(s.ecs)==0
    with pytest.raises(ClientError):tracking(s)
    s.cw.delete_alarms(AlarmNames=[high['AlarmName']]);tracking(s)
    points(s.cw,100)
    until(lambda:count(s.ecs)==1)


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1',reason='Requires Docker and cached image')
def test_native_tasks_multiple_policies_agreement_cooldowns_and_restart(scaling, services, emulator):
    s=scaling;process,endpoint,database,owner=s.process,s.endpoint,s.database,s.owner
    ecs,api,cw=s.ecs,s.api,s.cw
    api.register_scalable_target(**SCOPE, MinCapacity=1, MaxCapacity=8)
    ecs.update_service(cluster='app', service='web', desiredCount=2); settled(ecs)
    cpu = put_tracking(api, 'cpu', CustomizedMetricSpecification=custom())['PolicyARN']
    memory = put_tracking(api, 'memory', CustomizedMetricSpecification=custom('Memory'))['PolicyARN']
    points(cw, 75, periods=3); points(cw, 80, 'Memory', periods=3)
    wait(lambda: count(ecs) == 4); settled(ecs)
    assert len(running(ecs)) == 4
    before = {v['taskArn']: v['containers'][0]['runtimeId'] for v in running(ecs)}
    response = docker('exec', next(iter(before.values())), 'python3', '-c', "import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').status)")
    assert response.strip() == '200'
    process.kill(); process.wait(timeout=15); emulator(*s.args,executable=s.binary)
    s.cp.kill();s.cp.wait(timeout=15);s.cp,_,_=services('cloudwatch')
    settled(ecs)
    assert {v['taskArn']: v['containers'][0]['runtimeId'] for v in running(ecs)} == before
    repeat(s.cd); time.sleep(1.5); assert count(ecs) == 4
    # A low CPU metric cannot scale in while the other tracking metric is missing.
    replace(s.cd, cw, None, 'Memory'); replace(s.cd, cw, 25)
    expire(database)
    wait(lambda: pair(cw, cpu)['low']['StateValue'] == 'ALARM')
    wait(lambda: pair(cw, memory)['low']['StateValue'] == 'INSUFFICIENT_DATA')
    before = len(activities(api, IncludeNotScaledActivities=True))
    repeat(s.cd); wait(lambda: len(activities(api, IncludeNotScaledActivities=True)) > before)
    assert count(ecs) == 4
    # Both policies agree, but memory permits only one removal: ceil(4 * 35/50) = 3.
    replace(s.cd, cw, 35, 'Memory')
    wait(lambda: count(ecs) == 3); settled(ecs)
    assert len(running(ecs)) == 3
    replace(s.cd, cw, 10); replace(s.cd, cw, 10, 'Memory')
    repeat(s.cd); time.sleep(1.5); assert count(ecs) == 3
    # Scale-out interrupts the scale-in cooldown and starts from actual running capacity.
    replace(s.cd, cw, 100, periods=3)
    wait(lambda: count(ecs) == 6); settled(ecs)
    assert len(running(ecs)) == 6
    api.register_scalable_target(**SCOPE, SuspendedState={'DynamicScalingOutSuspended': True})
    replace(s.cd, cw, 200, periods=3)
    repeat(s.cd); time.sleep(1.5); assert count(ecs) == 6
    api.register_scalable_target(**SCOPE, SuspendedState={'DynamicScalingOutSuspended': False})
    repeat(s.cd); wait(lambda: count(ecs) == 8); settled(ecs)
    assert len(running(ecs)) == 8
    # A policy with scale-in disabled is excluded from agreement, even with missing data.
    put_tracking(api, 'cpu', CustomizedMetricSpecification=custom(), DisableScaleIn=True)
    replace(s.cd, cw, None)
    wait(lambda: pair(cw, cpu)['high']['StateValue'] == 'INSUFFICIENT_DATA')
    expire(database); repeat(s.cd); wait(lambda: count(ecs) == 2); settled(ecs)
    assert len(running(ecs)) == 2
    api.deregister_scalable_target(**SCOPE)
    until(lambda:not cw.describe_alarms()['MetricAlarms'])
    ecs.delete_service(cluster='app', service='web', force=True); settled(ecs, inactive=True); empty(owner)


def test_rejected_update_reply_stays_rejected_after_worker_acknowledges(scaling,services):
    s=scaling;arn=tracking(s)['PolicyARN']
    low=pair(s.cw,arn)['low']['AlarmName']
    s.cw.delete_alarms(AlarmNames=[low]);s.cw.put_metric_alarm(**request(low))
    with cw_delay(s,services,first_only=True) as (entered,release,calls):
        with ThreadPoolExecutor() as pool:
            future=pool.submit(tracking,s)
            assert entered.wait(5)
            until(lambda:rows(s.database,'application_scaling_alarm_updates')==0)
            release.set()
            with pytest.raises(ClientError) as error:future.result(timeout=10)
            assert error.value.response['Error']['Code']=='ValidationException'
    assert pair(s.cw,arn)['high']['Threshold']==50


def test_new_alarm_action_waits_for_policy_commit(scaling):
    s=scaling;arn=tracking(s)['PolicyARN']
    with sqlite3.connect(s.database) as db:
        db.execute("CREATE TRIGGER fail_policy BEFORE INSERT ON application_scaling_policies BEGIN SELECT RAISE(ABORT,'failed policy commit'); END")
    with pytest.raises(ClientError):tracking(s,target=75)
    points(s.cw,100)
    until(lambda:rows(s.cd,'cloudwatch_alarm_actions')>0)
    def pending():
        with sqlite3.connect(s.cd) as db:
            return db.execute("SELECT count(*) FROM cloudwatch_alarm_actions WHERE last_error LIKE '%still pending%'").fetchone()[0]
    until(pending)
    assert rows(s.database,'application_scaling_alarm_receipts')==0
    assert count(s.ecs)==0
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER fail_policy')
    until(lambda:rows(s.database,'application_scaling_alarm_updates')==0)
    until(lambda:count(s.ecs)==1)
    until(lambda:rows(s.cd,'cloudwatch_alarm_actions')==0)
    assert rows(s.database,'application_scaling_alarm_receipts')==1
