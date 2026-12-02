"""Independent ECS accepts durable capacity decisions without sharing scaling state."""
import copy
import hashlib
import json
import os
import sqlite3
import uuid
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest
import requests
from botocore.exceptions import ClientError

from test_discovered_logs import services, until
from test_service_discovery import publish
from test_sns import client
from test_cloudwatch_alarms import request as alarm_request
from test_ecs import definition
from test_ecs_runtime import docker, empty, IMAGE, SERVER
from test_ecs_services import settled
from test_applicationautoscaling import SCOPE, count
from test_applicationautoscaling_policy import policy, policies, activities, alarm, fire
from test_applicationautoscaling_discovered_alarms import rows
from test_autoscaling_discovered_tracking import cw_delay
from test_applicationautoscaling_discovered_tracking import test_native_tasks_multiple_policies_agreement_cooldowns_and_restart


@pytest.fixture
def scaling(emulator,services,tmp_path):
    binary=os.environ.get('AWS_MOCK_APPLICATION_SCALING_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_APPLICATION_SCALING_BINARY to cli,applicationautoscaling')
    native=os.environ.get('AWS_MOCK_TEST_ECS')=='1'
    ep,ee,ed=services('ecs',*(() if native else ('--docker','/usr/bin/false')))
    cp,ce,cd=services('cloudwatch')
    args=['--service-endpoints',str(tmp_path/'endpoints.json')]
    process,endpoint,database=emulator(*args,executable=binary)
    services.endpoints['application-autoscaling']=endpoint;publish(tmp_path,services.endpoints)
    s=SimpleNamespace(process=process,endpoint=endpoint,database=database,binary=binary,args=args,root=tmp_path,
        ep=ep,ee=ee,ed=ed,cp=cp,ce=ce,cd=cd,ecs=client(ee,'ecs'),api=client(endpoint,'application-autoscaling'),cw=client(ce,'cloudwatch'))
    s.owner=hashlib.sha256(str(ed.resolve()).encode()).hexdigest()
    try:
        s.ecs.create_cluster(clusterName='app')
        definition(s.ecs,containerDefinitions=[{'name':'web','image':IMAGE,'entryPoint':['python3','-u','-c'],'command':[SERVER],'memory':64,'stopTimeout':1}])
        s.ecs.create_service(cluster='app',serviceName='web',taskDefinition='app',desiredCount=0)
        s.api.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=10)
        yield s
    finally:
        emulator.stop();services.stop()
        if native:
            ids=docker('ps','-aq','--filter','label=aws-emulated.ecs.owner='+s.owner).split()
            if ids:docker('rm','-fv',*ids)


def rpc(s,action,input,account='000000000000',region='us-east-1'):
    return requests.post(s.ee,json=input,headers={'x-amz-target':'AwsEmulatedEcs.'+action,
        'authorization':f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/ecs/aws4_request, SignedHeaders=host, Signature=local'},timeout=10)


def start_policy(s):
    arn=policy(s.api);alarm(s.cw,arn);return arn


def test_registration_bounds_scope_atomicity_and_independent_restart(scaling,emulator,services):
    s=scaling
    with sqlite3.connect(s.database) as db:db.execute("CREATE TRIGGER fail_target BEFORE INSERT ON application_scaling_targets BEGIN SELECT RAISE(ABORT,'failed target'); END")
    with pytest.raises(ClientError):s.api.register_scalable_target(**SCOPE,MinCapacity=2)
    assert count(s.ecs)==0 and rows(s.database,'application_scaling_capacity')==0 and not activities(s.api)
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER fail_target')
    s.api.register_scalable_target(**SCOPE,MinCapacity=2)
    assert count(s.ecs)==2 and activities(s.api)[0]['StatusCode']=='Successful'
    before=s.api.describe_scalable_targets(ServiceNamespace='ecs')['ScalableTargets']
    s.ep.kill();s.ep.wait(timeout=15);s.ep,_,_=services('ecs','--docker','/usr/bin/false')
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=s.binary)
    assert count(s.ecs)==2 and s.api.describe_scalable_targets(ServiceNamespace='ecs')['ScalableTargets']==before
    for account,region in [('111111111111','us-east-1'),('000000000000','eu-west-1')]:
        other=client(s.endpoint,'application-autoscaling',account=account,region=region)
        with pytest.raises(ClientError):other.register_scalable_target(**SCOPE,MinCapacity=0,MaxCapacity=5)
        assert not other.describe_scalable_targets(ServiceNamespace='ecs')['ScalableTargets']
    with sqlite3.connect(s.database) as db:assert not db.execute("SELECT name FROM sqlite_master WHERE name='ecs_services'").fetchall()
    with sqlite3.connect(s.ed) as db:assert not db.execute("SELECT name FROM sqlite_master WHERE name='application_scaling_targets'").fetchall()


@pytest.mark.parametrize('failure',['lost-reply','source-crash','source-checkpoint','destination-checkpoint'])
def test_capacity_retries_commit_once_with_honest_activity_status(scaling,services,emulator,failure):
    s=scaling;start_policy(s)
    database=s.ed if failure=='destination-checkpoint' else s.database
    if failure in ['source-checkpoint','destination-checkpoint']:
        sql=('CREATE TRIGGER fail_capacity BEFORE INSERT ON ecs_scaling_receipts' if failure=='destination-checkpoint' else 'CREATE TRIGGER fail_capacity BEFORE DELETE ON application_scaling_capacity')+" BEGIN SELECT RAISE(ABORT,'failed capacity checkpoint'); END"
        with sqlite3.connect(database) as db:db.execute(sql)
    with cw_delay(s,services,'ApplyScalingCapacity',service='ecs',lose=failure=='lost-reply') as (entered,release,calls):
        fire(s.cw);assert entered.wait(5)
        assert count(s.ecs)==(0 if failure=='destination-checkpoint' else 1)
        assert activities(s.api)[0]['StatusCode']=='InProgress' and 'EndTime' not in activities(s.api)[0]
        if failure=='source-crash':s.process.kill();s.process.wait(timeout=15)
        release.set()
        if failure=='source-checkpoint':
            until(lambda:'failed capacity checkpoint' in (s.database.parent/'server.log').read_text())
        if failure in ['source-checkpoint','destination-checkpoint']:
            with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_capacity')
    if failure=='source-crash':s.process,_,_=emulator(*s.args,executable=s.binary)
    until(lambda:rows(s.database,'application_scaling_capacity')==0 and count(s.ecs)==1)
    assert len(activities(s.api))==1 and activities(s.api)[0]['StatusCode']=='Successful'
    assert rows(s.ed,'ecs_scaling_receipts')==1
    request=copy.deepcopy(calls[0])
    s.ecs.update_service(cluster='app',service='web',desiredCount=3)
    assert rpc(s,'ApplyScalingCapacity',request).status_code==200 and count(s.ecs)==3
    assert rpc(s,'ApplyScalingCapacity',request,account='111111111111').status_code==400
    assert rpc(s,'ApplyScalingCapacity',request,region='eu-west-1').status_code==400
    request['DesiredCount']=9
    assert rpc(s,'ApplyScalingCapacity',request).status_code==400 and count(s.ecs)==3


def test_staging_failure_rolls_back_decision_activity_and_alarm_receipt(scaling):
    s=scaling;start_policy(s)
    with sqlite3.connect(s.database) as db:db.execute("CREATE TRIGGER fail_capacity BEFORE INSERT ON application_scaling_capacity BEGIN SELECT RAISE(ABORT,'failed capacity staging'); END")
    fire(s.cw)
    until(lambda:'failed capacity staging' in (s.database.parent/'server.log').read_text())
    assert not activities(s.api) and count(s.ecs)==0
    assert rows(s.database,'application_scaling_alarm_receipts')==0 and rows(s.database,'application_scaling_decisions')==0
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER fail_capacity')
    until(lambda:count(s.ecs)==1)


@pytest.mark.parametrize('change',['update','same-count','replace','deregister'])
def test_delayed_capacity_cannot_overwrite_service_change_or_released_owner(scaling,services,change):
    s=scaling;start_policy(s)
    with cw_delay(s,services,'ApplyScalingCapacity',service='ecs',before=True) as (entered,release,calls):
        fire(s.cw);assert entered.wait(5)
        if change in ['update','same-count']:s.ecs.update_service(cluster='app',service='web',desiredCount=3 if change=='update' else 0,forceNewDeployment=True)
        elif change=='replace':
            s.ecs.delete_service(cluster='app',service='web',force=True);settled(s.ecs,inactive=True)
            s.ecs.create_service(cluster='app',serviceName='web',taskDefinition='app',desiredCount=3)
        else:
            s.api.deregister_scalable_target(**SCOPE)
            until(lambda:rows(s.ed,'ecs_scaling_releases')==1)
        release.set()
    until(lambda:rows(s.database,'application_scaling_capacity')==0)
    assert count(s.ecs)==(0 if change in ['deregister','same-count'] else 3)
    assert activities(s.api)[0]['StatusCode']=='Failed'
    rejected=rpc(s,'ApplyScalingCapacity',calls[0]).json()
    assert 'Error' in rejected
    if change=='replace':
        with pytest.raises(ClientError):s.api.register_scalable_target(**SCOPE,MinCapacity=0)
    if change in ['replace','deregister']:
        if change=='replace':s.api.deregister_scalable_target(**SCOPE)
        s.api.register_scalable_target(**SCOPE,MinCapacity=4,MaxCapacity=10)
        assert count(s.ecs)==4


def test_remote_capacity_owner_survives_combined_upgrade(scaling,emulator):
    s=scaling
    full=os.environ.get('AWS_MOCK_APPLICATION_SCALING_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_APPLICATION_SCALING_FULL_BINARY')
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=full)
    s.api.register_scalable_target(**SCOPE,MinCapacity=1)
    assert count(s.ecs)==1
    # A newly local CloudWatch policy can use the same independent ECS capacity owner.
    local=client(s.endpoint,'cloudwatch');arn=policy(s.api,AdjustmentType='ExactCapacity',StepAdjustments=[{'MetricIntervalLowerBound':0,'ScalingAdjustment':3}])
    alarm(local,arn);fire(local);until(lambda:count(s.ecs)==3)
    with sqlite3.connect(s.database) as db:assert db.execute('SELECT count(*) FROM ecs_services').fetchone()[0]==0
    s.api.deregister_scalable_target(**SCOPE)
    until(lambda:rows(s.database,'application_scaling_capacity_cleanup')==0)


def test_competing_policies_keep_immutable_capacity_requests_across_partial_batch_retry(scaling):
    s=scaling
    first=policy(s.api,'first',AdjustmentType='ExactCapacity',StepAdjustments=[{'MetricIntervalLowerBound':0,'ScalingAdjustment':3}])
    second=policy(s.api,'second',AdjustmentType='ExactCapacity',StepAdjustments=[{'MetricIntervalLowerBound':0,'ScalingAdjustment':5}])
    alarm(s.cw,first);s.cw.put_metric_alarm(**dict(alarm_request(AlarmActions=[first,second],TreatMissingData='ignore'),Threshold=10))
    fire(s.cw);until(lambda:count(s.ecs)==5 and rows(s.cd,'cloudwatch_alarm_actions')==0)
    until(lambda:rows(s.database,'application_scaling_capacity')==0)
    assert len(activities(s.api))==2 and all(a['StatusCode']=='Successful' for a in activities(s.api))
    assert rows(s.ed,'ecs_scaling_receipts')==2


def test_schedules_retry_stale_observations_without_blocking_another_resource(scaling,services):
    import datetime as dt
    import time
    s=scaling
    s.ecs.create_service(cluster='app',serviceName='other',taskDefinition='app',desiredCount=0)
    other=dict(SCOPE,ResourceId='service/app/other')
    s.api.register_scalable_target(**other,MinCapacity=0,MaxCapacity=10)
    future=dt.datetime.fromtimestamp(time.time()+3600,dt.timezone.utc).strftime('%Y-%m-%dT%H:%M:%S')
    for scope in [SCOPE,other]:s.api.put_scheduled_action(**scope,ScheduledActionName='once',Schedule='at('+future+')',ScalableTargetAction={'MinCapacity':2,'MaxCapacity':2})
    with cw_delay(s,services,'ReadScalingService',service='ecs',before=True,resource=SCOPE['ResourceId']) as (entered,release,calls):
        assert entered.wait(5)
        with sqlite3.connect(s.database) as db:
            db.execute("UPDATE application_scaling_ecs SET observed=0 WHERE resource=?",(SCOPE['ResourceId'],))
            db.execute('UPDATE application_scaling_schedules SET due=?',(time.time()-1,))
        until(lambda:s.ecs.describe_services(cluster='app',services=['other'])['services'][0]['desiredCount']==2)
        assert count(s.ecs)==0
        with sqlite3.connect(s.database) as db:
            assert db.execute('SELECT due FROM application_scaling_schedules WHERE resource=?',(SCOPE['ResourceId'],)).fetchone()[0] is not None
            assert db.execute('SELECT due FROM application_scaling_schedules WHERE resource=?',(other['ResourceId'],)).fetchone()[0] is None
        release.set()
    until(lambda:count(s.ecs)==2)
    until(lambda:rows(s.database,'application_scaling_capacity')==0)
    assert len(activities(s.api))==1


def test_discovery_removal_keeps_binding_and_pending_capacity_until_restart(scaling,services,emulator):
    s=scaling;start_policy(s)
    publish(s.root,{'application-autoscaling':s.endpoint,'cloudwatch':s.ce})
    fire(s.cw);until(lambda:rows(s.database,'application_scaling_capacity')==1)
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator('--service-endpoints',str(s.root/'missing.json'),executable=s.binary)
    assert activities(s.api)[0]['StatusCode']=='InProgress' and count(s.ecs)==0
    with pytest.raises(ClientError):s.api.register_scalable_target(**SCOPE,MinCapacity=2)
    publish(s.root,services.endpoints)
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=s.binary)
    until(lambda:count(s.ecs)==1 and rows(s.database,'application_scaling_capacity')==0)
    assert activities(s.api)[0]['StatusCode']=='Successful'


def test_existing_ecs_services_acquire_stable_scaling_identity_on_upgrade(services,monkeypatch):
    old=os.environ.get('AWS_MOCK_ECS_PRE_CAPACITY_BINARY')
    if not old:pytest.skip('Set AWS_MOCK_ECS_PRE_CAPACITY_BINARY')
    current=os.environ['AWS_MOCK_ECS_BINARY']
    monkeypatch.setenv('AWS_MOCK_ECS_BINARY',old)
    process,endpoint,database=services('ecs','--docker','/usr/bin/false')
    ecs=client(endpoint,'ecs');ecs.create_cluster(clusterName='app');definition(ecs)
    before=ecs.create_service(cluster='app',serviceName='web',taskDefinition='app',desiredCount=0)['service']
    process.kill();process.wait(timeout=15);monkeypatch.setenv('AWS_MOCK_ECS_BINARY',current)
    process,_,_=services('ecs','--docker','/usr/bin/false')
    s=SimpleNamespace(ee=endpoint)
    observed=rpc(s,'ReadScalingService',{'ResourceId':SCOPE['ResourceId']}).json()
    assert observed['Service']['serviceArn']==before['serviceArn']
    assert ecs.describe_services(cluster='app',services=['web'])['services'][0]['createdAt']==before['createdAt']
    process.kill();process.wait(timeout=15);services('ecs','--docker','/usr/bin/false')
    restored=rpc(s,'ReadScalingService',{'ResourceId':SCOPE['ResourceId']}).json()
    assert restored['Lifetime']==observed['Lifetime'] and restored['Revision']==observed['Revision']
