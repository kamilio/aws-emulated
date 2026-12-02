"""Independent CloudWatch step actions retain durable Application Auto Scaling decisions."""
import copy
import hashlib
import json
import os
import sqlite3
import time
import uuid
from types import SimpleNamespace

import pytest
import requests

from test_discovered_logs import services, until
from test_service_discovery import publish
from test_applicationautoscaling import SCOPE, count
from test_applicationautoscaling_policy import policy, policies, activities, alarm, fire, repeat
from test_cloudwatch_alarms import datapoint, state
from test_ec2_discovered_metrics import delayed
from test_ecs import definition
from test_ecs_services import settled
from test_ecs_service_runtime import running
from test_ecs_runtime import docker, empty, IMAGE, SERVER
from test_sns import client


@pytest.fixture
def scaling(emulator, services, tmp_path):
    binary=os.environ.get('AWS_MOCK_APPLICATION_SCALING_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_APPLICATION_SCALING_BINARY to an ECS/Application Auto Scaling build')
    cp,ce,cd=services('cloudwatch')
    args=['--service-endpoints',str(tmp_path/'endpoints.json')]
    native=os.environ.get('AWS_MOCK_TEST_ECS')=='1'
    if not native: args+=['--docker','/usr/bin/false']
    process,endpoint,database=emulator(*args,executable=binary)
    services.endpoints.update({'ecs':endpoint,'application-autoscaling':endpoint})
    publish(tmp_path,services.endpoints)
    s=SimpleNamespace(process=process,endpoint=endpoint,database=database,root=tmp_path,
        cp=cp,ce=ce,cd=cd,ecs=client(endpoint,'ecs'),api=client(endpoint,'application-autoscaling'),cw=client(ce,'cloudwatch'),args=args,binary=binary)
    s.owner=hashlib.sha256(str(database.resolve()).encode()).hexdigest()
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


def rows(database,table):
    with sqlite3.connect(database) as db:return db.execute('SELECT count(*) FROM '+table).fetchone()[0]


def entry(arn):
    return {'Id':str(uuid.uuid4()),'PolicyARN':arn,'Event':{'EventId':str(uuid.uuid4()),'Alarm':{
        'AlarmName':'requests','StateValue':'ALARM','Threshold':10,'ComparisonOperator':'GreaterThanThreshold',
        'StateReasonData':json.dumps({'recentDatapoints':[15]})}}}


def rpc(s,batch,actions,account='000000000000',region='us-east-1'):
    return requests.post(s.endpoint,json={'BatchId':batch,'Actions':actions},headers={
        'x-amz-target':'AwsEmulatedApplicationAutoScaling.ExecuteAlarmActions',
        'authorization':f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/application-autoscaling/aws4_request, SignedHeaders=host, Signature=local'},timeout=10)


def test_real_metric_associations_scope_restart_and_cleanup(scaling,services,emulator):
    s=scaling;arn=policy(s.api)
    datapoint(s.cw,15);alarm(s.cw,arn);state(s.cw,'ALARM')
    until(lambda:count(s.ecs)==1);until(lambda:rows(s.cd,'cloudwatch_alarm_actions')==0)
    linked=policies(s.api)[0]['Alarms'];assert linked[0]['AlarmName']=='requests'
    assert s.api.put_scaling_policy(**SCOPE,PolicyName='scale')['Alarms']==linked
    for account,region in [('111111111111','us-east-1'),('000000000000','eu-west-1')]:
        assert policies(client(s.endpoint,'application-autoscaling',account=account,region=region))==[]
    with sqlite3.connect(s.database) as db:assert not db.execute("SELECT name FROM sqlite_master WHERE name='cloudwatch_alarms'").fetchone()
    with sqlite3.connect(s.cd) as db:assert not db.execute("SELECT name FROM sqlite_master WHERE name='application_scaling_policies'").fetchone()
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=s.binary)
    s.cp.kill();s.cp.wait(timeout=15);s.cp,_,_=services('cloudwatch')
    assert policies(s.api)[0]['Alarms']==linked and len(activities(s.api))==1
    s.api.delete_scaling_policy(**SCOPE,PolicyName='scale')
    until(lambda:s.cw.describe_alarms()['MetricAlarms'][0]['AlarmActions']==[])
    assert rows(s.database,'application_scaling_alarm_cleanup')==0
    assert len(s.cw.describe_alarms()['MetricAlarms'])==1


@pytest.mark.parametrize('failure',['lost-reply','source-crash','source-checkpoint','destination-checkpoint'])
def test_retries_never_duplicate_scaling(scaling,services,emulator,failure):
    s=scaling;arn=policy(s.api,Cooldown=0);alarm(s.cw,arn)
    if failure=='destination-checkpoint':
        with sqlite3.connect(s.database) as db:db.execute("CREATE TRIGGER fail_receipt BEFORE INSERT ON application_scaling_alarm_receipts BEGIN SELECT RAISE(ABORT,'failed receipt'); END")
    with delayed(s,services,'application-autoscaling',lose=failure=='lost-reply') as (entered,release,calls):
        fire(s.cw);assert entered.wait(5)
        assert count(s.ecs)==(0 if failure=='destination-checkpoint' else 1)
        if failure=='destination-checkpoint':
            assert activities(s.api)==[]
            with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER fail_receipt')
        elif failure=='source-crash':s.cp.kill();s.cp.wait(timeout=15)
        elif failure=='source-checkpoint':
            with sqlite3.connect(s.cd) as db:db.execute("CREATE TRIGGER fail_ack BEFORE DELETE ON cloudwatch_alarm_actions BEGIN SELECT RAISE(ABORT,'failed acknowledgement'); END")
        release.set()
        if failure=='source-checkpoint':
            until(lambda:'failed acknowledgement' in s.cd.with_name('server.log').read_text())
            with sqlite3.connect(s.cd) as db:db.execute('DROP TRIGGER fail_ack')
    if failure=='source-crash':s.cp,_,_=services('cloudwatch')
    until(lambda:rows(s.cd,'cloudwatch_alarm_actions')==0)
    assert count(s.ecs)==1 and len(activities(s.api))==1 and rows(s.database,'application_scaling_alarm_receipts')==1
    assert len(calls[0]['Actions'])==1
    # Even a later manual desired-count change must not make an accepted action run again.
    s.ecs.update_service(cluster='app',service='web',desiredCount=0)
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=s.binary)
    assert rpc(s,calls[0]['BatchId'],calls[0]['Actions']).status_code==200
    assert count(s.ecs)==0 and len(activities(s.api))==1


def test_receipts_scope_payload_conflicts_and_partial_batch_retry(scaling):
    s=scaling;first=policy(s.api,Cooldown=0);second=policy(s.api,'other',Cooldown=0,StepAdjustments=[{'MetricIntervalLowerBound':0,'ScalingAdjustment':3}])
    batch=str(uuid.uuid4());a,b=entry(first),entry(second)
    with sqlite3.connect(s.database) as db:
        db.execute("CREATE TRIGGER fail_other BEFORE UPDATE ON application_scaling_policies WHEN NEW.name='other' BEGIN SELECT RAISE(ABORT,'failed second decision'); END")
    result=rpc(s,batch,[a,b]);assert result.status_code==200
    assert result.json()['Results'][0]=={'Id':a['Id']} and result.json()['Results'][1]['Error']['Code']=='InternalError'
    assert count(s.ecs)==1 and len(activities(s.api))==1
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER fail_other')
    assert rpc(s,batch,[b]).json()=={'Results':[{'Id':b['Id']}]}
    assert count(s.ecs)==3 and len(activities(s.api))==2
    for account,region in [('111111111111','us-east-1'),('000000000000','eu-west-1')]:
        assert rpc(s,batch,[a],account,region).status_code==400
    changed=copy.deepcopy(a);changed['Event']['Alarm']['AlarmName']='different'
    assert rpc(s,batch,[changed]).status_code==400
    assert rpc(s,str(uuid.uuid4()),[a]).status_code==400
    assert rpc(s,batch,[a,a]).status_code==400
    assert count(s.ecs)==3


def test_cleanup_survives_cloudwatch_outage_and_failed_local_deletion(scaling,services,emulator):
    s=scaling;first=policy(s.api);second=policy(s.api,'other')
    alarm(s.cw,first,AlarmActions=[first,second],OKActions=[first],InsufficientDataActions=[second],ActionsEnabled=False)
    s.cp.kill();s.cp.wait(timeout=15)
    with sqlite3.connect(s.database) as db:db.execute("CREATE TRIGGER fail_delete BEFORE DELETE ON application_scaling_policies BEGIN SELECT RAISE(ABORT,'failed policy delete'); END")
    from test_iam_service_linked import error
    error('InternalError',s.api.delete_scaling_policy,**SCOPE,PolicyName='scale')
    assert rows(s.database,'application_scaling_alarm_cleanup')==0 and rows(s.database,'application_scaling_policies')==2
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER fail_delete')
    s.api.delete_scaling_policy(**SCOPE,PolicyName='scale')
    assert rows(s.database,'application_scaling_alarm_cleanup')==1
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=s.binary)
    s.cp,_,_=services('cloudwatch')
    until(lambda:rows(s.database,'application_scaling_alarm_cleanup')==0)
    saved=s.cw.describe_alarms()['MetricAlarms'][0]
    assert saved['AlarmActions']==[second] and saved['OKActions']==[] and saved['InsufficientDataActions']==[second]
    s.api.deregister_scalable_target(**SCOPE)
    until(lambda:s.cw.describe_alarms()['MetricAlarms'][0]['AlarmActions']==[])
    assert s.cw.describe_alarms()['MetricAlarms'][0]['InsufficientDataActions']==[]


def test_native_containers_scale_from_independent_alarm_and_recover(scaling,services,emulator):
    if os.environ.get('AWS_MOCK_TEST_ECS')!='1':pytest.skip('Requires Docker')
    s=scaling;arn=policy(s.api,Cooldown=0);alarm(s.cw,arn)
    datapoint(s.cw,15);state(s.cw,'ALARM');until(lambda:count(s.ecs)==1);settled(s.ecs)
    task=running(s.ecs)[0];native=task['containers'][0]['runtimeId']
    assert json.loads(docker('exec',native,'python3','-c',"import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').read().decode())"))['pid']==1
    s.cw.disable_alarm_actions(AlarmNames=['requests'])
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=s.binary)
    settled(s.ecs);assert running(s.ecs)[0]['containers'][0]['runtimeId']==native
    policy(s.api,Cooldown=0,StepAdjustments=[{'MetricIntervalLowerBound':0,'ScalingAdjustment':2}])
    s.cw.enable_alarm_actions(AlarmNames=['requests']);fire(s.cw)
    until(lambda:count(s.ecs)==3);settled(s.ecs)
    assert len(running(s.ecs))==3
    s.cw.disable_alarm_actions(AlarmNames=['requests'])
    s.ecs.delete_service(cluster='app',service='web',force=True);settled(s.ecs,inactive=True);empty(s.owner)


def test_policy_name_delimiters_do_not_change_alarm_destination(scaling):
    s=scaling
    arn=policy(s.api,'contains:autoScalingGroupName/fake:policyName/name/policyName/end')
    alarm(s.cw,arn);fire(s.cw)
    until(lambda:count(s.ecs)==1);until(lambda:rows(s.cd,'cloudwatch_alarm_actions')==0)
    assert rows(s.database,'application_scaling_alarm_receipts')==1
    assert policies(s.api)[0]['Alarms'][0]['AlarmName']=='requests'


def test_remote_policy_owner_survives_added_modules_and_cleanup_without_discovery(scaling,emulator):
    s=scaling;arn=policy(s.api);alarm(s.cw,arn)
    full=os.environ['AWS_MOCK_APPLICATION_SCALING_FULL_BINARY']
    s.process.terminate();s.process.wait(timeout=15)
    s.process,_,_=emulator(*s.args,executable=full)
    assert policies(s.api)[0]['Alarms'][0]['AlarmName']=='requests'
    fire(s.cw);until(lambda:count(s.ecs)==1)
    with sqlite3.connect(s.database) as db:
        assert db.execute('SELECT remote_cloudwatch FROM application_scaling_policies').fetchone()[0]==1
        assert db.execute('SELECT count(*) FROM cloudwatch_alarms').fetchone()[0]==0
    # A new local alarm cannot execute a remotely owned policy with the same ARN.
    local=client(s.endpoint,'cloudwatch')
    alarm(local,arn);fire(local)
    def rejected():
        with sqlite3.connect(s.database) as db:
            return db.execute("SELECT last_error FROM cloudwatch_alarm_actions WHERE last_error LIKE '%different CloudWatch%'").fetchone()
    until(rejected)
    s.process.terminate();s.process.wait(timeout=15)
    s.process,_,_=emulator('--docker','/usr/bin/false',executable=full)
    s.api.delete_scaling_policy(**SCOPE,PolicyName='scale')
    assert rows(s.database,'application_scaling_alarm_cleanup')==1
    assert s.cw.describe_alarms()['MetricAlarms'][0]['AlarmActions']==[arn]
    assert local.describe_alarms()['MetricAlarms'][0]['AlarmActions']==[arn]
    s.process.terminate();s.process.wait(timeout=15)
    s.process,_,_=emulator(*s.args,executable=s.binary)
    until(lambda:rows(s.database,'application_scaling_alarm_cleanup')==0)
    assert s.cw.describe_alarms()['MetricAlarms'][0]['AlarmActions']==[]


def test_cloudwatch_keeps_remote_routing_after_adding_application_scaling(scaling,services):
    import subprocess
    s=scaling;arn=policy(s.api);alarm(s.cw,arn)
    s.cp.terminate();s.cp.wait(timeout=15)
    with s.cd.with_name('server.log').open('a') as output:
        process=subprocess.Popen([os.environ['AWS_MOCK_APPLICATION_SCALING_FULL_BINARY'],
            '--bind',s.ce.removeprefix('http://'),'--data',str(s.cd),'--docker','/usr/bin/false',
            '--service-endpoints',str(s.root/'endpoints.json')],stdout=output,stderr=output)
    try:
        def ready():
            assert process.poll() is None
            try:return requests.get(s.ce+'/health',timeout=1).status_code==200
            except requests.ConnectionError:return False
        until(ready)
        alarm(s.cw,arn);fire(s.cw);until(lambda:count(s.ecs)==1)
        until(lambda:rows(s.cd,'cloudwatch_alarm_actions')==0)
        assert rows(s.cd,'application_scaling_alarm_receipts')==0
        assert rows(s.database,'application_scaling_alarm_receipts')==1
        with sqlite3.connect(s.cd) as db:
            assert db.execute('SELECT remote_applicationautoscaling FROM cloudwatch_alarms').fetchone()[0]==1
    finally:
        process.terminate();process.wait(timeout=15)


def test_mixed_ec2_and_application_actions_reach_their_own_services(scaling,services):
    from test_autoscaling import network
    s=scaling
    _,ec2_endpoint,_=services('ec2')
    _,asg_endpoint,asg_database=services('autoscaling')
    ec2=client(ec2_endpoint,'ec2');asg=client(asg_endpoint,'autoscaling')
    _,subnet,template=network(ec2)
    asg.create_auto_scaling_group(AutoScalingGroupName='workers',MinSize=0,MaxSize=10,DesiredCapacity=0,
        VPCZoneIdentifier=subnet,LaunchTemplate={'LaunchTemplateId':template,'Version':'$Latest'})
    asg.suspend_processes(AutoScalingGroupName='workers',ScalingProcesses=['Launch','Terminate'])
    group_policy=asg.put_scaling_policy(AutoScalingGroupName='workers',PolicyName='instances',
        PolicyType='SimpleScaling',AdjustmentType='ChangeInCapacity',ScalingAdjustment=2,Cooldown=0)['PolicyARN']
    app_policy=policy(s.api,Cooldown=0)
    alarm(s.cw,app_policy,AlarmActions=[app_policy,group_policy]);fire(s.cw)
    until(lambda:count(s.ecs)==1)
    until(lambda:asg.describe_auto_scaling_groups()['AutoScalingGroups'][0]['DesiredCapacity']==2)
    until(lambda:rows(s.cd,'cloudwatch_alarm_actions')==0)
    assert rows(s.database,'application_scaling_alarm_receipts')==1
    assert rows(asg_database,'autoscaling_alarm_receipts')==1


def test_slow_action_delivery_does_not_hold_control_requests(scaling,services):
    s=scaling;arn=policy(s.api);alarm(s.cw,arn)
    with delayed(s,services,'application-autoscaling') as (entered,release,calls):
        fire(s.cw);assert entered.wait(5)
        started=time.monotonic()
        assert s.api.describe_scalable_targets(ServiceNamespace='ecs')['ScalableTargets']
        s.cw.disable_alarm_actions(AlarmNames=['requests'])
        s.ecs.update_service(cluster='app',service='web',healthCheckGracePeriodSeconds=7)
        assert time.monotonic()-started<3
        release.set()
    until(lambda:rows(s.cd,'cloudwatch_alarm_actions')==0)
    assert count(s.ecs)==1 and len(activities(s.api))==1
