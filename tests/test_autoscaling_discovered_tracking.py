"""Managed target tracking across separate Auto Scaling and CloudWatch stores."""
import copy
import json
import sqlite3
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests
from botocore.exceptions import ClientError

from test_cloudwatch_discovered_autoscaling import scaling, count, action, rpc, delayed, policy
from test_autoscaling_discovered_ec2 import independent, group
from test_discovered_logs import services, until
from test_service_discovery import publish
from test_applicationautoscaling_tracking import custom, points, pair
from test_autoscaling_policies import policies
from test_cloudwatch_alarms import request
from test_sns import client
from test_instances import vm_tools


def tracking(s, name='track', metric='Requests', target=50, **changes):
    config=dict(TargetValue=target, CustomizedMetricSpecification=custom(metric))
    config.update(changes.pop('configuration',{}))
    return s.api.put_scaling_policy(AutoScalingGroupName='workers', PolicyName=name,
        PolicyType='TargetTrackingScaling', TargetTrackingConfiguration=config, EstimatedInstanceWarmup=changes.pop('EstimatedInstanceWarmup',0), **changes)


def cw_rpc(s, operation, data, account='000000000000', region='us-east-1'):
    return requests.post(s.ce,json=data,headers={'x-amz-target':'AwsEmulatedCloudWatch.'+operation,
        'authorization':f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/monitoring/aws4_request, SignedHeaders=host, Signature=local'},timeout=10)


@contextmanager
def cw_delay(s, services, operation='PutAutoScalingPolicyAlarms', *, before=False, lose=False, first_only=False, service='cloudwatch', resource=None):
    entered,release=threading.Event(),threading.Event()
    destination=services.endpoints[service];calls=[]
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            data=self.rfile.read(int(self.headers['content-length']))
            selected=self.headers.get('x-amz-target','').endswith(operation) and (resource is None or json.loads(data).get('ResourceId')==resource)
            if selected:
                calls.append(json.loads(data))
                selected = not first_only or len(calls)==1
                if selected and before:entered.set();release.wait(12)
            response=requests.post(destination,data=data,headers={k:v for k,v in self.headers.items() if k.lower() not in ['host','content-length']},timeout=10)
            if selected and not before:entered.set();release.wait(12)
            if selected and lose:self.close_connection=True;return
            self.send_response(response.status_code);self.send_header('content-length',str(len(response.content)));self.end_headers()
            try:self.wfile.write(response.content)
            except (BrokenPipeError,ConnectionResetError):pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    publish(s.root,dict(services.endpoints,**{service:f'http://127.0.0.1:{server.server_port}'}))
    try:yield entered,release,calls
    finally:
        release.set();server.shutdown();server.server_close();thread.join(timeout=5)
        publish(s.root,services.endpoints)


def test_owned_alarm_lifecycle_validation_and_restart(scaling,services,emulator):
    s=scaling; result=tracking(s);arn=result['PolicyARN']
    original=pair(s.cw,arn)
    assert len(result['Alarms'])==2
    assert original['high']['Threshold']==50 and original['low']['Threshold']==45
    assert original['high']['EvaluationPeriods']==3 and original['low']['EvaluationPeriods']==15
    assert tracking(s,target=60,configuration={'DisableScaleIn':True})['PolicyARN']==arn
    assert pair(s.cw,arn).keys()=={'high'}
    assert pair(s.cw,arn)['high']['AlarmName']==original['high']['AlarmName']
    assert tracking(s)['PolicyARN']==arn
    before=policies(s.api)
    with pytest.raises(ClientError):tracking(s,name='duplicate')
    with pytest.raises(ClientError):tracking(s,name='invalid',configuration={'CustomizedMetricSpecification':dict(custom('Bad'),Dimensions=[{'Name':'x','Value':'a'},{'Name':'x','Value':'b'}])})
    assert policies(s.api)==before and count(s.database,'autoscaling_alarm_updates')==0
    assert client(s.endpoint,'autoscaling',account='111111111111').describe_policies()['ScalingPolicies']==[]
    s.cp.kill();s.cp.wait(timeout=15);s.cp,_,_=services('cloudwatch')
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=s.binary)
    assert policies(s.api)==before
    assert {a['AlarmName'] for a in pair(s.cw,arn).values()}=={a['AlarmName'] for a in original.values()}
    assert policy(s,name='track')==arn and not pair(s.cw,arn)
    assert tracking(s)['PolicyARN']==arn
    low=original['low']['AlarmName']
    s.cw.delete_alarms(AlarmNames=[low]);s.cw.put_metric_alarm(**request(low))
    before=policies(s.api)
    with pytest.raises(ClientError):tracking(s,target=80)
    assert policies(s.api)==before and pair(s.cw,arn)['high']['Threshold']==50
    s.cw.put_metric_alarm(**request('user',AlarmActions=[arn]))
    s.api.delete_policy(PolicyName=arn)
    until(lambda:count(s.database,'autoscaling_alarm_cleanup')==0)
    remaining=s.cw.describe_alarms()['MetricAlarms']
    assert {a['AlarmName'] for a in remaining}=={low,'user'}
    assert all(a['AlarmActions']==[] for a in remaining)
    with sqlite3.connect(s.database) as db:assert not db.execute("SELECT name FROM sqlite_master WHERE name='cloudwatch_alarms'").fetchall()
    with sqlite3.connect(s.cd) as db:assert not db.execute("SELECT name FROM sqlite_master WHERE name='autoscaling_policies'").fetchall()


@pytest.mark.parametrize('failure',['lost-reply','source-crash','source-checkpoint','destination-checkpoint'])
def test_policy_update_recovery(scaling,services,emulator,failure):
    s=scaling;arn=tracking(s)['PolicyARN']
    before=policies(s.api)
    database=s.database if failure=='source-checkpoint' else s.cd
    if failure in ['source-checkpoint','destination-checkpoint']:
        table='autoscaling_policies' if failure=='source-checkpoint' else 'cloudwatch_tracking_updates'
        with sqlite3.connect(database) as db:db.execute(f"CREATE TRIGGER fail_tracking BEFORE INSERT ON {table} BEGIN SELECT RAISE(ABORT,'failed tracking checkpoint'); END")
        with pytest.raises(ClientError):tracking(s,target=75)
        assert count(s.database,'autoscaling_alarm_updates')==1
        assert policies(s.api)[0]['TargetTrackingConfiguration']==before[0]['TargetTrackingConfiguration']
        assert pair(s.cw,arn)['high']['Threshold']==(75 if failure=='source-checkpoint' else 50)
        s.process.kill();s.process.wait(timeout=15)
        with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_tracking')
        s.process,_,_=emulator(*s.args,executable=s.binary)
    else:
        with cw_delay(s,services,lose=failure=='lost-reply') as (entered,release,calls):
            with ThreadPoolExecutor() as pool:
                future=pool.submit(tracking,s,target=75)
                assert entered.wait(5)
                assert count(s.database,'autoscaling_alarm_updates')==1
                assert policies(s.api)[0]['TargetTrackingConfiguration']==before[0]['TargetTrackingConfiguration']
                assert pair(s.cw,arn)['high']['Threshold']==75
                with pytest.raises(ClientError) as error:tracking(s,name='concurrent',metric='Other')
                assert error.value.response['Error']['Code']=='ResourceContention'
                if failure=='source-crash':s.process.kill();s.process.wait(timeout=15)
                release.set()
                with pytest.raises(Exception):future.result(timeout=15)
        if failure=='source-crash':s.process,_,_=emulator(*s.args,executable=s.binary)
    until(lambda:count(s.database,'autoscaling_alarm_updates')==0)
    assert policies(s.api)[0]['TargetTrackingConfiguration']['TargetValue']==75
    assert pair(s.cw,arn)['high']['Threshold']==75
    assert pair(s.cw,arn)['low']['Threshold']==67.5
    assert count(s.cd,'cloudwatch_tracking_updates')==2


@pytest.mark.parametrize('remove_group',[False,True])
def test_delete_during_unaccepted_update_cannot_resurrect_alarms(scaling,services,remove_group):
    s=scaling
    with cw_delay(s,services,before=True) as (entered,release,calls):
        with ThreadPoolExecutor() as pool:
            future=pool.submit(tracking,s)
            assert entered.wait(5)
            arn=calls[0]['PolicyARN']
            if remove_group:s.api.delete_auto_scaling_group(AutoScalingGroupName='workers',ForceDelete=True)
            else:s.api.delete_policy(PolicyName=arn)
            until(lambda:count(s.cd,'cloudwatch_deleted_scaling_policies')==1)
            release.set()
            with pytest.raises(ClientError):future.result(timeout=15)
    assert not policies(s.api) and not s.cw.describe_alarms()['MetricAlarms']
    assert cw_rpc(s,'PutAutoScalingPolicyAlarms',dict(calls[0],UpdateId=str(uuid.uuid4()))).json()['Error']['Code']=='ResourceContention'
    assert not s.cw.describe_alarms()['MetricAlarms']


def test_real_metric_scaling_and_immutable_action_replay(scaling,services):
    s=scaling;arn=tracking(s)['PolicyARN']
    with delayed(s,services,lose=True) as (entered,release,calls):
        points(s.cw,100)
        assert entered.wait(5)
        assert group(s.api)['DesiredCapacity']==1
        release.set()
    until(lambda:count(s.cd,'cloudwatch_alarm_actions')==0)
    assert count(s.database,'autoscaling_alarm_receipts')==1
    assert count(s.database,'autoscaling_activities')==1
    payload=calls[0];original=copy.deepcopy(payload)
    # A receipt is replayable even after the authoritative alarm and policy vanish.
    s.api.delete_policy(PolicyName=arn)
    until(lambda:count(s.database,'autoscaling_alarm_cleanup')==0)
    s.cp.kill();s.cp.wait(timeout=15)
    assert rpc(s,payload['BatchId'],payload['Actions']).status_code==200
    assert payload==original and group(s.api)['DesiredCapacity']==1
    changed=copy.deepcopy(payload);changed['Actions'][0]['Event']['Alarm']['Threshold']=1
    assert rpc(s,changed['BatchId'],changed['Actions']).status_code==400
    assert count(s.database,'autoscaling_activities')==1


def test_policy_change_during_authoritative_alarm_read_retries(scaling,services):
    s=scaling;arn=tracking(s)['PolicyARN']
    with cw_delay(s,services,'GetAutoScalingTrackingAlarms') as (entered,release,calls):
        points(s.cw,100)
        assert entered.wait(5)
        assert group(s.api)['DesiredCapacity']==0
        tracking(s,target=200)
        release.set()
    until(lambda:count(s.cd,'cloudwatch_alarm_actions')==0)
    assert group(s.api)['DesiredCapacity']==0
    assert count(s.database,'autoscaling_alarm_receipts')==0
    assert count(s.database,'autoscaling_activities')==0


def test_rejected_update_reply_stays_rejected_after_worker_acknowledges(scaling,services):
    s=scaling;arn=tracking(s)['PolicyARN']
    low=pair(s.cw,arn)['low']['AlarmName']
    s.cw.delete_alarms(AlarmNames=[low]);s.cw.put_metric_alarm(**request(low))
    with cw_delay(s,services,first_only=True) as (entered,release,calls):
        with ThreadPoolExecutor() as pool:
            future=pool.submit(tracking,s)
            assert entered.wait(5)
            until(lambda:count(s.database,'autoscaling_alarm_updates')==0)
            release.set()
            with pytest.raises(ClientError) as error:future.result(timeout=10)
            assert error.value.response['Error']['Code']=='ValidationError'
    assert pair(s.cw,arn)['high']['Threshold']==50


def test_native_tracking_warmup_restart_and_conservative_scale_in(scaling,services,emulator,vm_tools):
    from test_autoscaling_discovered_ec2 import native,members,guest_application
    from test_autoscaling import wait_for
    from test_applicationautoscaling_policy import repeat
    s=scaling;native(s,services,vm_tools)
    version,application=guest_application(s.ec2,s.vpc,s.subnet,s.template)
    version('independent-tracking')
    s.api.update_auto_scaling_group(AutoScalingGroupName='workers',MaxSize=2)
    s.api.resume_processes(AutoScalingGroupName='workers',ScalingProcesses=['Launch'])
    arn=tracking(s,EstimatedInstanceWarmup=600)['PolicyARN']
    points(s.cw,100)
    first=members(s.api,1)[0]['InstanceId']
    assert application(first)=='independent-tracking'
    before=count(s.database,'autoscaling_alarm_receipts');repeat(s.cd)
    until(lambda:count(s.database,'autoscaling_alarm_receipts')>before)
    assert group(s.api)['DesiredCapacity']==1
    with sqlite3.connect(s.database) as db:
        db.execute("UPDATE autoscaling_groups SET internal=json_set(internal,'$.memberWarmups',json(?)) WHERE name='workers'",(json.dumps({first:0}),))
    repeat(s.cd)
    ids=[i['InstanceId'] for i in members(s.api,2)]
    assert [application(i) for i in ids]==['independent-tracking']*2
    other=tracking(s,'other',metric='Other')['PolicyARN']
    tracking(s,metric='Idle')
    points(s.cw,0,name='Idle')
    before=count(s.database,'autoscaling_alarm_receipts');repeat(s.cd)
    until(lambda:count(s.database,'autoscaling_alarm_receipts')>before)
    assert group(s.api)['DesiredCapacity']==2
    s.cp.kill();s.cp.wait(timeout=15);s.cp,_,_=services('cloudwatch')
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=s.binary)
    assert [application(i) for i in ids]==['independent-tracking']*2
    with sqlite3.connect(s.database) as db:
        db.execute("UPDATE autoscaling_groups SET internal=json_set(internal,'$.memberWarmups',json(?)) WHERE name='workers'",(json.dumps(dict.fromkeys(ids,0)),))
    s.api.resume_processes(AutoScalingGroupName='workers',ScalingProcesses=['Terminate'])
    points(s.cw,20,name='Other');repeat(s.cd)
    remaining=members(s.api,1)[0]['InstanceId']
    assert application(remaining)=='independent-tracking'
    before=count(s.database,'autoscaling_alarm_receipts');repeat(s.cd)
    until(lambda:count(s.database,'autoscaling_alarm_receipts')>before)
    assert group(s.api)['DesiredCapacity']==1
    tracking(s,'other',metric='Other',configuration={'DisableScaleIn':True})
    assert pair(s.cw,other).keys()=={'high'}
    repeat(s.cd)
    members(s.api,0)
    assert group(s.api)['DesiredCapacity']==0
    s.api.delete_auto_scaling_group(AutoScalingGroupName='workers',ForceDelete=True)
    wait_for(lambda:s.api.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows,timeout=120)
    until(lambda:count(s.database,'autoscaling_alarm_cleanup')==0)
    assert not s.cw.describe_alarms()['MetricAlarms']
    assert not s.ec2.describe_volumes()['Volumes']


def test_inflight_event_from_old_configuration_cannot_scale(scaling):
    s=scaling;arn=tracking(s)['PolicyARN']
    old=pair(s.cw,arn)['high']
    # No metric is published: retain an old evaluated state across the policy
    # update to exercise the race before CloudWatch evaluates the new metric.
    with sqlite3.connect(s.cd) as db:
        old['StateValue']='ALARM'
        old['StateReasonData']=json.dumps({'recentDatapoints':[100]})
        db.execute("UPDATE cloudwatch_alarms SET document=? WHERE name=?",(json.dumps(old,default=lambda value:value.timestamp()),old['AlarmName']))
    event=json.loads(json.dumps(old,default=lambda value:value.timestamp()))
    tracking(s,metric='Changed')
    entry=action(arn);entry['Event']['Alarm']=event
    assert rpc(s,str(uuid.uuid4()),[entry]).status_code==200
    assert group(s.api)['DesiredCapacity']==0
    assert s.api.describe_scaling_activities()['Activities'][0]['StatusCode']=='Cancelled'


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


def test_module_upgrades_preserve_remote_tracking_owner(scaling,services,emulator):
    import os
    from test_cloudwatch_discovered_autoscaling import upgraded_cloudwatch
    full=os.environ.get('AWS_MOCK_AUTOSCALING_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_AUTOSCALING_FULL_BINARY')
    s=scaling;arn=tracking(s)['PolicyARN']
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=full)
    with upgraded_cloudwatch(s,full):
        tracking(s,target=75)
        assert pair(s.cw,arn)['high']['Threshold']==75
        assert not client(s.endpoint,'cloudwatch').describe_alarms()['MetricAlarms']
        other=tracking(s,'other',metric='Other')['PolicyARN']
        assert len(pair(s.cw,other))==2
        assert not client(s.endpoint,'cloudwatch').describe_alarms()['MetricAlarms']
        points(s.cw,100)
        until(lambda:group(s.api)['DesiredCapacity']==1)
        until(lambda:count(s.cd,'cloudwatch_alarm_actions')==0)
        assert client(s.ce,'autoscaling').describe_auto_scaling_groups()['AutoScalingGroups']==[]
    s.cp,_,_=services('cloudwatch')
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=s.binary)
    assert len(pair(s.cw,arn))==2 and len(pair(s.cw,other))==2
    s.api.delete_auto_scaling_group(AutoScalingGroupName='workers',ForceDelete=True)
    until(lambda:count(s.database,'autoscaling_alarm_cleanup')==0)
    assert not s.cw.describe_alarms()['MetricAlarms']


def test_staging_failure_and_user_alarm_replacement_preserve_ownership(scaling):
    s=scaling
    with sqlite3.connect(s.database) as db:
        db.execute("CREATE TRIGGER reject_staging BEFORE INSERT ON autoscaling_alarm_updates BEGIN SELECT RAISE(ABORT,'failed staging'); END")
    with pytest.raises(ClientError):tracking(s)
    assert not policies(s.api) and not s.cw.describe_alarms()['MetricAlarms']
    assert count(s.cd,'cloudwatch_tracking_updates')==0
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER reject_staging')
    arn=tracking(s)['PolicyARN'];high=pair(s.cw,arn)['high']
    s.cw.delete_alarms(AlarmNames=[high['AlarmName']])
    fields=['AlarmName','Namespace','MetricName','Dimensions','Statistic','Period','EvaluationPeriods','Threshold','ComparisonOperator','AlarmActions']
    s.cw.put_metric_alarm(**{key:high[key] for key in fields})
    s.cw.set_alarm_state(AlarmName=high['AlarmName'],StateValue='ALARM',StateReason='user replacement',StateReasonData=json.dumps({'recentDatapoints':[100]}))
    until(lambda:count(s.database,'autoscaling_alarm_receipts')>0)
    assert group(s.api)['DesiredCapacity']==0
    with pytest.raises(ClientError):tracking(s)
    s.cw.delete_alarms(AlarmNames=[high['AlarmName']]);tracking(s)
    points(s.cw,100)
    until(lambda:group(s.api)['DesiredCapacity']==1)


@pytest.mark.parametrize('region',['cn-north-1','us-gov-west-1'])
def test_tracking_partition_scope(scaling,region):
    from test_autoscaling_discovered_ec2 import create
    s=scaling;s.api,s.ec2,*_=create(s,account='111122223333',region=region)
    s.cw=client(s.ce,'cloudwatch',account='111122223333',region=region)
    s.api.suspend_processes(AutoScalingGroupName='workers',ScalingProcesses=['Launch','Terminate'])
    arn=tracking(s)['PolicyARN']
    assert arn.startswith('arn:aws-cn:' if region.startswith('cn-') else 'arn:aws-us-gov:')
    points(s.cw,100)
    until(lambda:group(s.api)['DesiredCapacity']==1)
    s.api.delete_policy(PolicyName=arn)
    until(lambda:count(s.database,'autoscaling_alarm_cleanup')==0)
    assert not s.cw.describe_alarms()['MetricAlarms']


def test_inflight_tracking_action_is_discarded_after_policy_type_change(scaling,services):
    s=scaling;arn=tracking(s)['PolicyARN']
    publish(s.root,dict(services.endpoints,autoscaling='http://127.0.0.1:1'))
    points(s.cw,100)
    until(lambda:count(s.cd,'cloudwatch_alarm_actions')>0)
    with sqlite3.connect(s.cd) as db:
        event,raw,batch=db.execute('SELECT event_id,message,scaling_batch FROM cloudwatch_alarm_actions').fetchone()
    entry={'Id':event,'PolicyARN':arn,'Event':json.loads(raw)}
    policy(s,name='track',ScalingAdjustment=2)
    assert not pair(s.cw,arn)
    publish(s.root,services.endpoints)
    assert rpc(s,batch or str(uuid.uuid4()),[entry]).status_code==200
    assert group(s.api)['DesiredCapacity']==0


def test_new_alarm_action_waits_for_policy_commit(scaling):
    s=scaling;arn=tracking(s)['PolicyARN']
    with sqlite3.connect(s.database) as db:
        db.execute("CREATE TRIGGER fail_policy BEFORE INSERT ON autoscaling_policies BEGIN SELECT RAISE(ABORT,'failed policy commit'); END")
    with pytest.raises(ClientError):tracking(s,target=75)
    points(s.cw,100)
    until(lambda:count(s.cd,'cloudwatch_alarm_actions')>0)
    def pending():
        with sqlite3.connect(s.cd) as db:
            return db.execute("SELECT count(*) FROM cloudwatch_alarm_actions WHERE last_error LIKE '%still pending%'").fetchone()[0]
    until(pending)
    assert count(s.database,'autoscaling_alarm_receipts')==0
    assert group(s.api)['DesiredCapacity']==0
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER fail_policy')
    until(lambda:count(s.database,'autoscaling_alarm_updates')==0)
    until(lambda:group(s.api)['DesiredCapacity']==1)
    until(lambda:count(s.cd,'cloudwatch_alarm_actions')==0)
    assert count(s.database,'autoscaling_alarm_receipts')==1
