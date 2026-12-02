"""Independent CloudWatch actions preserve scaling decisions across failed replies."""
import json
import os
import sqlite3
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests
from botocore.exceptions import ClientError

from test_autoscaling_discovered_ec2 import independent, create, group
from test_discovered_logs import services, until
from test_service_discovery import publish
from test_instances import vm_tools
from test_sns import client
from test_cloudwatch_alarms import request, datapoint, state


@pytest.fixture
def scaling(independent, services):
    s = independent
    s.cp, s.ce, s.cd = services('cloudwatch')
    s.cw = client(s.ce, 'cloudwatch')
    s.api, s.ec2, s.vpc, s.subnet, s.template, s.group_args = create(s)
    s.api.update_auto_scaling_group(AutoScalingGroupName='workers', MaxSize=10, DefaultCooldown=0)
    s.api.suspend_processes(AutoScalingGroupName='workers', ScalingProcesses=['Launch', 'Terminate'])
    return s


def policy(s, name='scale', **changes):
    args = dict(AutoScalingGroupName='workers', PolicyName=name, PolicyType='SimpleScaling',
                AdjustmentType='ChangeInCapacity', ScalingAdjustment=1, Cooldown=0)
    args.update(changes)
    return s.api.put_scaling_policy(**args)['PolicyARN']


def fire(s, arn, name='load'):
    s.cw.put_metric_alarm(AlarmName=name, Namespace='Local', MetricName='Load', Statistic='Average',
                         Period=60, EvaluationPeriods=1, Threshold=50,
                         ComparisonOperator='GreaterThanThreshold', TreatMissingData='ignore', AlarmActions=[arn])
    s.cw.set_alarm_state(AlarmName=name, StateValue='ALARM', StateReason='test load',
                        StateReasonData=json.dumps({'recentDatapoints':[75]}))


def count(database, table):
    with sqlite3.connect(database) as db:
        return db.execute(f'SELECT count(*) FROM {table}').fetchone()[0]


def rpc(s, batch, actions, account='000000000000', region='us-east-1'):
    return requests.post(s.endpoint, json={'BatchId':batch, 'Actions':actions}, headers={
        'x-amz-target':'AwsEmulatedAutoScaling.ExecuteAlarmActions',
        'authorization':f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/autoscaling/aws4_request, SignedHeaders=host, Signature=local',
    }, timeout=10)


def action(arn, alarm='load', value=75):
    return {'Id':str(uuid.uuid4()), 'PolicyARN':arn, 'Event':{'EventId':str(uuid.uuid4()),
            'Alarm':{'AlarmName':alarm, 'StateValue':'ALARM', 'Threshold':50,
                     'ComparisonOperator':'GreaterThanThreshold', 'StateReasonData':json.dumps({'recentDatapoints':[value]})}}}


@contextmanager
def delayed(s, services, *, lose=False):
    entered, release = threading.Event(), threading.Event()
    destination = services.endpoints['autoscaling']
    calls = []
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args): pass
        def do_POST(self):
            data = self.rfile.read(int(self.headers['content-length']))
            response = requests.post(destination, data=data,
                headers={k:v for k,v in self.headers.items() if k.lower() not in ['host','content-length']}, timeout=10)
            calls.append(json.loads(data)); entered.set(); release.wait(10)
            if lose: self.close_connection=True; return
            self.send_response(response.status_code); self.send_header('content-length',str(len(response.content))); self.end_headers()
            try: self.wfile.write(response.content)
            except (BrokenPipeError,ConnectionResetError): pass
    server = ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread = threading.Thread(target=server.serve_forever,daemon=True); thread.start()
    publish(s.root,dict(services.endpoints,autoscaling=f'http://127.0.0.1:{server.server_port}'))
    try: yield entered,release,calls
    finally:
        release.set(); server.shutdown(); server.server_close(); thread.join(timeout=5)
        publish(s.root,services.endpoints)


def test_real_metric_alarm_policy_reads_scope_and_restarts(scaling, services, emulator):
    s=scaling; arn=policy(s)
    datapoint(s.cw,15)
    s.cw.put_metric_alarm(**request(AlarmActions=[arn],TreatMissingData='ignore'))
    state(s.cw,'ALARM')
    until(lambda:group(s.api)['DesiredCapacity']==1)
    until(lambda:count(s.cd,'cloudwatch_alarm_actions')==0)
    assert count(s.database,'autoscaling_alarm_receipts')==1
    alarms=s.api.describe_policies()['ScalingPolicies'][0]['Alarms']
    assert alarms[0]['AlarmName']=='requests'
    assert client(s.endpoint,'autoscaling',account='111111111111').describe_policies()['ScalingPolicies']==[]
    assert client(s.endpoint,'autoscaling',region='eu-west-1').describe_policies()['ScalingPolicies']==[]
    with sqlite3.connect(s.database) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='cloudwatch_alarms'").fetchone()
    with sqlite3.connect(s.cd) as db:
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='autoscaling_groups'").fetchone()
    s.cp.kill();s.cp.wait(timeout=15);services('cloudwatch')
    s.process.kill();s.process.wait(timeout=15);emulator(*s.args,executable=s.binary)
    assert s.api.describe_policies()['ScalingPolicies'][0]['Alarms']==alarms
    assert group(s.api)['DesiredCapacity']==1
    assert len(s.api.describe_scaling_activities()['Activities'])==1


@pytest.mark.parametrize('failure',['lost-reply','source-crash','source-checkpoint','destination-checkpoint'])
def test_accepted_actions_replay_without_duplicate_scaling(scaling,services,emulator,failure):
    s=scaling;arn=policy(s)
    if failure=='destination-checkpoint':
        with sqlite3.connect(s.database) as db:
            db.execute("CREATE TRIGGER fail_receipt BEFORE INSERT ON autoscaling_alarm_receipts BEGIN SELECT RAISE(ABORT,'failed receipt'); END")
    with delayed(s,services,lose=failure=='lost-reply') as (entered,release,calls):
        fire(s,arn)
        assert entered.wait(5)
        assert group(s.api)['DesiredCapacity']==(0 if failure=='destination-checkpoint' else 1)
        if failure=='destination-checkpoint':
            assert count(s.database,'autoscaling_activities')==0
            with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER fail_receipt')
        elif failure=='source-crash':
            s.cp.kill();s.cp.wait(timeout=15)
        elif failure=='source-checkpoint':
            with sqlite3.connect(s.cd) as db:
                db.execute("CREATE TRIGGER fail_ack BEFORE DELETE ON cloudwatch_alarm_actions BEGIN SELECT RAISE(ABORT,'failed acknowledgement'); END")
        release.set()
        if failure=='source-checkpoint':
            until(lambda:'failed acknowledgement' in (s.cd.parent/'server.log').read_text())
            with sqlite3.connect(s.cd) as db:db.execute('DROP TRIGGER fail_ack')
    if failure=='source-crash':services('cloudwatch')
    until(lambda:count(s.cd,'cloudwatch_alarm_actions')==0)
    assert group(s.api)['DesiredCapacity']==1
    assert count(s.database,'autoscaling_activities')==1
    assert count(s.database,'autoscaling_alarm_receipts')==1
    assert len(calls[0]['Actions'])==1


def test_receipts_scope_changed_payload_and_failed_batch_are_atomic(scaling,emulator):
    s=scaling;arn=policy(s);batch=str(uuid.uuid4());entry=action(arn)
    assert rpc(s,batch,[entry]).json()=={'Results':[{'Id':entry['Id']}]}
    assert group(s.api)['DesiredCapacity']==1
    s.process.kill();s.process.wait(timeout=15);emulator(*s.args,executable=s.binary)
    assert rpc(s,batch,[entry]).status_code==200
    assert group(s.api)['DesiredCapacity']==1
    for account,region in [('111111111111','us-east-1'),('000000000000','eu-west-1')]:
        assert rpc(s,batch,[entry],account,region).status_code==400
    changed=json.loads(json.dumps(entry));changed['Event']['Alarm']['AlarmName']='changed'
    assert rpc(s,batch,[changed]).status_code==400
    assert rpc(s,str(uuid.uuid4()),[entry]).status_code==400
    assert rpc(s,batch,[entry,entry]).status_code==400
    assert count(s.database,'autoscaling_activities')==1
    new=action(arn)
    assert rpc(s,batch,[new,changed]).status_code==400
    assert group(s.api)['DesiredCapacity']==1
    assert count(s.database,'autoscaling_alarm_receipts')==1
    s.api.delete_policy(PolicyName=arn)
    assert rpc(s,batch,[entry]).status_code==200
    assert count(s.database,'autoscaling_activities')==1


def test_policy_deletion_during_outage_preserves_user_alarm_and_recovers(scaling,services,emulator):
    s=scaling;arn=policy(s)
    fire(s,arn)
    until(lambda:count(s.database,'autoscaling_alarm_receipts')==1)
    s.cp.kill();s.cp.wait(timeout=15)
    s.api.delete_policy(PolicyName=arn)
    assert s.api.describe_policies()['ScalingPolicies']==[]
    assert count(s.database,'autoscaling_alarm_cleanup')==1
    s.process.kill();s.process.wait(timeout=15);emulator(*s.args,executable=s.binary)
    services('cloudwatch')
    until(lambda:count(s.database,'autoscaling_alarm_cleanup')==0)
    assert s.cw.describe_alarms()['MetricAlarms'][0]['AlarmActions']==[]
    assert count(s.cd,'cloudwatch_alarm_actions')==0
    assert group(s.api)['DesiredCapacity']==1


def test_disabled_and_suspended_policies_and_queued_action_after_alarm_deletion(scaling,services,emulator):
    s=scaling;arn=policy(s,Enabled=False)
    fire(s,arn)
    until(lambda:count(s.database,'autoscaling_alarm_receipts')==1)
    assert group(s.api)['DesiredCapacity']==0
    policy(s,Enabled=True)
    s.api.suspend_processes(AutoScalingGroupName='workers',ScalingProcesses=['AlarmNotification'])
    fire(s,arn,'suspended')
    until(lambda:count(s.database,'autoscaling_alarm_receipts')==2)
    assert group(s.api)['DesiredCapacity']==0
    s.process.kill();s.process.wait(timeout=15)
    fire(s,arn,'removed')
    until(lambda:count(s.cd,'cloudwatch_alarm_actions')==1)
    s.cw.delete_alarms(AlarmNames=['removed'])
    # Deleting an alarm stops future evaluations; already queued actions survive.
    assert count(s.cd,'cloudwatch_alarm_actions')==1
    emulator(*s.args,executable=s.binary)
    until(lambda:count(s.cd,'cloudwatch_alarm_actions')==0)
    assert count(s.database,'autoscaling_alarm_receipts')==3
    assert group(s.api)['DesiredCapacity']==0


def test_failed_group_does_not_block_other_groups(scaling):
    s=scaling;arn=policy(s)
    s.api.create_auto_scaling_group(**dict(s.group_args,AutoScalingGroupName='other',DefaultCooldown=0))
    s.api.suspend_processes(AutoScalingGroupName='other',ScalingProcesses=['Launch','Terminate'])
    good=policy(s,AutoScalingGroupName='other')
    fire(s,arn.replace(':policyName/scale',':policyName/missing'),'missing')
    fire(s,good,'healthy')
    until(lambda:group(s.api,'other')['DesiredCapacity']==1)
    assert group(s.api)['DesiredCapacity']==0
    assert count(s.cd,'cloudwatch_alarm_actions')==1


def test_remote_bindings_survive_added_modules_and_missing_discovery(scaling,services,emulator):
    s=scaling;arn=policy(s)
    fire(s,arn)
    until(lambda:group(s.api)['DesiredCapacity']==1)
    until(lambda:count(s.cd,'cloudwatch_alarm_actions')==0)
    full=os.environ.get('AWS_MOCK_AUTOSCALING_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_AUTOSCALING_FULL_BINARY for module-upgrade checks')
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=full)
    assert client(s.endpoint,'cloudwatch').describe_alarms()['MetricAlarms']==[]
    assert s.api.describe_policies()['ScalingPolicies'][0]['Alarms'][0]['AlarmName']=='load'
    policy(s,ScalingAdjustment=2)
    fire(s,arn,'updated')
    until(lambda:group(s.api)['DesiredCapacity']==3)
    until(lambda:count(s.cd,'cloudwatch_alarm_actions')==0)
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=s.binary)
    s.cp.kill();s.cp.wait(timeout=15)
    with pytest.raises(ClientError):s.api.describe_policies()
    # Missing CloudWatch cannot block ordinary manual capacity control.
    s.api.execute_policy(PolicyName=arn,HonorCooldown=False)
    assert group(s.api)['DesiredCapacity']==5
    s.api.delete_policy(PolicyName=arn)
    assert count(s.database,'autoscaling_alarm_cleanup')==1
    services('cloudwatch')
    until(lambda:count(s.database,'autoscaling_alarm_cleanup')==0)
    assert all(a['AlarmActions']==[] for a in s.cw.describe_alarms()['MetricAlarms'])


def test_native_step_policies_share_scale_in_baseline_and_keep_real_guests(scaling,services,emulator,vm_tools):
    from test_autoscaling_discovered_ec2 import native,members,guest_application
    from test_autoscaling import wait_for
    s=scaling;native(s,services,vm_tools)
    version,application=guest_application(s.ec2,s.vpc,s.subnet,s.template)
    version('independent-cloudwatch')
    s.api.update_auto_scaling_group(AutoScalingGroupName='workers',DefaultInstanceWarmup=0)
    s.api.resume_processes(AutoScalingGroupName='workers',ScalingProcesses=['Launch'])
    up=policy(s,ScalingAdjustment=2)
    datapoint(s.cw,15)
    s.cw.put_metric_alarm(**request('native-up',AlarmActions=[up],TreatMissingData='ignore'))
    state(s.cw,'ALARM',name='native-up')
    until(lambda:group(s.api)['DesiredCapacity']==2)
    s.cw.disable_alarm_actions(AlarmNames=['native-up'])
    ids=[i['InstanceId'] for i in members(s.api,2)]
    assert [application(i) for i in ids]==['independent-cloudwatch']*2
    down=[]
    for amount in [-1,-2]:
        down.append(s.api.put_scaling_policy(AutoScalingGroupName='workers',PolicyName=f'down{amount}',PolicyType='StepScaling',
            AdjustmentType='ChangeInCapacity',EstimatedInstanceWarmup=0,
            StepAdjustments=[{'MetricIntervalUpperBound':0,'ScalingAdjustment':amount}])['PolicyARN'])
    for index,actions in enumerate([down,list(reversed(down))]):
        s.api.set_desired_capacity(AutoScalingGroupName='workers',DesiredCapacity=2)
        name=f'native-down-{index}'
        s.cw.put_metric_alarm(AlarmName=name,Namespace='Local',MetricName='Idle',Statistic='Average',Period=60,EvaluationPeriods=1,
            Threshold=50,ComparisonOperator='LessThanThreshold',TreatMissingData='ignore',AlarmActions=actions)
        s.cw.set_alarm_state(AlarmName=name,StateValue='ALARM',StateReason='idle',StateReasonData=json.dumps({'recentDatapoints':[25]}))
        until(lambda:group(s.api)['DesiredCapacity']==1)
        until(lambda:count(s.cd,'cloudwatch_alarm_actions')==0)
        s.cw.delete_alarms(AlarmNames=[name])
        assert {i['InstanceId'] for i in group(s.api)['Instances']}==set(ids)
    s.cp.kill();s.cp.wait(timeout=15);services('cloudwatch')
    s.process.kill();s.process.wait(timeout=15);emulator(*s.args,executable=s.binary)
    assert group(s.api)['DesiredCapacity']==1
    s.api.resume_processes(AutoScalingGroupName='workers',ScalingProcesses=['Terminate'])
    kept=members(s.api,1)[0]['InstanceId']
    assert application(kept)=='independent-cloudwatch'
    s.api.delete_auto_scaling_group(AutoScalingGroupName='workers',ForceDelete=True)
    wait_for(lambda:s.api.describe_auto_scaling_groups()['AutoScalingGroups'],lambda rows:not rows,timeout=120)
    until(lambda:count(s.database,'autoscaling_alarm_cleanup')==0)
    assert s.cw.describe_alarms(AlarmNames=['native-up'])['MetricAlarms'][0]['AlarmActions']==[]
    assert not s.ec2.describe_volumes()['Volumes']


@pytest.mark.parametrize('region',['cn-north-1','us-gov-west-1'])
def test_independent_scaling_partition_and_account(scaling,region):
    s=scaling
    s.api,s.ec2,*_=create(s,account='111122223333',region=region)
    s.cw=client(s.ce,'cloudwatch',account='111122223333',region=region)
    s.api.suspend_processes(AutoScalingGroupName='workers',ScalingProcesses=['Launch','Terminate'])
    s.api.update_auto_scaling_group(AutoScalingGroupName='workers',DefaultCooldown=0)
    arn=policy(s)
    assert arn.startswith('arn:aws-cn:' if region.startswith('cn-') else 'arn:aws-us-gov:')
    fire(s,arn)
    until(lambda:group(s.api)['DesiredCapacity']==1)
    assert s.api.describe_policies()['ScalingPolicies'][0]['Alarms'][0]['AlarmARN'].startswith(arn.split(':autoscaling:')[0]+':cloudwatch:')
    s.api.delete_policy(PolicyName=arn)
    until(lambda:s.cw.describe_alarms()['MetricAlarms'][0]['AlarmActions']==[])


@contextmanager
def upgraded_cloudwatch(s,binary):
    import subprocess
    s.cp.kill();s.cp.wait(timeout=15)
    with (s.cd.parent/'upgraded.log').open('w') as output:
        process=subprocess.Popen([binary,'--bind',s.ce.removeprefix('http://'),'--data',str(s.cd),
            '--service-endpoints',str(s.root/'endpoints.json')],stdout=output,stderr=output)
    def ready():
        assert process.poll() is None,(s.cd.parent/'upgraded.log').read_text()
        try:return requests.get(s.ce+'/health',timeout=1).status_code==200
        except requests.RequestException:return False
    try:
        until(ready)
        yield process
    finally:
        if process.poll() is None:
            process.terminate();process.wait(timeout=30)


def test_cloudwatch_keeps_remote_actions_after_adding_autoscaling(scaling):
    s=scaling;arn=policy(s)
    full=os.environ.get('AWS_MOCK_AUTOSCALING_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_AUTOSCALING_FULL_BINARY')
    fire(s,arn)
    until(lambda:count(s.cd,'cloudwatch_alarm_actions')==0)
    assert group(s.api)['DesiredCapacity']==1
    with upgraded_cloudwatch(s,full):
        s.cw.put_metric_alarm(AlarmName='load',Namespace='Local',MetricName='Changed',Statistic='Average',Period=60,
            EvaluationPeriods=1,Threshold=50,ComparisonOperator='GreaterThanThreshold',TreatMissingData='ignore',AlarmActions=[arn])
        s.cw.set_alarm_state(AlarmName='load',StateValue='OK',StateReason='reset')
        s.cw.set_alarm_state(AlarmName='load',StateValue='ALARM',StateReason='load')
        until(lambda:group(s.api)['DesiredCapacity']==2)
        until(lambda:count(s.cd,'cloudwatch_alarm_actions')==0)
        assert client(s.ce,'autoscaling').describe_auto_scaling_groups()['AutoScalingGroups']==[]
        assert s.api.describe_policies()['ScalingPolicies'][0]['Alarms'][0]['AlarmName']=='load'


def test_legacy_local_alarm_remains_local_when_autoscaling_is_removed(scaling,services):
    from types import SimpleNamespace
    import time
    s=scaling
    old=os.environ.get('AWS_MOCK_AUTOSCALING_PRE_CLOUDWATCH_BINARY')
    if not old:pytest.skip('Set AWS_MOCK_AUTOSCALING_PRE_CLOUDWATCH_BINARY')
    # Use an older combined database to exercise the migration, rather than an
    # already migrated standalone database with newly added service modules.
    s.cp.kill();s.cp.wait(timeout=15)
    for suffix in ['', '-wal', '-shm']:
        path=s.cd.with_name(s.cd.name+suffix)
        if path.exists():path.unlink()
    with upgraded_cloudwatch(s,old):
        local=SimpleNamespace(endpoint=s.ce,ee=s.ce)
        local.api,_,*_=create(local)
        local.api.suspend_processes(AutoScalingGroupName='workers',ScalingProcesses=['Launch','Terminate'])
        local.api.update_auto_scaling_group(AutoScalingGroupName='workers',DefaultCooldown=0)
        arn=policy(local)
        s.cw.put_metric_alarm(AlarmName='local',Namespace='Local',MetricName='Load',Statistic='Average',Period=60,
            EvaluationPeriods=1,Threshold=50,ComparisonOperator='GreaterThanThreshold',TreatMissingData='ignore',AlarmActions=[arn])
    services('cloudwatch')
    s.cw.set_alarm_state(AlarmName='local',StateValue='ALARM',StateReason='local binding')
    fire(s,arn,'new-local')
    time.sleep(1)
    with sqlite3.connect(s.cd) as db:
        assert db.execute('SELECT remote_autoscaling,attempts FROM cloudwatch_alarm_actions').fetchall()==[(0,0),(0,0)]
    assert count(s.database,'autoscaling_alarm_receipts')==0
    assert group(s.api)['DesiredCapacity']==0


def test_manual_policy_without_cloudwatch_acquires_binding_on_delivery(independent,services):
    s=independent;s.api,s.ec2,*_=create(s)
    s.api.update_auto_scaling_group(AutoScalingGroupName='workers',DefaultCooldown=0)
    s.api.suspend_processes(AutoScalingGroupName='workers',ScalingProcesses=['Launch','Terminate'])
    arn=policy(s)
    assert s.api.describe_policies()['ScalingPolicies'][0]['Alarms']==[]
    s.api.execute_policy(PolicyName=arn)
    assert group(s.api)['DesiredCapacity']==1
    s.cp,s.ce,s.cd=services('cloudwatch');s.cw=client(s.ce,'cloudwatch')
    fire(s,arn)
    until(lambda:group(s.api)['DesiredCapacity']==2)
    assert s.api.describe_policies()['ScalingPolicies'][0]['Alarms'][0]['AlarmName']=='load'
    s.api.delete_policy(PolicyName=arn)
    until(lambda:s.cw.describe_alarms()['MetricAlarms'][0]['AlarmActions']==[])


def test_failed_policy_delete_and_cleanup_acknowledgement(scaling):
    s=scaling;arn=policy(s)
    fire(s,arn)
    until(lambda:count(s.database,'autoscaling_alarm_receipts')==1)
    with sqlite3.connect(s.database) as db:
        db.execute("CREATE TRIGGER fail_delete BEFORE DELETE ON autoscaling_policies BEGIN SELECT RAISE(ABORT,'failed policy delete'); END")
    with pytest.raises(ClientError,match='InternalError'):s.api.delete_policy(PolicyName=arn)
    assert count(s.database,'autoscaling_alarm_cleanup')==0
    assert s.api.describe_policies()['ScalingPolicies'][0]['PolicyARN']==arn
    assert s.cw.describe_alarms()['MetricAlarms'][0]['AlarmActions']==[arn]
    with sqlite3.connect(s.database) as db:
        db.execute('DROP TRIGGER fail_delete')
        db.execute("CREATE TRIGGER fail_cleanup BEFORE DELETE ON autoscaling_alarm_cleanup BEGIN SELECT RAISE(ABORT,'failed cleanup checkpoint'); END")
    s.api.delete_policy(PolicyName=arn)
    until(lambda:s.cw.describe_alarms()['MetricAlarms'][0]['AlarmActions']==[])
    until(lambda:'failed cleanup checkpoint' in (s.database.parent/'server.log').read_text())
    assert count(s.database,'autoscaling_alarm_cleanup')==1
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER fail_cleanup')
    until(lambda:count(s.database,'autoscaling_alarm_cleanup')==0)
    assert len(s.cw.describe_alarms()['MetricAlarms'])==1
    assert group(s.api)['DesiredCapacity']==1
