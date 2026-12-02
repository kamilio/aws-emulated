"""Independent Auto Scaling retains target ownership through failed writes and replies."""
import json
import os
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests
from botocore.exceptions import ClientError

from test_autoscaling_discovered_ec2 import independent, create, group
from test_discovered_logs import services, until
from test_service_discovery import publish
from test_sns import client
from test_instances import vm_tools


@pytest.fixture
def attached(independent, services):
    s=independent
    s.lp,s.le,s.ld=services('elasticloadbalancing')
    api,ec2,vpc,subnet,template,args=create(s)
    elb=client(s.le,'elbv2')
    tg=elb.create_target_group(Name='workers',Protocol='HTTP',Port=8080,VpcId=vpc)['TargetGroups'][0]['TargetGroupArn']
    api.attach_load_balancer_target_groups(AutoScalingGroupName='workers',TargetGroupARNs=[tg])
    api.update_auto_scaling_group(AutoScalingGroupName='workers',HealthCheckType='ELB')
    s.api,s.ec2,s.elb,s.tg,s.args_create=api,ec2,elb,tg,args
    return s


def count(path, table, where='1'):
    with sqlite3.connect(path) as db:return db.execute(f'SELECT count(*) FROM {table} WHERE {where}').fetchone()[0]


def test_targets_scope_attach_detach_restart_and_cleanup(attached, services, emulator):
    s=attached
    assert group(s.api)['TargetGroupARNs']==[s.tg]
    until(lambda:count(s.ld,'elbv2_autoscaling_references','released=0')==1)
    with pytest.raises(ClientError,match='ResourceInUse'):s.elb.delete_target_group(TargetGroupArn=s.tg)
    before=group(s.api)
    with sqlite3.connect(s.database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('ec2_resources','elbv2_resources')").fetchall()
    other=s.ec2.create_vpc(CidrBlock='10.92.0.0/16')['Vpc']['VpcId']
    wrong=s.elb.create_target_group(Name='wrong',Protocol='HTTP',Port=8080,VpcId=other)['TargetGroups'][0]['TargetGroupArn']
    for arns in [[wrong],['arn:missing']]:
        with pytest.raises(ClientError):s.api.attach_load_balancer_target_groups(AutoScalingGroupName='workers',TargetGroupARNs=arns)
        assert group(s.api)==before
    until(lambda:count(s.database,'autoscaling_target_references')==1)
    for account,region in [('111111111111','us-east-1'),('000000000000','eu-west-1')]:
        with pytest.raises(ClientError):client(s.endpoint,'autoscaling',account=account,region=region).attach_load_balancer_target_groups(AutoScalingGroupName='workers',TargetGroupARNs=[s.tg])
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=s.binary)
    s.lp.kill();s.lp.wait(timeout=15);services('elasticloadbalancing')
    assert group(s.api)==before
    if full:=os.environ.get('AWS_MOCK_AUTOSCALING_FULL_BINARY'):
        s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=full)
        assert client(s.endpoint,'elbv2').describe_target_groups()['TargetGroups']==[]
        s.api.update_auto_scaling_group(AutoScalingGroupName='workers',DefaultCooldown=17)
        assert group(s.api)['TargetGroupARNs']==[s.tg]
        # Restore the standalone build; remote bindings must remain authoritative.
        s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=s.binary)
    assert s.api.describe_load_balancer_target_groups(AutoScalingGroupName='workers')['LoadBalancerTargetGroups'][0]['LoadBalancerTargetGroupARN']==s.tg
    s.api.detach_load_balancer_target_groups(AutoScalingGroupName='workers',TargetGroupARNs=[s.tg])
    until(lambda:count(s.database,'autoscaling_target_references')==0)
    assert count(s.ld,'elbv2_autoscaling_references','released=0')==0
    s.elb.delete_target_group(TargetGroupArn=s.tg)
    s.api.delete_auto_scaling_group(AutoScalingGroupName='workers')
    until(lambda:not s.api.describe_auto_scaling_groups()['AutoScalingGroups'])
    until(lambda:count(s.database,'autoscaling_target_references')==0)
    assert count(s.ld,'elbv2_autoscaling_references','released=0')==0


def test_creation_with_targets_and_failed_source_writes_release_references(attached):
    s=attached
    args=dict(s.args_create,AutoScalingGroupName='new-workers',TargetGroupARNs=[s.tg],HealthCheckType='ELB')
    with sqlite3.connect(s.database) as db:
        db.execute("CREATE TRIGGER reject_group BEFORE INSERT ON autoscaling_groups WHEN NEW.name='new-workers' BEGIN SELECT RAISE(ABORT,'failed group write'); END")
    with pytest.raises(ClientError):s.api.create_auto_scaling_group(**args)
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER reject_group')
    until(lambda:count(s.database,'autoscaling_target_references')==1)
    assert count(s.ld,'elbv2_autoscaling_references','released=0')==1
    s.api.create_auto_scaling_group(**args)
    assert group(s.api,'new-workers')['TargetGroupARNs']==[s.tg]
    with sqlite3.connect(s.database) as db:
        db.execute("CREATE TRIGGER reject_group BEFORE UPDATE ON autoscaling_groups WHEN NEW.name='new-workers' BEGIN SELECT RAISE(ABORT,'failed group write'); END")
    with pytest.raises(ClientError):s.api.detach_load_balancer_target_groups(AutoScalingGroupName='new-workers',TargetGroupARNs=[s.tg])
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER reject_group')
    until(lambda:count(s.database,'autoscaling_target_references')==2)
    assert group(s.api,'new-workers')['TargetGroupARNs']==[s.tg]
    with pytest.raises(ClientError,match='ResourceInUse'):s.elb.delete_target_group(TargetGroupArn=s.tg)


@contextmanager
def delayed(services,path,action,*,lose=False,before=False):
    entered,release=threading.Event(),threading.Event()
    destination=services.endpoints['elasticloadbalancing'];calls=[]
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            data=self.rfile.read(int(self.headers['content-length']))
            selected=self.headers.get('x-amz-target','').endswith(action)
            if selected and before:
                calls.append(json.loads(data));entered.set();release.wait(15)
            response=requests.post(destination,data=data,headers={k:v for k,v in self.headers.items() if k.lower() not in ['host','content-length']},timeout=20)
            if selected:
                if not before:calls.append(json.loads(data));entered.set();release.wait(15)
                if lose:self.close_connection=True;return
            self.send_response(response.status_code);self.send_header('content-length',str(len(response.content)));self.end_headers()
            try:self.wfile.write(response.content)
            except (BrokenPipeError,ConnectionResetError):pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    publish(path,dict(services.endpoints,elasticloadbalancing=f'http://127.0.0.1:{server.server_port}'))
    try:yield entered,release,calls
    finally:
        release.set();server.shutdown();server.server_close();thread.join(timeout=5);publish(path,services.endpoints)


@pytest.mark.parametrize('crash',[False,True])
def test_acquisition_loss_and_source_crash_recover_orphan_ownership(attached,services,emulator,crash):
    s=attached
    args=dict(s.args_create,AutoScalingGroupName='lost',TargetGroupARNs=[s.tg])
    with delayed(services,s.root,'AcquireAutoScalingTargets',lose=True) as (entered,release,_),ThreadPoolExecutor() as pool:
        pending=pool.submit(s.api.create_auto_scaling_group,**args)
        assert entered.wait(5)
        assert count(s.ld,'elbv2_autoscaling_references','released=0')==2
        if crash:s.process.kill();s.process.wait(timeout=15)
        release.set()
        with pytest.raises(Exception):pending.result(timeout=15)
    if crash:s.process,_,_=emulator(*s.args,executable=s.binary)
    until(lambda:count(s.database,'autoscaling_target_references')==1)
    assert count(s.ld,'elbv2_autoscaling_references','released=0')==1
    assert not s.api.describe_auto_scaling_groups(AutoScalingGroupNames=['lost'])['AutoScalingGroups']


def test_remote_lookup_preserves_concurrent_source_changes(attached,services):
    s=attached
    with sqlite3.connect(s.database) as db:db.execute("UPDATE autoscaling_groups SET internal=json_set(internal,'$.nextAttempt',9999999999)")
    with delayed(services,s.root,'GetAutoScalingTargets') as (entered,release,_),ThreadPoolExecutor() as pool:
        pending=pool.submit(s.api.update_auto_scaling_group,AutoScalingGroupName='workers',DefaultCooldown=17)
        assert entered.wait(5)
        s.api.create_or_update_tags(Tags=[{'ResourceId':'workers','ResourceType':'auto-scaling-group','Key':'Concurrent','Value':'kept','PropagateAtLaunch':True}])
        release.set()
        with pytest.raises(ClientError,match='ResourceContention'):pending.result(timeout=15)
    assert group(s.api)['DefaultCooldown']==300
    assert any(t['Key']=='Concurrent' for t in group(s.api)['Tags'])


def test_destination_outage_keeps_groups_and_pending_release(attached,services):
    s=attached
    s.lp.kill();s.lp.wait(timeout=15)
    assert group(s.api)['TargetGroupARNs']==[s.tg]
    with pytest.raises(ClientError):s.api.detach_load_balancer_target_groups(AutoScalingGroupName='workers',TargetGroupARNs=[s.tg])
    s.api.delete_auto_scaling_group(AutoScalingGroupName='workers')
    assert count(s.database,'autoscaling_target_references')==1
    services('elasticloadbalancing')
    until(lambda:not s.api.describe_auto_scaling_groups()['AutoScalingGroups'])
    until(lambda:count(s.database,'autoscaling_target_references')==0)
    s.elb.delete_target_group(TargetGroupArn=s.tg)


@pytest.mark.parametrize('failure',['lost-reply','source-crash','failed-checkpoint','destination-checkpoint'])
def test_native_drain_acknowledgement_precedes_guest_termination(attached,services,emulator,vm_tools,failure):
    import base64
    import time
    from test_autoscaling_discovered_ec2 import native
    from test_autoscaling_elbv2 import SCRIPT
    from test_elbv2 import free_port
    from test_autoscaling import wait_for
    from test_elbv2_autoscaling_ownership import rpc
    s=attached
    def private():
        with sqlite3.connect(s.database) as db:return json.loads(db.execute('SELECT internal FROM autoscaling_groups').fetchone()[0])
    previous_generation=private().get('ec2Generation')
    native(s,services,vm_tools)
    until(lambda:private().get('ec2Generation')!=previous_generation and 'targetTask' not in private())
    # Native EC2 operations can wait for guest shutdown.
    from test_instances import ec2_client
    s.ec2=ec2_client(s.ee)
    template=s.args_create['LaunchTemplate']['LaunchTemplateId']
    s.ec2.create_launch_template_version(LaunchTemplateId=template,SourceVersion='1',LaunchTemplateData={'UserData':base64.b64encode(SCRIPT.encode()).decode()})
    subnets=s.ec2.describe_subnets(Filters=[{'Name':'vpc-id','Values':[s.elb.describe_target_groups(TargetGroupArns=[s.tg])['TargetGroups'][0]['VpcId']]}])['Subnets']
    second=s.ec2.create_subnet(VpcId=subnets[0]['VpcId'],CidrBlock='10.89.1.0/24',AvailabilityZone='us-east-1b')['Subnet']['SubnetId']
    lb=s.elb.create_load_balancer(Name='drain',Subnets=[subnets[0]['SubnetId'],second])['LoadBalancers'][0]
    port=free_port()
    s.elb.create_listener(LoadBalancerArn=lb['LoadBalancerArn'],Protocol='HTTP',Port=port,DefaultActions=[{'Type':'forward','TargetGroupArn':s.tg}])
    s.elb.modify_target_group(TargetGroupArn=s.tg,HealthCheckPath='/health',HealthCheckIntervalSeconds=5,HealthCheckTimeoutSeconds=2,HealthyThresholdCount=2,UnhealthyThresholdCount=2)
    s.elb.modify_target_group_attributes(TargetGroupArn=s.tg,Attributes=[{'Key':'deregistration_delay.timeout_seconds','Value':'3'}])
    s.api.update_auto_scaling_group(AutoScalingGroupName='workers',LaunchTemplate={'LaunchTemplateId':template,'Version':'2'},HealthCheckGracePeriod=240,DesiredCapacity=1)
    health=lambda:s.elb.describe_target_health(TargetGroupArn=s.tg)['TargetHealthDescriptions']
    iid=wait_for(health,lambda rows:len(rows)==1 and rows[0]['TargetHealth']['State']=='healthy',timeout=180)[0]['Target']['Id']
    assert requests.get(f'http://{lb["DNSName"]}:{port}',timeout=5).json()['instance']==iid
    with sqlite3.connect(s.ld) as db:
        original=json.loads(db.execute('SELECT request FROM elbv2_autoscaling_updates').fetchone()[0])
    def running():return s.ec2.describe_instances(InstanceIds=[iid])['Reservations'][0]['Instances'][0]['State']['Name']=='running'
    if failure=='destination-checkpoint':
        with sqlite3.connect(s.ld) as db:
            db.execute("CREATE TRIGGER reject_target_receipt BEFORE UPDATE ON elbv2_autoscaling_updates BEGIN SELECT RAISE(ABORT,'failed target receipt'); END")
        s.api.set_desired_capacity(AutoScalingGroupName='workers',DesiredCapacity=0)
        until(lambda:count(s.database,'autoscaling_groups',"json_extract(internal,'$.targetRetryAt') IS NOT NULL")==1)
        assert running()
        assert health()[0]['TargetHealth']['State']=='healthy'
        assert requests.get(f'http://{lb["DNSName"]}:{port}',timeout=5).json()['instance']==iid
        with sqlite3.connect(s.ld) as db:
            assert json.loads(db.execute('SELECT request FROM elbv2_autoscaling_updates').fetchone()[0])==original
            db.execute('DROP TRIGGER reject_target_receipt')
        wait_for(lambda:group(s.api)['Instances'],lambda rows:not rows,timeout=120)
        assert not running()
        s.api.delete_auto_scaling_group(AutoScalingGroupName='workers')
        until(lambda:count(s.database,'autoscaling_target_references')==0)
        s.elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn']);s.elb.delete_target_group(TargetGroupArn=s.tg)
        assert not s.ec2.describe_volumes()['Volumes']
        return
    if failure=='failed-checkpoint':
        with sqlite3.connect(s.database) as db:
            db.execute("CREATE TRIGGER reject_ack BEFORE UPDATE ON autoscaling_groups WHEN json_extract(OLD.internal,'$.targetTask') IS NOT NULL AND json_extract(NEW.internal,'$.targetTask') IS NULL BEGIN SELECT RAISE(ABORT,'failed target checkpoint'); END")
    with delayed(services,s.root,'SyncAutoScalingTargets',lose=failure!='failed-checkpoint') as (entered,release,calls):
        s.api.set_desired_capacity(AutoScalingGroupName='workers',DesiredCapacity=0)
        assert entered.wait(8)
        with sqlite3.connect(s.ld) as db:
            receipt=json.loads(db.execute('SELECT response FROM elbv2_autoscaling_updates').fetchone()[0])
        deadline=next(t['removeAt'] for t in receipt['groups'][s.tg]['targets'] if t['Target']['Id']==iid)
        assert running()
        if failure=='source-crash':s.process.kill();s.process.wait(timeout=15)
        # Drain can expire while acknowledgement is missing. The guest must remain alive.
        time.sleep(max(0,deadline/1000-time.time())+.3)
        assert running()
        assert rpc(s.le,'SyncAutoScalingTargets',original).status_code==400
        if failure=='failed-checkpoint':
            release.set()
            until(lambda:count(s.database,'autoscaling_groups',"json_extract(internal,'$.targetTask') IS NOT NULL")==1)
            time.sleep(.5)
            assert running()
            with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER reject_ack')
        release.set()
    if failure=='source-crash':s.process,_,_=emulator(*s.args,executable=s.binary)
    wait_for(lambda:group(s.api)['Instances'],lambda rows:not rows,timeout=120)
    with sqlite3.connect(s.ld) as db:
        replay=json.loads(db.execute('SELECT response FROM elbv2_autoscaling_updates').fetchone()[0])
    assert replay==receipt
    assert not running()
    s.api.delete_auto_scaling_group(AutoScalingGroupName='workers')
    until(lambda:count(s.database,'autoscaling_target_references')==0)
    s.elb.delete_load_balancer(LoadBalancerArn=lb['LoadBalancerArn'])
    s.elb.delete_target_group(TargetGroupArn=s.tg)
    assert not s.ec2.describe_volumes()['Volumes']


@pytest.mark.parametrize('region,partition',[('cn-north-1','aws-cn'),('us-gov-west-1','aws-us-gov')])
def test_independent_targets_in_china_and_govcloud(independent,services,region,partition):
    s=independent
    _,le,ld=services('elasticloadbalancing')
    api,ec2,vpc,subnet,template,args=create(s,region=region)
    elb=client(le,'elbv2',region=region)
    tg=elb.create_target_group(Name='regional',Protocol='HTTP',Port=8080,VpcId=vpc)['TargetGroups'][0]['TargetGroupArn']
    api.attach_load_balancer_target_groups(AutoScalingGroupName='workers',TargetGroupARNs=[tg])
    assert group(api)['AutoScalingGroupARN'].startswith('arn:'+partition+':')
    with pytest.raises(ClientError,match='ResourceInUse'):elb.delete_target_group(TargetGroupArn=tg)
    api.delete_auto_scaling_group(AutoScalingGroupName='workers')
    until(lambda:count(s.database,'autoscaling_target_references')==0)
    assert count(ld,'elbv2_autoscaling_references','released=0')==0
    elb.delete_target_group(TargetGroupArn=tg)


def test_local_ec2_with_independent_elb(emulator,services,tmp_path):
    from types import SimpleNamespace
    binary=os.environ.get('AWS_MOCK_AUTOSCALING_EC2_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_AUTOSCALING_EC2_BINARY to cli,autoscaling,ec2')
    process,endpoint,database=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=binary)
    services.endpoints['ec2']=endpoint;publish(tmp_path,services.endpoints)
    _,le,ld=services('elasticloadbalancing')
    s=SimpleNamespace(endpoint=endpoint,ee=endpoint)
    api,ec2,vpc,subnet,template,args=create(s)
    elb=client(le,'elbv2')
    tg=elb.create_target_group(Name='local-ec2',Protocol='HTTP',Port=8080,VpcId=vpc)['TargetGroups'][0]['TargetGroupArn']
    api.attach_load_balancer_target_groups(AutoScalingGroupName='workers',TargetGroupARNs=[tg])
    api.update_auto_scaling_group(AutoScalingGroupName='workers',HealthCheckType='ELB')
    process.kill();process.wait(timeout=15);emulator(executable=binary)
    assert api.describe_load_balancer_target_groups(AutoScalingGroupName='workers')['LoadBalancerTargetGroups'][0]['LoadBalancerTargetGroupARN']==tg
    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='elbv2_resources'").fetchall()
    api.delete_auto_scaling_group(AutoScalingGroupName='workers')
    until(lambda:count(database,'autoscaling_target_references')==0)
    assert count(ld,'elbv2_autoscaling_references','released=0')==0
    elb.delete_target_group(TargetGroupArn=tg)


def test_release_checkpoint_retries_after_target_group_deletion(attached):
    s=attached
    with sqlite3.connect(s.database) as db:
        db.execute("CREATE TRIGGER reject_release BEFORE DELETE ON autoscaling_target_references BEGIN SELECT RAISE(ABORT,'failed release checkpoint'); END")
    s.api.delete_auto_scaling_group(AutoScalingGroupName='workers')
    until(lambda:not s.api.describe_auto_scaling_groups()['AutoScalingGroups'])
    until(lambda:count(s.ld,'elbv2_autoscaling_references','released=0')==0)
    assert count(s.database,'autoscaling_target_references')==1
    s.elb.delete_target_group(TargetGroupArn=s.tg)
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER reject_release')
    until(lambda:count(s.database,'autoscaling_target_references')==0)


def test_target_group_reads_do_not_require_ec2(attached):
    s=attached
    s.ep.kill();s.ep.wait(timeout=15)
    rows=s.api.describe_load_balancer_target_groups(AutoScalingGroupName='workers')['LoadBalancerTargetGroups']
    assert [row['LoadBalancerTargetGroupARN'] for row in rows]==[s.tg]


def test_detaching_all_targets_releases_elb_dependency(attached):
    s=attached
    s.api.detach_load_balancer_target_groups(AutoScalingGroupName='workers',TargetGroupARNs=[s.tg])
    until(lambda:count(s.database,'autoscaling_target_references')==0)
    s.lp.kill();s.lp.wait(timeout=15)
    s.api.update_auto_scaling_group(AutoScalingGroupName='workers',DefaultCooldown=13)
    assert group(s.api)['DefaultCooldown']==13
    assert s.api.describe_load_balancer_target_groups(AutoScalingGroupName='workers')['LoadBalancerTargetGroups']==[]
    s.api.delete_auto_scaling_group(AutoScalingGroupName='workers')
    until(lambda:not s.api.describe_auto_scaling_groups()['AutoScalingGroups'])


def test_instance_terminated_before_registration_does_not_stall_replacement(attached,services,vm_tools):
    from test_autoscaling_discovered_ec2 import native
    from test_instances import ec2_client
    from test_autoscaling import wait_for
    s=attached
    def private():
        with sqlite3.connect(s.database) as db:return json.loads(db.execute('SELECT internal FROM autoscaling_groups').fetchone()[0])
    generation=private().get('ec2Generation')
    native(s,services,vm_tools)
    until(lambda:private().get('ec2Generation')!=generation and 'targetTask' not in private())
    ec2=ec2_client(s.ee)
    with delayed(services,s.root,'SyncAutoScalingTargets',before=True) as (entered,release,calls),ThreadPoolExecutor() as pool:
        s.api.update_auto_scaling_group(AutoScalingGroupName='workers',HealthCheckType='EC2',DesiredCapacity=1)
        assert entered.wait(15)
        original=calls[0]['targets'][s.tg][0]
        stopped=pool.submit(ec2.terminate_instances,InstanceIds=[original])
        until(lambda:ec2.describe_instances(InstanceIds=[original])['Reservations'][0]['Instances'][0]['State']['Name']!='running')
        release.set();stopped.result(timeout=65)
    replacement=wait_for(lambda:group(s.api)['Instances'],lambda rows:len(rows)==1 and rows[0]['InstanceId']!=original and rows[0]['LifecycleState']=='InService',timeout=60)[0]['InstanceId']
    wait_for(lambda:s.elb.describe_target_health(TargetGroupArn=s.tg)['TargetHealthDescriptions'],lambda rows:len(rows)==1 and rows[0]['Target']['Id']==replacement)
    assert private()['targetRevision']>calls[0]['revision']
    s.elb.modify_target_group_attributes(TargetGroupArn=s.tg,Attributes=[{'Key':'deregistration_delay.timeout_seconds','Value':'1'}])
    s.api.delete_auto_scaling_group(AutoScalingGroupName='workers',ForceDelete=True)
    until(lambda:not s.api.describe_auto_scaling_groups()['AutoScalingGroups'],timeout=120)
    until(lambda:count(s.database,'autoscaling_target_references')==0)
    s.elb.delete_target_group(TargetGroupArn=s.tg)
    assert not ec2.describe_volumes()['Volumes']
