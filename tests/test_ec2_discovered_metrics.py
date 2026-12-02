"""Raw guest transport failure cases; test_ec2_metrics exercises real QEMU counters."""
import json
import sqlite3
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

import pytest
import requests

from test_discovered_logs import services, until
from test_ec2_metrics import points, sample
from test_cloudwatch_metrics import client as cloudwatch
from test_service_discovery import publish


@pytest.fixture
def measured(services, tmp_path):
    cp, ce, cd = services('cloudwatch')
    ep, ee, ed = services('ec2')
    ap, ae, ad = services('autoscaling')
    iid, token = 'i-0123456789abcdef0', uuid.uuid4().hex
    instance = dict(instanceId=iid, imageId='ami-test', instanceType='t3.micro', instanceState={'name':'running'}, monitoring={'state':'enabled'}, tagSet=[])
    with sqlite3.connect(ed) as db:
        db.execute("INSERT INTO ec2_resources(account,region,kind,id,document,attributes) VALUES('000000000000','us-east-1','instance',?,?,?)", (iid,json.dumps(instance),json.dumps({'seedToken':token,'metricsOwner':'remote'})))
    return SimpleNamespace(cp=cp, ce=ce, cd=cd, ep=ep, ee=ee, ed=ed, ap=ap, ae=ae, ad=ad, iid=iid, token=token, root=tmp_path, cw=cloudwatch(ce), url=f'{ee}/__aws_mock/ec2/{iid}/{token}/metrics', n=0)


def report(s, *, advance=True):
    if advance and sample(s.ed,s.iid):
        # Keep the synthetic observation inside the current unfinished minute.
        now=time.time()
        if now%60 < .2: time.sleep(.2)
        at=max(time.time()-1, int(time.time()//60)*60+.01)
        with sqlite3.connect(s.ed) as db:
            db.execute("UPDATE ec2_metric_samples SET document=json_set(document,'$.at',?)",(at,))
    s.n+=1
    value=dict(boot='00000000-0000-0000-0000-000000000001', uptime=str(s.n*20), cpu=f'cpu {s.n*100} 0 0 {s.n*100} 0 0 0 0', interfaces=['eth0'], network=f'eth0: {s.n*1000} 1 0 0 0 0 0 0 {s.n*2000} 1 0 0 0 0 0 0')
    return requests.post(s.url,json=value,timeout=10)


def close(s):
    with sqlite3.connect(s.ed) as db:
        db.execute('UPDATE ec2_metric_buckets SET slot=slot-180')


def count(db, table):
    with sqlite3.connect(db) as connection:
        return connection.execute('SELECT COUNT(*) FROM '+table).fetchone()[0]


def total(s, name='NetworkIn'):
    return sum(p['Sum'] for p in points(s.cw,s.iid,name))


def bind(s, warmup=0):
    owner=f'arn:aws:autoscaling:us-east-1:000000000000:autoScalingGroup:{uuid.uuid4()}:autoScalingGroupName/workers'
    group=dict(AutoScalingGroupName='workers',AutoScalingGroupARN=owner,DefaultInstanceWarmup=1000,Instances=[{'InstanceId':s.iid,'LifecycleState':'InService'}])
    internal=dict(nextAttempt=int(time.time())+3600,memberTimes={s.iid:int(time.time())},memberWarmups={s.iid:warmup})
    with sqlite3.connect(s.ad) as db:
        db.execute("INSERT INTO autoscaling_groups(account,region,name,document,internal) VALUES('000000000000','us-east-1','workers',?,?)",(json.dumps(group),json.dumps(internal)))
    with sqlite3.connect(s.ed) as db:
        db.execute("UPDATE ec2_resources SET attributes=json_set(attributes,'$.autoScalingOwner',?),document=json_set(document,'$.tagSet',json(?)) WHERE kind='instance'",(owner,json.dumps([{'key':'aws:autoscaling:groupName','value':'workers'}])))
    return owner


def group_buckets(s):
    with sqlite3.connect(s.ed) as db:
        return [json.loads(raw) for raw, in db.execute('SELECT dimensions FROM ec2_metric_buckets') if any(d[0]['Name']=='AutoScalingGroupName' for d in json.loads(raw))]


@contextmanager
def delayed(s, services, service, *, lose=False):
    destination=services.endpoints[service]
    entered,release=threading.Event(),threading.Event(); calls=[]
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args): pass
        def do_POST(self):
            body=self.rfile.read(int(self.headers['content-length']))
            response=requests.post(destination,data=body,headers={k:v for k,v in self.headers.items() if k.lower() not in ['host','content-length']},timeout=10)
            calls.append(json.loads(body));entered.set();release.wait(10)
            if lose:self.close_connection=True;return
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


@pytest.mark.parametrize('failure',['lost-reply','source-crash','source-checkpoint','destination-checkpoint'])
def test_metric_batches_recover_without_double_counting(measured,services,failure):
    s=measured
    assert report(s).status_code==204 and report(s).status_code==204
    if failure=='destination-checkpoint':
        with sqlite3.connect(s.cd) as db:db.execute("CREATE TRIGGER reject_metrics BEFORE INSERT ON cloudwatch_metric_receipts BEGIN SELECT RAISE(ABORT,'failed receipt'); END")
    with delayed(s,services,'cloudwatch',lose=failure=='lost-reply') as (entered,release,calls):
        close(s);assert entered.wait(5)
        assert total(s)==(0 if failure=='destination-checkpoint' else 1000)
        if failure=='source-crash':
            # No real runtime backs this protocol fixture; stop its catalog row before restore.
            with sqlite3.connect(s.ed) as db:db.execute("UPDATE ec2_resources SET document=json_set(document,'$.instanceState.name','terminated')")
            s.ep.kill();s.ep.wait(timeout=15)
        elif failure=='source-checkpoint':
            with sqlite3.connect(s.ed) as db:db.execute("CREATE TRIGGER reject_ack BEFORE DELETE ON ec2_metric_pending BEGIN SELECT RAISE(ABORT,'failed acknowledgement'); END")
        elif failure=='destination-checkpoint':
            with sqlite3.connect(s.cd) as db:db.execute('DROP TRIGGER reject_metrics')
        release.set()
        if failure=='source-checkpoint':
            until(lambda:'failed acknowledgement' in (s.ed.parent/'server.log').read_text())
            with sqlite3.connect(s.ed) as db:db.execute('DROP TRIGGER reject_ack')
    if failure=='source-crash':s.ep,_,_=services('ec2')
    until(lambda:total(s)==1000 and count(s.ed,'ec2_metric_pending')==0)
    assert total(s,'NetworkOut')==2000
    cpu=points(s.cw,s.iid,'CPUUtilization');assert len(cpu)==1 and cpu[0]['Average']==50
    assert not points(cloudwatch(s.ce,account='111111111111'),s.iid,'NetworkIn')
    assert not points(cloudwatch(s.ce,region='eu-west-1'),s.iid,'NetworkIn')
    s.cp.kill();s.cp.wait(timeout=15);s.cp,_,_=services('cloudwatch')
    assert total(s)==1000
    with sqlite3.connect(s.ed) as db:assert not db.execute("SELECT name FROM sqlite_master WHERE name='cloudwatch_samples'").fetchone()


def test_remote_warmup_membership_and_outage_never_suppress_instance_measurements(measured,services):
    s=measured;owner=bind(s,int(time.time())+600)
    assert report(s).status_code==204 and report(s).status_code==204
    assert count(s.ed,'ec2_metric_buckets') and not group_buckets(s)
    with sqlite3.connect(s.ad) as db:db.execute("UPDATE autoscaling_groups SET internal=json_set(internal,?,0)",(f'$.memberWarmups.{s.iid}',))
    assert report(s).status_code==204 and group_buckets(s)
    with sqlite3.connect(s.ed) as db:db.execute('DELETE FROM ec2_metric_buckets')
    s.ap.kill();s.ap.wait(timeout=15)
    assert report(s).status_code==204
    assert count(s.ed,'ec2_metric_buckets') and not group_buckets(s)
    assert sample(s.ed,s.iid)['groupReady'] is False
    s.ap,_,_=services('autoscaling')
    assert report(s).status_code==204 and not group_buckets(s) # No backfill across missing authority.
    assert report(s).status_code==204 and group_buckets(s)
    with sqlite3.connect(s.ed) as db:db.execute('DELETE FROM ec2_metric_buckets')
    # A replacement group with the same name must not inherit the old instance.
    with sqlite3.connect(s.ad) as db:db.execute("UPDATE autoscaling_groups SET document=json_set(document,'$.AutoScalingGroupARN',?)",(owner.replace(owner.split(':')[6],str(uuid.uuid4())),))
    assert report(s).status_code==204 and not group_buckets(s)
    assert sample(s.ed,s.iid)['groupReady'] is False


@pytest.mark.parametrize('change',['monitoring','owner','newer-report','termination'])
def test_delayed_membership_rechecks_source_and_releases_database_lock(measured,services,change):
    s=measured;bind(s)
    assert report(s).status_code==204
    before=sample(s.ed,s.iid)
    with delayed(s,services,'autoscaling') as (entered,release,calls), ThreadPoolExecutor() as pool:
        future=pool.submit(report,s,advance=False)
        assert entered.wait(5)
        with sqlite3.connect(s.ed,timeout=1) as db:
            if change=='monitoring':db.execute("UPDATE ec2_resources SET document=json_set(document,'$.monitoring.state','disabled')")
            elif change=='owner':db.execute("UPDATE ec2_resources SET attributes=json_set(attributes,'$.autoScalingOwner','different')")
            elif change=='termination':db.execute("UPDATE ec2_resources SET document=json_set(document,'$.instanceState.name','terminated')")
        if change=='newer-report':
            publish(s.root,services.endpoints)
            assert report(s,advance=False).status_code==204
            before=sample(s.ed,s.iid)
        release.set()
        assert future.result(timeout=5).status_code==(404 if change=='termination' else 204)
    assert sample(s.ed,s.iid)==before


def test_failed_staging_preserves_observations_and_expiry_without_discovery(measured,services):
    s=measured
    assert report(s).status_code==204 and report(s).status_code==204
    with sqlite3.connect(s.ed) as db:db.execute("CREATE TRIGGER reject_pending BEFORE INSERT ON ec2_metric_pending BEGIN SELECT RAISE(ABORT,'failed staging'); END")
    close(s)
    until(lambda:'failed staging' in (s.ed.parent/'server.log').read_text())
    assert count(s.ed,'ec2_metric_buckets') and not count(s.ed,'ec2_metric_pending') and total(s)==0
    assert sample(s.ed,s.iid)
    with sqlite3.connect(s.ed) as db:db.execute('DROP TRIGGER reject_pending')
    until(lambda:total(s)==1000)
    s.cp.kill();s.cp.wait(timeout=15)
    assert report(s).status_code==204
    close(s)
    until(lambda:count(s.ed,'ec2_metric_pending')>0)
    with sqlite3.connect(s.ed) as db:
        db.execute("UPDATE ec2_resources SET document=json_set(document,'$.instanceState.name','terminated')")
        db.execute('UPDATE ec2_metric_pending SET slot=0')
    s.ep.kill();s.ep.wait(timeout=15);s.ep,_,_=services('ec2',discovery=False)
    until(lambda:count(s.ed,'ec2_metric_pending')==0)


def test_remote_owners_survive_added_modules_and_removed_discovery(measured,services):
    import os
    import subprocess
    s=measured
    full=os.environ.get('AWS_MOCK_EC2_METRICS_BINARY')
    source=os.environ.get('AWS_MOCK_EC2_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_EC2_METRICS_BINARY to a combined executable')
    bind(s,int(time.time())+600)
    assert report(s).status_code==204 and report(s).status_code==204
    close(s);until(lambda:total(s)==1000)
    process=s.ep
    def restart(binary,discovery=True):
        nonlocal process
        with sqlite3.connect(s.ed) as db:db.execute("UPDATE ec2_resources SET document=json_set(document,'$.instanceState.name','terminated')")
        process.kill();process.wait(timeout=15)
        command=[binary,'--bind',s.ee.removeprefix('http://'),'--data',str(s.ed)]
        if discovery:command+=['--service-endpoints',str(s.root/'endpoints.json')]
        with (s.ed.parent/'server.log').open('a') as log:
            process=subprocess.Popen(command,stdout=log,stderr=log)
        def ready():
            assert process.poll() is None,(s.ed.parent/'server.log').read_text()
            try:return requests.get(s.ee+'/health',timeout=.5).status_code==200
            except requests.RequestException:return False
        until(ready)
        with sqlite3.connect(s.ed) as db:db.execute("UPDATE ec2_resources SET document=json_set(document,'$.instanceState.name','running')")
    try:
        restart(full)
        with sqlite3.connect(s.ed) as db:
            assert json.loads(db.execute('SELECT attributes FROM ec2_resources').fetchone()[0])['metricsOwner']=='remote'
            assert db.execute("SELECT name FROM sqlite_master WHERE name='autoscaling_groups'").fetchone()
        assert report(s).status_code==204 and not group_buckets(s)
        # The remote group's saved warmup still governs despite newly compiled local modules.
        with sqlite3.connect(s.ad) as db:db.execute("UPDATE autoscaling_groups SET internal=json_set(internal,?,0)",(f'$.memberWarmups.{s.iid}',))
        assert report(s).status_code==204 and group_buckets(s)
        with sqlite3.connect(s.ed) as db:
            assert db.execute('SELECT COUNT(*) FROM cloudwatch_samples').fetchone()[0]==0
            db.execute('DELETE FROM ec2_metric_buckets')
        restart(full,discovery=False)
        assert report(s).status_code==204 and not group_buckets(s)
        close(s);until(lambda:count(s.ed,'ec2_metric_pending')>0)
        with sqlite3.connect(s.ed) as db:assert db.execute('SELECT COUNT(*) FROM cloudwatch_samples').fetchone()[0]==0
        queued=count(s.ed,'ec2_metric_pending')
        restart(source)
        until(lambda:count(s.ed,'ec2_metric_pending')==0)
        assert queued and total(s)==2000
    finally:
        process.terminate();process.wait(timeout=15)


def test_membership_lookup_scope_lifecycle_and_saved_warmup(measured):
    s=measured;owner=bind(s,12345)
    def lookup(account='000000000000',region='us-east-1',iid=None):
        result=requests.post(s.ae,json={'AutoScalingGroupARN':owner,'InstanceId':iid or s.iid},headers={'x-amz-target':'AwsEmulatedAutoScaling.GetInstanceMetricState','authorization':f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/autoscaling/aws4_request, SignedHeaders=host, Signature=local'},timeout=5)
        assert result.status_code==200
        return result.json()
    assert lookup()['WarmupUntil']==12345
    assert lookup()['AutoScalingGroupName']=='workers'
    assert lookup(account='111111111111')['Eligible'] is False
    assert lookup(region='eu-west-1')['Eligible'] is False
    assert lookup(iid='i-other')['Eligible'] is False
    with sqlite3.connect(s.ad) as db:
        db.execute("UPDATE autoscaling_groups SET internal=json_remove(internal,'$.memberWarmups')")
        at=json.loads(db.execute('SELECT internal FROM autoscaling_groups').fetchone()[0])['memberTimes'][s.iid]
    assert lookup()['WarmupUntil']==at+1000
    with sqlite3.connect(s.ad) as db:db.execute("UPDATE autoscaling_groups SET document=json_set(document,'$.Instances[0].LifecycleState','Terminating')")
    assert lookup()['Eligible'] is False
    with sqlite3.connect(s.ad) as db:db.execute("UPDATE autoscaling_groups SET document=json_set(document,'$.Instances[0].LifecycleState','InService'),internal=json_set(internal,'$.deleting',json('true'))")
    assert lookup()['Eligible'] is False
