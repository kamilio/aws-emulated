"""Real ALB requests publish durable metric batches to independent CloudWatch."""
import copy
import json
import os
import sqlite3
import threading
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

import pytest
import requests

from test_elbv2_discovered_network import independent, count
from test_discovered_logs import services, until
from test_service_discovery import publish
from test_elbv2 import backend, free_port, network
from test_elbv2_metrics import dimensions, total, samples, close_minute, health
from test_sns import client
from test_autoscaling import wait_for


@pytest.fixture
def measured(independent,services):
    process,endpoint,database,ep,ee,ed,binary,args=independent
    cp,ce,cd=services('cloudwatch')
    api,ec2,cw=client(endpoint,'elbv2'),client(ee,'ec2'),client(ce,'cloudwatch')
    vpc,subnets=network(ec2)
    lb=api.create_load_balancer(Name='counted',Subnets=subnets)['LoadBalancers'][0]
    tg=api.create_target_group(Name='counted',Protocol='HTTP',Port=8080,VpcId=vpc,TargetType='ip',HealthCheckPath='/health',HealthCheckIntervalSeconds=5,HealthCheckTimeoutSeconds=2,HealthyThresholdCount=2,UnhealthyThresholdCount=2)['TargetGroups'][0]['TargetGroupArn']
    port=free_port()
    listener=api.create_listener(LoadBalancerArn=lb['LoadBalancerArn'],Protocol='HTTP',Port=port,DefaultActions=[{'Type':'forward','TargetGroupArn':tg}])['Listeners'][0]['ListenerArn']
    session=requests.Session();session.trust_env=False
    s=SimpleNamespace(process=process,endpoint=endpoint,database=database,ep=ep,ee=ee,ed=ed,binary=binary,args=args,cp=cp,ce=ce,cd=cd,api=api,ec2=ec2,cw=cw,lb=lb,tg=tg,listener=listener,session=session,url=f'http://{lb["DNSName"]}:{port}',dims=dimensions(lb,tg),root=database.parent)
    try:yield s
    finally:session.close()


@contextmanager
def serving(s):
    with backend('one') as (port,state):
        s.api.register_targets(TargetGroupArn=s.tg,Targets=[{'Id':'127.0.0.1','Port':port}])
        health(s.api,s.tg,['healthy'])
        yield state


def traffic(s,n=3,status=200):
    for _ in range(n):assert s.session.get(s.url,timeout=5).status_code==status
    close_minute(s.database)


def batch(s,input,account='000000000000',region='us-east-1'):
    return requests.post(s.ce,json=input,headers={'x-amz-target':'AwsEmulatedCloudWatch.PublishMetricBatch',
        'authorization':f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/monitoring/aws4_request, SignedHeaders=host, Signature=local'},timeout=10)


@contextmanager
def delayed(s,services,*,lose=False):
    entered,release=threading.Event(),threading.Event();calls=[]
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            body=self.rfile.read(int(self.headers['content-length']))
            response=requests.post(s.ce,data=body,headers={k:v for k,v in self.headers.items() if k.lower() not in ['host','content-length']},timeout=10)
            payload=json.loads(body)
            selected=any(d.get('Value',0)>0 for d in payload.get('Metrics',{}).get('MetricData',[]))
            if selected:calls.append(payload);entered.set();release.wait(10)
            if selected and lose:self.close_connection=True;return
            self.send_response(response.status_code);self.send_header('content-length',str(len(response.content)));self.end_headers()
            try:self.wfile.write(response.content)
            except (BrokenPipeError,ConnectionResetError):pass
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler)
    thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    publish(s.root,dict(services.endpoints,cloudwatch=f'http://127.0.0.1:{server.server_port}'))
    try:yield entered,release,calls
    finally:
        release.set();server.shutdown();server.server_close();thread.join(timeout=5)
        publish(s.root,services.endpoints)


def test_real_requests_scope_real_minute_and_independent_restarts(measured,services,emulator):
    s=measured
    assert s.session.get(s.url,timeout=5).status_code==503
    with serving(s):
        assert total(s.cw,s.dims)==0
        for _ in range(4):assert s.session.get(s.url,timeout=5).status_code==200
        wait_for(lambda:total(s.cw,s.dims),lambda v:v==4,timeout=65)
        assert total(s.cw,s.dims[:1])==4
        assert not samples(client(s.ce,'cloudwatch',account='111111111111'),s.dims)
        assert not samples(client(s.ce,'cloudwatch',region='eu-west-1'),s.dims)
        s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=s.binary)
        s.cp.kill();s.cp.wait(timeout=15);s.cp,_,_=services('cloudwatch')
        health(s.api,s.tg,['healthy'])
        traffic(s,3)
        until(lambda:total(s.cw,s.dims)==7)
        assert total(s.cw,s.dims[:1])==7
    with sqlite3.connect(s.database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='cloudwatch_samples'").fetchone()
        assert json.loads(db.execute("SELECT internal FROM elbv2_resources WHERE kind='loadbalancer'").fetchone()[0])['metricsOwner']=='remote'


@pytest.mark.parametrize('failure',['lost-reply','source-crash','source-checkpoint','destination-checkpoint'])
def test_immutable_metric_batches_retry_without_duplicate_counts(measured,services,emulator,failure):
    s=measured
    if failure=='destination-checkpoint':
        with sqlite3.connect(s.cd) as db:db.execute("CREATE TRIGGER reject_metrics BEFORE INSERT ON cloudwatch_metric_receipts BEGIN SELECT RAISE(ABORT,'failed metric receipt'); END")
    with serving(s):
        with delayed(s,services,lose=failure=='lost-reply') as (entered,release,calls):
            traffic(s)
            assert entered.wait(5)
            assert total(s.cw,s.dims)==(0 if failure=='destination-checkpoint' else 3)
            if failure=='source-crash':s.process.kill();s.process.wait(timeout=15)
            elif failure=='source-checkpoint':
                with sqlite3.connect(s.database) as db:db.execute("CREATE TRIGGER reject_ack BEFORE DELETE ON elbv2_metric_pending BEGIN SELECT RAISE(ABORT,'failed metric acknowledgement'); END")
            elif failure=='destination-checkpoint':
                with sqlite3.connect(s.cd) as db:db.execute('DROP TRIGGER reject_metrics')
            release.set()
            if failure=='source-checkpoint':
                until(lambda:'failed metric acknowledgement' in (s.database.parent/'server.log').read_text())
                with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER reject_ack')
        if failure=='source-crash':s.process,_,_=emulator(*s.args,executable=s.binary)
        until(lambda:total(s.cw,s.dims)==3 and count(s.database,'elbv2_metric_pending')==0)
        assert total(s.cw,s.dims[:1])==3
        datum=next(p for p in samples(s.cw,s.dims) if p['Sum']==3)
        assert datum['SampleCount']==1
        # Replaying the exact private batch must acknowledge without another sample.
        assert batch(s,calls[0]).status_code==200
        changed=copy.deepcopy(calls[0]);changed['Metrics']['MetricData'][0]['Value']=100
        assert batch(s,changed).status_code==400
        assert total(s.cw,s.dims)==3


def test_outage_keeps_traffic_health_checks_and_idle_zeroes(measured,services):
    s=measured
    with serving(s) as state:
        s.cp.kill();s.cp.wait(timeout=15)
        traffic(s,5)
        until(lambda:count(s.database,'elbv2_metric_pending')>0)
        state['healthy']=False
        health(s.api,s.tg,['unhealthy'])
        state['healthy']=True
        health(s.api,s.tg,['healthy'])
        assert s.session.get(s.url,timeout=5).status_code==200
        # Preserve a real idle bucket in a completed window, without adding data.
        anchor=int(time.time()//60)*60
        with sqlite3.connect(s.database) as db:db.execute('UPDATE elbv2_request_counts SET slot=?',(anchor-60,))
        until(lambda:count(s.database,'elbv2_request_counts',f'slot={anchor} AND value=0')>0)
        with sqlite3.connect(s.database) as db:db.execute('UPDATE elbv2_request_counts SET slot=? WHERE slot=?',(anchor-120,anchor))
        s.cp,_,_=services('cloudwatch')
        until(lambda:total(s.cw,s.dims)==6)
        until(lambda:any(p['Sum']==0 for p in samples(s.cw,s.dims)))
        s.api.modify_listener(ListenerArn=s.listener,DefaultActions=[{'Type':'fixed-response','FixedResponseConfig':{'StatusCode':'200'}}])
        with sqlite3.connect(s.database) as db:db.execute('UPDATE elbv2_request_counts SET slot=slot-300')
        until(lambda:count(s.database,'elbv2_request_counts')==0 and count(s.database,'elbv2_metric_pending')==0)
        before=samples(s.cw,s.dims)
        assert s.session.get(s.url,timeout=5).status_code==200
        time.sleep(1.1)
        assert samples(s.cw,s.dims)==before


def test_deleted_resources_cancel_pending_delivery(measured,services):
    s=measured
    with serving(s):
        s.cp.kill();s.cp.wait(timeout=15)
        traffic(s)
        until(lambda:count(s.database,'elbv2_metric_pending')>0)
        s.api.delete_load_balancer(LoadBalancerArn=s.lb['LoadBalancerArn'])
        s.api.delete_target_group(TargetGroupArn=s.tg)
        assert count(s.database,'elbv2_metric_pending')==0
        assert count(s.database,'elbv2_request_counts')==0
        s.cp,_,_=services('cloudwatch')
        assert total(s.cw,s.dims)==0


def test_remote_owner_survives_added_modules_and_removed_discovery(measured,services,emulator):
    s=measured;full=os.environ.get('AWS_MOCK_ELBV2_NETWORK_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_ELBV2_NETWORK_FULL_BINARY')
    with serving(s):
        traffic(s)
        until(lambda:total(s.cw,s.dims)==3)
        s.process.kill();s.process.wait(timeout=15)
        s.process,_,_=emulator('--endpoint-file',str(s.root/'without-discovery.json'),executable=full)
        # Removing discovery also disconnects EC2 target resolution. Failed
        # backend connections still count as routed ALB requests.
        traffic(s,2,status=502)
        until(lambda:count(s.database,'elbv2_metric_pending')>0)
        assert total(s.cw,s.dims)==3
        assert total(client(s.endpoint,'cloudwatch'),s.dims)==0
        # Retention still bounds an undeliverable backlog with discovery removed.
        with sqlite3.connect(s.database) as db:db.execute('UPDATE elbv2_metric_pending SET slot=slot-15*86400')
        until(lambda:count(s.database,'elbv2_metric_pending')==0)
        traffic(s,4,status=502)
        until(lambda:count(s.database,'elbv2_metric_pending')>0)
        s.process.kill();s.process.wait(timeout=15);s.process,_,_=emulator(*s.args,executable=s.binary)
        until(lambda:total(s.cw,s.dims)==7)
        assert total(s.cw,s.dims[:1])==7


def test_failed_staging_preserves_counts_and_malformed_batch_rolls_back(measured):
    s=measured
    with serving(s):
        with sqlite3.connect(s.database) as db:db.execute("CREATE TRIGGER reject_stage BEFORE INSERT ON elbv2_metric_pending BEGIN SELECT RAISE(ABORT,'failed staging'); END")
        traffic(s)
        until(lambda:'failed staging' in (s.database.parent/'server.log').read_text())
        assert total(s.cw,s.dims)==0
        with sqlite3.connect(s.database) as db:
            assert db.execute('SELECT sum(value) FROM elbv2_request_counts').fetchone()[0]==3
            db.execute('DROP TRIGGER reject_stage')
        until(lambda:total(s.cw,s.dims)==3)
        with sqlite3.connect(s.cd) as db:
            document=next(json.loads(raw) for raw, in db.execute('SELECT document FROM cloudwatch_metric_receipts') if json.loads(raw)['MetricData'][0]['Value']==3)
        import uuid
        bad=copy.deepcopy(document);bad['MetricData'][1]['Unit']='Invalid'
        assert batch(s,{'Id':str(uuid.uuid4()),'Metrics':bad}).status_code==400
        assert total(s.cw,s.dims)==3 and total(s.cw,s.dims[:1])==3
        assert batch(s,{'Id':str(uuid.uuid4()),'Metrics':document},account='111111111111').status_code==200
        assert total(client(s.ce,'cloudwatch',account='111111111111'),s.dims)==3
        assert total(s.cw,s.dims)==3


def test_new_load_balancer_binds_metrics_while_delivery_is_waiting(measured,services):
    s=measured
    with serving(s),delayed(s,services) as (entered,release,_):
        traffic(s)
        assert entered.wait(5)
        subnets=[z['SubnetId'] for z in s.lb['AvailabilityZones']]
        other=s.api.create_load_balancer(Name='created-during-delivery',Subnets=subnets)['LoadBalancers'][0]
        with sqlite3.connect(s.database) as db:
            private=json.loads(db.execute("SELECT internal FROM elbv2_resources WHERE arn=?",[other['LoadBalancerArn']]).fetchone()[0])
        assert private['metricsOwner']=='remote'
        s.api.delete_load_balancer(LoadBalancerArn=other['LoadBalancerArn'])
        release.set()
    until(lambda:count(s.database,'elbv2_metric_pending')==0)
