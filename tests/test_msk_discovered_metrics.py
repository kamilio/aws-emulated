"""Real Redpanda measurements delivered durably to an independent CloudWatch."""
import json
import os
import sqlite3
import subprocess
import time
from types import SimpleNamespace

import pytest
import requests

from test_discovered_logs import services, until
from test_ec2_discovered_metrics import delayed
from test_msk_discovered_logs import start, arguments
from test_msk_logging import create, update
from test_msk_tls import active, settings, kafka_roundtrip
from test_msk_configuration_updates import broker_state, complete, send
from test_msk_metrics import checkpoint, sample, pending, metrics, wait
from test_msk_lag import commit, value
from test_rds import client


@pytest.fixture
def measured(services,tmp_path):
    cp,ce,cd=services('cloudwatch')
    process,endpoint,database=start(services)
    api,arn=create(endpoint,ec2_endpoint=services.endpoints['ec2'],EnhancedMonitoring='PER_TOPIC_PER_PARTITION',LoggingInfo={'BrokerLogs':{'CloudWatchLogs':{'Enabled':False}}})
    s=SimpleNamespace(process=process,endpoint=endpoint,database=database,api=api,arn=arn,discovery=True,cp=cp,ce=ce,cd=cd,root=tmp_path,cw=client(ce,'cloudwatch'))
    try:
        endpoints,_=active(api,arn)
        s.config=settings(endpoints['BootstrapBrokerStringTls'],database.with_suffix('.msk')/'ca.crt')
        kafka_roundtrip(s.config,'measured',b'actual metric source')
        commit(s.config,'reader','measured',[0,0])
        wait(lambda:checkpoint(database));sample(database);freeze(s)
        yield s
    finally:
        try:
            if s.process.poll() is not None or not s.discovery:
                if s.process.poll() is None:s.process.kill();s.process.wait(timeout=15)
                s.process,_,_=start(services)
            if api.list_clusters()['ClusterInfoList']:api.delete_cluster(ClusterArn=arn)
            until(lambda:not api.list_clusters()['ClusterInfoList'])
            with sqlite3.connect(database) as db:
                assert db.execute('SELECT COUNT(*) FROM msk_metric_pending').fetchone()[0]==0
                assert db.execute('SELECT COUNT(*) FROM msk_metric_checkpoints').fetchone()[0]==0
        finally:
            if s.process.poll() is None:s.process.terminate();s.process.wait(timeout=20)


def freeze(s):
    with sqlite3.connect(s.database) as db:
        db.execute('UPDATE msk_metric_checkpoints SET slot=?',(int(time.time())+3600,))


def count(s):
    return sum(p['SampleCount'] for p in metrics(s.cw,'GlobalTopicCount',{'Cluster Name':'logged'}))


def measure(s):
    saved=sample(s.database,delivery=False);freeze(s);return saved


@pytest.mark.parametrize('failure',['lost-reply','source-crash','source-checkpoint','destination-checkpoint'])
def test_native_metric_retries_never_duplicate_accepted_samples(measured,services,failure):
    s=measured;before=count(s)
    if failure=='destination-checkpoint':
        with sqlite3.connect(s.cd) as db:db.execute("CREATE TRIGGER fail_receipt BEFORE INSERT ON cloudwatch_metric_receipts BEGIN SELECT RAISE(ABORT,'failed metric receipt'); END")
    with delayed(s,services,'cloudwatch',lose=failure=='lost-reply') as (entered,release,calls):
        measure(s);assert entered.wait(10)
        assert count(s)==before+(0 if failure=='destination-checkpoint' else 1)
        if failure=='source-crash':s.process.kill();s.process.wait(timeout=15)
        elif failure=='source-checkpoint':
            with sqlite3.connect(s.database) as db:db.execute("CREATE TRIGGER fail_ack BEFORE DELETE ON msk_metric_pending BEGIN SELECT RAISE(ABORT,'failed metric acknowledgement'); END")
        elif failure=='destination-checkpoint':
            with sqlite3.connect(s.cd) as db:db.execute('DROP TRIGGER fail_receipt')
        release.set()
        if failure=='source-checkpoint':
            until(lambda:'failed metric acknowledgement' in s.database.with_name('server.log').read_text())
            with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER fail_ack')
    if failure=='source-crash':s.process,_,_=start(services);active(s.api,s.arn)
    wait(lambda:pending(s.database)==0)
    assert count(s)==before+1
    assert value(s.cw,'SumOffsetLag',topic='measured')==1
    s.cp.kill();s.cp.wait(timeout=15);s.cp,_,_=services('cloudwatch')
    assert count(s)==before+1
    with sqlite3.connect(s.database) as db:
        assert db.execute('SELECT owner FROM msk_metric_checkpoints').fetchone()[0]=='remote'
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='cloudwatch_samples'").fetchone()


def test_outage_keeps_sampling_kafka_and_monitoring_updates_running(measured,services):
    s=measured;before=count(s);runtime=broker_state(s.database)
    s.cp.kill();s.cp.wait(timeout=15)
    first=measure(s);assert pending(s.database)>0
    send(s.config,'measured',b'Kafka remains usable during CloudWatch outage')
    complete(s.api,update(s.api,s.arn,EnhancedMonitoring='PER_BROKER'))
    second=measure(s)
    assert second[1]!=first[1] and broker_state(s.database)==runtime
    assert pending(s.database)>=2
    s.cp,_,_=services('cloudwatch')
    wait(lambda:pending(s.database)==0)
    assert count(s)==before+2
    assert metrics(s.cw,'VolumeWriteBytes',{'Cluster Name':'logged','Broker ID':'0'})


def test_failed_staging_preserves_rate_and_lag_baselines(measured):
    s=measured;before=count(s);saved=checkpoint(s.database)[1]
    commit(s.config,'reader','measured',[1,0])
    with sqlite3.connect(s.cd) as db:db.execute("DELETE FROM cloudwatch_samples WHERE metric IN (SELECT id FROM cloudwatch_metrics WHERE name='SumOffsetLag')")
    with sqlite3.connect(s.database) as db:
        db.execute("CREATE TRIGGER fail_stage BEFORE INSERT ON msk_metric_pending BEGIN SELECT RAISE(ABORT,'failed metric staging'); END")
        db.execute('UPDATE msk_metric_checkpoints SET slot=?',(int(time.time())//60*60-60,))
    until(lambda:'failed metric staging' in s.database.with_name('server.log').read_text())
    assert checkpoint(s.database)[1]==saved and pending(s.database)==0 and count(s)==before
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER fail_stage')
    wait(lambda:checkpoint(s.database)[1]!=saved);freeze(s)
    wait(lambda:pending(s.database)==0)
    assert count(s)==before+1
    assert value(s.cw,'SumOffsetLag',topic='measured')==0


def test_slow_delivery_cannot_hold_control_plane_or_delay_cluster_deletion(measured,services):
    s=measured
    with delayed(s,services,'cloudwatch') as (entered,release,calls):
        measure(s);assert entered.wait(5)
        started=time.monotonic()
        assert s.api.describe_cluster(ClusterArn=s.arn)['ClusterInfo']['State']=='ACTIVE'
        send(s.config,'measured',b'Kafka while delivery waits')
        complete(s.api,update(s.api,s.arn,EnhancedMonitoring='DEFAULT'))
        s.api.delete_cluster(ClusterArn=s.arn)
        assert s.api.list_clusters()['ClusterInfoList']==[]
        assert pending(s.database)==0
        assert time.monotonic()-started<4  # Before the five-second delivery timeout can unblock a shared worker.
        release.set()
    # The in-flight batch was accepted before deletion; published history remains.
    assert count(s)>0


def test_remote_owner_survives_added_modules_and_discovery_removal(measured,services):
    s=measured;full=os.environ.get('AWS_MOCK_MSK_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_MSK_BINARY to a combined executable')
    def restart(binary,discovery=True):
        s.process.kill();s.process.wait(timeout=15)
        s.discovery=discovery
        command=[binary,'--bind',s.endpoint.removeprefix('http://'),'--data',str(s.database),*arguments()]
        if discovery:command+=['--service-endpoints',str(s.root/'endpoints.json')]
        with s.database.with_name('server.log').open('a') as log:
            s.process=subprocess.Popen(command,stdout=log,stderr=log)
        def ready():
            assert s.process.poll() is None,s.database.with_name('server.log').read_text()
            try:return requests.get(s.endpoint+'/health',timeout=.5).status_code==200
            except requests.RequestException:return False
        until(ready);active(s.api,s.arn)
    before=count(s)
    restart(full)
    measure(s);wait(lambda:pending(s.database)==0)
    assert count(s)==before+1
    with sqlite3.connect(s.database) as db:
        assert db.execute('SELECT owner FROM msk_metric_checkpoints').fetchone()[0]=='remote'
        assert db.execute('SELECT COUNT(*) FROM cloudwatch_samples').fetchone()[0]==0
    restart(full,discovery=False)
    measure(s);assert pending(s.database)>0
    with sqlite3.connect(s.database) as db:
        db.execute('UPDATE msk_metric_pending SET slot=0')
    until(lambda:pending(s.database)==0)
    measure(s);assert pending(s.database)>0
    send(s.config,'measured',b'Kafka without discovery')
    with sqlite3.connect(s.database) as db:assert db.execute('SELECT COUNT(*) FROM cloudwatch_samples').fetchone()[0]==0
    restart(os.environ['AWS_MOCK_KAFKA_BINARY'])
    wait(lambda:pending(s.database)==0)
    assert count(s)==before+2


def test_creation_binds_metrics_atomically_before_brokers_start(measured,services):
    from test_rds import error
    s=measured
    info=s.api.describe_cluster(ClusterArn=s.arn)['ClusterInfo']
    request=dict(ClusterName='second-metrics',KafkaVersion='3.9.x',NumberOfBrokerNodes=2,
        BrokerNodeGroupInfo={'ClientSubnets':info['BrokerNodeGroupInfo']['ClientSubnets'],'InstanceType':'kafka.t3.small'},
        LoggingInfo={'BrokerLogs':{'CloudWatchLogs':{'Enabled':False}}})
    ec2=client(services.endpoints['ec2'],'ec2')
    before={i['NetworkInterfaceId'] for i in ec2.describe_network_interfaces()['NetworkInterfaces']}
    with sqlite3.connect(s.database) as db:db.execute("CREATE TRIGGER fail_owner BEFORE INSERT ON msk_metric_checkpoints WHEN NEW.slot=-1 BEGIN SELECT RAISE(ABORT,'failed metric owner'); END")
    error('InternalError',s.api.create_cluster,**request)
    assert [c['ClusterArn'] for c in s.api.list_clusters()['ClusterInfoList']]==[s.arn]
    until(lambda:{i['NetworkInterfaceId'] for i in ec2.describe_network_interfaces()['NetworkInterfaces']}==before)
    with sqlite3.connect(s.database) as db:
        assert db.execute('SELECT COUNT(*) FROM msk_metric_checkpoints').fetchone()[0]==1
        db.execute('DROP TRIGGER fail_owner')
    result=s.api.create_cluster(**request);arn=result['ClusterArn']
    try:
        with sqlite3.connect(s.database) as db:
            assert db.execute('SELECT owner FROM msk_metric_checkpoints WHERE cluster=?',(arn,)).fetchone()[0]=='remote'
        active(s.api,arn)
    finally:
        s.api.delete_cluster(ClusterArn=arn)
    assert {i['NetworkInterfaceId'] for i in ec2.describe_network_interfaces()['NetworkInterfaces']}==before
