import json
import os
import sqlite3
import time
from datetime import datetime, timedelta, timezone

import pytest

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from test_rds import client, error
from test_msk_logging import create, update
from test_msk_tls import active, settings, kafka_roundtrip
from test_msk_configuration_updates import broker_state, complete, send
from test_discovered_logs import services


def wait(check, timeout=80):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        value=check()
        if value:return value
        time.sleep(.1)
    raise AssertionError('MSK metrics did not arrive')


def checkpoint(database):
    with sqlite3.connect(database) as db:
        row=db.execute('SELECT slot,sample FROM msk_metric_checkpoints WHERE slot>=0').fetchone()
    return (row[0],json.loads(row[1])) if row else None


def sample(database, delivery=True):
    previous=checkpoint(database)
    with sqlite3.connect(database) as db:db.execute('UPDATE msk_metric_checkpoints SET slot=?',[int(time.time())//60*60-60])
    current=wait(lambda:(current:=checkpoint(database)) and current[1]!=previous[1] and current)
    if delivery:wait(lambda:pending(database)==0)
    return current


def pending(database):
    with sqlite3.connect(database) as db:
        return db.execute('SELECT count(*) FROM msk_metric_pending').fetchone()[0]


def metrics(cw, name, dimensions):
    now=datetime.now(timezone.utc)
    return cw.get_metric_statistics(Namespace='AWS/Kafka',MetricName=name,
        Dimensions=[{'Name':k,'Value':str(v)} for k,v in dimensions.items()],
        StartTime=now-timedelta(minutes=10),EndTime=now+timedelta(minutes=1),Period=60,
        Statistics=['Maximum','SampleCount'])['Datapoints']


@pytest.mark.parametrize('independent',[False,True],ids=['combined','independent'])
def test_native_metrics_levels_rates_updates_scopes_and_restart(emulator,services,tmp_path,independent):
    binary=os.environ.get('AWS_MOCK_MSK_BINARY')
    arguments=()
    if independent:
        ep,ee,_=services('ec2');cp,ce,cd=services('cloudwatch')
        binary=os.environ.get('AWS_MOCK_KAFKA_BINARY')
        if not binary:pytest.skip('Set AWS_MOCK_KAFKA_BINARY')
        arguments=('--service-endpoints',str(tmp_path/'endpoints.json'))
    process,endpoint,database=emulator(*arguments,executable=binary)
    if not independent:ee=ce=endpoint;cd=database
    api,arn=create(endpoint,ec2_endpoint=ee);endpoints,initial=active(api,arn)
    cw=client(ce,'cloudwatch');config=settings(endpoints['BootstrapBrokerStringTls'],database.with_suffix('.msk')/'ca.crt')
    kafka_roundtrip(config,'measurements',b'baseline')
    wait(lambda:checkpoint(database));baseline=sample(database)
    initial_runtime=broker_state(database)
    producer=Producer(dict(config,**{'message.timeout.ms':10000}));failures=[]
    for i in range(20):producer.produce('measurements',partition=0,value=b'x'*1024,on_delivery=lambda e,m:failures.append(e) if e else None)
    assert producer.flush(15)==0 and not failures
    consumer=Consumer(dict(config,**{'group.id':'metrics-reader','enable.auto.commit':False}))
    try:
        consumer.assign([TopicPartition('measurements',0,0)])
        for i in range(21):
            message=consumer.poll(15);assert message is not None and not message.error()
    finally:consumer.close()
    # Observe a real minute boundary; no synthetic data drives these rate samples.
    recorded=wait(lambda:(current:=checkpoint(database)) and current[0]>baseline[0] and current)
    wait(lambda:pending(database)==0)
    base={'Cluster Name':'logged'}
    topics=AdminClient(config).list_topics(timeout=10).topics
    assert metrics(cw,'GlobalPartitionCount',base)[-1]['Maximum']==sum(len(t.partitions) for t in topics.values())
    assert metrics(cw,'GlobalTopicCount',base)[-1]['Maximum']==len(topics)
    assert metrics(cw,'ActiveControllerCount',base)[-1]['Maximum']==1
    for name in ['BytesInPerSec','BytesOutPerSec','MessagesInPerSec']:
        assert max(point['Maximum'] for broker in range(2) for point in metrics(cw,name,dict(base,**{'Broker ID':str(broker)})))>0
    assert all(metrics(cw,'MemoryUsed',dict(base,**{'Broker ID':str(broker)}))[-1]['Maximum']>0 for broker in range(2))
    assert not cw.list_metrics(Namespace='AWS/Kafka',MetricName='VolumeWriteBytes')['Metrics']
    assert not any(len(m['Dimensions'])==3 for m in cw.list_metrics(Namespace='AWS/Kafka',MetricName='MessagesInPerSec')['Metrics'])
    for other in [client(ce,'cloudwatch',region='eu-west-1'),client(ce,'cloudwatch',account='111111111111')]:
        assert other.list_metrics(Namespace='AWS/Kafka')['Metrics']==[]
    operation=complete(api,update(api,arn,EnhancedMonitoring='PER_BROKER'))
    assert operation['SourceClusterInfo']['EnhancedMonitoring']=='DEFAULT'
    assert operation['TargetClusterInfo']['EnhancedMonitoring']=='PER_BROKER'
    sample(database)
    assert cw.list_metrics(Namespace='AWS/Kafka',MetricName='VolumeWriteBytes')['Metrics']
    complete(api,update(api,arn,EnhancedMonitoring='PER_TOPIC_PER_BROKER'));sample(database)
    assert any(len(m['Dimensions'])==3 for m in cw.list_metrics(Namespace='AWS/Kafka',MetricName='MessagesInPerSec')['Metrics'])
    assert broker_state(database)==initial_runtime
    info=api.describe_cluster(ClusterArn=arn)['ClusterInfo']
    error('BadRequestException',api.update_monitoring,ClusterArn=arn,CurrentVersion=initial['CurrentVersion'],EnhancedMonitoring='DEFAULT')
    error('BadRequestException',update,api=api,arn=arn,EnhancedMonitoring='INVALID')
    assert api.describe_cluster(ClusterArn=arn)['ClusterInfo']['CurrentVersion']==info['CurrentVersion']
    # A new native process establishes a baseline instead of subtracting the previous process's counters.
    with sqlite3.connect(database) as db:db.execute('UPDATE msk_metric_checkpoints SET slot=?',[int(time.time())+600])
    process.kill();process.wait(timeout=15);process,_,_=emulator(executable=binary);active(api,arn)
    if independent:
        ep.kill();ep.wait(timeout=15);services('ec2')
        cp.kill();cp.wait(timeout=15);services('cloudwatch')
    with sqlite3.connect(cd) as db:db.execute('DELETE FROM cloudwatch_samples')
    resumed=sample(database)
    assert resumed[1]['brokers'][0]['identity']!=recorded[1]['brokers'][0]['identity']
    assert metrics(cw,'MemoryUsed',dict(base,**{'Broker ID':'0'}))
    assert metrics(cw,'BytesInPerSec',dict(base,**{'Broker ID':'0'}))==[]
    # Downgrading stops enhanced samples without deleting previously published history.
    complete(api,update(api,arn,EnhancedMonitoring='DEFAULT'));sample(database)
    assert metrics(cw,'VolumeWriteBytes',dict(base,**{'Broker ID':'0'}))==[]
    api.delete_cluster(ClusterArn=arn)
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM msk_metric_checkpoints').fetchone()[0]==0
    assert metrics(cw,'MemoryUsed',dict(base,**{'Broker ID':'0'}))


def test_enhanced_metrics_creation_and_atomic_update(emulator):
    _,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    api,arn=create(endpoint,EnhancedMonitoring='PER_TOPIC_PER_BROKER');endpoints,original=active(api,arn)
    assert original['EnhancedMonitoring']=='PER_TOPIC_PER_BROKER'
    cw=client(endpoint,'cloudwatch');config=settings(endpoints['BootstrapBrokerStringTls'],database.with_suffix('.msk')/'ca.crt')
    admin=AdminClient(config)
    admin.create_topics([NewTopic('initially-empty',num_partitions=1,replication_factor=2)],request_timeout=20,operation_timeout=15)['initially-empty'].result(timeout=25)
    wait(lambda:checkpoint(database));sample(database);sample(database)
    assert not cw.list_metrics(Namespace='AWS/Kafka',MetricName='MessagesInPerSec',Dimensions=[{'Name':'Topic','Value':'initially-empty'}])['Metrics']
    send(config,'initially-empty',b'first production');sample(database)
    assert max((p['Maximum'] for broker in range(2) for p in metrics(cw,'MessagesInPerSec',{'Cluster Name':'logged','Broker ID':str(broker),'Topic':'initially-empty'})),default=0)>0
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER fail_monitoring BEFORE INSERT ON msk_operations BEGIN SELECT RAISE(ABORT,'injected monitoring write'); END")
    error('InternalError',update,api=api,arn=arn,EnhancedMonitoring='PER_BROKER')
    assert api.describe_cluster(ClusterArn=arn)['ClusterInfo']['CurrentVersion']==original['CurrentVersion']
    assert api.describe_cluster(ClusterArn=arn)['ClusterInfo']['EnhancedMonitoring']=='PER_TOPIC_PER_BROKER'
    assert api.list_cluster_operations(ClusterArn=arn)['ClusterOperationInfoList']==[]
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_monitoring')
    complete(api,update(api,arn,EnhancedMonitoring='PER_BROKER'))
    api.delete_cluster(ClusterArn=arn)


def test_metric_schema_upgrade_and_cloudwatch_module_removal(emulator):
    reduced=os.environ.get('AWS_MOCK_MSK_NO_CLOUDWATCH_BINARY')
    if not reduced:pytest.skip('Set AWS_MOCK_MSK_NO_CLOUDWATCH_BINARY to a build without CloudWatch')
    binary=os.environ.get('AWS_MOCK_MSK_BINARY')
    process,endpoint,database=emulator(executable=reduced)
    with sqlite3.connect(database) as db:
        assert db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'cloudwatch_%'").fetchall()==[]
        assert db.execute('SELECT cluster FROM msk_metric_checkpoints').fetchall()==[]
    api,arn=create(endpoint,EnhancedMonitoring='PER_TOPIC_PER_BROKER');endpoints,_=active(api,arn)
    config=settings(endpoints['BootstrapBrokerStringTls'],database.with_suffix('.msk')/'ca.crt')
    kafka_roundtrip(config,'module-metrics',b'without CloudWatch')
    from test_msk_lag import commit, value
    commit(config,'reader','module-metrics',[0,0])
    assert all(broker.get('control') is not None for broker in broker_state(database)[0])
    process.kill();process.wait(timeout=15);process,_,_=emulator(executable=binary);active(api,arn)
    initial=wait(lambda:checkpoint(database));assert initial[1]['brokers']
    sample(database)
    assert value(client(endpoint,'cloudwatch'),'SumOffsetLag',topic='module-metrics')==1
    monitored=broker_state(database)[0];assert all(broker['control'] for broker in monitored)
    assert api.get_bootstrap_brokers(ClusterArn=arn)['BootstrapBrokerStringTls']==endpoints['BootstrapBrokerStringTls']
    # Reopen the preceding schema. Its minute checkpoint must survive the new rate-baseline column.
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(database) as db:
        db.execute('ALTER TABLE msk_metric_checkpoints DROP COLUMN sample')
        db.execute('UPDATE msk_metric_checkpoints SET slot=?',[int(time.time())+600])
        preserved=db.execute('SELECT count(*) FROM cloudwatch_samples').fetchone()[0]
    process,_,_=emulator(executable=binary);active(api,arn)
    assert checkpoint(database)[1]=={}
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM cloudwatch_samples').fetchone()[0]==preserved
    restored=sample(database);assert restored[1]['brokers']
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(database) as db:
        db.execute('UPDATE msk_metric_checkpoints SET slot=?',[int(time.time())+600])
        preserved=db.execute('SELECT count(*) FROM cloudwatch_samples').fetchone()[0]
    saved=checkpoint(database)
    process,_,_=emulator(executable=reduced);active(api,arn)
    assert checkpoint(database)==saved
    assert broker_state(database)[0]==monitored
    import socket
    for broker in monitored:
        with socket.socket() as connection:
            assert connection.connect_ex(('127.0.0.1',broker['control']))==0
    complete(api,update(api,arn,EnhancedMonitoring='PER_BROKER'))
    kafka_roundtrip(config,'omitted-metrics',b'Kafka still runs without CloudWatch')
    with sqlite3.connect(database) as db:assert db.execute('SELECT count(*) FROM cloudwatch_samples').fetchone()[0]==preserved
    process.kill();process.wait(timeout=15);emulator(executable=binary);active(api,arn)
    assert api.describe_cluster(ClusterArn=arn)['ClusterInfo']['EnhancedMonitoring']=='PER_BROKER'
    final=sample(database)
    assert final[1]['brokers'][0]['identity']!=restored[1]['brokers'][0]['identity']
    assert value(client(endpoint,'cloudwatch'),'SumOffsetLag',topic='module-metrics')==1
    assert client(endpoint,'cloudwatch').list_metrics(Namespace='AWS/Kafka')['Metrics']
    api.delete_cluster(ClusterArn=arn)
