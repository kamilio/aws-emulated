import json
import os
import sqlite3
import time

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from test_rds import client
from test_msk_logging import create, update
from test_msk_tls import active, settings
from test_msk_configuration_updates import complete
from test_msk_metrics import checkpoint, metrics, sample, wait


def produce(config, topic, counts):
    admin=AdminClient(config)
    admin.create_topics([NewTopic(topic,num_partitions=len(counts),replication_factor=2)],request_timeout=20,operation_timeout=15)[topic].result(timeout=25)
    producer=Producer(dict(config,**{'message.timeout.ms':15000}))
    failures=[]
    for partition,count in enumerate(counts):
        for index in range(count):producer.produce(topic,partition=partition,value=f'{partition}:{index}'.encode(),on_delivery=lambda error,_:failures.append(error) if error else None)
    assert producer.flush(20)==0 and not failures
    return admin


def commit(config, group, topic, offsets):
    consumer=Consumer(dict(config,**{'group.id':group,'enable.auto.commit':False}))
    try:consumer.commit(offsets=[TopicPartition(topic,index,offset) for index,offset in enumerate(offsets)],asynchronous=False)
    finally:consumer.close()


def measure(database):
    wait(lambda:checkpoint(database))
    with sqlite3.connect(database) as db:db.execute('DELETE FROM cloudwatch_samples')
    return sample(database)


def value(cw,name,group='reader',topic='orders',partition=None,cluster='logged'):
    dims={'Cluster Name':cluster,'Consumer Group':group,'Topic':topic}
    if partition is not None:
        dims.pop('Cluster Name');dims['Partition']=str(partition)
    points=metrics(cw,name,dims)
    return points[-1]['Maximum'] if points else None


def test_real_commits_partition_lag_estimates_and_monitoring_levels(emulator):
    _,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    api,arn=create(endpoint,EnhancedMonitoring='PER_TOPIC_PER_PARTITION');endpoints,_=active(api,arn)
    config=settings(endpoints['BootstrapBrokerStringTls'],database.with_suffix('.msk')/'ca.crt')
    admin=produce(config,'orders',[5,3]);cw=client(endpoint,'cloudwatch')
    commit(config,'reader','orders',[1,2])
    measure(database)
    assert value(cw,'SumOffsetLag')==5
    for other in [client(endpoint,'cloudwatch',region='eu-west-1'),client(endpoint,'cloudwatch',account='111111111111')]:
        assert value(other,'SumOffsetLag') is None and value(other,'OffsetLag',partition=0) is None
    assert value(cw,'MaxOffsetLag')==4
    assert value(cw,'OffsetLag',partition=0)==4
    assert value(cw,'OffsetLag',partition=1)==1
    assert value(cw,'EstimatedTimeLag',partition=0) is None
    time.sleep(.3)
    commit(config,'reader','orders',[2,3]);measure(database)
    assert value(cw,'OffsetLag',partition=0)==3
    assert value(cw,'OffsetLag',partition=1)==0
    assert value(cw,'EstimatedTimeLag',partition=0)>0
    assert value(cw,'EstimatedTimeLag',partition=1)==0
    assert value(cw,'EstimatedMaxTimeLag')==value(cw,'EstimatedTimeLag',partition=0)
    # Stable progress is measured from real committed offsets, not just records fetched by an application.
    consumer=Consumer(dict(config,**{'group.id':'reader','enable.auto.commit':False}))
    try:
        consumer.assign([TopicPartition('orders',0,2)])
        for _ in range(3):
            message=consumer.poll(15);assert message is not None and not message.error()
        measure(database);assert value(cw,'OffsetLag',partition=0)==3
        consumer.commit(offsets=[TopicPartition('orders',0,5)],asynchronous=False)
    finally:consumer.close()
    measure(database)
    assert value(cw,'SumOffsetLag')==0 and value(cw,'EstimatedMaxTimeLag')==0
    complete(api,update(api,arn,EnhancedMonitoring='DEFAULT'));measure(database)
    assert value(cw,'SumOffsetLag')==0 and value(cw,'OffsetLag',partition=0) is None
    assert api.describe_cluster_v2(ClusterArn=arn)['ClusterInfo']['Provisioned']['EnhancedMonitoring']=='DEFAULT'
    admin.delete_consumer_groups(['reader'])['reader'].result(timeout=15);measure(database)
    assert value(cw,'SumOffsetLag') is None
    assert checkpoint(database)[1]['lag']=={}
    api.delete_cluster(ClusterArn=arn)


def test_group_states_names_missing_commits_and_topic_replacement(emulator):
    from confluent_kafka import ConsumerGroupState
    _,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    api,arn=create(endpoint,EnhancedMonitoring='PER_TOPIC_PER_PARTITION');endpoints,_=active(api,arn)
    config=settings(endpoints['BootstrapBrokerStringTls'],database.with_suffix('.msk')/'ca.crt')
    admin=produce(config,'orders',[5]);cw=client(endpoint,'cloudwatch')
    for name in ['colon:group','λ-reader']:
        commit(config,name,'orders',[1])
    consumer=Consumer(dict(config,**{'group.id':'reader','enable.auto.commit':False,'auto.offset.reset':'earliest','session.timeout.ms':10000}))
    newcomer=Consumer(dict(config,**{'group.id':'reader','enable.auto.commit':False,'session.timeout.ms':10000}))
    def state():return admin.describe_consumer_groups(['reader'])['reader'].result(timeout=10).state
    try:
        consumer.subscribe(['orders'])
        wait(lambda:consumer.poll(.1) is not None)
        assert state()==ConsumerGroupState.STABLE
        measure(database)
        assert value(cw,'SumOffsetLag') is None
        assert not checkpoint(database)[1]['lag']
        consumer.commit(offsets=[TopicPartition('orders',0,1)],asynchronous=False)
        measure(database);assert value(cw,'SumOffsetLag')==4
        # A second member starts a rebalance. The first member does not poll/rejoin yet.
        newcomer.subscribe(['orders']);newcomer.poll(.1)
        wait(lambda:state()==ConsumerGroupState.PREPARING_REBALANCING,timeout=10)
        measure(database)
        assert value(cw,'SumOffsetLag') is None and not checkpoint(database)[1]['lag']
    finally:
        newcomer.close();consumer.close()
    commit(config,'reader','orders',[1]);measure(database)
    assert value(cw,'SumOffsetLag')==4
    previous=checkpoint(database)[1]['lag']
    admin.delete_topics(['orders'],operation_timeout=15)['orders'].result(timeout=20)
    wait(lambda:'orders' not in admin.list_topics(timeout=5).topics)
    admin=produce(config,'orders',[5])
    commit(config,'reader','orders',[2]);measure(database)
    assert value(cw,'SumOffsetLag')==3 and value(cw,'EstimatedTimeLag',partition=0) is None
    assert list(previous.values())[0]['topicId']!=list(checkpoint(database)[1]['lag'].values())[0]['topicId']
    api.delete_cluster(ClusterArn=arn)


@pytest.mark.parametrize('transport',['scram','iam'])
def test_authenticated_lag_monitor_listener_and_restart(emulator,transport):
    from test_msk_scram import create as scram_cluster, create_secret, authenticated
    from test_msk_iam import create as iam_cluster, oauth_config
    from test_msk_configuration_updates import broker_state
    binary=os.environ.get('AWS_MOCK_MSK_BINARY')
    process,endpoint,database=emulator(executable=binary)
    api,arn=(scram_cluster if transport=='scram' else iam_cluster)(endpoint)
    endpoints,_=active(api,arn)
    if transport=='scram':
        secret=create_secret(endpoint)
        assert api.batch_associate_scram_secret(ClusterArn=arn,SecretArnList=[secret])['UnprocessedScramSecrets']==[]
        config=authenticated(endpoints,database)
    else:config=oauth_config(endpoints,database)
    assert 'BootstrapBrokerString' not in endpoints and 'BootstrapBrokerStringTls' not in endpoints
    admin=produce(config,'orders',[5]);commit(config,'reader','orders',[2])
    cw=client(endpoint,'cloudwatch');measure(database)
    assert value(cw,'SumOffsetLag',cluster=transport)==3
    before=broker_state(database)[0]
    advertised={broker.port for broker in admin.list_topics(timeout=10).brokers.values()}
    assert not advertised.intersection(broker['monitor'] for broker in before)
    baseline=checkpoint(database)[1]['lag']
    process.kill();process.wait(timeout=15);emulator(executable=binary);restored,_=active(api,arn)
    assert {k:v for k,v in restored.items() if k!='ResponseMetadata'}=={k:v for k,v in endpoints.items() if k!='ResponseMetadata'}
    assert broker_state(database)[0]==before
    measure(database)
    assert value(cw,'SumOffsetLag',cluster=transport)==3
    assert {key:v['offset'] for key,v in checkpoint(database)[1]['lag'].items()}=={key:v['offset'] for key,v in baseline.items()}
    api.delete_cluster(ClusterArn=arn)


def test_failed_checkpoint_rolls_back_lag_samples_and_baseline(emulator):
    _,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    api,arn=create(endpoint);endpoints,_=active(api,arn)
    config=settings(endpoints['BootstrapBrokerStringTls'],database.with_suffix('.msk')/'ca.crt')
    admin=produce(config,'orders',[5]);commit(config,'reader','orders',[1])
    measure(database);saved=checkpoint(database)[1]
    commit(config,'reader','orders',[2])
    with sqlite3.connect(database) as db:
        db.execute('DELETE FROM cloudwatch_samples')
        db.execute("CREATE TRIGGER fail_checkpoint BEFORE INSERT ON msk_metric_checkpoints BEGIN SELECT RAISE(ABORT,'injected lag checkpoint failure'); END")
        db.execute('UPDATE msk_metric_checkpoints SET slot=?',[int(time.time())//60*60-60])
    wait(lambda:'injected lag checkpoint failure' in database.with_name('server.log').read_text())
    assert checkpoint(database)[1]==saved
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM cloudwatch_samples').fetchone()[0]==0
        db.execute('DROP TRIGGER fail_checkpoint')
    wait(lambda:checkpoint(database)[1]!=saved)
    cw=client(endpoint,'cloudwatch')
    assert value(cw,'SumOffsetLag')==3 and value(cw,'EstimatedMaxTimeLag')>0
    api.delete_cluster(ClusterArn=arn)
