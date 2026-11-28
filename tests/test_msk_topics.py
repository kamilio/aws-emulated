import base64
import json
import os
import sqlite3

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic, ResourceType
from test_rds import client, error
from test_msk_logging import create
from test_msk_tls import active, settings
from test_msk_configuration_updates import broker_state
from test_msk_metrics import wait


def encode(value):return base64.b64encode(json.dumps(value).encode()).decode()
def decoded(value):return json.loads(base64.b64decode(value['Configs']))

def native_configs(admin,name):
    resource=ConfigResource(ResourceType.TOPIC,name)
    return {key:value.value for key,value in admin.describe_configs([resource])[resource].result(timeout=15).items()}


def traffic(config,topic,partition=0,value=b'actual native topic',offset=0):
    producer=Producer(dict(config,**{'message.timeout.ms':15000,'acks':'all'}));failures=[]
    producer.produce(topic,partition=partition,value=value,on_delivery=lambda error,_:failures.append(error) if error else None)
    assert producer.flush(20)==0 and not failures
    consumer=Consumer(dict(config,**{'group.id':'topic-reader','enable.auto.commit':False}))
    try:
        consumer.assign([TopicPartition(topic,partition,offset)])
        message=consumer.poll(15);assert message and not message.error() and message.value()==value
        consumer.commit(message=message,asynchronous=False)
    finally:consumer.close()


def test_aws_topic_apis_share_native_topics_configs_partitions_and_restart(emulator):
    binary=os.environ.get('AWS_MOCK_MSK_BINARY')
    process,endpoint,database=emulator(executable=binary);api,arn=create(endpoint);endpoints,_=active(api,arn)
    config=settings(endpoints['BootstrapBrokerStringTls'],database.with_suffix('.msk')/'ca.crt');admin=AdminClient(config)
    initial=broker_state(database)
    result=api.create_topic(ClusterArn=arn,TopicName='orders',PartitionCount=2,ReplicationFactor=2,Configs=encode({'retention.ms':'120000','cleanup.policy':'delete'}))
    assert result['TopicArn']==arn.replace(':cluster/',':topic/')+'/orders' and result['Status']=='CREATING'
    description=api.describe_topic(ClusterArn=arn,TopicName='orders')
    assert description['Status']=='ACTIVE' and description['PartitionCount']==2 and description['ReplicationFactor']==2
    assert decoded(description)['retention.ms']=='120000'
    assert native_configs(admin,'orders')['retention.ms']=='120000'
    traffic(config,'orders')
    api.update_topic(ClusterArn=arn,TopicName='orders',PartitionCount=4)
    assert api.describe_topic(ClusterArn=arn,TopicName='orders')['PartitionCount']==4
    metadata=admin.list_topics(timeout=15).topics['orders'];assert len(metadata.partitions)==4
    assert all(len(p.replicas)==2 for p in metadata.partitions.values())
    traffic(config,'orders',partition=3,value=b'new partition')
    api.update_topic(ClusterArn=arn,TopicName='orders',Configs=encode({'retention.ms':'240000','compression.type':'snappy'}))
    assert native_configs(admin,'orders')['retention.ms']=='240000'
    assert decoded(api.describe_topic(ClusterArn=arn,TopicName='orders'))['compression.type']=='snappy'
    # Omitted keys keep their values, while null removes an explicit override.
    api.update_topic(ClusterArn=arn,TopicName='orders',Configs=encode({'compression.type':None}))
    actual=decoded(api.describe_topic(ClusterArn=arn,TopicName='orders'))
    assert actual['retention.ms']=='240000' and actual['compression.type']=='producer'
    admin.create_topics([NewTopic('external',num_partitions=1,replication_factor=2)])['external'].result(timeout=20)
    assert api.describe_topic(ClusterArn=arn,TopicName='external')['PartitionCount']==1
    assert {'orders','external'}<={t['TopicName'] for t in api.list_topics(ClusterArn=arn)['Topics']}
    assert broker_state(database)==initial
    process.kill();process.wait(timeout=15);emulator(executable=binary);restored,_=active(api,arn)
    assert restored['BootstrapBrokerStringTls']==endpoints['BootstrapBrokerStringTls']
    assert decoded(api.describe_topic(ClusterArn=arn,TopicName='orders'))['retention.ms']=='240000'
    traffic(config,'orders',partition=0,value=b'after restart',offset=1)
    api.delete_topic(ClusterArn=arn,TopicName='orders')
    error('NotFoundException',api.describe_topic,ClusterArn=arn,TopicName='orders')
    wait(lambda:'orders' not in admin.list_topics(timeout=5).topics)
    admin.delete_topics(['external'])['external'].result(timeout=15)
    error('NotFoundException',api.describe_topic,ClusterArn=arn,TopicName='external')
    api.delete_cluster(ClusterArn=arn)


def test_topic_validation_pagination_scopes_and_no_partial_configuration(emulator):
    _,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'));api,arn=create(endpoint);endpoints,_=active(api,arn)
    config=settings(endpoints['BootstrapBrokerStringTls'],database.with_suffix('.msk')/'ca.crt');admin=AdminClient(config)
    for name in ['bad/name','..','λ','too-long'*40]:
        error('BadRequestException',api.create_topic,ClusterArn=arn,TopicName=name,PartitionCount=1,ReplicationFactor=1)
    error('BadRequestException',api.create_topic,ClusterArn=arn,TopicName='replicas',PartitionCount=1,ReplicationFactor=3)
    for value in ['not base64',encode([]),encode({'retention.ms':12})]:
        error('BadRequestException',api.create_topic,ClusterArn=arn,TopicName='invalid',PartitionCount=1,ReplicationFactor=1,Configs=value)
    for key in ['not.a.kafka.config','min.insync.replicas']:
        error('KafkaRequestException',api.create_topic,ClusterArn=arn,TopicName='unknown-config',PartitionCount=1,ReplicationFactor=1,Configs=encode({key:'1'}))
    assert 'unknown-config' not in admin.list_topics(timeout=10).topics
    for name in ['app-a','app-b','app-c','other']:
        api.create_topic(ClusterArn=arn,TopicName=name,PartitionCount=2,ReplicationFactor=2)
    error('TopicExistsException',api.create_topic,ClusterArn=arn,TopicName='app-a',PartitionCount=1,ReplicationFactor=1)
    before=native_configs(admin,'app-a')
    for key in ['not.a.kafka.config','min.insync.replicas']:
        error('KafkaRequestException',api.update_topic,ClusterArn=arn,TopicName='app-a',Configs=encode({'retention.ms':'60000',key:'1'}))
    assert native_configs(admin,'app-a')==before
    error('KafkaRequestException',api.update_topic,ClusterArn=arn,TopicName='app-a',Configs=encode({'retention.ms':'60000','cleanup.policy':'invalid-policy'}))
    assert native_configs(admin,'app-a')==before
    for fields in [{},{'PartitionCount':1},{'PartitionCount':2},{'PartitionCount':3,'Configs':encode({})}]:
        error('BadRequestException',api.update_topic,ClusterArn=arn,TopicName='app-a',**fields)
    assert api.describe_topic(ClusterArn=arn,TopicName='app-a')['PartitionCount']==2
    first=api.list_topics(ClusterArn=arn,TopicNameFilter='app-',MaxResults=1)
    assert [t['TopicName'] for t in first['Topics']]==['app-a']
    token=first['NextToken']
    error('BadRequestException',api.list_topics,ClusterArn=arn,TopicNameFilter='other',NextToken=token)
    error('BadRequestException',api.list_topics,ClusterArn=arn,NextToken='bad-token')
    for other in [client(endpoint,'kafka',account='111111111111'),client(endpoint,'kafka',region='eu-west-1')]:
        error('NotFoundException',other.list_topics,ClusterArn=arn,NextToken=token)
    api.delete_topic(ClusterArn=arn,TopicName='app-a')
    second=api.list_topics(ClusterArn=arn,TopicNameFilter='app-',MaxResults=1,NextToken=token)
    assert [t['TopicName'] for t in second['Topics']]==['app-b']
    last=api.list_topics(ClusterArn=arn,TopicNameFilter='app-',MaxResults=1,NextToken=second['NextToken'])
    assert [t['TopicName'] for t in last['Topics']]==['app-c'] and 'NextToken' not in last
    error('NotFoundException',api.delete_topic,ClusterArn=arn,TopicName='missing')
    assert 'missing' not in admin.list_topics(timeout=10).topics
    api.delete_cluster(ClusterArn=arn)


@pytest.mark.parametrize('transport',['scram','iam'])
def test_topic_apis_work_with_authenticated_clients(emulator,transport):
    from test_msk_scram import create as scram_cluster, create_secret, authenticated
    from test_msk_iam import create as iam_cluster, oauth_config
    _,endpoint,database=emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    api,arn=(scram_cluster if transport=='scram' else iam_cluster)(endpoint);endpoints,_=active(api,arn)
    if transport=='scram':
        secret=create_secret(endpoint)
        assert api.batch_associate_scram_secret(ClusterArn=arn,SecretArnList=[secret])['UnprocessedScramSecrets']==[]
        config=authenticated(endpoints,database)
    else:config=oauth_config(endpoints,database)
    api.create_topic(ClusterArn=arn,TopicName='authenticated',PartitionCount=2,ReplicationFactor=2)
    traffic(config,'authenticated')
    admin=AdminClient(config)
    assert 'BootstrapBrokerString' not in endpoints and 'BootstrapBrokerStringTls' not in endpoints
    assert not {b.port for b in admin.list_topics(timeout=10).brokers.values()}.intersection(b['control'] for b in broker_state(database)[0])
    api.update_topic(ClusterArn=arn,TopicName='authenticated',PartitionCount=3)
    traffic(config,'authenticated',partition=2)
    api.delete_topic(ClusterArn=arn,TopicName='authenticated')
    api.delete_cluster(ClusterArn=arn)


def test_native_control_listener_migrates_saved_monitor_and_older_brokers(emulator):
    binary=os.environ.get('AWS_MOCK_MSK_BINARY')
    process,endpoint,database=emulator(executable=binary);api,arn=create(endpoint);endpoints,_=active(api,arn)
    api.create_topic(ClusterArn=arn,TopicName='durable',PartitionCount=1,ReplicationFactor=2)
    config=settings(endpoints['BootstrapBrokerStringTls'],database.with_suffix('.msk')/'ca.crt')
    traffic(config,'durable')
    before=broker_state(database)[0]
    process.kill();process.wait(timeout=15)
    legacy=[dict(b) for b in before];legacy[0]['monitor']=legacy[0].pop('control');legacy[1].pop('control')
    with sqlite3.connect(database) as db:db.execute('UPDATE msk_clusters SET brokers=?',[json.dumps(legacy)])
    emulator(executable=binary);restored,_=active(api,arn)
    assert restored['BootstrapBrokerStringTls']==endpoints['BootstrapBrokerStringTls']
    after=broker_state(database)[0]
    assert after[0]['control']==before[0]['control'] and after[1]['control']
    assert all('monitor' not in broker for broker in after)
    assert api.describe_topic(ClusterArn=arn,TopicName='durable')['ReplicationFactor']==2
    traffic(config,'durable',value=b'after listener migration',offset=1)
    api.delete_cluster(ClusterArn=arn)


def test_topic_apis_reject_serverless_before_native_mutation(emulator):
    from test_msk_serverless import network, create as serverless
    _,endpoint,_=emulator(executable=os.environ.get('AWS_MOCK_MSK_BINARY'))
    _,_,subnets,group=network(endpoint);api=client(endpoint,'kafka')
    arn=serverless(api,[{'SubnetIds':subnets,'SecurityGroupIds':[group]}])
    for action,arguments in [(api.create_topic,{'TopicName':'forbidden','PartitionCount':1,'ReplicationFactor':3}),
            (api.describe_topic,{'TopicName':'forbidden'}),(api.list_topics,{}),
            (api.update_topic,{'TopicName':'forbidden','PartitionCount':2}),(api.delete_topic,{'TopicName':'forbidden'})]:
        result=error('ServerlessUnsupportedException',action,ClusterArn=arn,**arguments)
        assert result['Error']['Message']=='Topic APIs are not supported on serverless clusters.'
    api.delete_cluster(ClusterArn=arn)
