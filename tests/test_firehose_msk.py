import collections
import datetime
import gzip
import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from test_firehose import ROLE, description, objects, update
from test_firehose_kinesis import wait_sql
from test_msk_iam import create as iam_cluster, oauth_config
from test_msk_tls import active
from test_msk_metrics import wait
from test_rds import client, error


def start(emulator):return emulator(executable=os.environ.get('AWS_MOCK_FIREHOSE_MSK_BINARY'))


def setup(emulator,serverless=False):
    process,endpoint,database=start(emulator)
    api=client(endpoint,'kafka')
    if serverless:
        from test_msk_serverless import network, create, active as ready
        _,_,subnets,group=network(endpoint);arn=create(api,[{'SubnetIds':subnets,'SecurityGroupIds':[group]}]);_,endpoints=ready(api,arn)
        config=oauth_config(endpoints,database)
        admin=AdminClient(config);admin.create_topics([NewTopic('records',num_partitions=2,replication_factor=3)])['records'].result(timeout=20)
    else:
        api,arn=iam_cluster(endpoint);endpoints,_=active(api,arn);config=oauth_config(endpoints,database)
        api.create_topic(ClusterArn=arn,TopicName='records',PartitionCount=2,ReplicationFactor=2)
    s3=client(endpoint,'s3');s3.create_bucket(Bucket='kafka-delivery')
    return process,endpoint,database,api,arn,config


def sourced(api,arn,name='events',timestamp=None,interval=900,**changes):
    source={'MSKClusterARN':arn,'TopicName':'records','AuthenticationConfiguration':{'RoleARN':ROLE,'Connectivity':'PRIVATE'}}
    if timestamp is not None:source['ReadFromTimestamp']=datetime.datetime.fromtimestamp(timestamp,datetime.timezone.utc)
    source.update(changes)
    return api.create_delivery_stream(DeliveryStreamName=name,DeliveryStreamType='MSKAsSource',MSKSourceConfiguration=source,
        ExtendedS3DestinationConfiguration={'RoleARN':ROLE,'BucketARN':'arn:aws:s3:::kafka-delivery','Prefix':name+'/',
            'BufferingHints':{'IntervalInSeconds':interval,'SizeInMBs':1},'CompressionFormat':'GZIP'})


def ready(api,name='events'):
    return wait(lambda:description(api,name) if description(api,name)['DeliveryStreamStatus']=='ACTIVE' else None)


def produce(config,value,partition=0,**settings):
    producer=Producer(dict(config,**{'message.timeout.ms':10000,'acks':'all'},**settings));failures=[]
    producer.produce('records',value=value,partition=partition,on_delivery=lambda e,_:failures.append(e) if e else None)
    assert producer.flush(15)==0 and not failures
    return producer


def queued(database):
    with sqlite3.connect(database) as db:return [r[0] for r in db.execute('SELECT data FROM firehose_records ORDER BY id')]


def delivered(s3,prefix='events/'):
    return b''.join(gzip.decompress(s3.get_object(Bucket='kafka-delivery',Key=o['Key'])['Body'].read()) for o in s3.list_objects_v2(Bucket='kafka-delivery',Prefix=prefix).get('Contents',[]))


@pytest.mark.parametrize('serverless',[False,True])
def test_native_msk_source_compression_transactions_offsets_and_restart(emulator,serverless):
    process,endpoint,database,kafka,arn,config=setup(emulator,serverless)
    api,s3=client(endpoint,'firehose'),client(endpoint,'s3')
    produce(config,b'before activation\n')
    sourced(api,arn);doc=ready(api)
    assert doc['DeliveryStreamType']=='MSKAsSource'
    assert doc['Source']['MSKSourceDescription']['MSKClusterARN']==arn
    assert 'ReadFromTimestamp' not in doc['Source']['MSKSourceDescription']
    error('InvalidArgumentException',api.put_record,DeliveryStreamName='events',Record={'Data':b'not direct'})
    expected=[]
    for codec in ['none','gzip','snappy','lz4','zstd']:
        value=(codec+' native\n').encode();produce(config,value,**{'compression.type':codec});expected.append(value)
    producer=Producer(dict(config,**{'transactional.id':'firehose-transaction','message.timeout.ms':10000}))
    producer.init_transactions(20);producer.begin_transaction();producer.produce('records',partition=1,value=b'aborted\n');producer.flush(15);producer.abort_transaction(20)
    producer.begin_transaction();producer.produce('records',partition=1,value=b'committed\n');producer.commit_transaction(20);expected.append(b'committed\n')
    produce(config,None,partition=1);produce(config,b'',partition=1);expected.append(b'')
    wait(lambda:collections.Counter(queued(database))==collections.Counter(expected))
    with sqlite3.connect(database) as db:
        identity=db.execute('SELECT delivery FROM firehose_msk_sources').fetchone()[0]
        checkpoints=dict(db.execute('SELECT partition,checkpoint FROM firehose_msk_partitions'))
    consumer=Consumer(dict(config,**{'group.id':f'firehose-events-{identity}'}))
    try:
        wait(lambda:{p.partition:p.offset for p in consumer.committed([TopicPartition('records',p) for p in checkpoints],timeout=5)}==checkpoints)
    finally:consumer.close()
    del producer
    process.kill();process.wait(timeout=15);start(emulator)
    if serverless:
        from test_msk_serverless import active as serverless_active
        serverless_active(kafka,arn)
    else:active(kafka,arn)
    assert collections.Counter(queued(database))==collections.Counter(expected)
    produce(config,b'after restart\n');expected.append(b'after restart\n')
    if not serverless:
        kafka.update_topic(ClusterArn=arn,TopicName='records',PartitionCount=4)
        produce(config,b'new partition\n',partition=3);expected.append(b'new partition\n')
    wait(lambda:collections.Counter(queued(database))==collections.Counter(expected))
    update(api,BufferingHints={'IntervalInSeconds':0})
    wait(lambda:collections.Counter(delivered(s3).splitlines())==collections.Counter(b''.join(expected).splitlines()))
    wait_sql(database,'SELECT count(*) FROM firehose_records',0)
    assert b'before activation' not in delivered(s3) and b'aborted' not in delivered(s3)
    api.delete_delivery_stream(DeliveryStreamName='events')
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM firehose_msk_sources').fetchone()[0]==0
        assert db.execute('SELECT count(*) FROM firehose_msk_partitions').fetchone()[0]==0
    kafka.delete_cluster(ClusterArn=arn)


def test_start_timestamp_earliest_validation_and_replaced_topic(emulator):
    _,endpoint,database,kafka,arn,config=setup(emulator)
    api=client(endpoint,'firehose')
    produce(config,b'old\n');time.sleep(.02);stamp=time.time();time.sleep(.02);produce(config,b'new\n')
    sourced(api,arn,name='earliest',timestamp=0);ready(api,'earliest')
    sourced(api,arn,name='timestamp',timestamp=stamp);ready(api,'timestamp')
    wait_sql(database,'SELECT count(*) FROM firehose_records',3)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT f.name,r.data FROM firehose_records r JOIN firehose_streams f ON f.id=r.stream ORDER BY f.name,r.id').fetchall()==[('earliest',b'old\n'),('earliest',b'new\n'),('timestamp',b'new\n')]
    assert description(api,'earliest')['Source']['MSKSourceDescription']['ReadFromTimestamp'].timestamp()==0
    assert abs(description(api,'timestamp')['Source']['MSKSourceDescription']['ReadFromTimestamp'].timestamp()-stamp)<.001
    assert set(api.list_delivery_streams(DeliveryStreamType='MSKAsSource')['DeliveryStreamNames'])=={'earliest','timestamp'}
    for patch in [{'TopicName':'invalid/name'},{'MSKClusterARN':arn.replace('us-east-1','eu-west-1')},
                  {'AuthenticationConfiguration':{'RoleARN':ROLE.replace('000000000000','111111111111'),'Connectivity':'PRIVATE'}},
                  {'AuthenticationConfiguration':{'RoleARN':ROLE,'Connectivity':'wrong'}}]:
        with pytest.raises(ClientError,match='InvalidArgumentException'):sourced(api,arn,name='invalid',**patch)
    assert 'invalid' not in api.list_delivery_streams()['DeliveryStreamNames']
    kafka.delete_topic(ClusterArn=arn,TopicName='records');kafka.create_topic(ClusterArn=arn,TopicName='records',PartitionCount=2,ReplicationFactor=2)
    produce(config,b'new identity\n')
    wait_sql(database,"SELECT count(*) FROM firehose_msk_sources WHERE last_error LIKE '%topic was replaced%'",2)
    assert b'new identity\n' not in queued(database)
    for name in ['earliest','timestamp']:api.delete_delivery_stream(DeliveryStreamName=name)
    # A missing topic must not be auto-created, and deletion cancels pending initialization.
    sourced(api,arn,name='missing',TopicName='does-not-exist')
    wait_sql(database,'SELECT last_error IS NOT NULL FROM firehose_msk_sources',1)
    assert 'does-not-exist' not in AdminClient(config).list_topics(timeout=5).topics
    api.delete_delivery_stream(DeliveryStreamName='missing');kafka.delete_cluster(ClusterArn=arn)


@pytest.mark.parametrize('failure',['checkpoint','record'])
def test_source_checkpoint_and_buffer_are_atomic_across_restart_and_delivery_failure(emulator,failure):
    process,endpoint,database,kafka,arn,config=setup(emulator)
    api,s3=client(endpoint,'firehose'),client(endpoint,'s3');sourced(api,arn,timestamp=0);ready(api)
    with sqlite3.connect(database) as db:
        if failure=='checkpoint':db.execute("CREATE TRIGGER reject_source BEFORE UPDATE OF checkpoint ON firehose_msk_partitions WHEN NEW.checkpoint>0 BEGIN SELECT RAISE(ABORT,'source checkpoint failure'); END")
        else:db.execute("CREATE TRIGGER reject_source BEFORE INSERT ON firehose_records WHEN NEW.data=x'7365636f6e640a' BEGIN SELECT RAISE(ABORT,'source record failure'); END")
    producer=Producer(config)
    for value in [b'first\n',b'second\n']:producer.produce('records',partition=0,value=value)
    assert producer.flush(15)==0
    wait_sql(database,"SELECT last_error LIKE '%Database operation failed%' FROM firehose_msk_sources",1)
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT checkpoint FROM firehose_msk_partitions WHERE partition=0').fetchone()[0]==0
        assert db.execute('SELECT count(*) FROM firehose_records').fetchone()[0]==0
    del producer;process.kill();process.wait(timeout=15);start(emulator);active(kafka,arn)
    wait_sql(database,"SELECT last_error LIKE '%Database operation failed%' FROM firehose_msk_sources",1)
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_source')
    wait_sql(database,'SELECT count(*) FROM firehose_records',2)
    with sqlite3.connect(database) as db:db.execute('UPDATE firehose_streams SET retry_at=?',[time.time()+900])
    update(api,BufferingHints={'IntervalInSeconds':0});s3.delete_bucket(Bucket='kafka-delivery')
    with sqlite3.connect(database) as db:db.execute('UPDATE firehose_streams SET retry_at=0')
    wait_sql(database,'SELECT last_error IS NOT NULL FROM firehose_streams',1)
    assert queued(database)==[b'first\n',b'second\n']
    s3.create_bucket(Bucket='kafka-delivery')
    wait(lambda:delivered(s3)==b'first\nsecond\n');wait_sql(database,'SELECT count(*) FROM firehose_records',0)
    api.delete_delivery_stream(DeliveryStreamName='events');kafka.delete_cluster(ClusterArn=arn)


@pytest.mark.parametrize('removed',['msk','s3'])
def test_source_and_buffer_resume_after_module_removal(emulator,removed):
    reduced=os.environ.get('AWS_MOCK_FIREHOSE_NO_'+removed.upper()+'_BINARY')
    if not reduced:pytest.skip('Set AWS_MOCK_FIREHOSE_NO_'+removed.upper()+'_BINARY')
    process,endpoint,database,kafka,arn,config=setup(emulator)
    api,s3=client(endpoint,'firehose'),client(endpoint,'s3');sourced(api,arn,timestamp=0);ready(api)
    produce(config,b'buffered\n');wait_sql(database,'SELECT count(*) FROM firehose_records',1)
    with sqlite3.connect(database) as db:
        db.execute('UPDATE firehose_streams SET retry_at=?',[time.time()+900])
        db.execute('UPDATE firehose_msk_sources SET next_poll=?',[time.time()+900])
        db.execute('UPDATE firehose_msk_partitions SET next_poll=?',[time.time()+900])
    update(api,BufferingHints={'IntervalInSeconds':0});produce(config,b'not yet fetched\n')
    process.kill();process.wait(timeout=15)
    with sqlite3.connect(database) as db:
        db.execute('UPDATE firehose_streams SET retry_at=0')
        db.execute('UPDATE firehose_msk_sources SET next_poll=0')
        db.execute('UPDATE firehose_msk_partitions SET next_poll=0')
    process,_,_=emulator(executable=reduced)
    if removed=='msk':
        wait_sql(database,"SELECT last_error LIKE '%MSK module%' FROM firehose_msk_sources",1)
        wait(lambda:delivered(s3)==b'buffered\n')
    else:
        active(kafka,arn);wait_sql(database,'SELECT count(*) FROM firehose_records',2)
        wait_sql(database,"SELECT last_error LIKE '%S3 module%' FROM firehose_streams",1)
    process.kill();process.wait(timeout=15);start(emulator);active(kafka,arn)
    wait(lambda:collections.Counter(delivered(s3).splitlines())==collections.Counter([b'buffered',b'not yet fetched']))
    wait_sql(database,'SELECT count(*) FROM firehose_records',0)
    api.delete_delivery_stream(DeliveryStreamName='events');kafka.delete_cluster(ClusterArn=arn)


def test_oversized_record_preserves_offset_and_other_partitions_continue(emulator):
    from test_msk_topics import encode
    _,endpoint,database,kafka,arn,config=setup(emulator)
    kafka.update_topic(ClusterArn=arn,TopicName='records',Configs=encode({'max.message.bytes':str(16*1024*1024)}))
    producer=Producer(dict(config,**{'message.max.bytes':16*1024*1024,'batch.size':16*1024*1024,'compression.type':'zstd','linger.ms':500}))
    for value in [b'valid prefix\n',b'x'*(10*1024*1024+1)]:producer.produce('records',partition=0,value=value)
    producer.produce('records',partition=1,value=b'healthy partition\n');assert producer.flush(15)==0
    api=client(endpoint,'firehose');sourced(api,arn,timestamp=0);ready(api)
    wait_sql(database,"SELECT last_error LIKE '%10 MiB limit%' FROM firehose_msk_sources",1)
    wait(lambda:collections.Counter(queued(database))==collections.Counter([b'valid prefix\n',b'healthy partition\n']))
    with sqlite3.connect(database) as db:
        assert dict(db.execute('SELECT partition,checkpoint FROM firehose_msk_partitions'))=={0:1,1:1}
    api.delete_delivery_stream(DeliveryStreamName='events');kafka.delete_cluster(ClusterArn=arn)


def test_security_updates_pause_source_without_iam_and_resume_from_saved_offsets(emulator):
    from test_msk_configuration_updates import complete
    from test_msk_security import update as security
    from test_msk_tls import settings
    _, endpoint, database, kafka, arn, config = setup(emulator)
    api, s3 = client(endpoint, 'firehose'), client(endpoint, 's3')
    sourced(api, arn, timestamp=0)
    ready(api)
    produce(config, b'before security change\n')
    wait(lambda: queued(database) == [b'before security change\n'])
    complete(kafka, security(kafka, arn, ClientAuthentication={
        'Sasl': {'Iam': {'Enabled': False}}, 'Unauthenticated': {'Enabled': True}}))
    endpoints, _ = active(kafka, arn)
    assert 'BootstrapBrokerStringSaslIam' not in endpoints
    wait_sql(database, "SELECT last_error LIKE '%requires an IAM listener%' FROM firehose_msk_sources", 1)
    with sqlite3.connect(database) as db:
        checkpoint = dict(db.execute('SELECT partition,checkpoint FROM firehose_msk_partitions'))
        next_poll = db.execute('SELECT next_poll FROM firehose_msk_sources').fetchone()[0]
    produce(settings(endpoints['BootstrapBrokerStringTls'], database.with_suffix('.msk') / 'ca.crt'), b'while IAM disabled\n')
    wait_sql(database, f'SELECT next_poll>{next_poll} FROM firehose_msk_sources', 1)
    assert queued(database) == [b'before security change\n']
    with sqlite3.connect(database) as db:
        assert dict(db.execute('SELECT partition,checkpoint FROM firehose_msk_partitions')) == checkpoint
    complete(kafka, security(kafka, arn, ClientAuthentication={
        'Sasl': {'Iam': {'Enabled': True}}, 'Unauthenticated': {'Enabled': False}}))
    endpoints, _ = active(kafka, arn)
    produce(oauth_config(endpoints, database), b'after IAM restored\n')
    expected = [b'before security change\n', b'while IAM disabled\n', b'after IAM restored\n']
    wait(lambda: queued(database) == expected)
    update(api, BufferingHints={'IntervalInSeconds': 0})
    wait(lambda: delivered(s3) == b''.join(expected))
    wait_sql(database, 'SELECT count(*) FROM firehose_records', 0)
    api.delete_delivery_stream(DeliveryStreamName='events')
    kafka.delete_cluster(ClusterArn=arn)
