"""Native Kafka invokes native Lambda across independent service processes."""
import base64
import json
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic, NewPartitions

from test_discovered_logs import services, until, events
from test_service_discovery import publish
from test_autoscaling_discovered_tracking import cw_delay
from test_lambda_native import native_create
from test_lambda_msk import SOURCE, settled, values, wait_result
from test_lambda_sqs import receive
from test_msk_discovered_logs import start
from test_msk_logging import create
from test_msk_tls import active, settings
from test_iam_service_linked import client


@pytest.fixture
def source(services,emulator,tmp_path,request):
    mode=getattr(request,"param","tls")
    if mode=="scram":
        services("kms");secret_process,secret_endpoint,secret_database=services("secretsmanager")
    _,qe,_=services('sqs')
    _,le,_=services('logs')
    kp,ke,kd=start(services)
    binary=os.environ.get('AWS_MOCK_LAMBDA_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_LAMBDA_BINARY to cli,lambda')
    def restart(executable=binary,discovery=True):
        return emulator('--docker','/usr/bin/false','--service-endpoints',str(tmp_path/('endpoints.json' if discovery else 'missing.json')),executable=executable)
    process,endpoint,database=restart()
    services.endpoints['lambda']=endpoint;publish(tmp_path,services.endpoints)
    if mode=='scram':
        from test_msk_scram import create as scram_create
        kafka,arn=scram_create(ke,ec2_endpoint=services.endpoints['ec2'])
    elif mode=='iam':
        from test_msk_iam import create as iam_create
        kafka,arn=iam_create(ke,ec2_endpoint=services.endpoints['ec2'])
    elif mode=='serverless':
        from test_msk_serverless import create as serverless_create, network
        _,_,subnets,group=network(services.endpoints['ec2'])
        kafka=client(ke,'kafka');arn=serverless_create(kafka,[{'SubnetIds':subnets,'SecurityGroupIds':[group]}])
    else:kafka,arn=create(ke,ec2_endpoint=services.endpoints['ec2'])
    s=SimpleNamespace(kp=kp,ke=ke,kd=kd,kafka=kafka,arn=arn,api=client(endpoint,'lambda'),sqs=client(qe,'sqs'),logs=client(le,'logs'),
        process=process,endpoint=endpoint,database=database,root=tmp_path,restart=restart,name='worker',topic='records')
    try:
        if mode=='serverless':
            from test_msk_serverless import active as serverless_active
            _,endpoints=serverless_active(kafka,arn)
        else:endpoints,_=active(kafka,arn)
        s.endpoints=endpoints;s.access={}
        if mode=='scram':
            from test_msk_scram import create_secret, authenticated
            s.secret=create_secret(secret_endpoint,kms_endpoint=services.endpoints['kms'])
            s.secrets=client(secret_endpoint,'secretsmanager');s.secret_process=secret_process
            assert kafka.batch_associate_scram_secret(ClusterArn=arn,SecretArnList=[s.secret])['UnprocessedScramSecrets']==[]
            s.bootstrap=endpoints['BootstrapBrokerStringSaslScram'];s.config=authenticated(endpoints,kd)
            s.access={'SourceAccessConfigurations':[{'Type':'SASL_SCRAM_512_AUTH','URI':s.secret}]}
        elif mode in ['iam','serverless']:
            from test_msk_iam import oauth_config
            s.bootstrap=endpoints['BootstrapBrokerStringSaslIam'];s.config=oauth_config(endpoints,kd)
        else:
            s.bootstrap=endpoints['BootstrapBrokerStringTls'];s.config=settings(s.bootstrap,kd.with_suffix('.msk')/'ca.crt')
        # Initial serverless partition elections can exceed the ordinary five-second socket timeout.
        admin=AdminClient(dict(s.config, **{"socket.timeout.ms": 20000}))
        admin.create_topics([NewTopic(s.topic,num_partitions=2,replication_factor=2)],request_timeout=20,operation_timeout=15)[s.topic].result(25)
        s.audit=s.sqs.create_queue(QueueName='audit')['QueueUrl']
        s.env={'AUDIT':s.audit,'AWS_ENDPOINT_URL_SQS':qe,'MODE':'success'}
        code=SOURCE.replace(' sqs.send_message'," print('kafka-delivery',flush=True)\n sqs.send_message")
        native_create(s.api,s.name,code,Environment={'Variables':s.env})
        yield s
    finally:
        if s.kp.poll() is not None:s.kp,_,_=start(services);active(s.kafka,s.arn)
        s.kafka.delete_cluster(ClusterArn=s.arn)
        until(lambda:not s.kafka.list_clusters_v2()['ClusterInfoList'])


def attach(s,**options):
    return s.api.create_event_source_mapping(FunctionName=s.name,EventSourceArn=s.arn,Topics=[s.topic],
        **({'StartingPosition':'TRIM_HORIZON','MaximumBatchingWindowInSeconds':0}|s.access|options))


def send(s,payload,partition=0,**options):
    producer=Producer(dict(s.config,**options));producer.produce(s.topic,partition=partition,value=payload)
    assert producer.flush(15)==0


def test_native_codecs_headers_offsets_logs_and_independent_restarts(source,services):
    s=source;expected={}
    for index,compression in enumerate(['none','gzip','snappy','lz4','zstd']):
        producer=Producer(dict(s.config,**{'compression.type':compression}))
        body=f'{compression}: λ'.encode() if index<4 else None
        def delivered(error,message):
            assert error is None,error
            expected[(message.partition(),message.offset())]=body
        producer.produce(s.topic,partition=index%2,key=b'\x00\xff',value=body,
            headers=[('duplicate',b'one'),('duplicate',b'two'),('null',None)],on_delivery=delivered)
        assert producer.flush(15)==0
    item=attach(s);actual={}
    while len(actual)<len(expected):
        event=receive(s.sqs,s.audit)
        assert event['bootstrapServers']==s.bootstrap and event['eventSourceArn']==s.arn
        for batch in event['records'].values():
            for record in batch:
                assert base64.b64decode(record['key'])==b'\x00\xff'
                assert record['headers']==[{'duplicate':list(b'one')},{'duplicate':list(b'two')},{'null':None}]
                actual[(record['partition'],record['offset'])]=base64.b64decode(record['value']) if record['value'] is not None else None
    assert actual==expected
    offsets={p:max(offset for part,offset in expected if part==p)+1 for p in range(2)}
    settled(s.database,item['UUID'],offsets)
    until(lambda:any('kafka-delivery' in e['message'] for e in events(s.logs,'/aws/lambda/worker')))
    consumer=Consumer(dict(s.config,**{'group.id':item['AmazonManagedKafkaEventSourceConfig']['ConsumerGroupId'],'enable.auto.commit':False}))
    try:assert {p.partition:p.offset for p in consumer.committed([TopicPartition(s.topic,p) for p in range(2)],timeout=10)}==offsets
    finally:consumer.close()
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=s.restart()
    s.kp.kill();s.kp.wait(timeout=15);s.kp,_,_=start(services);active(s.kafka,s.arn)
    assert not s.sqs.receive_message(QueueUrl=s.audit,WaitTimeSeconds=1).get('Messages')
    send(s,b'after both restarts')
    assert values(receive(s.sqs,s.audit))==[b'after both restarts']
    offsets[0]+=1;settled(s.database,item['UUID'],offsets)
    with sqlite3.connect(s.database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('msk_clusters','secrets','ec2_resources','sqs_queues','logs_groups')").fetchall()
        assert db.execute('SELECT remote_source FROM lambda_kafka_sources').fetchone()[0]==1


def test_completed_batch_checkpoint_failure_restarts_without_reinvocation(source):
    s=source;send(s,b'one invocation');item=attach(s,Enabled=False)
    with sqlite3.connect(s.database) as db:db.execute("CREATE TRIGGER block_checkpoint BEFORE UPDATE OF checkpoint ON lambda_kafka_partitions WHEN NEW.checkpoint>0 BEGIN SELECT RAISE(ABORT,'checkpoint failure'); END")
    s.api.update_event_source_mapping(UUID=item['UUID'],Enabled=True)
    assert values(receive(s.sqs,s.audit))==[b'one invocation']
    def completed():
        with sqlite3.connect(s.database) as db:return any(json.loads(row[0]).get('completed') for row in db.execute('SELECT pending FROM lambda_kafka_partitions'))
    until(completed)
    s.process.kill();s.process.wait(timeout=15)
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER block_checkpoint')
    s.process,_,_=s.restart();settled(s.database,item['UUID'],{0:1,1:0})
    assert not s.sqs.receive_message(QueueUrl=s.audit,WaitTimeSeconds=2).get('Messages')


def test_failed_invocation_and_discovery_outage_preserve_pending_records(source,services):
    s=source;s.api.update_function_configuration(FunctionName=s.name,Environment={'Variables':dict(s.env,MODE='fail')})
    send(s,b'retry me');item=attach(s)
    assert values(receive(s.sqs,s.audit))==[b'retry me']
    s.api.update_event_source_mapping(UUID=item['UUID'],Enabled=False)
    publish(s.root,{k:v for k,v in services.endpoints.items() if k!='kafka'})
    s.api.update_function_configuration(FunctionName=s.name,Environment={'Variables':s.env})
    with pytest.raises(ClientError):s.api.update_event_source_mapping(UUID=item['UUID'],Enabled=True)
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=s.restart(discovery=False)
    with sqlite3.connect(s.database) as db:assert db.execute('SELECT max(checkpoint) FROM lambda_kafka_partitions').fetchone()[0]==0
    publish(s.root,services.endpoints)
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=s.restart()
    s.api.update_event_source_mapping(UUID=item['UUID'],Enabled=True)
    # Failed invocations are at least once; discard their audit copies until the checkpoint commits.
    settled(s.database,item['UUID'],{0:1,1:0})
    assert values(receive(s.sqs,s.audit))==[b'retry me']


def test_remote_failure_destination_outage_restart_without_reinvocation(source,services):
    s=source
    s.api.update_function_configuration(FunctionName=s.name,Environment={'Variables':dict(s.env,MODE='fail')})
    dead=s.sqs.create_queue(QueueName='dead')['QueueUrl']
    target=s.sqs.get_queue_attributes(QueueUrl=dead,AttributeNames=['QueueArn'])['Attributes']['QueueArn']
    item=attach(s,BatchSize=1,MaximumRetryAttempts=0,
        ProvisionedPollerConfig={'MinimumPollers':1,'MaximumPollers':1},
        DestinationConfig={'OnFailure':{'Destination':target}})
    publish(s.root,{k:v for k,v in services.endpoints.items() if k!='sqs'})
    send(s,b'failed destination')
    assert values(receive(s.sqs,s.audit))==[b'failed destination']

    def pending():
        with sqlite3.connect(s.database) as db:
            row=db.execute('SELECT checkpoint,discard FROM lambda_kafka_partitions WHERE mapping=? AND partition=0',
                [item['UUID']]).fetchone()
        if row and row[1]:
            assert row[0]==0
            return json.loads(row[1])

    saved=until(pending)
    assert saved['remote'] is True
    assert not s.sqs.receive_message(QueueUrl=dead).get('Messages')
    consumer=Consumer(dict(s.config,**{'group.id':item['AmazonManagedKafkaEventSourceConfig']['ConsumerGroupId'],'enable.auto.commit':False}))
    try:
        assert consumer.committed([TopicPartition(s.topic,0)],timeout=10)[0].offset<=0
    finally:consumer.close()
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=s.restart()
    publish(s.root,services.endpoints)
    record=receive(s.sqs,dead)
    assert record==saved['record']
    assert record['requestContext']['condition']=='RetryAttemptsExhausted'
    assert record['requestContext']['approximateInvokeCount']==1
    info=record['KafkaBatchInfo']
    assert info['eventSourceArn']==s.arn and info['batchSize']==1
    assert info['recordsInfo'][s.topic+'-0']['firstRecordOffset']=='0'
    assert info['recordsInfo'][s.topic+'-0']['lastRecordOffset']=='0'
    settled(s.database,item['UUID'],{0:1,1:0})
    with sqlite3.connect(s.database) as db:
        assert db.execute('SELECT discard FROM lambda_kafka_partitions WHERE mapping=? AND partition=0',
            [item['UUID']]).fetchone()==(None,)
    assert not s.sqs.receive_message(QueueUrl=s.audit,WaitTimeSeconds=2).get('Messages')


def test_remote_update_rechecks_revision_and_does_not_resurrect_deleted_mapping(source,services):
    s=source;item=attach(s,Enabled=False)
    for deletion in [False,True]:
        with cw_delay(s,services,'GetLambdaSource',service='kafka',before=True,first_only=True) as (entered,release,calls):
            with ThreadPoolExecutor() as pool:
                future=pool.submit(s.api.update_event_source_mapping,UUID=item['UUID'],BatchSize=3)
                assert entered.wait(5)
                if deletion:s.api.delete_event_source_mapping(UUID=item['UUID'])
                else:s.api.update_event_source_mapping(UUID=item['UUID'],BatchSize=2)
                release.set()
                with pytest.raises(ClientError):future.result(10)
        if not deletion:assert s.api.get_event_source_mapping(UUID=item['UUID'])['BatchSize']==2
    assert s.api.list_event_source_mappings()['EventSourceMappings']==[]


def test_scoped_source_validation_and_failed_mapping_write_leave_no_partial_state(source):
    s=source
    for arn in [s.arn.replace('arn:aws:','arn:aws-cn:'),s.arn.replace('us-east-1','eu-west-1'),s.arn.replace('000000000000','111111111111'),s.arn+'-missing']:
        with pytest.raises(ClientError):s.api.create_event_source_mapping(FunctionName=s.name,EventSourceArn=arn,Topics=[s.topic])
    with sqlite3.connect(s.database) as db:db.execute("CREATE TRIGGER fail_source BEFORE INSERT ON lambda_kafka_sources BEGIN SELECT RAISE(ABORT,'failed source'); END")
    with pytest.raises(ClientError):attach(s)
    assert s.api.list_event_source_mappings()['EventSourceMappings']==[]
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER fail_source')
    item=attach(s,Enabled=False)
    assert item['State']=='Disabled'


@pytest.mark.parametrize('source',['scram'],indirect=True)
def test_independent_scram_rotation_outage_and_remote_binding_upgrade(source,services):
    from test_msk_scram import authenticated, wait_access
    s=source;item=attach(s);send(s,b'initial SCRAM')
    event=receive(s.sqs,s.audit)
    assert values(event)==[b'initial SCRAM'] and event['bootstrapServers']==s.bootstrap
    settled(s.database,item['UUID'],{0:1,1:0})
    password='rotated local Lambda Kafka password'
    s.secrets.put_secret_value(SecretId=s.secret,SecretString=json.dumps({'username':'developer','password':password}))
    s.config=authenticated(s.endpoints,s.kd,password=password);wait_access(s.config)
    send(s,b'rotated SCRAM');assert values(receive(s.sqs,s.audit))==[b'rotated SCRAM']
    settled(s.database,item['UUID'],{0:2,1:0})
    s.secret_process.kill();s.secret_process.wait(timeout=15)
    # Let the current poll finish; fresh polls cannot read an unavailable credential service.
    until(lambda:'secretsmanager' in s.api.get_event_source_mapping(UUID=item['UUID'])['LastProcessingResult'].lower())
    send(s,b'after secret outage')
    assert not s.sqs.receive_message(QueueUrl=s.audit,WaitTimeSeconds=1).get('Messages')
    s.secret_process,_,_=services('secretsmanager')
    assert values(receive(s.sqs,s.audit))==[b'after secret outage'];settled(s.database,item['UUID'],{0:3,1:0})
    full=os.environ.get('AWS_MOCK_LAMBDA_MSK_FULL_BINARY')
    assert full,'Set AWS_MOCK_LAMBDA_MSK_FULL_BINARY for the upgrade check'
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=s.restart(full)
    s.api.update_event_source_mapping(UUID=item['UUID'],BatchSize=2)
    send(s,b'after module upgrade');assert values(receive(s.sqs,s.audit))==[b'after module upgrade']
    settled(s.database,item['UUID'],{0:4,1:0})
    with sqlite3.connect(s.database) as db:
        assert db.execute('SELECT remote_source,remote_secret FROM lambda_kafka_sources').fetchone()==(1,1)
        assert db.execute('SELECT count(*) FROM msk_clusters').fetchone()[0]==0
        assert db.execute('SELECT count(*) FROM secrets').fetchone()[0]==0
    for path in [s.database,s.database.with_name(s.database.name+'-wal'),s.database.with_name('server.log')]:
        if path.exists():assert password.encode() not in path.read_bytes()


@pytest.mark.parametrize('source',['iam','serverless'],indirect=True)
def test_independent_iam_and_serverless_sources(source):
    s=source;item=attach(s,ProvisionedPollerConfig={'PollerGroupName':'independent'})
    send(s,b'IAM source')
    event=receive(s.sqs,s.audit)
    assert values(event)==[b'IAM source'] and event['bootstrapServers']==s.bootstrap
    settled(s.database,item['UUID'],{0:1,1:0})


def test_remote_transactions_partition_expansion_and_topic_replacement(source):
    s=source
    producer=Producer(dict(s.config, **{'transactional.id':'independent-lambda'}))
    producer.init_transactions(20)
    producer.begin_transaction();producer.produce(s.topic,partition=0,value=b'aborted')
    producer.flush(10);producer.abort_transaction(20)
    producer.begin_transaction();producer.produce(s.topic,partition=0,value=b'committed')
    producer.commit_transaction(20)
    producer.begin_transaction();producer.produce(s.topic,partition=0,value=b'open transaction')
    producer.flush(10)
    item=attach(s)
    assert values(receive(s.sqs,s.audit))==[b'committed']
    settled(s.database,item['UUID'],{0:4,1:0})
    assert not s.sqs.receive_message(QueueUrl=s.audit,WaitTimeSeconds=1).get('Messages')
    producer.commit_transaction(20)
    assert values(receive(s.sqs,s.audit))==[b'open transaction']
    settled(s.database,item['UUID'],{0:6,1:0})
    admin=AdminClient(dict(s.config, **{'socket.timeout.ms':20000}))
    admin.create_partitions([NewPartitions(s.topic,3)],request_timeout=20,operation_timeout=15)[s.topic].result(25)
    send(s,b'new partition',partition=2)
    assert values(receive(s.sqs,s.audit))==[b'new partition']
    settled(s.database,item['UUID'],{0:6,1:0,2:1})
    s.api.update_event_source_mapping(UUID=item['UUID'],Enabled=False)
    # Broker control records can advance offsets during a partition change.
    with sqlite3.connect(s.database) as db:
        saved=dict(db.execute('SELECT partition,checkpoint FROM lambda_kafka_partitions'))
    admin.delete_topics([s.topic],request_timeout=20,operation_timeout=15)[s.topic].result(25)
    until(lambda:s.topic not in admin.list_topics(timeout=10).topics)
    admin.create_topics([NewTopic(s.topic,num_partitions=2,replication_factor=2)],request_timeout=20,operation_timeout=15)[s.topic].result(25)
    send(s,b'replacement must not be consumed')
    s.api.update_event_source_mapping(UUID=item['UUID'],Enabled=True)
    wait_result(s.api,item['UUID'],'topic was replaced')
    assert not s.sqs.receive_message(QueueUrl=s.audit,WaitTimeSeconds=1).get('Messages')
    with sqlite3.connect(s.database) as db:
        assert dict(db.execute('SELECT partition,checkpoint FROM lambda_kafka_partitions'))==saved


def test_kafka_metrics_lag_and_poll_recovery(source, services):
    from test_lambda_sqs_metrics import points
    s = source
    cw = client(services('cloudwatch')[1], 'cloudwatch')
    s.api.update_function_configuration(FunctionName=s.name, Environment={'Variables': dict(s.env, MODE='fail')})
    producer = Producer(s.config)
    for partition in [0, 0, 1, 1, 1]:
        producer.produce(s.topic, partition=partition, value=b'pending')
    assert producer.flush(15) == 0
    item = attach(s, MetricsConfig={'Metrics': ['KafkaMetrics', 'ErrorCount']})
    uuid = item['UUID']

    def maximum(metric):
        samples = points(cw, uuid, metric)
        return max((p['Maximum'] for p in samples), default=0)

    until(lambda: maximum('SumOffsetLag') == 5)
    assert maximum('MaxOffsetLag') == 3
    until(lambda: maximum('InvokeErrorCount') == 1)
    assert not points(cw, uuid, 'InvokedEventCount')
    # The broker can also report a transient coordinator error during startup.
    def poll_errors():
        return sum(p['Sum'] for p in points(cw, uuid, 'PollingErrorCount'))

    before = poll_errors()
    publish(s.root, {k: v for k, v in services.endpoints.items() if k != 'kafka'})
    try:
        until(lambda: poll_errors() > before)
        s.api.update_function_configuration(FunctionName=s.name, Environment={'Variables': s.env})
    finally:
        publish(s.root, services.endpoints)
    settled(s.database, uuid, {0: 2, 1: 3})
    until(lambda: any(p['Minimum'] == 0 for p in points(cw, uuid, 'SumOffsetLag')))
    assert not points(cw, uuid, 'CommittedEventCount')


def test_kafka_commit_error_retries_offset_without_reinvoking(source, services):
    from test_lambda_runtime import deployment
    from test_lambda_sqs_metrics import points
    s = source
    cw = client(services('cloudwatch')[1], 'cloudwatch')
    entered, release = s.root / 'entered', s.root / 'release'
    code = deployment(f'''import time
from pathlib import Path
def handler(event, context):
 Path({str(entered)!r}).touch()
 while not Path({str(release)!r}).exists():
  time.sleep(.02)
 return {{}}
''')
    s.api.update_function_code(FunctionName=s.name, ZipFile=code)
    s.api.update_function_configuration(FunctionName=s.name, Timeout=45)
    send(s, b'commit after restart')
    item = attach(s, MetricsConfig={'Metrics': ['EventCount', 'ErrorCount']})
    uuid = item['UUID']

    def total(key):
        return sum(p['Sum'] for p in points(cw, uuid, key))

    until(entered.exists)
    s.kp.terminate()
    s.kp.wait(timeout=15)
    release.touch()
    until(lambda: total('CommitErrorCount') >= 1)
    assert total('CommittedEventCount') == 0
    s.kp, _, _ = start(services)
    active(s.kafka, s.arn)
    settled(s.database, uuid, {0: 1, 1: 0})
    until(lambda: total('CommittedEventCount') == 1)
    assert total('InvokedEventCount') == 1
    assert total('FailedInvokeEventCount') == 0


def test_independent_kafka_dead_topic_across_source_partitions(source):
    s = source
    s.api.update_function_configuration(
        FunctionName=s.name, Environment={'Variables': dict(s.env, MODE='fail')})
    dead = s.topic + '-failed'
    admin = AdminClient(s.config)
    admin.create_topics([NewTopic(dead, num_partitions=2, replication_factor=2)])[dead].result(20)
    item = attach(s, BatchSize=1, MaximumRetryAttempts=0,
                  ProvisionedPollerConfig={'MinimumPollers': 1, 'MaximumPollers': 2},
                  DestinationConfig={'OnFailure': {'Destination': 'kafka://' + dead}})
    send(s, b'first', partition=0)
    send(s, b'second', partition=1)
    settled(s.database, item['UUID'], {0: 1, 1: 1})
    consumer = Consumer(dict(s.config, **{'group.id': 'dead-reader', 'enable.auto.commit': False}))
    try:
        consumer.assign([TopicPartition(dead, partition, 0) for partition in range(2)])
        messages = consumer.consume(2, timeout=15)
        assert len(messages) == 2 and all(not m.error() for m in messages)
        assert {m.partition() for m in messages} == {0, 1}
        assert sorted(values(json.loads(m.value())['payload'])[0] for m in messages) == [
            b'first', b'second']
        assert consumer.poll(1) is None
    finally:
        consumer.close()
