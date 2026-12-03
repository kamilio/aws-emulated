"""Real native Kafka records reach Pipes across independent source databases."""
import base64
import json
import sqlite3
from types import SimpleNamespace

import pytest
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic, NewPartitions

from test_discovered_logs import services
from test_pipes import client, queue, create, receive, until, ROLE
from test_pipes_streams import shards, bodies
from test_msk_discovered_logs import start as start_msk
from test_msk_logging import create as create_msk
from test_msk_tls import active, settings


@pytest.fixture
def kafka(services, tmp_path, request):
    kp, endpoint, kd = start_msk(services)
    mode=getattr(request,'param','tls')
    if mode.startswith('scram'):
        from test_msk_scram import create as create_scram
        services('kms');sprocess,se,_=services('secretsmanager')
        api,arn=create_scram(endpoint,anonymous=mode=='scram-mixed',ec2_endpoint=services.endpoints['ec2'])
    elif mode=='iam':
        from test_msk_iam import create as create_iam
        api,arn=create_iam(endpoint,ec2_endpoint=services.endpoints['ec2'])
    elif mode=='serverless':
        from test_msk_serverless import network,create as create_serverless
        _,_,subnets,group=network(services.endpoints['ec2'])
        api=client(endpoint,'kafka');arn=create_serverless(api,[{'SubnetIds':subnets,'SecurityGroupIds':[group]}])
    else: api, arn = create_msk(endpoint, ec2_endpoint=services.endpoints['ec2'])
    s = SimpleNamespace(kp=kp, kafka=api, arn=arn, kd=kd, root=tmp_path, topic='events')
    try:
        if mode=='serverless':
            from test_msk_serverless import active as serverless_active
            _,endpoints=serverless_active(api,arn)
        else:endpoints,_=active(api,arn)
        s.endpoints=endpoints
        if mode.startswith('scram'):
            from test_msk_scram import create_secret, authenticated, wait_access
            s.secret=create_secret(se,kms_endpoint=services.endpoints['kms'])
            s.secrets=client(se,'secretsmanager');s.secret_process=sprocess
            assert api.batch_associate_scram_secret(ClusterArn=arn,SecretArnList=[s.secret])['UnprocessedScramSecrets']==[]
            s.config=authenticated(endpoints,kd);wait_access(s.config)
        elif mode in ['iam','serverless']:
            from test_msk_iam import oauth_config
            s.config=oauth_config(endpoints,kd)
        else:s.config = settings(endpoints['BootstrapBrokerStringTls'], kd.with_suffix('.msk')/'ca.crt')
        s.admin = AdminClient(dict(s.config, **{"socket.timeout.ms": 20000}))
        s.admin.create_topics([NewTopic(s.topic, num_partitions=2, replication_factor=2)], request_timeout=20, operation_timeout=15)[s.topic].result(25)
        s.process, endpoint, s.database = services('pipes'); s.api = client(endpoint)
        _, endpoint, _ = services('sqs'); s.sqs = client(endpoint, 'sqs')
        yield s
    finally:
        if s.kp.poll() is not None: s.kp, _, _ = start_msk(services); active(api, arn)
        if api.list_clusters_v2()['ClusterInfoList']: api.delete_cluster(ClusterArn=arn)
        until(lambda: not api.list_clusters_v2()['ClusterInfoList'], timeout=30)


def attach(s, target, **options):
    return create(s.api, s.arn, target, SourceParameters={'ManagedStreamingKafkaParameters': {
        'TopicName': s.topic, 'StartingPosition': 'TRIM_HORIZON', 'ConsumerGroupID': 'pipe-group', **options}})


def send(s, value, partition=0, compression='none', **options):
    producer = Producer(dict(s.config, **{'compression.type': compression}))
    until(lambda: partition in producer.list_topics(s.topic,timeout=10).topics[s.topic].partitions,timeout=20)
    errors=[]
    producer.produce(s.topic, partition=partition, value=value, on_delivery=lambda error, _: errors.append(error) if error else None, **options)
    assert producer.flush(15) == 0
    assert not errors, errors


def committed(s):
    consumer = Consumer(dict(s.config, **{'group.id': 'pipe-group', 'enable.auto.commit': False}))
    try: return {p.partition: p.offset for p in consumer.committed([TopicPartition(s.topic,p) for p in [0,1]], timeout=10)}
    finally: consumer.close()


def test_native_codecs_headers_offsets_and_independent_restarts(kafka, services):
    s = kafka
    url, target = queue(s.sqs, 'target')
    for index, codec in enumerate(['none','gzip','snappy','lz4','zstd']):
        send(s, (codec+'-private').encode() if codec!='zstd' else None, index%2, codec, key=b'\x00\xff', headers=[('duplicate',b'one'),('duplicate',b'two'),('null',None)])
    attach(s, target)
    records = [json.loads(body) for body in bodies(s, url, 5)]
    assert {base64.b64decode(r['value']) if r['value'] else None for r in records} == {b'none-private',b'gzip-private',b'snappy-private',b'lz4-private',None}
    for record in records:
        assert record['eventSource']=='aws:kafka' and record['eventSourceArn']==s.arn
        assert base64.b64decode(record['key'])==b'\x00\xff'
        assert record['headers']==[{'duplicate':list(b'one')},{'duplicate':list(b'two')},{'null':None}]
    until(lambda: committed(s)=={0:3,1:2})
    s.process.kill();s.process.wait(timeout=10);s.process=services('pipes')[0]
    s.kp.kill();s.kp.wait(timeout=10);s.kp,_,_=start_msk(services);active(s.kafka,s.arn)
    send(s,b'after-restart')
    assert base64.b64decode(json.loads(bodies(s,url,1)[0])['value'])==b'after-restart'
    until(lambda: committed(s)=={0:4,1:2})
    assert not s.sqs.receive_message(QueueUrl=url,WaitTimeSeconds=1).get('Messages')
    assert b'none-private' not in s.database.read_bytes()
    with sqlite3.connect(s.database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='msk_clusters'").fetchone()


def test_filters_templates_partition_growth_and_committed_group_resume(kafka):
    s=kafka;url,target=queue(s.sqs,'target')
    for value in [b'{"kind":"drop","value":"drop"}',b'not-json',b'{"kind":"keep","value":"kept"}']:send(s,value)
    create(s.api,s.arn,target,SourceParameters={'ManagedStreamingKafkaParameters':{'TopicName':s.topic,'StartingPosition':'TRIM_HORIZON','ConsumerGroupID':'pipe-group'},
        'FilterCriteria':{'Filters':[{'Pattern':'{"value":{"kind":["keep"]}}'}]}},TargetParameters={'InputTemplate':'<$.value.value>'})
    assert bodies(s,url,1)==['kept']
    until(lambda:committed(s)=={0:3,1:0})
    s.admin.create_partitions([NewPartitions(s.topic,3)],request_timeout=20)[s.topic].result(25)
    send(s,b'{"kind":"keep","value":"new-partition"}',partition=2)
    assert bodies(s,url,1)==['new-partition']
    s.api.delete_pipe(Name='pipe')
    def released():
        with sqlite3.connect(s.kd) as db: return db.execute('SELECT count(*) FROM msk_pipe_sources WHERE document IS NOT NULL').fetchone()[0]==0
    until(released)
    attach(s,target)
    send(s,b'new-reader',partition=1)
    assert [base64.b64decode(json.loads(b)['value']) for b in bodies(s,url,1)]==[b'new-reader']
    assert not s.sqs.receive_message(QueueUrl=url,WaitTimeSeconds=1).get('Messages')


def test_latest_broker_snapshot_survives_failed_source_write(kafka,services):
    s=kafka;url,target=queue(s.sqs,'target');send(s,b'before')
    with sqlite3.connect(s.kd) as db:db.execute("CREATE TRIGGER refuse_pin BEFORE UPDATE ON msk_pipe_sources WHEN json_array_length(NEW.document,'$.Shards')>0 BEGIN SELECT RAISE(ABORT,'source snapshot refused'); END")
    attach(s,target,StartingPosition='LATEST')
    until(lambda:committed(s).get(0)==1)
    send(s,b'after-snapshot')
    s.api.stop_pipe(Name='pipe')
    s.process.kill();s.process.wait(timeout=10);s.process=services('pipes')[0]
    with sqlite3.connect(s.kd) as db:db.execute('DROP TRIGGER refuse_pin')
    s.api.start_pipe(Name='pipe')
    assert [base64.b64decode(json.loads(b)['value']) for b in bodies(s,url,1)]==[b'after-snapshot']
    until(lambda:committed(s)=={0:2,1:0})


@pytest.mark.parametrize('kafka',['iam','serverless'],indirect=True)
def test_native_iam_and_serverless_sources(kafka):
    s=kafka;url,target=queue(s.sqs,'target')
    attach(s,target)
    send(s,b'IAM-native-pipes')
    assert base64.b64decode(json.loads(bodies(s,url,1)[0])['value'])==b'IAM-native-pipes'
    until(lambda:committed(s)=={0:1,1:0})


def test_successful_prefix_and_pending_target_survive_failure_and_update(kafka,services):
    s=kafka;url,target=queue(s.sqs,'target',SqsManagedSseEnabled='false');new_url,new_target=queue(s.sqs,'updated')
    with sqlite3.connect(s.root/'sqs/state.sqlite') as db:
        db.execute("CREATE TRIGGER fail_record BEFORE INSERT ON messages WHEN NEW.body='retry' BEGIN SELECT RAISE(ABORT,'target refused'); END")
    for value in ['first','retry','last']:send(s,json.dumps({'value':value}).encode())
    create(s.api,s.arn,target,SourceParameters={'ManagedStreamingKafkaParameters':{'TopicName':s.topic,'StartingPosition':'TRIM_HORIZON','ConsumerGroupID':'pipe-group'}},TargetParameters={'InputTemplate':'<$.value.value>'})
    assert bodies(s,url,1)==['first']
    until(lambda:s.api.describe_pipe(Name='pipe').get('StateReason'))
    s.api.stop_pipe(Name='pipe')
    s.api.update_pipe(Name='pipe',RoleArn=ROLE,Target=new_target)
    s.process.kill();s.process.wait(timeout=10);s.process=services('pipes')[0]
    with sqlite3.connect(s.root/'sqs/state.sqlite') as db:db.execute('DROP TRIGGER fail_record')
    s.api.start_pipe(Name='pipe')
    assert bodies(s,url,2)==['retry','last']
    until(lambda:committed(s)=={0:3,1:0})
    assert not s.sqs.receive_message(QueueUrl=new_url).get('Messages')
    send(s,b'{"value":"new-target"}')
    assert bodies(s,new_url,1)==['new-target']


def test_topic_replacement_requires_new_pipe(kafka):
    s=kafka;url,target=queue(s.sqs,'target')
    attach(s,target);send(s,b'original');bodies(s,url,1)
    s.api.stop_pipe(Name='pipe')
    s.admin.delete_topics([s.topic],operation_timeout=15)[s.topic].result(20)
    s.admin.create_topics([NewTopic(s.topic,num_partitions=2,replication_factor=2)],operation_timeout=15)[s.topic].result(20)
    send(s,b'replacement');s.api.start_pipe(Name='pipe')
    until(lambda:'replaced' in s.api.describe_pipe(Name='pipe').get('StateReason',''))
    assert not s.sqs.receive_message(QueueUrl=url).get('Messages')
    s.api.delete_pipe(Name='pipe')
    # The old topic's offsets must never be committed into its replacement.
    def released():
        with sqlite3.connect(s.kd) as db:return db.execute('SELECT count(*) FROM msk_pipe_sources WHERE document IS NOT NULL').fetchone()[0]==0
    until(released)


def test_failed_broker_acknowledgement_does_not_reinvoke_target(kafka,services):
    import threading
    import requests
    from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
    from test_service_discovery import publish
    s=kafka;original=services.endpoints['kafka'];refuse=threading.Event();refuse.set()
    class Proxy(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            body=self.rfile.read(int(self.headers['Content-Length']))
            if self.headers.get('x-amz-target','').endswith('.CommitPipeSource') and refuse.is_set():
                status=503;data=b'{"__type":"ServiceUnavailableException","message":"broker acknowledgement unavailable"}'
            else:
                response=requests.post(original,data=body,headers={k:v for k,v in self.headers.items() if k.lower() not in ('host','content-length')},timeout=20)
                status=response.status_code;data=response.content
            self.send_response(status);self.send_header('Content-Length',str(len(data)));self.end_headers();self.wfile.write(data)
    server=ThreadingHTTPServer(('127.0.0.1',0),Proxy);thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    services.endpoints['kafka']=f'http://127.0.0.1:{server.server_port}';publish(s.root,services.endpoints)
    try:
        url,target=queue(s.sqs,'target');attach(s,target);send(s,b'once')
        assert base64.b64decode(json.loads(bodies(s,url,1)[0])['value'])==b'once'
        until(lambda:'acknowledgement unavailable' in s.api.describe_pipe(Name='pipe').get('StateReason',''))
        s.process.kill();s.process.wait(timeout=10);s.process=services('pipes')[0]
        assert not s.sqs.receive_message(QueueUrl=url,WaitTimeSeconds=1).get('Messages')
        refuse.clear();until(lambda:committed(s)=={0:1,1:0})
        assert not s.sqs.receive_message(QueueUrl=url,WaitTimeSeconds=1).get('Messages')
    finally:
        refuse.clear();services.endpoints['kafka']=original;publish(s.root,services.endpoints)
        server.shutdown();server.server_close();thread.join(timeout=5)


def test_deleting_pipe_after_topic_deletion_releases_reader(kafka):
    s=kafka;url,target=queue(s.sqs,'target');attach(s,target);send(s,b'last');bodies(s,url,1)
    s.api.stop_pipe(Name='pipe')
    s.admin.delete_topics([s.topic],operation_timeout=15)[s.topic].result(20)
    s.api.delete_pipe(Name='pipe')
    def released():
        with sqlite3.connect(s.kd) as db:return db.execute('SELECT count(*) FROM msk_pipe_sources WHERE document IS NOT NULL').fetchone()[0]==0
    until(released)


def test_read_committed_skips_aborted_records_and_advances_control_offsets(kafka):
    s=kafka;url,target=queue(s.sqs,'target')
    producer=Producer(dict(s.config,**{'transactional.id':'pipes-transactions','transaction.timeout.ms':30000}))
    producer.init_transactions(20)
    producer.begin_transaction();producer.produce(s.topic,partition=0,value=b'aborted');producer.produce(s.topic,partition=1,value=b'aborted-only-partition')
    assert producer.flush(15)==0;producer.abort_transaction(20)
    producer.begin_transaction();producer.produce(s.topic,partition=0,value=b'committed');producer.commit_transaction(20)
    send(s,b'after')
    probe=Consumer(dict(s.config,**{'group.id':'watermark-probe','enable.auto.commit':False}))
    try: expected={p:probe.get_watermark_offsets(TopicPartition(s.topic,p),timeout=10)[1] for p in [0,1]}
    finally:probe.close()
    assert expected[0]>2 and expected[1]>0
    attach(s,target)
    assert [base64.b64decode(json.loads(b)['value']) for b in bodies(s,url,2)]==[b'committed',b'after']
    until(lambda: committed(s)==expected)
    assert not s.sqs.receive_message(QueueUrl=url,WaitTimeSeconds=1).get('Messages')


def test_native_lambda_batch_and_enrichment(kafka,services):
    from test_lambda import deployment
    s=kafka;url,target=queue(s.sqs,'target');audit,_=queue(s.sqs,'audit')
    _,endpoint,_=services('lambda','--docker','/usr/bin/false');functions=client(endpoint,'lambda')
    code='''import boto3,json,os,base64
def handler(event,context):
 assert isinstance(event['Records'],list)
 boto3.client('sqs').send_message(QueueUrl=os.environ['AUDIT'],MessageBody=json.dumps([base64.b64decode(record['value']).decode() for record in event['Records']]))
 return {}
'''
    function=functions.create_function(FunctionName='target',Runtime='python3.12',Handler='app.handler',Role=ROLE,
        Code={'ZipFile':deployment(code)},Environment={'Variables':{'AUDIT':audit}})['FunctionArn']
    for text in ['one','two']:send(s,text.encode())
    attach(s,function,BatchSize=2)
    assert json.loads(bodies(s,audit,1)[0])==['one','two']
    s.api.delete_pipe(Name='pipe')
    code='''import base64
def handler(event,context):
 assert isinstance(event,list) and len(event)==2
 return [{'value':base64.b64decode(record['value']).decode()+'-enriched'} for record in event]
'''
    function=functions.create_function(FunctionName='enrich',Runtime='python3.12',Handler='app.handler',Role=ROLE,Code={'ZipFile':deployment(code)})['FunctionArn']
    create(s.api,s.arn,target,Enrichment=function,SourceParameters={'ManagedStreamingKafkaParameters':{'TopicName':s.topic,'StartingPosition':'TRIM_HORIZON','ConsumerGroupID':'enriched','BatchSize':2}},TargetParameters={'InputTemplate':'<$.value>'})
    assert bodies(s,url,2)==['one-enriched','two-enriched']
