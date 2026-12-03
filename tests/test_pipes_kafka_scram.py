"""Managed Pipes authenticate against actual SCRAM brokers using independent secrets."""
import base64
import json
import os
import sqlite3
import subprocess

import pytest
import requests
from botocore.exceptions import ClientError

from test_discovered_logs import services
from test_pipes import client, queue, create, until, ROLE
from test_pipes_kafka import kafka, attach, send, committed
from test_pipes_streams import bodies, shards
from test_msk_discovered_logs import start as start_msk
from test_msk_scram import authenticated, create_secret, wait_access
from test_msk_tls import active
from test_service_discovery import publish


def credentials(secret):
    return {'Credentials': {'SaslScram512Auth': secret}}


def values(s, url, count=1):
    return [base64.b64decode(json.loads(body)['value']) for body in bodies(s,url,count)]


def empty(s, url):
    assert not s.sqs.receive_message(QueueUrl=url,WaitTimeSeconds=1).get('Messages')


def private(s, *passwords):
    for database in [s.database,s.kd]:
        for path in [database,database.with_name(database.name+'-wal'),database.with_name('server.log')]:
            if path.exists():
                for password in passwords:assert password.encode() not in path.read_bytes(),path


def test_scram_api_scope_shape_and_secret_is_not_a_source_or_target(services):
    _,endpoint,_=services('pipes');api=client(endpoint,validation=False)
    source='arn:aws:kafka:us-east-1:000000000000:cluster/source/identity'
    target='arn:aws:sqs:us-east-1:000000000000:target'
    secret='arn:aws:secretsmanager:us-east-1:000000000000:secret:credentials'
    for value in [{},None,{'SaslScram256Auth':secret},{'SaslScram512Auth':target},
                  {'SaslScram512Auth':secret.replace('us-east-1','eu-west-1')},
                  {'SaslScram512Auth':secret.replace('000000000000','111111111111')},
                  {'SaslScram512Auth':secret.replace('arn:aws:','arn:aws-cn:')},
                  {'SaslScram512Auth':secret.rsplit(':',1)[0]+':'},
                  {'SaslScram512Auth':secret,'Other':'value'}]:
        response=requests.post(endpoint+'/v1/pipes/pipe',headers={'Authorization':'AWS4-HMAC-SHA256 Credential=test/19700101/us-east-1/pipes/aws4_request, SignedHeaders=host, Signature=local'},
            json={'Source':source,'Target':target,'RoleArn':ROLE,'DesiredState':'STOPPED','SourceParameters':{'ManagedStreamingKafkaParameters':{'TopicName':'events','Credentials':value}}},timeout=5)
        assert response.status_code==400 and response.headers['x-amzn-errortype']=='ValidationException',response.text
    for a,b in [(secret,target),(source,secret)]:
        with pytest.raises(ClientError,match='ValidationException'):
            create(api,a,b,DesiredState='STOPPED',SourceParameters={'ManagedStreamingKafkaParameters':{'TopicName':'events'}})
    create(api,source,target,DesiredState='STOPPED',SourceParameters={'ManagedStreamingKafkaParameters':{'TopicName':'events',**credentials(secret)}})
    assert api.describe_pipe(Name='pipe')['SourceParameters']['ManagedStreamingKafkaParameters']['Credentials']==credentials(secret)['Credentials']


@pytest.mark.parametrize('kafka',['scram'],indirect=True)
def test_native_rotation_dependency_outages_and_independent_restarts(kafka,services):
    s=kafka;url,target=queue(s.sqs,'target');attach(s,target,**credentials(s.secret))
    send(s,b'initial');assert values(s,url)==[b'initial'];until(lambda:committed(s)=={0:1,1:0})
    password='rotated Pipes SCRAM password'
    s.secrets.put_secret_value(SecretId=s.secret,SecretString=json.dumps({'username':'developer','password':password}))
    s.config=authenticated(s.endpoints,s.kd,password=password);wait_access(s.config)
    send(s,b'rotated');assert values(s,url)==[b'rotated'];until(lambda:committed(s)=={0:2,1:0})
    for dependency in ['secretsmanager','kms']:
        publish(s.root,{k:v for k,v in services.endpoints.items() if k!=dependency})
        until(lambda:s.api.describe_pipe(Name='pipe').get('StateReason'))
        send(s,dependency.encode());empty(s,url)
        s.process.kill();s.process.wait(timeout=10);s.process=services('pipes',discovery=False)[0]
        empty(s,url)
        s.process.kill();s.process.wait(timeout=10);s.process=services('pipes')[0]
        assert values(s,url)==[dependency.encode()]
    s.secret_process.kill();s.secret_process.wait(timeout=10)
    until(lambda:s.api.describe_pipe(Name='pipe').get('StateReason'))
    send(s,b'secret process outage');empty(s,url)
    s.secret_process,_,_=services('secretsmanager');assert values(s,url)==[b'secret process outage']
    s.kp.kill();s.kp.wait(timeout=10);s.kp,_,_=start_msk(services);active(s.kafka,s.arn)
    send(s,b'broker restart');assert values(s,url)==[b'broker restart']
    until(lambda:committed(s)=={0:6,1:0});empty(s,url)
    private(s,'local-scram-password',password)
    with sqlite3.connect(s.database) as db:
        assert json.loads(db.execute('SELECT bindings FROM pipes').fetchone()[0])['Credentials']=='remote'
        assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('secrets','kms_keys','msk_clusters')").fetchall()


@pytest.mark.parametrize('kafka',['scram-mixed'],indirect=True)
def test_invalid_credentials_never_fall_back_to_anonymous_listener(kafka):
    s=kafka;url,target=queue(s.sqs,'target');send(s,b'requires authentication')
    password='wrong unassociated Pipes password'
    wrong=create_secret(s.secrets.meta.endpoint_url,password=password,kms_endpoint=None,encrypted=False)
    attach(s,target,**credentials(wrong))
    until(lambda:'authentication failed' in s.api.describe_pipe(Name='pipe').get('StateReason',''))
    empty(s,url)
    with sqlite3.connect(s.kd) as db:assert not db.execute('SELECT 1 FROM msk_pipe_sources').fetchone()
    for value in ['not JSON',json.dumps({'username':'developer'}),json.dumps({'username':[],'password':password})]:
        s.secrets.put_secret_value(SecretId=wrong,SecretString=value)
        until(lambda:'nonempty username and password' in s.api.describe_pipe(Name='pipe').get('StateReason',''))
        empty(s,url)
    s.api.update_pipe(Name='pipe',RoleArn=ROLE,SourceParameters={'ManagedStreamingKafkaParameters':credentials(s.secret)})
    assert values(s,url)==[b'requires authentication'];until(lambda:committed(s)=={0:1,1:0})
    private(s,password,'local-scram-password')


@pytest.mark.parametrize('kafka',['scram'],indirect=True)
@pytest.mark.parametrize('finish',['deliver','delete'])
def test_new_secret_resumes_pending_batch_with_original_target(kafka,services,finish):
    s=kafka;url,target=queue(s.sqs,'target',SqsManagedSseEnabled='false');other,new_target=queue(s.sqs,'new')
    with sqlite3.connect(s.root/'sqs/state.sqlite') as db:
        db.execute("CREATE TRIGGER unavailable BEFORE INSERT ON messages BEGIN SELECT RAISE(ABORT,'target refused'); END")
    send(s,b'pending');attach(s,target,**credentials(s.secret))
    until(lambda:any(v.get('pending',{}).get('end') is not None for v in shards(s) if v.get('pending')))
    until(lambda:any(v['pending'].get('attempts',0)>0 for v in shards(s) if v.get('pending')))
    s.api.stop_pipe(Name='pipe')
    replacement=create_secret(s.secrets.meta.endpoint_url,username='replacement',password='replacement password',kms_endpoint=services.endpoints['kms'])
    assert s.kafka.batch_associate_scram_secret(ClusterArn=s.arn,SecretArnList=[replacement])['UnprocessedScramSecrets']==[]
    s.config=authenticated(s.endpoints,s.kd,username='replacement',password='replacement password');wait_access(s.config)
    s.secrets.delete_secret(SecretId=s.secret,RecoveryWindowInDays=7)
    s.api.update_pipe(Name='pipe',RoleArn=ROLE,Target=new_target,SourceParameters={'ManagedStreamingKafkaParameters':credentials(replacement)})
    if finish=='delete':
        s.api.delete_pipe(Name='pipe')
        s.process.kill();s.process.wait(timeout=10);s.process=services('pipes')[0]
        def released():
            with sqlite3.connect(s.kd) as db:return not db.execute('SELECT 1 FROM msk_pipe_sources WHERE document IS NOT NULL').fetchone()
        until(released)
        assert committed(s)=={0:0,1:0};empty(s,url);empty(s,other)
        return
    s.process.kill();s.process.wait(timeout=10);s.process=services('pipes')[0]
    with sqlite3.connect(s.root/'sqs/state.sqlite') as db:db.execute('DROP TRIGGER unavailable')
    s.api.start_pipe(Name='pipe');assert values(s,url)==[b'pending'];empty(s,other)
    send(s,b'new configuration');assert values(s,other)==[b'new configuration']
    until(lambda:committed(s)=={0:2,1:0});private(s,'replacement password','local-scram-password')


@pytest.mark.parametrize('kafka',['scram'],indirect=True)
def test_deleted_pipe_preserves_acknowledgements_until_secret_recovers(kafka,services):
    s=kafka;url,target=queue(s.sqs,'target');attach(s,target,**credentials(s.secret))
    send(s,b'last');assert values(s,url)==[b'last'];until(lambda:committed(s)=={0:1,1:0})
    s.api.stop_pipe(Name='pipe');s.secrets.delete_secret(SecretId=s.secret,RecoveryWindowInDays=7)
    s.api.delete_pipe(Name='pipe')
    s.process.kill();s.process.wait(timeout=10);s.process=services('pipes')[0]
    empty(s,url)
    with sqlite3.connect(s.database) as db:assert db.execute('SELECT 1 FROM pipe_batches').fetchone()
    with sqlite3.connect(s.kd) as db:assert db.execute('SELECT 1 FROM msk_pipe_sources WHERE document IS NOT NULL').fetchone()
    s.secrets.restore_secret(SecretId=s.secret)
    def released():
        with sqlite3.connect(s.database) as db:return not db.execute('SELECT 1 FROM pipe_batches').fetchone()
    until(released)
    with sqlite3.connect(s.kd) as db:assert db.execute('SELECT document FROM msk_pipe_sources').fetchall()==[(None,)]
    empty(s,url)


@pytest.mark.parametrize('kafka',['scram'],indirect=True)
def test_secret_binding_survives_module_addition_and_removal(kafka,services):
    s=kafka;url,target=queue(s.sqs,'target');attach(s,target,**credentials(s.secret))
    send(s,b'initial');assert values(s,url)==[b'initial'];until(lambda:committed(s)=={0:1,1:0})
    full=os.environ.get('AWS_MOCK_PIPES_SECRETS_BINARY')
    assert full,'Set AWS_MOCK_PIPES_SECRETS_BINARY for ownership upgrade checks'
    endpoint=s.api.meta.endpoint_url
    def upgrade():
        s.process.kill();s.process.wait(timeout=10)
        with s.database.with_name('server.log').open('a') as log:
            process=subprocess.Popen([full,'--bind',endpoint.removeprefix('http://'),'--data',str(s.database),
                '--service-endpoints',str(s.root/'endpoints.json')],stdout=log,stderr=log)
        def ready():
            assert process.poll() is None
            try:return requests.get(endpoint+'/health',timeout=1).status_code==200
            except requests.ConnectionError:return False
        until(ready)
        return process
    upgraded=upgrade()
    try:
        s.api.update_pipe(Name='pipe',RoleArn=ROLE,SourceParameters={'ManagedStreamingKafkaParameters':credentials(s.secret)})
        send(s,b'remote owner');assert values(s,url)==[b'remote owner']
        with sqlite3.connect(s.database) as db:
            assert json.loads(db.execute('SELECT bindings FROM pipes').fetchone()[0])['Credentials']=='remote'
            assert db.execute('SELECT count(*) FROM secrets').fetchone()[0]==0
        local=client(endpoint,'secretsmanager').create_secret(Name='local-credentials',SecretString=json.dumps({'username':'developer','password':'local-scram-password'}))['ARN']
        local_url,local_target=queue(s.sqs,'local')
        create(s.api,s.arn,local_target,name='local',SourceParameters={'ManagedStreamingKafkaParameters':{
            'TopicName':s.topic,'ConsumerGroupID':'local-group','StartingPosition':'TRIM_HORIZON',**credentials(local)}})
        assert values(s,local_url,2)==[b'initial',b'remote owner']
        upgraded.kill();upgraded.wait(timeout=10);s.process=services('pipes')[0]
        until(lambda:'Locally bound secretsmanager module is disabled' in s.api.describe_pipe(Name='local').get('StateReason',''))
        send(s,b'after removal');assert values(s,url)==[b'after removal'];empty(s,local_url)
        upgraded=upgrade();assert values(s,local_url)==[b'after removal']
        with sqlite3.connect(s.database) as db:
            assert {name:json.loads(binding)['Credentials'] for name,binding in db.execute('SELECT name,bindings FROM pipes')}=={'pipe':'remote','local':'local'}
    finally:
        if upgraded.poll() is None:upgraded.terminate();upgraded.wait(timeout=15)


@pytest.mark.parametrize('kafka',['scram'],indirect=True)
def test_cleanup_after_secret_and_cluster_are_deleted(kafka,services):
    s=kafka;url,target=queue(s.sqs,'target');attach(s,target,**credentials(s.secret))
    send(s,b'last');assert values(s,url)==[b'last'];until(lambda:committed(s)=={0:1,1:0})
    s.api.stop_pipe(Name='pipe');s.secrets.delete_secret(SecretId=s.secret,ForceDeleteWithoutRecovery=True)
    s.api.delete_pipe(Name='pipe');s.kafka.delete_cluster(ClusterArn=s.arn)
    until(lambda:not s.kafka.list_clusters_v2()['ClusterInfoList'])
    s.process.kill();s.process.wait(timeout=10);s.process=services('pipes')[0]
    def cleaned():
        with sqlite3.connect(s.database) as db:return not db.execute('SELECT 1 FROM pipe_batches').fetchone()
    until(cleaned)
    with sqlite3.connect(s.kd) as db:assert db.execute('SELECT document FROM msk_pipe_sources').fetchall()==[(None,)]


def test_scram_credentials_require_a_scram_listener(kafka,services):
    s=kafka;url,target=queue(s.sqs,'target')
    _,endpoint,_=services('secretsmanager')
    secret=create_secret(endpoint,encrypted=False)
    attach(s,target,**credentials(secret));send(s,b'cannot bypass SCRAM')
    until(lambda:'no listener for the pipe authentication' in s.api.describe_pipe(Name='pipe').get('StateReason',''))
    empty(s,url)
    s.api.update_pipe(Name='pipe',RoleArn=ROLE,SourceParameters={'ManagedStreamingKafkaParameters':{'BatchSize':1}})
    assert values(s,url)==[b'cannot bypass SCRAM']


@pytest.mark.parametrize('kafka',['scram'],indirect=True)
def test_configuration_update_during_fresh_source_read_applies_to_new_records(kafka,services):
    from test_autoscaling_discovered_tracking import cw_delay
    s=kafka;old,old_target=queue(s.sqs,'old');new,new_target=queue(s.sqs,'new')
    with cw_delay(s,services,'ReadPipeSource',service='kafka',before=True,first_only=True) as (entered,release,_):
        attach(s,old_target,**credentials(s.secret))
        assert entered.wait(10)
        s.api.update_pipe(Name='pipe',RoleArn=ROLE,Target=new_target)
        send(s,b'published after update')
        release.set()
        assert values(s,new)==[b'published after update'];empty(s,old)
        until(lambda:committed(s)=={0:1,1:0})
