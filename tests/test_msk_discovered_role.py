"""Native Kafka clusters retain IAM ownership across separate process lifetimes."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import sqlite3
import threading
import uuid

import pytest
import requests
from confluent_kafka import Consumer, TopicPartition

from test_discovered_logs import services, until
from test_elasticache_discovered_role import ipc
from test_iam_service_linked import delete
from test_msk_discovered_logs import arguments
from test_msk_discovered_network import owned
from test_msk_iam import oauth_config
from test_msk_serverless import active as serverless_active, traffic
from test_msk_tls import active, kafka_roundtrip, settings
from test_rds import client, error
from test_rds_discovered_credentials import intercepted
from test_rds_discovered_network import count
from test_service_discovery import publish

ROLE='AWSServiceRoleForKafka'


def network(ec2, region='us-east-1'):
    vpc=ec2.create_vpc(CidrBlock='10.93.0.0/16')['Vpc']['VpcId']
    subnets=[ec2.create_subnet(VpcId=vpc,CidrBlock=f'10.93.{i}.0/24',AvailabilityZone=region+zone)['Subnet']['SubnetId'] for i,zone in enumerate(['a','b'])]
    sg=ec2.create_security_group(VpcId=vpc,GroupName='kafka',Description='role owner')['GroupId']
    return subnets,sg


def owners(services, **scope):
    ep,ee,ed=services('ec2');ec2=client(ee,'ec2',**scope)
    ip,ie,idb=services('iam');iam=client(ie,'iam',**scope)
    kp,ke,kd=services('kafka',*arguments());api=client(ke,'kafka',**scope)
    subnets,sg=network(ec2,scope.get('region','us-east-1'))
    return (ip,iam,idb),(kp,api,kd),(ec2,subnets,sg)


def create(api, subnets, sg, name='owned', serverless=False, **kwargs):
    if serverless:
        return api.create_cluster_v2(ClusterName=name,Serverless={'VpcConfigs':[{'SubnetIds':subnets,'SecurityGroupIds':[sg]}],'ClientAuthentication':{'Sasl':{'Iam':{'Enabled':True}}}},**kwargs)['ClusterArn']
    request=dict(ClusterName=name,KafkaVersion='3.9.x',NumberOfBrokerNodes=2,BrokerNodeGroupInfo={'ClientSubnets':subnets,'SecurityGroups':[sg],'InstanceType':'kafka.t3.small'})
    request.update(kwargs)
    return api.create_cluster(**request)['ClusterArn']


def role_guard(iam, arns):
    result=delete(iam,ROLE)[1]
    expected={}
    for arn in arns:expected.setdefault(arn.split(':')[3],[]).append(arn)
    assert result['Status']=='FAILED',result
    assert result['Reason']['RoleUsageList']==[{'Region':region,'Resources':sorted(resources)} for region,resources in sorted(expected.items())]


def role_id(database):
    with sqlite3.connect(database) as db:
        row=db.execute('SELECT role_id FROM msk_roles').fetchone()
        return row[0] if row else None


def read(config, topic, value):
    consumer=Consumer(dict(config,**{'group.id':uuid.uuid4().hex,'enable.auto.commit':False}))
    try:
        consumer.assign([TopicPartition(topic,0,0)])
        record=consumer.poll(15)
        assert record and not record.error() and record.value()==value
    finally:consumer.close()


@pytest.mark.parametrize('account,region',[('000000000000','us-east-1'),('111122223333','cn-north-1'),('444455556666','us-gov-west-1')])
def test_native_scope_data_and_independent_restarts(services,account,region):
    (ip,iam,idb),(kp,api,kd),(ec2,subnets,sg)=owners(services,account=account,region=region)
    explicit=iam.create_service_linked_role(AWSServiceName='kafka.amazonaws.com')['Role']
    arn=create(api,subnets,sg);endpoints,_=active(api,arn)
    assert role_id(kd)==explicit['RoleId']
    role_guard(iam,[arn])
    config=settings(endpoints['BootstrapBrokerStringTls'],kd.with_suffix('.msk')/'ca.crt')
    kafka_roundtrip(config,'retained',b'independent IAM')
    for database,table in [(kd,'iam_resources'),(idb,'msk_clusters')]:
        with sqlite3.connect(database) as db:assert not db.execute('SELECT 1 FROM sqlite_master WHERE name=?',[table]).fetchone()
    for process,service in [(ip,'iam'),(kp,'kafka')]:
        process.kill();process.wait(timeout=15)
        services(service,*arguments() if service=='kafka' else [])
    assert active(api,arn)[0]['BootstrapBrokerStringTls']==endpoints['BootstrapBrokerStringTls']
    read(config,'retained',b'independent IAM')
    assert iam.get_role(RoleName=ROLE)['Role']['RoleId']==explicit['RoleId']
    role_guard(iam,[arn]);api.delete_cluster(ClusterArn=arn)
    until(lambda:count(kd,'msk_roles')==0)
    assert not owned(ec2) and delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_serverless_auto_role_and_real_iam_kafka(services):
    (_,iam,idb),(_,api,kd),(_,subnets,sg)=owners(services)
    arn=create(api,subnets,sg,serverless=True)
    _,endpoints=serverless_active(api,arn)
    traffic(oauth_config(endpoints,kd),'serverless-role')
    assert role_id(kd)==iam.get_role(RoleName=ROLE)['Role']['RoleId']
    role_guard(iam,[arn]);api.delete_cluster(ClusterArn=arn)
    until(lambda:count(kd,'msk_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('fault',['journal','checkpoint','source','destination','collision'])
def test_failed_admission_releases_role_and_network_without_partial_cluster(services,fault):
    (_,iam,idb),(_,api,kd),(ec2,subnets,sg)=owners(services)
    targets={
        'journal':(kd,'BEFORE INSERT ON msk_roles'),
        'checkpoint':(kd,'BEFORE UPDATE ON msk_roles'),
        'source':(kd,'BEFORE INSERT ON msk_clusters'),
        'destination':(idb,'BEFORE INSERT ON iam_msk_roles WHEN NEW.released=0'),
    }
    if fault=='collision':iam.create_role(RoleName=ROLE,Path='/aws-service-role/kafka.amazonaws.com/',AssumeRolePolicyDocument='{"Version":"2012-10-17","Statement":[]}')
    else:
        database,clause=targets[fault]
        with sqlite3.connect(database) as db:db.execute(f"CREATE TRIGGER reject_write {clause} BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InvalidInput' if fault=='collision' else 'InternalError',create,api=api,subnets=subnets,sg=sg)
    assert not api.list_clusters()['ClusterInfoList'] and not owned(ec2)
    until(lambda:count(kd,'msk_roles')==0)
    assert count(idb,'iam_msk_roles','released=0')==0
    if fault!='collision':
        with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_write')
    if fault in ['journal','destination']:assert iam.list_roles()['Roles']==[]
    elif fault!='collision':assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_invalid_configuration_does_not_create_shared_role(services):
    (_,iam,idb),(_,api,kd),(ec2,subnets,sg)=owners(services)
    error('BadRequestException',create,api=api,subnets=subnets,sg=sg,ConfigurationInfo={'Arn':'arn:aws:kafka:us-east-1:000000000000:configuration/missing/'+str(uuid.uuid4())+'-1','Revision':1})
    assert iam.list_roles()['Roles']==[] and not owned(ec2)
    assert count(kd,'msk_roles')==0 and count(idb,'iam_msk_roles')==0


@pytest.mark.parametrize('mode',['before','delay'])
def test_crash_fences_delayed_acquisition(services,tmp_path,mode):
    (_,iam,idb),(kp,api,kd),(ec2,subnets,sg)=owners(services)
    with intercepted(services,tmp_path,'AcquireMskServiceRole',mode,'iam') as (accepted,release),ThreadPoolExecutor() as pool:
        future=pool.submit(create,api,subnets,sg);assert accepted.wait(10)
        kp.kill();kp.wait(timeout=15);publish(tmp_path,services.endpoints)
        services('kafka',*arguments())
        until(lambda:count(kd,'msk_roles')==0)
        release.set()
        with pytest.raises(Exception):future.result(timeout=15)
    assert not api.list_clusters()['ClusterInfoList'] and not owned(ec2)
    assert count(idb,'iam_msk_roles','released=0')==0
    if mode=='before':assert iam.list_roles()['Roles']==[]
    else:assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_owner_outage_preserves_native_data_and_defers_role_cleanup(services):
    (ip,iam,idb),(kp,api,kd),(ec2,subnets,sg)=owners(services)
    arn=create(api,subnets,sg);endpoints,_=active(api,arn)
    config=settings(endpoints['BootstrapBrokerStringTls'],kd.with_suffix('.msk')/'ca.crt')
    kafka_roundtrip(config,'outage',b'persisted')
    ip.kill();ip.wait(timeout=15)
    error('InternalError',create,api=api,subnets=subnets,sg=sg,name='blocked')
    kp.kill();kp.wait(timeout=15);services('kafka',*arguments());active(api,arn)
    read(config,'outage',b'persisted')
    api.delete_cluster(ClusterArn=arn)
    assert not api.list_clusters()['ClusterInfoList'] and not owned(ec2)
    assert count(kd,'msk_roles')>=1
    services('iam');until(lambda:count(kd,'msk_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_revalidation_after_iam_lookup_rejects_deleted_configuration(services,tmp_path):
    (_,iam,idb),(_,api,kd),(ec2,subnets,sg)=owners(services)
    configuration=api.create_configuration(Name='pending',KafkaVersions=['3.9.x'],ServerProperties=b'auto.create.topics.enable=true')['Arn']
    with intercepted(services,tmp_path,'AcquireMskServiceRole','delay','iam') as (accepted,release),ThreadPoolExecutor() as pool:
        future=pool.submit(create,api,subnets,sg,ConfigurationInfo={'Arn':configuration,'Revision':1});assert accepted.wait(10)
        api.delete_configuration(Arn=configuration)
        release.set();error('BadRequestException',lambda:future.result(timeout=15))
    assert not api.list_clusters()['ClusterInfoList'] and not owned(ec2)
    until(lambda:count(kd,'msk_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('mode',['before','delay'])
def test_interrupted_adoption_keeps_cluster_data_and_concurrent_tags(services,tmp_path,mode):
    _,ee,_=services('ec2');subnets,sg=network(client(ee,'ec2'))
    kp,ke,kd=services('kafka',*arguments());api=client(ke,'kafka')
    arn=create(api,subnets,sg);endpoints,_=active(api,arn)
    config=settings(endpoints['BootstrapBrokerStringTls'],kd.with_suffix('.msk')/'ca.crt')
    kafka_roundtrip(config,'adopt',b'pre-IAM')
    kp.kill();kp.wait(timeout=15)
    _,ie,idb=services('iam');iam=client(ie,'iam')
    with intercepted(services,tmp_path,'AcquireMskServiceRole',mode,'iam') as (accepted,release):
        kp,_,_=services('kafka',*arguments());assert accepted.wait(10)
        api.tag_resource(ResourceArn=arn,Tags={'concurrent':'preserved'})
        kp.kill();kp.wait(timeout=15);publish(tmp_path,services.endpoints)
        services('kafka',*arguments());until(lambda:role_id(kd))
        release.set()
    assert active(api,arn)[0]['BootstrapBrokerStringTls']==endpoints['BootstrapBrokerStringTls']
    assert api.list_tags_for_resource(ResourceArn=arn)['Tags']=={'concurrent':'preserved'}
    read(config,'adopt',b'pre-IAM')
    assert count(idb,'iam_msk_roles','released=0')==1
    role_guard(iam,[arn]);api.delete_cluster(ClusterArn=arn)
    until(lambda:count(kd,'msk_roles')==0);assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_protocol_scope_replay_and_release_before_acquire(services):
    _,ie,idb=services('iam');iam=client(ie,'iam')
    owner='arn:aws:kafka:us-east-1:000000000000:cluster/owned/'+str(uuid.uuid4())+'-1'
    body={'Owner':owner}
    for scope in [{'account':'111111111111'},{'region':'eu-west-1'},{'region':'cn-north-1'}]:
        assert ipc(ie,'AcquireMskServiceRole',body,**scope).status_code==400
    first=ipc(ie,'AcquireMskServiceRole',body);assert first.status_code==200
    assert ipc(ie,'AcquireMskServiceRole',body).json()==first.json()
    assert count(idb,'iam_msk_roles','released=0')==1
    role_guard(iam,[owner])
    assert ipc(ie,'ReleaseMskServiceRole',body).status_code==200
    assert ipc(ie,'AcquireMskServiceRole',body).status_code==400
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'
    body={'Owner':owner.replace('/owned/','/later/')}
    assert ipc(ie,'ReleaseMskServiceRole',body).status_code==200
    assert ipc(ie,'AcquireMskServiceRole',body).status_code==400
    assert iam.list_roles()['Roles']==[]


@contextmanager
def wrong_owner(services,path,action):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            body=self.rfile.read(int(self.headers['content-length']))
            response=requests.post(services.endpoints['iam'],data=body,headers={k:v for k,v in self.headers.items() if k.lower() not in ['host','content-length']},timeout=10)
            value=response.json()
            if response.status_code==200 and self.headers.get('x-amz-target','').endswith('.'+action):value['Owner']='different cluster'
            data=json.dumps(value).encode()
            self.send_response(response.status_code);self.send_header('content-length',str(len(data)));self.end_headers();self.wfile.write(data)
    server=ThreadingHTTPServer(('127.0.0.1',0),Handler);thread=threading.Thread(target=server.serve_forever,daemon=True);thread.start()
    publish(path,dict(services.endpoints,iam=f'http://127.0.0.1:{server.server_port}'))
    try:yield
    finally:server.shutdown();server.server_close();thread.join(timeout=5);publish(path,services.endpoints)


@pytest.mark.parametrize('action',['AcquireMskServiceRole','ReleaseMskServiceRole'])
def test_wrong_owner_acknowledgements_preserve_cleanup_intent(services,tmp_path,action):
    (_,iam,idb),(_,api,kd),(ec2,subnets,sg)=owners(services)
    if action.startswith('Release'):
        arn=create(api,subnets,sg);active(api,arn)
    with wrong_owner(services,tmp_path,action):
        if action.startswith('Acquire'):
            error('InternalError',create,api=api,subnets=subnets,sg=sg)
        else:
            api.delete_cluster(ClusterArn=arn)
            assert count(kd,'msk_roles')==1
            assert count(idb,'iam_msk_roles','released=1')==1
    until(lambda:count(kd,'msk_roles')==0)
    assert not api.list_clusters()['ClusterInfoList'] and not owned(ec2)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_failed_native_start_retains_role_until_explicit_deletion(services,tmp_path):
    _,ee,_=services('ec2');subnets,sg=network(client(ee,'ec2'))
    _,ie,idb=services('iam');iam=client(ie,'iam')
    runtime=tmp_path/'fail-broker';runtime.write_text('#!/bin/sh\nexit 1\n');runtime.chmod(0o755)
    _,ke,kd=services('kafka','--redpanda',str(runtime));api=client(ke,'kafka')
    arn=create(api,subnets,sg)
    until(lambda:api.describe_cluster(ClusterArn=arn)['ClusterInfo']['State']=='FAILED')
    role_guard(iam,[arn]);assert count(idb,'iam_msk_roles','released=0')==1
    api.delete_cluster(ClusterArn=arn)
    until(lambda:count(kd,'msk_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_failed_source_release_checkpoint_retries_after_restart(services):
    (_,iam,idb),(kp,api,kd),(_,subnets,sg)=owners(services)
    arn=create(api,subnets,sg);active(api,arn)
    with sqlite3.connect(kd) as db:db.execute("CREATE TRIGGER reject_release BEFORE DELETE ON msk_roles BEGIN SELECT RAISE(ABORT,'checkpoint failure'); END")
    api.delete_cluster(ClusterArn=arn)
    assert not api.list_clusters()['ClusterInfoList']
    assert count(kd,'msk_roles')==1 and count(idb,'iam_msk_roles','released=0')==0
    kp.kill();kp.wait(timeout=15)
    with sqlite3.connect(kd) as db:db.execute('DROP TRIGGER reject_release')
    services('kafka',*arguments());until(lambda:count(kd,'msk_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('initial_local',[False,True])
def test_module_changes_preserve_original_iam_owner(emulator,services,tmp_path,initial_local):
    combined=os.environ.get('AWS_MOCK_MSK_IAM_BINARY')
    reduced=os.environ.get('AWS_MOCK_KAFKA_BINARY')
    if not combined or not reduced:pytest.skip('Set combined MSK/IAM and standalone Kafka binaries')
    _,ee,_=services('ec2');subnets,sg=network(client(ee,'ec2'))
    _,ie,idb=services('iam');remote=client(ie,'iam')
    process,endpoint,kd=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=combined if initial_local else reduced)
    api=client(endpoint,'kafka');local=client(endpoint,'iam')
    if initial_local:subnets,sg=network(client(endpoint,'ec2'))
    arn=create(api,subnets,sg);endpoints,_=active(api,arn)
    owner=local if initial_local else remote
    identity=owner.get_role(RoleName=ROLE)['Role']['RoleId']
    process.kill();process.wait(timeout=15)
    process,_,_=emulator(executable=reduced if initial_local else combined);active(api,arn)
    if initial_local:
        assert count(kd,'msk_roles')==0 and remote.list_roles()['Roles']==[]
        process.kill();process.wait(timeout=15);emulator(executable=combined);active(api,arn)
        role_guard(local,[arn])
    else:
        local.create_service_linked_role(AWSServiceName='kafka.amazonaws.com')
        assert delete(local,ROLE)[1]['Status']=='SUCCEEDED'
        role_guard(remote,[arn]);assert role_id(kd)==identity
        process.kill();process.wait(timeout=15);emulator(executable=reduced);active(api,arn)
    config=settings(endpoints['BootstrapBrokerStringTls'],kd.with_suffix('.msk')/'ca.crt')
    kafka_roundtrip(config,'module-owner',b'original IAM owner')
    assert owner.get_role(RoleName=ROLE)['Role']['RoleId']==identity
    api.delete_cluster(ClusterArn=arn)
    until(lambda:count(kd,'msk_roles')==0)
    assert delete(owner,ROLE)[1]['Status']=='SUCCEEDED'


def test_broker_growth_and_regional_dependencies_keep_one_reference(services):
    from confluent_kafka.admin import AdminClient
    from test_msk_configuration_updates import complete
    from test_msk_scaling import create_topic
    (_,iam,idb),(_,api,kd),(_,subnets,sg)=owners(services)
    arn=create(api,subnets,sg);endpoints,info=active(api,arn)
    operation=api.update_broker_count(ClusterArn=arn,CurrentVersion=info['CurrentVersion'],TargetNumberOfBrokerNodes=4)['ClusterOperationArn']
    complete(api,operation)
    assert count(kd,'msk_roles')==1 and count(idb,'iam_msk_roles','released=0')==1
    config=settings(endpoints['BootstrapBrokerStringTls'],kd.with_suffix('.msk')/'ca.crt')
    admin=AdminClient(config);create_topic(admin,'four-brokers',4)
    metadata=admin.list_topics('four-brokers',timeout=15)
    assert len(metadata.brokers)==4
    assert all(len(p.replicas)==4 for p in metadata.topics['four-brokers'].partitions.values())
    other='arn:aws:kafka:eu-west-1:000000000000:cluster/elsewhere/'+str(uuid.uuid4())+'-1'
    assert ipc(iam.meta.endpoint_url,'AcquireMskServiceRole',{'Owner':other},region='eu-west-1').status_code==200
    role_guard(iam,[arn,other]);api.delete_cluster(ClusterArn=arn)
    until(lambda:count(kd,'msk_roles')==0);role_guard(iam,[other])
    assert ipc(iam.meta.endpoint_url,'ReleaseMskServiceRole',{'Owner':other},region='eu-west-1').status_code==200
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_local_network_is_rechecked_after_independent_iam_lookup(emulator,services,tmp_path):
    binary=os.environ.get('AWS_MOCK_MSK_EC2_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_MSK_EC2_BINARY to a Kafka/EC2 executable without IAM')
    _,ie,idb=services('iam');iam=client(ie,'iam')
    _,endpoint,kd=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=binary)
    api=client(endpoint,'kafka');ec2=client(endpoint,'ec2');subnets,sg=network(ec2)
    with intercepted(services,tmp_path,'AcquireMskServiceRole','delay','iam') as (accepted,release),ThreadPoolExecutor() as pool:
        future=pool.submit(create,api,subnets,sg);assert accepted.wait(10)
        ec2.delete_subnet(SubnetId=subnets[0])
        release.set();error('BadRequestException',lambda:future.result(timeout=15))
    assert not api.list_clusters()['ClusterInfoList']
    until(lambda:count(kd,'msk_roles')==0)
    assert count(idb,'iam_msk_roles','released=0')==0
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_upgrade_adds_role_ownership_without_changing_existing_broker_data(services,monkeypatch):
    current=os.environ.get('AWS_MOCK_KAFKA_BINARY')
    previous=os.environ.get('AWS_MOCK_MSK_PRE_ROLE_BINARY')
    if not current or not previous:pytest.skip('Set current and pre-role standalone Kafka binaries')
    monkeypatch.setenv('AWS_MOCK_KAFKA_BINARY',previous)
    (_,iam,idb),(kp,api,kd),(_,subnets,sg)=owners(services)
    arn=create(api,subnets,sg);endpoints,_=active(api,arn)
    config=settings(endpoints['BootstrapBrokerStringTls'],kd.with_suffix('.msk')/'ca.crt')
    kafka_roundtrip(config,'before-role-upgrade',b'legacy data')
    with sqlite3.connect(kd) as db:assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='msk_roles'").fetchone()
    assert iam.list_roles()['Roles']==[]
    kp.kill();kp.wait(timeout=15)
    monkeypatch.setenv('AWS_MOCK_KAFKA_BINARY',current);services('kafka',*arguments())
    until(lambda:role_id(kd))
    assert active(api,arn)[0]['BootstrapBrokerStringTls']==endpoints['BootstrapBrokerStringTls']
    read(config,'before-role-upgrade',b'legacy data')
    role_guard(iam,[arn]);api.delete_cluster(ClusterArn=arn)
    until(lambda:count(kd,'msk_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_account_role_collision_does_not_starve_other_adoptions(services):
    _,ee,_=services('ec2');kp,ke,kd=services('kafka',*arguments())
    apis=[];arns=[];configs=[]
    for account in ['111111111111','222222222222']:
        subnets,sg=network(client(ee,'ec2',account=account));api=client(ke,'kafka',account=account)
        arn=create(api,subnets,sg);endpoints,_=active(api,arn)
        config=settings(endpoints['BootstrapBrokerStringTls'],kd.with_suffix('.msk')/'ca.crt')
        kafka_roundtrip(config,'adoption',b'isolated');apis.append(api);arns.append(arn);configs.append(config)
    kp.kill();kp.wait(timeout=15);_,ie,idb=services('iam')
    bad=client(ie,'iam',account='111111111111');good=client(ie,'iam',account='222222222222')
    bad.create_role(RoleName=ROLE,AssumeRolePolicyDocument='{"Version":"2012-10-17","Statement":[]}')
    services('kafka',*arguments())
    until(lambda:count(idb,'iam_msk_roles',"account='222222222222' AND released=0")==1,timeout=4)
    role_guard(good,[arns[1]])
    assert count(idb,'iam_msk_roles',"account='111111111111' AND released=0")==0
    for api,arn,config in zip(apis,arns,configs):
        active(api,arn);read(config,'adoption',b'isolated');api.delete_cluster(ClusterArn=arn)
    until(lambda:count(kd,'msk_roles')==0)
    assert delete(good,ROLE)[1]['Status']=='SUCCEEDED';bad.delete_role(RoleName=ROLE)
