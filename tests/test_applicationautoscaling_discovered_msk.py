"""Independent scaling changes native Kafka storage without sharing its catalog."""
import copy
import datetime as dt
import json
import os
import sqlite3
import time
from types import SimpleNamespace

import pytest
import requests
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from test_discovered_logs import services, until
from test_service_discovery import publish
from test_autoscaling_discovered_tracking import cw_delay
from test_applicationautoscaling_discovered_alarms import rows
from test_msk_discovered_logs import start
from test_msk_logging import create
from test_msk_tls import active, kafka_roundtrip, settings
from test_msk_configuration_updates import broker_state, send
from test_msk_autoscaling import scope, volume, tracking
from test_iam_service_linked import client


@pytest.fixture
def scaling(services, tmp_path, emulator):
    kp, ke, kd = start(services)
    cp, ce, cd = services('cloudwatch')
    binary=os.environ.get('AWS_MOCK_APPLICATION_AUTOSCALING_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_APPLICATION_AUTOSCALING_BINARY')
    def restart(executable=binary):
        return emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=executable)
    sp,se,sd=restart()
    services.endpoints['application-autoscaling']=se;publish(tmp_path,services.endpoints)
    api, arn = create(ke, ec2_endpoint=services.endpoints['ec2'])
    s = SimpleNamespace(kp=kp, ke=ke, kd=kd, cp=cp, ce=ce, cd=cd, process=sp,
        endpoint=se, database=sd, root=tmp_path, kafka=api, arn=arn,
        api=client(se, 'application-autoscaling'), cw=client(ce, 'cloudwatch'), restart=restart)
    try:
        endpoints, _ = active(api, arn)
        s.config = settings(endpoints['BootstrapBrokerStringTls'], kd.with_suffix('.msk')/'ca.crt')
        kafka_roundtrip(s.config, 'capacity', b'before scaling')
        s.api.register_scalable_target(**scope(arn), MinCapacity=1, MaxCapacity=2000)
        yield s
    finally:
        if s.kp.poll() is not None:
            s.kp, _, _ = start(services)
            active(api, arn)
        for cluster in api.list_clusters()['ClusterInfoList']:
            api.delete_cluster(ClusterArn=cluster['ClusterArn'])
        until(lambda: not api.list_clusters()['ClusterInfoList'])


def activities(s):
    return s.api.describe_scaling_activities(**scope(s.arn), IncludeNotScaledActivities=True)['ScalingActivities']


def rpc(s, action, data, account='000000000000', region='us-east-1'):
    return requests.post(s.ke, json=data, headers={'x-amz-target': 'AwsEmulatedKafka.'+action,
        'authorization': f'AWS4-HMAC-SHA256 Credential={account}/19700101/{region}/kafka/aws4_request, SignedHeaders=host, Signature=local'}, timeout=10)


def fire(s):
    tracking(s.api, s.arn)
    s.cw.put_metric_data(Namespace='AWS/Kafka', MetricData=[{'MetricName': 'KafkaDataLogsDiskUsed',
        'Dimensions': [{'Name': 'Cluster Name', 'Value': 'logged'}], 'Value': 10000, 'Unit': 'Percent',
        'Timestamp': dt.datetime.fromtimestamp(int(time.time()//60)*60-60, dt.timezone.utc)}])


def manual(s, size):
    info=s.kafka.describe_cluster(ClusterArn=s.arn)['ClusterInfo']
    return s.kafka.update_broker_storage(ClusterArn=s.arn, CurrentVersion=info['CurrentVersion'],
        TargetBrokerEBSVolumeInfo=[{'KafkaBrokerNodeId': 'All', 'VolumeSizeGB': size}])


def test_registration_native_records_scope_and_independent_restarts(scaling, services):
    s=scaling; before=broker_state(s.kd)
    with sqlite3.connect(s.database) as db:
        db.execute("CREATE TRIGGER fail_target BEFORE INSERT ON application_scaling_targets BEGIN SELECT RAISE(ABORT,'failed target'); END")
    with pytest.raises(ClientError): s.api.register_scalable_target(**scope(s.arn), MinCapacity=1005)
    assert volume(s.kafka,s.arn)==1000 and not activities(s)
    with sqlite3.connect(s.database) as db: db.execute('DROP TRIGGER fail_target')
    s.api.register_scalable_target(**scope(s.arn), MinCapacity=1005)
    assert volume(s.kafka,s.arn)==1005 and broker_state(s.kd)==before
    assert activities(s)[0]['StatusCode']=='Successful'
    send(s.config,'capacity',b'after independent registration')
    with pytest.raises(ClientError):s.api.register_scalable_target(**scope(s.arn),MaxCapacity=1004)
    for account,region in [('111111111111','us-east-1'),('000000000000','eu-west-1')]:
        other=client(s.endpoint,'application-autoscaling',account=account,region=region)
        with pytest.raises(ClientError) as failure:other.register_scalable_target(**scope(s.arn),MinCapacity=1,MaxCapacity=2000)
        assert failure.value.response['Error']['Code']=='ValidationException'
        assert not other.describe_scalable_targets(ServiceNamespace='kafka')['ScalableTargets']
    target=s.api.describe_scalable_targets(ServiceNamespace='kafka')['ScalableTargets']
    s.process.kill();s.process.wait(timeout=15);s.process,_,_=s.restart()
    s.kp.kill();s.kp.wait(timeout=15);s.kp,_,_=start(services);active(s.kafka,s.arn)
    assert s.api.describe_scalable_targets(ServiceNamespace='kafka')['ScalableTargets']==target
    assert volume(s.kafka,s.arn)==1005
    consumer=Consumer(dict(s.config,**{'group.id':'after-capacity-restart','enable.auto.commit':False}))
    try:
        consumer.assign([TopicPartition('capacity',0,0)])
        message=consumer.poll(15)
        assert message is not None and not message.error() and message.value()==b'before scaling'
    finally:consumer.close()
    with sqlite3.connect(s.database) as db:assert not db.execute("SELECT name FROM sqlite_master WHERE name='msk_clusters'").fetchone()
    with sqlite3.connect(s.kd) as db:assert not db.execute("SELECT name FROM sqlite_master WHERE name='application_scaling_targets'").fetchone()


@pytest.mark.parametrize('failure',['lost-reply','source-crash','source-checkpoint','destination-checkpoint'])
def test_capacity_receipts_preserve_native_brokers_and_retry_once(scaling,services,failure):
    s=scaling;before=broker_state(s.kd)
    if failure in ['source-checkpoint','destination-checkpoint']:
        database=s.kd if failure=='destination-checkpoint' else s.database
        prefix='BEFORE INSERT ON msk_scaling_receipts' if failure=='destination-checkpoint' else 'BEFORE DELETE ON application_scaling_capacity'
        with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER fail_capacity "+prefix+" BEGIN SELECT RAISE(ABORT,'failed capacity checkpoint'); END")
    with cw_delay(s,services,'ApplyScalingCapacity',service='kafka',lose=failure=='lost-reply') as (entered,release,calls):
        fire(s);assert entered.wait(10)
        assert volume(s.kafka,s.arn)==(1000 if failure=='destination-checkpoint' else 1100)
        assert activities(s)[0]['StatusCode']=='InProgress' and 'EndTime' not in activities(s)[0]
        if failure=='source-crash':s.process.kill();s.process.wait(timeout=15)
        release.set()
        if failure=='source-checkpoint':until(lambda:'failed capacity checkpoint' in s.database.with_name('server.log').read_text())
        if failure in ['source-checkpoint','destination-checkpoint']:
            with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_capacity')
    if failure=='source-crash':s.process,_,_=s.restart()
    until(lambda:rows(s.database,'application_scaling_capacity')==0 and volume(s.kafka,s.arn)==1100)
    assert len(activities(s))==1 and activities(s)[0]['StatusCode']=='Successful'
    assert rows(s.kd,'msk_scaling_receipts')==1 and rows(s.kd,'msk_operations')==1
    assert broker_state(s.kd)==before
    send(s.config,'capacity',b'after accepted request')
    request=copy.deepcopy(calls[0]);manual(s,1200)
    if failure=='lost-reply':
        s.kp.kill();s.kp.wait(timeout=15);s.kp,_,_=start(services);active(s.kafka,s.arn)
    assert rpc(s,'ApplyScalingCapacity',request).status_code==200 and volume(s.kafka,s.arn)==1200
    assert rpc(s,'ApplyScalingCapacity',request,account='111111111111').status_code==400
    assert rpc(s,'ApplyScalingCapacity',request,region='eu-west-1').status_code==400
    request['VolumeSize']=1300
    assert rpc(s,'ApplyScalingCapacity',request).status_code==400 and volume(s.kafka,s.arn)==1200


@pytest.mark.parametrize('change',['manual','deregister','delete'])
def test_delayed_requests_reject_manual_updates_released_owners_and_deleted_clusters(scaling,services,change):
    s=scaling
    with cw_delay(s,services,'ApplyScalingCapacity',service='kafka',before=True) as (entered,release,calls):
        fire(s);assert entered.wait(10)
        if change=='manual':manual(s,1200)
        elif change=='delete':s.kafka.delete_cluster(ClusterArn=s.arn)
        else:
            s.api.deregister_scalable_target(**scope(s.arn))
            until(lambda:rows(s.kd,'msk_scaling_releases')==1)
        release.set()
    until(lambda:rows(s.database,'application_scaling_capacity')==0)
    assert activities(s)[0]['StatusCode']=='Failed'
    assert 'Error' in rpc(s,'ApplyScalingCapacity',calls[0]).json()
    if change=='delete':
        with pytest.raises(ClientError):s.api.register_scalable_target(**scope(s.arn),MinCapacity=1)
    else:assert volume(s.kafka,s.arn)==(1200 if change=='manual' else 1000)


def test_manual_expansion_cooldown_is_read_from_independent_msk(scaling):
    s=scaling;manual(s,1100)
    def observed():
        with sqlite3.connect(s.database) as db:
            return json.loads(db.execute('SELECT document FROM application_scaling_kafka').fetchone()[0])
    until(lambda:observed()['VolumeSize']==1100)
    fire(s);until(lambda:activities(s))
    assert volume(s.kafka,s.arn)==1100
    assert activities(s)[0]['NotScaledReasons'][0]['Code']=='AutoScalingAnticipatedFlapping'
    # A fresh request also checks cooldown at the destination, even if the caller misses it.
    view=rpc(s,'ReadScalingCluster',{'ResourceId':s.arn}).json()
    target=s.api.describe_scalable_targets(ServiceNamespace='kafka')['ScalableTargets'][0]
    import uuid
    request=dict(RequestId=str(uuid.uuid4()),ResourceId=s.arn,OwnerARN=target['ScalableTargetARN'],
        Lifetime=view['Lifetime'],Revision=view['Revision'],VolumeSize=1210,Cooldown=21600)
    assert 'Error' in rpc(s,'ApplyScalingCapacity',request).json() and volume(s.kafka,s.arn)==1100
    old=dt.datetime.fromtimestamp(time.time()-7*3600,dt.timezone.utc).isoformat()
    with sqlite3.connect(s.kd) as db:db.execute("UPDATE msk_operations SET info=json_set(info,'$.endTime',?)",(old,))
    until(lambda:observed()['LastExpansion']<time.time()-6*3600)
    from test_applicationautoscaling_policy import repeat
    repeat(s.cd)
    until(lambda:volume(s.kafka,s.arn)==1210)
    assert len([a for a in activities(s) if a['StatusCode']=='Successful'])==1


def test_failed_staging_rolls_back_alarm_receipt_and_recovers(scaling):
    s=scaling
    with sqlite3.connect(s.database) as db:db.execute("CREATE TRIGGER fail_capacity BEFORE INSERT ON application_scaling_capacity BEGIN SELECT RAISE(ABORT,'failed capacity staging'); END")
    fire(s);until(lambda:'failed capacity staging' in s.database.with_name('server.log').read_text())
    assert not activities(s) and volume(s.kafka,s.arn)==1000
    assert rows(s.database,'application_scaling_alarm_receipts')==0 and rows(s.database,'application_scaling_decisions')==0
    with sqlite3.connect(s.database) as db:db.execute('DROP TRIGGER fail_capacity')
    until(lambda:volume(s.kafka,s.arn)==1100)


def test_remote_binding_survives_module_addition_and_discovery_removal(scaling,services):
    s=scaling
    full=os.environ.get('AWS_MOCK_MSK_SCALING_FULL_BINARY')
    if not full:pytest.skip('Set AWS_MOCK_MSK_SCALING_FULL_BINARY for the upgrade check')
    s.process.kill();s.process.wait(timeout=15)
    s.process,_,_=s.restart(full)
    s.api.register_scalable_target(**scope(s.arn),MinCapacity=1001)
    assert volume(s.kafka,s.arn)==1001
    with sqlite3.connect(s.database) as db:assert db.execute('SELECT count(*) FROM msk_clusters').fetchone()[0]==0
    publish(s.root,{key:value for key,value in services.endpoints.items() if key!='kafka'})
    with sqlite3.connect(s.database) as db:db.execute('UPDATE application_scaling_kafka SET observed=0')
    with pytest.raises(ClientError):s.api.register_scalable_target(**scope(s.arn),MinCapacity=1002)
    assert volume(s.kafka,s.arn)==1001
    publish(s.root,services.endpoints)
    s.api.register_scalable_target(**scope(s.arn),MinCapacity=1002)
    assert volume(s.kafka,s.arn)==1002
    s.api.deregister_scalable_target(**scope(s.arn))
    until(lambda:rows(s.database,'application_scaling_capacity_cleanup')==0)


def test_real_broker_disk_measurements_drive_independent_storage_growth(services):
    _,ce,_=services('cloudwatch')
    _,se,sd=services('application-autoscaling')
    _,ke,kd=start(services)
    ec2=client(services.endpoints['ec2'],'ec2')
    vpc=ec2.create_vpc(CidrBlock='10.85.0.0/16')['Vpc']['VpcId']
    subnet=ec2.create_subnet(VpcId=vpc,CidrBlock='10.85.1.0/24')['Subnet']['SubnetId']
    kafka,api=client(ke,'kafka'),client(se,'application-autoscaling')
    arn=kafka.create_cluster(ClusterName='measured-storage',KafkaVersion='3.9.x',NumberOfBrokerNodes=1,
        BrokerNodeGroupInfo={'ClientSubnets':[subnet],'InstanceType':'kafka.t3.small','StorageInfo':{'EbsStorageInfo':{'VolumeSize':1}}},
        ClientAuthentication={'Unauthenticated':{'Enabled':True}},
        EncryptionInfo={'EncryptionInTransit':{'ClientBroker':'PLAINTEXT','InCluster':True}})['ClusterArn']
    try:
        endpoints,_=active(kafka,arn)
        api.register_scalable_target(**scope(arn),MinCapacity=1,MaxCapacity=25)
        tracking(api,arn)
        config={'bootstrap.servers':endpoints['BootstrapBrokerString']}
        admin=AdminClient(config)
        admin.create_topics([NewTopic('disk-growth',num_partitions=1,replication_factor=1)])['disk-growth'].result(15)
        before=broker_state(kd)
        producer=Producer(dict(config,**{'compression.type':'none','acks':'all'}))
        failures=[];payload=os.urandom(512*1024)
        for _ in range(256):
            producer.produce('disk-growth',value=payload,on_delivery=lambda error,_:failures.append(error) if error else None)
            producer.poll(0)
        assert producer.flush(45)==0 and not failures
        # No metric injection or clock changes: the broker's actual allocated bytes drive scaling.
        until(lambda:volume(kafka,arn)==11,timeout=150)
        until(lambda:rows(sd,'application_scaling_capacity')==0)
        assert broker_state(kd)==before
        records=api.describe_scaling_activities(**scope(arn))['ScalingActivities']
        assert len(records)==1 and records[0]['StatusCode']=='Successful'
        consumer=Consumer(dict(config,**{'group.id':'disk-growth','enable.auto.commit':False}))
        try:
            consumer.assign([TopicPartition('disk-growth',0,0)])
            message=consumer.poll(15)
            assert message is not None and not message.error() and message.value()==payload
        finally:consumer.close()
        assert rows(kd,'msk_scaling_receipts')==1
    finally:
        api.deregister_scalable_target(**scope(arn))
        kafka.delete_cluster(ClusterArn=arn)
        until(lambda:not kafka.list_clusters()['ClusterInfoList'])


def test_independent_serverless_and_missing_clusters_are_validation_errors(services):
    from test_msk_serverless import active as serverless_active, create as serverless, network
    _,ke,_=start(services)
    _,se,_=services('application-autoscaling')
    ec2,vpc,subnets,group=network(services.endpoints['ec2'])
    kafka,api=client(ke,'kafka'),client(se,'application-autoscaling')
    arn=serverless(kafka,[{'SubnetIds':subnets,'SecurityGroupIds':[group]}])
    try:
        serverless_active(kafka,arn)
        for resource in [arn,'arn:aws:kafka:us-east-1:000000000000:cluster/missing/123-1']:
            with pytest.raises(ClientError) as failure:api.register_scalable_target(**scope(resource),MinCapacity=1,MaxCapacity=30)
            assert failure.value.response['Error']['Code']=='ValidationException'
        assert api.describe_scalable_targets(ServiceNamespace='kafka')['ScalableTargets']==[]
    finally:kafka.delete_cluster(ClusterArn=arn)


def test_waiting_kafka_capacity_does_not_block_independent_ecs(scaling,services):
    from test_ecs import definition
    s=scaling
    _,ee,_=services('ecs','--docker','/usr/bin/false')
    ecs=client(ee,'ecs');ecs.create_cluster(clusterName='app');definition(ecs)
    ecs.create_service(cluster='app',serviceName='web',taskDefinition='app',desiredCount=0)
    target=dict(ServiceNamespace='ecs',ResourceId='service/app/web',ScalableDimension='ecs:service:DesiredCount')
    s.api.register_scalable_target(**target,MinCapacity=0,MaxCapacity=5)
    with cw_delay(s,services,'ApplyScalingCapacity',service='kafka',before=True) as (entered,release,calls):
        fire(s);assert entered.wait(10)
        s.api.register_scalable_target(**target,MinCapacity=2)
        assert ecs.describe_services(cluster='app',services=['web'])['services'][0]['desiredCount']==2
        assert volume(s.kafka,s.arn)==1000
        release.set()
    until(lambda:volume(s.kafka,s.arn)==1100 and rows(s.database,'application_scaling_capacity')==0)
    assert rows(s.database,'application_scaling_ecs')==1 and rows(s.database,'application_scaling_kafka')==1
