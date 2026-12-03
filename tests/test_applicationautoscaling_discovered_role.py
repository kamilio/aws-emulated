"""Scalable targets retain independently owned service roles through failures."""
from concurrent.futures import ThreadPoolExecutor
import os
import sqlite3
import uuid

import pytest
from botocore.exceptions import ClientError

from test_applicationautoscaling import SCOPE,count as capacity
from test_discovered_logs import services,until
from test_ecs import definition
from test_elasticache_discovered_role import ipc
from test_iam_service_linked import delete
from test_msk_discovered_role import wrong_owner
from test_rds_discovered_credentials import intercepted
from test_rds_discovered_network import count
from test_service_discovery import publish
from test_sns import client

ROLE='AWSServiceRoleForApplicationAutoScaling_ECSService'
ACQUIRE='AcquireApplicationScalingServiceRole'
RELEASE='ReleaseApplicationScalingServiceRole'


def target(api):return api.describe_scalable_targets(ServiceNamespace='ecs')['ScalableTargets'][0]


def usage(iam,arns,role=ROLE):
    result=delete(iam,role)[1];regions={}
    for arn in arns:regions.setdefault(arn.split(':')[3],[]).append(arn)
    assert result['Status']=='FAILED',result
    assert result['Reason']['RoleUsageList']==[{'Region':r,'Resources':sorted(v)} for r,v in sorted(regions.items())]


def workload(endpoint,**scope):
    ecs=client(endpoint,'ecs',**scope);ecs.create_cluster(clusterName='app');definition(ecs)
    ecs.create_service(cluster='app',serviceName='web',taskDefinition='app',desiredCount=0)
    return ecs


def owners(services,iam=True,**scope):
    _,ee,_=services('ecs','--docker','/usr/bin/false',discovery=False);ecs=workload(ee,**scope)
    identity=services('iam') if iam else (None,None,None)
    sp,se,sd=services('application-autoscaling');api=client(se,'application-autoscaling',**scope)
    return (sp,api,sd),identity,ecs


def register(api,**change):return api.register_scalable_target(**(dict(SCOPE,MinCapacity=0,MaxCapacity=3)|change))['ScalableTargetARN']


def remove(api,database):
    api.deregister_scalable_target(**SCOPE)
    until(lambda:count(database,'application_scaling_roles')==0)


@pytest.mark.parametrize('account,region',[('000000000000','us-east-1'),('111122223333','cn-north-1'),('444455556666','us-gov-west-1')])
def test_assignment_scope_restart_recreation_and_iam_outage(services,account,region):
    (sp,api,sd),(ip,ie,idb),ecs=owners(services,account=account,region=region);iam=client(ie,'iam',account=account,region=region)
    arn=register(api);identity=iam.get_role(RoleName=ROLE)['Role']['RoleId'];usage(iam,[arn])
    assert register(api)==arn and count(idb,'iam_application_scaling_roles','released=0')==1
    before=target(api);ip.kill();ip.wait(timeout=15)
    register(api,MinCapacity=1);assert capacity(ecs)==1
    sp.kill();sp.wait(timeout=15);services('application-autoscaling')
    assert target(api)['ScalableTargetARN']==arn
    api.deregister_scalable_target(**SCOPE);assert not api.describe_scalable_targets(ServiceNamespace='ecs')['ScalableTargets']
    assert count(sd,'application_scaling_roles')==1
    services('iam');until(lambda:count(sd,'application_scaling_roles')==0)
    assert iam.get_role(RoleName=ROLE)['Role']['RoleId']==identity
    replacement=register(api);assert replacement!=arn;usage(iam,[replacement]);remove(api,sd)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'
    with sqlite3.connect(sd) as db:assert not db.execute("SELECT name FROM sqlite_master WHERE name IN ('iam_resources','ecs_services')").fetchall()


@pytest.mark.parametrize('fault',['journal','checkpoint','target','destination','collision'])
def test_failed_registration_never_changes_capacity(services,fault):
    (_,api,sd),(_,ie,idb),ecs=owners(services);iam=client(ie,'iam')
    failures={'journal':(sd,'BEFORE INSERT ON application_scaling_roles'),'checkpoint':(sd,'BEFORE UPDATE ON application_scaling_roles'),'target':(sd,'BEFORE INSERT ON application_scaling_targets'),'destination':(idb,'BEFORE INSERT ON iam_application_scaling_roles WHEN NEW.released=0')}
    if fault=='collision':iam.create_role(RoleName=ROLE,AssumeRolePolicyDocument='{"Version":"2012-10-17","Statement":[]}')
    else:
        path,clause=failures[fault]
        with sqlite3.connect(path) as db:db.execute(f"CREATE TRIGGER reject_write {clause} BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    with pytest.raises(ClientError):register(api,MinCapacity=2)
    assert capacity(ecs)==0 and not api.describe_scalable_targets(ServiceNamespace='ecs')['ScalableTargets']
    assert count(sd,'application_scaling_capacity')==0
    until(lambda:count(sd,'application_scaling_roles')==0)
    assert count(idb,'iam_application_scaling_roles','released=0')==0
    if fault!='collision':
        with sqlite3.connect(path) as db:db.execute('DROP TRIGGER reject_write')
    if fault in ['journal','destination']:assert iam.list_roles()['Roles']==[]


def test_invalid_registration_does_not_create_a_role(services):
    (_,api,sd),(_,ie,_),ecs=owners(services);iam=client(ie,'iam')
    for change in [dict(MinCapacity=4,MaxCapacity=2),dict(RoleARN='arn:aws:iam::000000000000:role/wrong'),dict(ResourceId='service/app/missing')]:
        with pytest.raises(ClientError):register(api,**change)
    assert iam.list_roles()['Roles']==[] and count(sd,'application_scaling_roles')==0 and capacity(ecs)==0


@pytest.mark.parametrize('mode',['before','delay'])
def test_interrupted_creation_fences_delayed_acquisition(services,tmp_path,mode):
    (sp,api,sd),(_,ie,idb),ecs=owners(services);iam=client(ie,'iam')
    with intercepted(services,tmp_path,ACQUIRE,mode,'iam') as (accepted,release),ThreadPoolExecutor() as pool:
        pending=pool.submit(register,api,MinCapacity=2);assert accepted.wait(10)
        sp.kill();sp.wait(timeout=15);publish(tmp_path,services.endpoints);services('application-autoscaling')
        until(lambda:count(sd,'application_scaling_roles')==0);release.set()
        with pytest.raises(Exception):pending.result(timeout=15)
    assert count(idb,'iam_application_scaling_roles','released=0')==0 and capacity(ecs)==0
    assert not api.describe_scalable_targets(ServiceNamespace='ecs')['ScalableTargets']


@pytest.mark.parametrize('action',[ACQUIRE,RELEASE])
def test_wrong_acknowledgement_preserves_recovery(services,tmp_path,action):
    (_,api,sd),(_,ie,idb),_=owners(services);iam=client(ie,'iam')
    if action==RELEASE:register(api)
    with wrong_owner(services,tmp_path,action):
        if action==ACQUIRE:
            with pytest.raises(ClientError):register(api)
        else:
            api.deregister_scalable_target(**SCOPE)
            until(lambda:count(idb,'iam_application_scaling_roles','released=1')==1)
            assert count(sd,'application_scaling_roles')==1
    until(lambda:count(sd,'application_scaling_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('mode',['before','delay'])
def test_adoption_survives_crash_without_overwriting_tags(services,tmp_path,mode):
    (sp,api,sd),_,_=owners(services,iam=False);arn=register(api);before=target(api)
    sp.kill();sp.wait(timeout=15);_,ie,idb=services('iam');iam=client(ie,'iam')
    with intercepted(services,tmp_path,ACQUIRE,mode,'iam') as (accepted,release):
        sp,_,_=services('application-autoscaling');assert accepted.wait(10)
        api.tag_resource(ResourceARN=arn,Tags={'concurrent':'kept'})
        sp.kill();sp.wait(timeout=15);publish(tmp_path,services.endpoints);services('application-autoscaling')
        until(lambda:count(idb,'iam_application_scaling_roles','released=0')==1);release.set()
    assert target(api)==before and api.list_tags_for_resource(ResourceARN=arn)['Tags']=={'concurrent':'kept'}
    usage(iam,[arn]);remove(api,sd)


def test_failed_release_checkpoint_cannot_unprotect_recreated_target(services):
    (sp,api,sd),(_,ie,idb),_=owners(services);iam=client(ie,'iam');old=register(api)
    with sqlite3.connect(sd) as db:db.execute("CREATE TRIGGER reject_release BEFORE DELETE ON application_scaling_roles BEGIN SELECT RAISE(ABORT,'checkpoint failure'); END")
    api.deregister_scalable_target(**SCOPE);until(lambda:count(idb,'iam_application_scaling_roles','released=0')==0)
    new=register(api);assert new!=old;usage(iam,[new]);sp.kill();sp.wait(timeout=15)
    with sqlite3.connect(sd) as db:db.execute('DROP TRIGGER reject_release')
    services('application-autoscaling');until(lambda:count(sd,'application_scaling_roles')==1);usage(iam,[new]);remove(api,sd)


@pytest.mark.parametrize('namespace,role',[('ecs',ROLE),('kafka','AWSServiceRoleForApplicationAutoScaling_KafkaCluster')])
def test_protocol_scope_namespace_binding_and_release_fence(services,namespace,role):
    _,ie,idb=services('iam');iam=client(ie,'iam')
    body={'Owner':'arn:aws:application-autoscaling:us-east-1:000000000000:scalable-target/'+uuid.uuid4().hex,'ServiceNamespace':namespace}
    first=ipc(ie,ACQUIRE,body);assert first.status_code==200,first.text
    assert ipc(ie,ACQUIRE,body).json()==first.json();usage(iam,[body['Owner']],role)
    assert ipc(ie,ACQUIRE,dict(body,ServiceNamespace='kafka' if namespace=='ecs' else 'ecs')).status_code==400
    for scope in [dict(account='111111111111'),dict(region='eu-west-1'),dict(region='cn-north-1')]:
        assert ipc(ie,ACQUIRE,body,**scope).status_code==400
        assert ipc(ie,RELEASE,{'Owner':body['Owner']},**scope).status_code==400
    assert ipc(ie,RELEASE,{'Owner':body['Owner']}).status_code==200
    assert ipc(ie,ACQUIRE,body).status_code==400
    assert delete(iam,role)[1]['Status']=='SUCCEEDED'
    body['Owner']=body['Owner'].rsplit('/',1)[0]+'/'+uuid.uuid4().hex
    assert ipc(ie,RELEASE,{'Owner':body['Owner']}).status_code==200
    assert ipc(ie,ACQUIRE,body).status_code==400 and iam.list_roles()['Roles']==[]


def test_regions_share_role_and_failed_deletion_keeps_reference(services):
    (_,api,sd),(_,ie,_),ecs=owners(services);iam=client(ie,'iam');first=register(api)
    workload(services.endpoints['ecs'],region='eu-west-1')
    other=client(api.meta.endpoint_url,'application-autoscaling',region='eu-west-1');second=register(other)
    usage(iam,[first,second])
    with sqlite3.connect(sd) as db:db.execute("CREATE TRIGGER reject_delete BEFORE DELETE ON application_scaling_targets BEGIN SELECT RAISE(ABORT,'deletion failure'); END")
    with pytest.raises(ClientError):api.deregister_scalable_target(**SCOPE)
    usage(iam,[first,second]);assert target(api)['ScalableTargetARN']==first
    with sqlite3.connect(sd) as db:db.execute('DROP TRIGGER reject_delete')
    other.deregister_scalable_target(**SCOPE);until(lambda:count(sd,'application_scaling_roles')==1)
    usage(iam,[first]);remove(api,sd);assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_account_collision_does_not_starve_other_adoptions(services):
    _,ee,_=services('ecs','--docker','/usr/bin/false',discovery=False)
    sp,se,sd=services('application-autoscaling');apis=[];arns=[]
    for account in ['111111111111','222222222222']:
        workload(ee,account=account);api=client(se,'application-autoscaling',account=account)
        apis.append(api);arns.append(register(api))
    sp.kill();sp.wait(timeout=15);_,ie,idb=services('iam')
    bad=client(ie,'iam',account='111111111111');good=client(ie,'iam',account='222222222222')
    bad.create_role(RoleName=ROLE,AssumeRolePolicyDocument='{"Version":"2012-10-17","Statement":[]}');services('application-autoscaling')
    until(lambda:count(idb,'iam_application_scaling_roles',"account='222222222222' AND released=0")==1,timeout=4)
    usage(good,[arns[1]])
    for api in apis:api.deregister_scalable_target(**SCOPE)
    until(lambda:count(sd,'application_scaling_roles')==0);assert delete(good,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('initial_local',[False,True])
def test_module_changes_preserve_original_role_owner(emulator,services,tmp_path,initial_local):
    combined=os.environ.get('AWS_MOCK_APPLICATION_SCALING_FULL_BINARY');reduced=os.environ.get('AWS_MOCK_APPLICATION_AUTOSCALING_BINARY')
    if not combined or not reduced:pytest.skip('Set combined and standalone Application Auto Scaling executables')
    _,ee,_=services('ecs','--docker','/usr/bin/false',discovery=False)
    _,ie,idb=services('iam');remote=client(ie,'iam')
    sp,se,sd=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),'--docker','/usr/bin/false',executable=combined) if initial_local else emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=reduced)
    ecs=workload(se if initial_local else ee);api=client(se,'application-autoscaling');local=client(se,'iam')
    arn=register(api);owner=local if initial_local else remote;identity=owner.get_role(RoleName=ROLE)['Role']['RoleId']
    sp.kill();sp.wait(timeout=15)
    sp,_,_=emulator('--service-endpoints',str(tmp_path/'endpoints.json'),executable=reduced if initial_local else combined)
    if initial_local:
        assert count(sd,'application_scaling_roles')==0 and not remote.list_roles()['Roles']
        sp.kill();sp.wait(timeout=15);emulator('--service-endpoints',str(tmp_path/'endpoints.json'),'--docker','/usr/bin/false',executable=combined)
    else:
        local.create_service_linked_role(AWSServiceName='ecs.application-autoscaling.amazonaws.com')
        assert delete(local,ROLE)[1]['Status']=='SUCCEEDED'
        register(api,MaxCapacity=2)
    assert owner.get_role(RoleName=ROLE)['Role']['RoleId']==identity;usage(owner,[arn]);remove(api,sd)
    assert delete(owner,ROLE)[1]['Status']=='SUCCEEDED'


def test_previous_executable_adopts_without_changing_target(services,monkeypatch):
    previous=os.environ.get('AWS_MOCK_APPLICATION_SCALING_PRE_ROLE_BINARY');current=os.environ.get('AWS_MOCK_APPLICATION_AUTOSCALING_BINARY')
    if not previous or not current:pytest.skip('Set previous and current standalone scaling executables')
    monkeypatch.setenv('AWS_MOCK_APPLICATION_AUTOSCALING_BINARY',previous)
    (sp,api,sd),(_,ie,idb),_=owners(services);iam=client(ie,'iam')
    arn=register(api,Tags={'old':'kept'});before=target(api);assert not iam.list_roles()['Roles']
    sp.kill();sp.wait(timeout=15);monkeypatch.setenv('AWS_MOCK_APPLICATION_AUTOSCALING_BINARY',current);services('application-autoscaling')
    until(lambda:count(idb,'iam_application_scaling_roles','released=0')==1)
    assert target(api)==before and api.list_tags_for_resource(ResourceARN=arn)['Tags']=={'old':'kept'}
    usage(iam,[arn]);remove(api,sd)


def test_deleted_target_during_adoption_cannot_protect_replacement(services,tmp_path):
    (sp,api,sd),_,_=owners(services,iam=False);old=register(api)
    sp.kill();sp.wait(timeout=15);_,ie,idb=services('iam');iam=client(ie,'iam')
    with intercepted(services,tmp_path,ACQUIRE,'delay','iam') as (accepted,release):
        services('application-autoscaling');assert accepted.wait(10)
        api.deregister_scalable_target(**SCOPE);release.set()
    until(lambda:count(sd,'application_scaling_roles')==0)
    new=register(api);assert new!=old;usage(iam,[new]);remove(api,sd)


def test_native_kafka_storage_and_records_survive_iam_outage(services):
    from test_msk_discovered_logs import start,arguments
    from test_msk_logging import create
    from test_msk_tls import active,kafka_roundtrip,settings
    from test_msk_configuration_updates import broker_state
    from test_msk_discovered_role import read
    from test_msk_autoscaling import scope,volume
    ip,ie,idb=services('iam');iam=client(ie,'iam')
    kp,ke,kd=start(services);kafka,cluster=create(ke,ec2_endpoint=services.endpoints['ec2'])
    sp,se,sd=services('application-autoscaling');api=client(se,'application-autoscaling')
    role='AWSServiceRoleForApplicationAutoScaling_KafkaCluster'
    try:
        endpoints,_=active(kafka,cluster);config=settings(endpoints['BootstrapBrokerStringTls'],kd.with_suffix('.msk')/'ca.crt')
        kafka_roundtrip(config,'role-storage',b'persisted')
        with sqlite3.connect(idb) as db:db.execute("CREATE TRIGGER reject_scaling BEFORE INSERT ON iam_application_scaling_roles WHEN NEW.released=0 BEGIN SELECT RAISE(ABORT,'admission failure'); END")
        with pytest.raises(ClientError):api.register_scalable_target(**scope(cluster),MinCapacity=1005,MaxCapacity=2000)
        assert volume(kafka,cluster)==1000
        with sqlite3.connect(idb) as db:db.execute('DROP TRIGGER reject_scaling')
        until(lambda:count(sd,'application_scaling_roles')==0)
        arn=api.register_scalable_target(**scope(cluster),MinCapacity=1,MaxCapacity=2000)['ScalableTargetARN']
        identity=iam.get_role(RoleName=role)['Role']['RoleId'];usage(iam,[arn],role);before=broker_state(kd)
        ip.kill();ip.wait(timeout=15)
        api.register_scalable_target(**scope(cluster),MinCapacity=1005)
        assert volume(kafka,cluster)==1005 and broker_state(kd)==before
        read(config,'role-storage',b'persisted')
        sp.kill();sp.wait(timeout=15);services('application-autoscaling')
        kp.kill();kp.wait(timeout=15);kp,_,_=services('kafka',*arguments())
        assert active(kafka,cluster)[0]['BootstrapBrokerStringTls']==endpoints['BootstrapBrokerStringTls']
        assert volume(kafka,cluster)==1005;read(config,'role-storage',b'persisted')
        api.deregister_scalable_target(**scope(cluster));assert count(sd,'application_scaling_roles')==1
        services('iam');until(lambda:count(sd,'application_scaling_roles')==0)
        assert iam.get_role(RoleName=role)['Role']['RoleId']==identity and delete(iam,role)[1]['Status']=='SUCCEEDED'
    finally:
        if kp.poll() is not None:services('kafka',*arguments())
        kafka.delete_cluster(ClusterArn=cluster)
        until(lambda:not kafka.list_clusters()['ClusterInfoList'])


def test_native_ecs_capacity_survives_iam_outage(services):
    import hashlib
    import json
    from test_applicationautoscaling_runtime import service
    from test_ecs_services import settled
    from test_ecs_service_runtime import running
    from test_ecs_runtime import docker
    if os.environ.get('AWS_MOCK_TEST_ECS')!='1':pytest.skip('Set AWS_MOCK_TEST_ECS=1 for actual containers')
    ip,ie,_=services('iam');iam=client(ie,'iam')
    ep,ee,ed=services('ecs');ecs=client(ee,'ecs');owner=hashlib.sha256(str(ed.resolve()).encode()).hexdigest()
    sp,se,sd=services('application-autoscaling');api=client(se,'application-autoscaling')
    try:
        service(ecs);arn=register(api,MinCapacity=1,MaxCapacity=2);settled(ecs)
        identity=iam.get_role(RoleName=ROLE)['Role']['RoleId'];usage(iam,[arn]);ip.kill();ip.wait(timeout=15)
        register(api,MinCapacity=2,MaxCapacity=2);settled(ecs)
        before={t['taskArn']:t['containers'][0]['runtimeId'] for t in running(ecs)};assert len(before)==2
        for native in before.values():
            result=docker('exec',native,'python3','-c',"import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').read().decode())")
            assert json.loads(result)['environment']=='scaled'
        for process,name in [(sp,'application-autoscaling'),(ep,'ecs')]:
            process.kill();process.wait(timeout=15);services(name)
        settled(ecs);assert {t['taskArn']:t['containers'][0]['runtimeId'] for t in running(ecs)}==before
        api.deregister_scalable_target(**SCOPE);assert capacity(ecs)==2 and count(sd,'application_scaling_roles')==1
        services('iam');until(lambda:count(sd,'application_scaling_roles')==0)
        assert iam.get_role(RoleName=ROLE)['Role']['RoleId']==identity and delete(iam,ROLE)[1]['Status']=='SUCCEEDED'
        ecs.delete_service(cluster='app',service='web',force=True);settled(ecs,inactive=True)
    finally:
        services.stop()
        ids=docker('ps','-aq','--filter','label=aws-emulated.ecs.owner='+owner).split()
        if ids:docker('rm','-fv',*ids)


def test_local_service_is_rechecked_after_iam_admission(emulator,services,tmp_path):
    binary=os.environ.get('AWS_MOCK_APPLICATION_SCALING_ECS_BINARY')
    if not binary:pytest.skip('Set scaling/ECS executable without IAM')
    _,ie,idb=services('iam');iam=client(ie,'iam')
    _,se,sd=emulator('--docker','/usr/bin/false','--service-endpoints',str(tmp_path/'endpoints.json'),executable=binary)
    ecs=workload(se);api=client(se,'application-autoscaling')
    with intercepted(services,tmp_path,ACQUIRE,'delay','iam') as (accepted,release),ThreadPoolExecutor() as pool:
        pending=pool.submit(register,api,MinCapacity=2);assert accepted.wait(10)
        ecs.delete_service(cluster='app',service='web');release.set()
        with pytest.raises(ClientError,match='ValidationException'):pending.result(timeout=15)
    assert not api.describe_scalable_targets(ServiceNamespace='ecs')['ScalableTargets']
    until(lambda:count(sd,'application_scaling_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'
