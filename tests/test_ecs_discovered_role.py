"""Cluster lifetimes own separate IAM references while ECS metadata stays local."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
import sqlite3
import uuid

import pytest

from test_discovered_logs import services, until, events
from test_ecs_discovered_credentials import independent
from test_ecs_runtime import app as http_app, wait, docker, empty
from test_elasticache_discovered_role import ipc
from test_iam_service_linked import delete
from test_rds import client, error
from test_rds_discovered_credentials import intercepted
from test_rds_discovered_network import count
from test_service_discovery import publish

ROLE='AWSServiceRoleForECS'
ARGS=('--docker','/does-not-exist')


def owners(services, **scope):
    ip,ie,idb=services('iam');ep,ee,edb=services('ecs',*ARGS)
    return (ip,client(ie,'iam',**scope),idb),(ep,client(ee,'ecs',**scope),edb)


def token(database,name='app'):
    with sqlite3.connect(database) as db:
        row=db.execute("SELECT role_token FROM ecs_clusters WHERE json_extract(document,'$.clusterName')=?",[name]).fetchone()
        return row[0] if row else None


def role_id(database):
    with sqlite3.connect(database) as db:
        row=db.execute('SELECT role_id FROM ecs_cluster_roles').fetchone()
        return row[0] if row else None


def usage(iam, arns):
    result=delete(iam,ROLE)[1]
    expected={}
    for arn in arns:expected.setdefault(arn.split(':')[3],[]).append(arn)
    assert result['Status']=='FAILED',result
    assert result['Reason']['RoleUsageList']==[{'Region':region,'Resources':sorted(set(resources))} for region,resources in sorted(expected.items())]


@pytest.mark.parametrize('account,region',[('000000000000','us-east-1'),('111122223333','cn-north-1'),('444455556666','us-gov-west-1')])
def test_scoped_cluster_role_replay_updates_and_separate_restarts(services,account,region):
    (ip,iam,idb),(ep,api,edb)=owners(services,account=account,region=region)
    role=iam.create_service_linked_role(AWSServiceName='ecs.amazonaws.com')['Role']
    cluster=api.create_cluster(clusterName='app',tags=[{'key':'environment','value':'dev'}])['cluster'];arn=cluster['clusterArn']
    first=token(edb);assert first and role_id(edb)==role['RoleId']
    assert api.create_cluster(clusterName='app')['cluster']==cluster
    assert count(idb,'iam_ecs_roles','released=0')==1
    usage(iam,[arn]);api.update_cluster_settings(cluster='app',settings=[{'name':'containerInsights','value':'enhanced'}])
    api.tag_resource(resourceArn=arn,tags=[{'key':'environment','value':'staging'}])
    for database,table in [(edb,'iam_resources'),(idb,'ecs_clusters')]:
        with sqlite3.connect(database) as db:assert not db.execute('SELECT 1 FROM sqlite_master WHERE name=?',[table]).fetchone()
    for process,service in [(ip,'iam'),(ep,'ecs')]:
        process.kill();process.wait(timeout=15);services(service,*ARGS if service=='ecs' else [])
    updated=api.describe_clusters(clusters=['app'],include=['TAGS','SETTINGS'])['clusters'][0]
    assert updated['tags']==[{'key':'environment','value':'staging'}]
    assert updated['settings']==[{'name':'containerInsights','value':'enhanced'}]
    assert first not in json.dumps(updated) and token(edb)==first
    assert iam.get_role(RoleName=ROLE)['Role']['RoleId']==role['RoleId']
    usage(iam,[arn]);api.delete_cluster(cluster='app')
    until(lambda:count(edb,'ecs_cluster_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('fault',['journal','checkpoint','source','destination','collision'])
def test_failed_creation_leaves_no_partial_cluster_or_reference(services,fault):
    (_,iam,idb),(_,api,edb)=owners(services)
    targets={'journal':(edb,'BEFORE INSERT ON ecs_cluster_roles'),
        'checkpoint':(edb,'BEFORE UPDATE ON ecs_cluster_roles'),
        'source':(edb,'BEFORE INSERT ON ecs_clusters'),
        'destination':(idb,'BEFORE INSERT ON iam_ecs_roles WHEN NEW.released=0')}
    if fault=='collision':iam.create_role(RoleName=ROLE,Path='/aws-service-role/ecs.amazonaws.com/',AssumeRolePolicyDocument='{"Version":"2012-10-17","Statement":[]}')
    else:
        database,clause=targets[fault]
        with sqlite3.connect(database) as db:db.execute(f"CREATE TRIGGER reject_write {clause} BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InvalidInput' if fault=='collision' else 'InternalError',api.create_cluster,clusterName='app')
    assert api.list_clusters()['clusterArns']==[]
    until(lambda:count(edb,'ecs_cluster_roles')==0)
    assert count(idb,'iam_ecs_roles','released=0')==0
    if fault!='collision':
        with sqlite3.connect(database) as db:db.execute('DROP TRIGGER reject_write')
    if fault in ['journal','destination']:assert iam.list_roles()['Roles']==[]
    elif fault!='collision':assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_invalid_settings_do_not_acquire_shared_role_and_default_cluster_works(services):
    (_,iam,idb),(_,api,edb)=owners(services)
    error('InvalidParameterException',api.create_cluster,clusterName='app',settings=[{'name':'wrong','value':'enabled'}])
    assert iam.list_roles()['Roles']==[] and count(edb,'ecs_cluster_roles')==0
    cluster=api.create_cluster()['cluster'];assert cluster['clusterName']=='default'
    usage(iam,[cluster['clusterArn']]);api.delete_cluster(cluster='default')
    until(lambda:count(edb,'ecs_cluster_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('mode',['before','delay'])
def test_crash_fences_delayed_role_acquisition(services,tmp_path,mode):
    (_,iam,idb),(ep,api,edb)=owners(services)
    with intercepted(services,tmp_path,'AcquireEcsServiceRole',mode,'iam') as (accepted,resume),ThreadPoolExecutor() as pool:
        future=pool.submit(api.create_cluster,clusterName='app');assert accepted.wait(10)
        ep.kill();ep.wait(timeout=15);publish(tmp_path,services.endpoints)
        services('ecs',*ARGS);until(lambda:count(edb,'ecs_cluster_roles')==0)
        resume.set()
        with pytest.raises(Exception):future.result(timeout=15)
    assert api.list_clusters()['clusterArns']==[] and count(idb,'iam_ecs_roles','released=0')==0
    if mode=='before':assert iam.list_roles()['Roles']==[]
    else:assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('action',['AcquireEcsServiceRole','ReleaseEcsServiceRole'])
def test_wrong_acknowledgements_keep_recovery_durable(services,tmp_path,action):
    (_,iam,idb),(_,api,edb)=owners(services)
    if action.startswith('Release'):api.create_cluster(clusterName='app')
    with intercepted(services,tmp_path,action,service='iam'):
        if action.startswith('Acquire'):error('InternalError',api.create_cluster,clusterName='app')
        else:
            api.delete_cluster(cluster='app');until(lambda:count(idb,'iam_ecs_roles','released=1')==1)
            assert count(edb,'ecs_cluster_roles')==1
    until(lambda:count(edb,'ecs_cluster_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_recreated_cluster_is_not_unprotected_by_old_release(services):
    (_,iam,idb),(_,api,edb)=owners(services)
    arn=api.create_cluster(clusterName='app')['cluster']['clusterArn'];first=token(edb)
    with sqlite3.connect(idb) as db:db.execute("CREATE TRIGGER reject_release BEFORE UPDATE OF released ON iam_ecs_roles BEGIN SELECT RAISE(ABORT,'release unavailable'); END")
    api.delete_cluster(cluster='app');assert token(edb) is None
    assert api.create_cluster(clusterName='app')['cluster']['clusterArn']==arn
    second=token(edb);assert first!=second and count(idb,'iam_ecs_roles','released=0')==2
    usage(iam,[arn])
    with sqlite3.connect(idb) as db:db.execute('DROP TRIGGER reject_release')
    until(lambda:count(edb,'ecs_cluster_roles')==1)
    assert token(edb)==second and count(idb,'iam_ecs_roles','released=0')==1
    usage(iam,[arn])
    assert ipc(iam.meta.endpoint_url,'AcquireEcsServiceRole',{'Token':first,'Owner':arn}).status_code==400
    api.delete_cluster(cluster='app');until(lambda:count(edb,'ecs_cluster_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_concurrent_create_replays_one_reference_without_holding_database(services,tmp_path):
    (_,iam,idb),(_,api,edb)=owners(services)
    with intercepted(services,tmp_path,'AcquireEcsServiceRole','delay','iam') as (accepted,resume),ThreadPoolExecutor() as pool:
        first=pool.submit(api.create_cluster,clusterName='app');assert accepted.wait(10)
        second=pool.submit(api.create_cluster,clusterName='app')
        assert api.list_clusters()['clusterArns']==[]
        resume.set();a=first.result(timeout=15)['cluster'];b=second.result(timeout=15)['cluster']
    assert a==b and count(edb,'ecs_cluster_roles')==1 and count(idb,'iam_ecs_roles','released=0')==1
    api.delete_cluster(cluster='app');until(lambda:count(edb,'ecs_cluster_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('mode',['before','delay'])
def test_interrupted_adoption_preserves_settings_and_one_lifetime(services,tmp_path,mode):
    ep,ee,edb=services('ecs',*ARGS);api=client(ee,'ecs')
    arn=api.create_cluster(clusterName='app')['cluster']['clusterArn'];ep.kill();ep.wait(timeout=15)
    _,ie,idb=services('iam');iam=client(ie,'iam')
    with intercepted(services,tmp_path,'AcquireEcsServiceRole',mode,'iam') as (accepted,resume):
        ep,_,_=services('ecs',*ARGS);assert accepted.wait(10)
        first=token(edb);assert first
        api.tag_resource(resourceArn=arn,tags=[{'key':'during','value':'lookup'}])
        ep.kill();ep.wait(timeout=15);publish(tmp_path,services.endpoints)
        services('ecs',*ARGS);until(lambda:role_id(edb));resume.set()
    assert token(edb)==first and count(idb,'iam_ecs_roles','released=0')==1
    assert api.list_tags_for_resource(resourceArn=arn)['tags']==[{'key':'during','value':'lookup'}]
    usage(iam,[arn]);api.delete_cluster(cluster='app');until(lambda:count(edb,'ecs_cluster_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_iam_outage_allows_replay_updates_and_deletion_then_cleanup(services):
    (ip,iam,idb),(ep,api,edb)=owners(services)
    cluster=api.create_cluster(clusterName='app')['cluster'];first=token(edb)
    ip.kill();ip.wait(timeout=15);ep.kill();ep.wait(timeout=15);services('ecs',*ARGS)
    assert api.create_cluster(clusterName='app')['cluster']==cluster and token(edb)==first
    error('InternalError',api.create_cluster,clusterName='new')
    api.update_cluster_settings(cluster='app',settings=[{'name':'containerInsights','value':'disabled'}])
    api.delete_cluster(cluster='app');assert api.list_clusters()['clusterArns']==[]
    services('iam');until(lambda:count(edb,'ecs_cluster_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('initial_local',[False,True])
def test_module_changes_retain_original_iam_catalog(emulator,services,tmp_path,initial_local):
    combined=os.environ.get('AWS_MOCK_ECS_IAM_BINARY');reduced=os.environ.get('AWS_MOCK_ECS_BINARY')
    if not combined or not reduced:pytest.skip('Set combined ECS/IAM and standalone ECS binaries')
    _,ie,idb=services('iam');remote=client(ie,'iam')
    process,endpoint,edb=emulator(*ARGS,'--service-endpoints',str(tmp_path/'endpoints.json'),executable=combined if initial_local else reduced)
    api=client(endpoint,'ecs');local=client(endpoint,'iam')
    arn=api.create_cluster(clusterName='app')['cluster']['clusterArn']
    owner=local if initial_local else remote;identity=owner.get_role(RoleName=ROLE)['Role']['RoleId']
    process.kill();process.wait(timeout=15)
    process,_,_=emulator(executable=reduced if initial_local else combined)
    api.create_cluster(clusterName='app')
    if initial_local:
        assert remote.list_roles()['Roles']==[] and token(edb) is None
        process.kill();process.wait(timeout=15);emulator(executable=combined);usage(local,[arn])
    else:
        local.create_service_linked_role(AWSServiceName='ecs.amazonaws.com')
        assert delete(local,ROLE)[1]['Status']=='SUCCEEDED';usage(remote,[arn])
        process.kill();process.wait(timeout=15);emulator(executable=reduced)
    assert owner.get_role(RoleName=ROLE)['Role']['RoleId']==identity
    api.delete_cluster(cluster='app');until(lambda:count(edb,'ecs_cluster_roles')==0)
    assert delete(owner,ROLE)[1]['Status']=='SUCCEEDED'


def test_protocol_scope_immutable_owner_release_fencing_and_regions(services):
    _,ie,idb=services('iam');iam=client(ie,'iam')
    token1=str(uuid.uuid4());token2=str(uuid.uuid4());owner='arn:aws:ecs:us-east-1:000000000000:cluster/app'
    body={'Token':token1,'Owner':owner}
    for scope in [{'account':'111111111111'},{'region':'cn-north-1'}]:assert ipc(ie,'AcquireEcsServiceRole',body,**scope).status_code==400
    first=ipc(ie,'AcquireEcsServiceRole',body);assert first.status_code==200
    assert ipc(ie,'AcquireEcsServiceRole',body).json()==first.json()
    assert ipc(ie,'AcquireEcsServiceRole',dict(body,Owner=owner+'other')).status_code==400
    other=owner.replace('us-east-1','eu-west-1')
    assert ipc(ie,'AcquireEcsServiceRole',{'Token':token2,'Owner':other},region='eu-west-1').status_code==200
    usage(iam,[owner,other]);assert ipc(ie,'ReleaseEcsServiceRole',{'Token':token1}).status_code==200
    assert ipc(ie,'AcquireEcsServiceRole',body).status_code==400
    usage(iam,[other]);assert ipc(ie,'ReleaseEcsServiceRole',{'Token':token2},region='eu-west-1').status_code==200
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'
    token3=str(uuid.uuid4());assert ipc(ie,'ReleaseEcsServiceRole',{'Token':token3}).status_code==200
    assert ipc(ie,'AcquireEcsServiceRole',dict(body,Token=token3)).status_code==400
    assert iam.list_roles()['Roles']==[]


def test_failed_release_checkpoint_survives_restart(services):
    (_,iam,idb),(ep,api,edb)=owners(services)
    api.create_cluster(clusterName='app')
    with sqlite3.connect(edb) as db:db.execute("CREATE TRIGGER reject_release BEFORE DELETE ON ecs_cluster_roles BEGIN SELECT RAISE(ABORT,'source checkpoint failed'); END")
    api.delete_cluster(cluster='app');until(lambda:count(idb,'iam_ecs_roles','released=1')==1)
    assert count(edb,'ecs_cluster_roles')==1
    ep.kill();ep.wait(timeout=15)
    with sqlite3.connect(edb) as db:db.execute('DROP TRIGGER reject_release')
    services('ecs',*ARGS);until(lambda:count(edb,'ecs_cluster_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_upgrade_adopts_existing_cluster_without_changing_configuration(services,monkeypatch):
    previous=os.environ.get('AWS_MOCK_ECS_PRE_ROLE_BINARY');current=os.environ.get('AWS_MOCK_ECS_BINARY')
    if not previous or not current:pytest.skip('Set pre-role and current standalone ECS executables')
    monkeypatch.setenv('AWS_MOCK_ECS_BINARY',previous)
    (_,iam,idb),(ep,api,edb)=owners(services)
    cluster=api.create_cluster(clusterName='app',tags=[{'key':'legacy','value':'retained'}])['cluster']
    with sqlite3.connect(edb) as db:assert not db.execute("SELECT 1 FROM pragma_table_info('ecs_clusters') WHERE name='role_token'").fetchone()
    assert iam.list_roles()['Roles']==[]
    ep.kill();ep.wait(timeout=15);monkeypatch.setenv('AWS_MOCK_ECS_BINARY',current)
    services('ecs',*ARGS);until(lambda:role_id(edb))
    assert api.create_cluster(clusterName='app')['cluster']==cluster
    usage(iam,[cluster['clusterArn']]);api.delete_cluster(cluster='app')
    until(lambda:count(edb,'ecs_cluster_roles')==0);assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_ECS')!='1' or not os.environ.get('AWS_MOCK_TEST_ECS_HOST'),reason='Requires a reachable native ECS container runtime')
def test_native_http_logs_and_tasks_survive_iam_outage_and_source_restart(independent,services):
    s=independent
    cluster=s.api.describe_clusters(clusters=['app'])['clusters'][0]['clusterArn']
    role=s.iam.get_role(RoleName=ROLE)['Role'];first=token(s.database)
    http_app(s.api)
    task=s.api.run_task(cluster='app',taskDefinition='app')['tasks'][0]['taskArn']
    native=wait(s.api,task,'RUNNING')['containers'][0]['runtimeId']
    def http():return docker('exec',native,'python3','-c',"import urllib.request;print(urllib.request.urlopen('http://127.0.0.1:8080').status)").strip()
    assert http()=='200';usage(s.iam,[cluster])
    error('ClusterContainsTasksException',s.api.delete_cluster,cluster='app')
    s.peers['iam'][0].kill();s.peers['iam'][0].wait(timeout=15);s.restart()
    assert wait(s.api,task,'RUNNING')['containers'][0]['runtimeId']==native
    assert http()=='200' and token(s.database)==first
    until(lambda:any('GET / HTTP/1.1' in v['message'] for v in events(s.logs,'/aws/ecs/app')))
    s.api.stop_task(cluster='app',task=task);wait(s.api,task,'STOPPED')
    s.api.delete_cluster(cluster='app');assert not s.api.list_clusters()['clusterArns']
    assert count(s.database,'ecs_cluster_roles')==1
    services('iam');until(lambda:count(s.database,'ecs_cluster_roles')==0)
    assert s.iam.get_role(RoleName=ROLE)['Role']['RoleId']==role['RoleId']
    assert delete(s.iam,ROLE)[1]['Status']=='SUCCEEDED';empty(s.owner)


def test_one_account_role_collision_does_not_block_other_account_adoption(services):
    ep,ee,edb=services('ecs',*ARGS)
    bad=client(ee,'ecs',account='111111111111');good=client(ee,'ecs',account='222222222222')
    bad.create_cluster(clusterName='app');arn=good.create_cluster(clusterName='app')['cluster']['clusterArn']
    ep.kill();ep.wait(timeout=15)
    _,ie,idb=services('iam');bad_iam=client(ie,'iam',account='111111111111');good_iam=client(ie,'iam',account='222222222222')
    bad_iam.create_role(RoleName=ROLE,Path='/aws-service-role/ecs.amazonaws.com/',AssumeRolePolicyDocument='{"Version":"2012-10-17","Statement":[]}')
    services('ecs',*ARGS)
    until(lambda:count(idb,'iam_ecs_roles',"account='222222222222' AND released=0")==1,timeout=4)
    usage(good_iam,[arn])
    assert count(idb,'iam_ecs_roles',"account='111111111111' AND released=0")==0
    bad.delete_cluster(cluster='app');good.delete_cluster(cluster='app')
    until(lambda:count(edb,'ecs_cluster_roles')==0)
    assert delete(good_iam,ROLE)[1]['Status']=='SUCCEEDED'
    bad_iam.delete_role(RoleName=ROLE)
