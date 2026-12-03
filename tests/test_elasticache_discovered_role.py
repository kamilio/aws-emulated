"""Native caches retain IAM role ownership across independent process failures."""
import json
import os
import sqlite3
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest
import requests

from test_discovered_logs import services, until
from test_iam_service_linked import client, delete, error
from test_elasticache import runtime, create as cluster, redis
from test_elasticache_replication import create as replicated, ready, primary, write_and_replicate
from test_elasticache_snapshots import snapshot
from test_rds_discovered_credentials import intercepted
from test_rds_discovered_network import count
from test_service_discovery import publish

ROLE = 'AWSServiceRoleForElastiCache'


def owners(services, **scope):
    ip, ie, state = services('iam')
    cp, ce, database = services('elasticache','--redis-server',str(runtime()))
    return (ip,client(ie,**scope),state),(cp,client(ce,'elasticache',**scope),database)


def make(api, kind, name='cache', **kwargs):
    if kind=='cluster':return cluster(api,name,**kwargs)
    replicated(api,name,NumCacheClusters=2,**kwargs)
    return ready(api,name)


def node(resource):
    return resource['NodeGroups'][0]['PrimaryEndpoint'] if 'ReplicationGroupId' in resource else resource['CacheNodes'][0]['Endpoint']


def remove(api, kind, name='cache'):
    if kind=='cluster':api.delete_cache_cluster(CacheClusterId=name)
    else:api.delete_replication_group(ReplicationGroupId=name)


def saved(database,kind,name='cache'):
    with sqlite3.connect(database) as db:
        return json.loads(db.execute('SELECT document FROM elasticache_resources WHERE kind=? AND name=?',[kind,name]).fetchone()[0])


def usage(iam, resources):
    result=delete(iam,ROLE)[1]
    assert result['Status']=='FAILED',result
    expected={}
    for resource in resources:
        arn=resource['ARN'];expected.setdefault(arn.split(':')[3],[]).append(arn)
    assert result['Reason']['RoleUsageList']==[{'Region':region,'Resources':sorted(arns)} for region,arns in sorted(expected.items())]


@pytest.mark.parametrize('kind',['cluster','replicationgroup'])
@pytest.mark.parametrize('account,region',[('000000000000','us-east-1'),('111122223333','cn-north-1'),('444455556666','us-gov-west-1')])
def test_native_cache_scope_role_guard_and_independent_restart(services,kind,account,region):
    (ip,iam,state),(cp,api,database)=owners(services,account=account,region=region)
    resource=make(api,kind);endpoint=node(resource)
    assert redis(endpoint,'SET','durable','independent')==b'OK'
    role=iam.get_role(RoleName=ROLE)['Role']
    assert saved(database,kind)['Local']['ServiceRoleId']==role['RoleId']
    assert count(state,'iam_cache_roles','released=0')==1
    usage(iam,[resource])
    error('NoSuchEntity',client(iam.meta.endpoint_url,account='999999999999',region=region).get_role,RoleName=ROLE)
    with sqlite3.connect(database) as db:assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='iam_resources'").fetchone()
    with sqlite3.connect(state) as db:assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='elasticache_resources'").fetchone()
    for process,service in [(ip,'iam'),(cp,'elasticache')]:
        process.kill();process.wait(timeout=15)
        services(service,*(['--redis-server',str(runtime())] if service=='elasticache' else []))
    if kind=='replicationgroup':ready(api,'cache')
    assert redis(endpoint,'GET','durable')==b'independent'
    assert iam.get_role(RoleName=ROLE)['Role']['RoleId']==role['RoleId']
    usage(iam,[resource]);remove(api,kind)
    until(lambda:count(database,'elasticache_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_replica_scaling_failover_snapshot_and_regions_share_role(services):
    (_,iam,state),(_,api,database)=owners(services)
    role=iam.create_service_linked_role(AWSServiceName='elasticache.amazonaws.com')['Role']
    group=make(api,'replicationgroup');writer=node(group)
    write_and_replicate(writer,'before',replicas=1)
    api.increase_replica_count(ReplicationGroupId='cache',NewReplicaCount=3,ApplyImmediately=True)
    group=ready(api,'cache');write_and_replicate(writer,'expanded',replicas=3)
    previous=primary(group);api.test_failover(ReplicationGroupId='cache',NodeGroupId='0001');group=ready(api,'cache',previous)
    api.decrease_replica_count(ReplicationGroupId='cache',NewReplicaCount=1,ApplyImmediately=True);ready(api,'cache')
    assert redis(writer,'GET','durable')==b'expanded'
    assert count(state,'iam_cache_roles','released=0')==1
    api.create_snapshot(SnapshotName='backup',ReplicationGroupId='cache');snapshot(api,'backup')
    restored=make(api,'cluster','restored',SnapshotName='backup')
    assert redis(node(restored),'GET','durable')==b'expanded'
    other=client(api.meta.endpoint_url,'elasticache',region='eu-west-1');scoped=make(other,'cluster')
    usage(iam,[group,restored,scoped]);assert iam.get_role(RoleName=ROLE)['Role']['RoleId']==role['RoleId']
    remove(api,'replicationgroup');remove(other,'cluster')
    until(lambda:count(database,'elasticache_roles')==1);usage(iam,[restored])
    remove(api,'cluster','restored');api.delete_snapshot(SnapshotName='backup')
    until(lambda:count(database,'elasticache_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('kind',['cluster','replicationgroup'])
@pytest.mark.parametrize('fault',['source','destination','collision'])
def test_failed_admission_leaves_no_partial_cache_or_role_reference(services,kind,fault):
    (_,iam,state),(_,api,database)=owners(services)
    if fault=='collision':
        ordinary=iam.create_role(RoleName=ROLE,Path='/aws-service-role/elasticache.amazonaws.com/',AssumeRolePolicyDocument=json.dumps({'Version':'2012-10-17','Statement':[{'Effect':'Allow','Principal':{'Service':'elasticache.amazonaws.com'},'Action':'sts:AssumeRole'}]}))['Role']
    else:
        path=database if fault=='source' else state
        condition=f"ON elasticache_resources WHEN NEW.kind='{kind}'" if fault=='source' else 'ON iam_cache_roles WHEN NEW.released=0'
        with sqlite3.connect(path) as db:db.execute(f"CREATE TRIGGER reject_admission BEFORE INSERT {condition} BEGIN SELECT RAISE(ABORT,'injected failure'); END")
    error('InvalidInput' if fault=='collision' else 'InternalError',make,api=api,kind=kind)
    assert not api.describe_cache_clusters()['CacheClusters'] and not api.describe_replication_groups()['ReplicationGroups']
    until(lambda:count(database,'elasticache_roles')==0)
    assert count(state,'iam_cache_roles','released=0')==0
    if fault=='destination':assert iam.list_roles()['Roles']==[]
    elif fault=='collision':
        assert iam.get_role(RoleName=ROLE)['Role']['RoleId']==ordinary['RoleId'];iam.delete_role(RoleName=ROLE)
    else:assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'
    if fault!='collision':
        with sqlite3.connect(path) as db:db.execute('DROP TRIGGER reject_admission')
    resource=make(api,kind);assert redis(node(resource),'PING')==b'PONG';remove(api,kind)


@pytest.mark.parametrize('kind',['cluster','replicationgroup'])
def test_iam_outage_preserves_native_data_and_defers_deletion_cleanup(services,kind):
    (ip,iam,state),(cp,api,database)=owners(services)
    resource=make(api,kind);endpoint=node(resource);assert redis(endpoint,'SET','saved','value')==b'OK'
    ip.kill();ip.wait(timeout=15);cp.kill();cp.wait(timeout=15)
    services('elasticache','--redis-server',str(runtime()))
    if kind=='replicationgroup':ready(api,'cache')
    assert redis(endpoint,'GET','saved')==b'value'
    remove(api,kind)
    assert not api.describe_cache_clusters()['CacheClusters'] and count(database,'elasticache_roles')==1
    services('iam');until(lambda:count(database,'elasticache_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('kind',['cluster','replicationgroup'])
@pytest.mark.parametrize('action',['AcquireCacheServiceRole','ReleaseCacheServiceRole'])
def test_wrong_acknowledgements_keep_cleanup_recoverable(services,tmp_path,kind,action):
    (_,iam,state),(_,api,database)=owners(services)
    if action.startswith('Release'):make(api,kind)
    with intercepted(services,tmp_path,action,service='iam'):
        if action.startswith('Acquire'):
            error('InternalError',make,api=api,kind=kind)
            assert not api.describe_cache_clusters()['CacheClusters']
        else:
            remove(api,kind);until(lambda:count(state,'iam_cache_roles','released=1')==1)
            assert count(database,'elasticache_roles')==1
    until(lambda:count(database,'elasticache_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('kind',['cluster','replicationgroup'])
@pytest.mark.parametrize('mode',['before','delay'])
def test_crash_fences_late_role_acquisition(services,tmp_path,kind,mode):
    (_,iam,state),(cp,api,database)=owners(services)
    with intercepted(services,tmp_path,'AcquireCacheServiceRole',mode,'iam') as (accepted,release),ThreadPoolExecutor() as pool:
        future=pool.submit(make,api,kind);assert accepted.wait(10)
        cp.kill();cp.wait(timeout=15);publish(tmp_path,services.endpoints)
        services('elasticache','--redis-server',str(runtime()))
        until(lambda:count(database,'elasticache_roles')==0)
        release.set()
        with pytest.raises(Exception):future.result(timeout=15)
    assert not api.describe_cache_clusters()['CacheClusters'] and not api.describe_replication_groups()['ReplicationGroups']
    assert count(state,'iam_cache_roles','released=0')==0
    if mode=='before':assert iam.list_roles()['Roles']==[]
    else:assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('kind',['cluster','replicationgroup'])
def test_introducing_iam_adopts_existing_native_cache(services,kind):
    _,endpoint,database=services('elasticache','--redis-server',str(runtime()))
    api=client(endpoint,'elasticache');resource=make(api,kind)
    assert redis(node(resource),'SET','saved','before-iam')==b'OK'
    _,endpoint,state=services('iam');iam=client(endpoint)
    until(lambda:'ServiceRoleId' in saved(database,kind)['Local'])
    assert count(state,'iam_cache_roles','released=0')==1
    usage(iam,[resource]);assert redis(node(resource),'GET','saved')==b'before-iam'
    remove(api,kind);until(lambda:count(database,'elasticache_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def ipc(endpoint,action,body,account='000000000000',region='us-east-1'):
    return requests.post(endpoint,json=body,headers={'x-amz-target':'AwsEmulatedIam.'+action,'authorization':f'AWS4-HMAC-SHA256 Credential={account}/20261203/{region}/iam/aws4_request, SignedHeaders=host;x-amz-date, Signature=local'},timeout=10)


def test_reference_scope_replay_and_tombstones(services):
    _,endpoint,state=services('iam');iam=client(endpoint)
    request={'Token':str(uuid.uuid4()),'Owner':'arn:aws:elasticache:us-east-1:000000000000:cluster:cache'}
    first=ipc(endpoint,'AcquireCacheServiceRole',request);assert first.status_code==200,first.text
    assert ipc(endpoint,'AcquireCacheServiceRole',request).json()==first.json()
    assert ipc(endpoint,'AcquireCacheServiceRole',dict(request,Owner=request['Owner']+'-other')).status_code==400
    for scope in [{'account':'111111111111'},{'region':'eu-west-1'}]:
        assert ipc(endpoint,'AcquireCacheServiceRole',request,**scope).status_code==400
        assert ipc(endpoint,'ReleaseCacheServiceRole',{'Token':request['Token']},**scope).status_code==200
    assert delete(iam,ROLE)[1]['Status']=='FAILED'
    assert ipc(endpoint,'ReleaseCacheServiceRole',{'Token':request['Token']}).status_code==200
    assert ipc(endpoint,'AcquireCacheServiceRole',request).status_code==400
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'
    role=iam.create_service_linked_role(AWSServiceName='elasticache.amazonaws.com')['Role']
    assert role['RoleId']!=first.json()['RoleId']
    assert ipc(endpoint,'ReleaseCacheServiceRole',{'Token':request['Token']}).status_code==200
    assert iam.get_role(RoleName=ROLE)['Role']['RoleId']==role['RoleId']
    late=dict(request,Token=str(uuid.uuid4()))
    assert ipc(endpoint,'ReleaseCacheServiceRole',{'Token':late['Token']}).status_code==200
    assert ipc(endpoint,'AcquireCacheServiceRole',late).status_code==400
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('kind',['cluster','replicationgroup'])
@pytest.mark.parametrize('initial_local',[False,True])
def test_module_changes_keep_existing_iam_owner(emulator,services,tmp_path,kind,initial_local):
    _,endpoint,state=services('iam');remote=client(endpoint)
    full=os.environ['AWS_MOCK_CACHE_ROLE_COMBINED_BINARY'];only=os.environ['AWS_MOCK_ELASTICACHE_BINARY']
    process,endpoint,database=emulator('--redis-server',str(runtime()),'--service-endpoints',str(tmp_path/'endpoints.json'),executable=full if initial_local else only)
    api=client(endpoint,'elasticache');local=client(endpoint);resource=make(api,kind)
    owner=local if initial_local else remote;role=owner.get_role(RoleName=ROLE)['Role']
    assert redis(node(resource),'SET','saved','ownership')==b'OK'
    process.kill();process.wait(timeout=15);emulator(executable=only if initial_local else full)
    if kind=='replicationgroup':ready(api,'cache')
    assert redis(node(resource),'GET','saved')==b'ownership'
    if initial_local:
        second=make(api,kind,'second')
        assert 'ServiceRoleToken' not in saved(database,kind)['Local']
        assert remote.list_roles()['Roles']==[]
        emulator.stop();emulator(executable=full)
        assert delete(local,ROLE)[1]['Status']=='FAILED'
        remove(api,kind,'second')
    else:
        assert local.list_roles()['Roles']==[]
        unrelated=local.create_service_linked_role(AWSServiceName='elasticache.amazonaws.com')['Role']
        assert unrelated['RoleId']!=role['RoleId']
        if kind=='replicationgroup':
            api.increase_replica_count(ReplicationGroupId='cache',NewReplicaCount=2,ApplyImmediately=True);ready(api,'cache')
        assert delete(local,ROLE)[1]['Status']=='SUCCEEDED'
        usage(remote,[resource])
    remove(api,kind);until(lambda:count(database,'elasticache_roles')==0)
    assert delete(owner,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('kind',['cluster','replicationgroup'])
def test_interrupted_adoption_keeps_one_token_across_restart(emulator,services,tmp_path,kind):
    publish(tmp_path,{})
    process,endpoint,database=emulator('--redis-server',str(runtime()),'--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_ELASTICACHE_BINARY'])
    api=client(endpoint,'elasticache');resource=make(api,kind)
    assert redis(node(resource),'SET','saved','before-iam')==b'OK'
    process.kill();process.wait(timeout=15)
    _,endpoint,state=services('iam');iam=client(endpoint)
    with intercepted(services,tmp_path,'AcquireCacheServiceRole',service='iam') as (accepted,release):
        process,_,_=emulator(executable=os.environ['AWS_MOCK_ELASTICACHE_BINARY'])
        assert accepted.wait(10)
        until(lambda:'ServiceRoleToken' in saved(database,kind)['Local'])
        token=saved(database,kind)['Local']['ServiceRoleToken']
        assert 'ServiceRoleId' not in saved(database,kind)['Local']
        assert count(database,'elasticache_roles')==1
        process.kill();process.wait(timeout=15)
    emulator(executable=os.environ['AWS_MOCK_ELASTICACHE_BINARY'])
    until(lambda:'ServiceRoleId' in saved(database,kind)['Local'])
    assert saved(database,kind)['Local']['ServiceRoleToken']==token
    assert count(state,'iam_cache_roles','released=0')==1
    if kind=='replicationgroup':ready(api,'cache')
    assert redis(node(resource),'GET','saved')==b'before-iam'
    usage(iam,[resource]);remove(api,kind)
    until(lambda:count(database,'elasticache_roles')==0)
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


def test_rbac_validation_and_native_permissions_survive_remote_admission(services):
    from test_elasticache_rbac import users,login
    from test_elasticache_tls import command
    (_,iam,state),(_,api,database)=owners(services)
    error('UserGroupNotFound',make,api=api,kind='replicationgroup',TransitEncryptionEnabled=True,UserGroupIds=['missing'])
    assert not api.describe_cache_clusters()['CacheClusters'] and iam.list_roles()['Roles']==[]
    users(api)
    group=make(api,'replicationgroup',TransitEncryptionEnabled=True,UserGroupIds=['applications'])
    ca=database.with_suffix('.elasticache')/'tls'/'ca.crt'
    with login(node(group),ca) as connection:
        assert command(connection,'SET','app:allowed','value')==b'+OK'
        assert command(connection,'GET','outside:forbidden').startswith(b'-NOPERM')
        assert command(connection,'WAIT','1','5000')==b':1'
    usage(iam,[group]);remove(api,'replicationgroup')
    until(lambda:count(database,'elasticache_roles')==0)
    api.delete_user_group(UserGroupId='applications');api.delete_user(UserId='app');api.delete_user(UserId='disabled')
    assert delete(iam,ROLE)[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('kind',['cluster','replicationgroup'])
def test_account_role_collision_does_not_starve_other_adoptions(services,kind):
    cp,ce,database=services('elasticache','--redis-server',str(runtime()))
    apis=[client(ce,'elasticache',account=a) for a in ['111111111111','222222222222']]
    resources=[make(api,kind) for api in apis]
    for resource in resources:assert redis(node(resource),'SET','kept','isolated')==b'OK'
    cp.kill();cp.wait(timeout=15);_,ie,state=services('iam')
    bad=client(ie,account='111111111111');good=client(ie,account='222222222222')
    bad.create_role(RoleName=ROLE,AssumeRolePolicyDocument='{"Version":"2012-10-17","Statement":[]}')
    services('elasticache','--redis-server',str(runtime()))
    until(lambda:count(state,'iam_cache_roles',"account='222222222222' AND released=0")==1,timeout=4)
    usage(good,[resources[1]])
    assert count(state,'iam_cache_roles',"account='111111111111' AND released=0")==0
    for api,resource in zip(apis,resources):
        assert redis(node(resource),'GET','kept')==b'isolated';remove(api,kind)
    until(lambda:count(database,'elasticache_roles')==0)
    assert delete(good,ROLE)[1]['Status']=='SUCCEEDED';bad.delete_role(RoleName=ROLE)
