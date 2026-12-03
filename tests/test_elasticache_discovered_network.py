"""Native Redis uses independently owned EC2 references without copying its catalog."""
import os
import sqlite3
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest
from test_discovered_logs import services, until
from test_rds import client, error
from test_rds_discovered_network import network, count, intercepted, ipc
from test_elasticache import runtime, create, redis, describe
from test_elasticache_replication import create as replicated, ready, primary, write_and_replicate
from test_service_discovery import publish


def subnet_group(api, ids, name='cache'):
    return api.create_cache_subnet_group(CacheSubnetGroupName=name,CacheSubnetGroupDescription='independent',SubnetIds=ids)['CacheSubnetGroup']


def owner(services):
    process,endpoint,database=services('elasticache','--redis-server',str(runtime()))
    return process,client(endpoint,'elasticache'),database


def test_subnet_validation_scope_metadata_only_changes_and_restart(services,tmp_path):
    target,endpoint,_=services('ec2');ec2=client(endpoint,'ec2')
    source,api,database=owner(services)
    vpc,ids,_=network(ec2);group=subnet_group(api,ids[:2])
    assert group['VpcId']==vpc and 'Local' not in group
    with sqlite3.connect(database) as db:assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='ec2_resources'").fetchone()
    # One availability zone is valid for ElastiCache subnet groups.
    subnet_group(api,[ids[0]],'single');api.delete_cache_subnet_group(CacheSubnetGroupName='single')
    _,other,_=network(ec2,'10.94')
    for selected,code in [([ids[0],ids[0]],'InvalidParameterValue'),([ids[0],other[1]],'InvalidSubnet'),(['subnet-00000000000000000'],'InvalidParameterValue')]:
        error(code,lambda:subnet_group(api,selected,'invalid'))
    for scoped in [client(api.meta.endpoint_url,'elasticache',region='eu-west-1'),client(api.meta.endpoint_url,'elasticache',account='111111111111')]:
        error('InvalidParameterValue',lambda:subnet_group(scoped,ids))
    publish(tmp_path,{'elasticache':api.meta.endpoint_url})
    api.modify_cache_subnet_group(CacheSubnetGroupName='cache',CacheSubnetGroupDescription='offline description')
    error('ServiceDisabled',api.modify_cache_subnet_group,CacheSubnetGroupName='cache',SubnetIds=ids)
    assert len(api.describe_cache_subnet_groups()['CacheSubnetGroups'][0]['Subnets'])==2
    publish(tmp_path,services.endpoints)
    for name,process in [('ec2',target),('elasticache',source)]:
        process.kill();process.wait(timeout=15)
        services(name,*(['--redis-server',str(runtime())] if name=='elasticache' else []))
    assert api.describe_cache_subnet_groups()['CacheSubnetGroups'][0]['CacheSubnetGroupDescription']=='offline description'
    api.modify_cache_subnet_group(CacheSubnetGroupName='cache',SubnetIds=ids)
    api.delete_cache_subnet_group(CacheSubnetGroupName='cache')


@pytest.mark.parametrize('independent',[False,True])
def test_cross_vpc_subnet_errors_preserve_group_and_network_ownership(emulator,services,independent):
    if independent:
        _,endpoint,database=services('ec2')
        _,api,_=owner(services)
    else:
        _,endpoint,database=emulator('--redis-server',str(runtime()))
        api=client(endpoint,'elasticache')
    ec2=client(endpoint,'ec2')
    _,ids,_=network(ec2);_,other,_=network(ec2,'10.94')
    group=subnet_group(api,ids[:2])
    selected=[ids[0],other[0]]
    message=f'Subnets {selected[0]} and {selected[1]} are not in the same VPC.'
    response=error('InvalidSubnet',lambda:subnet_group(api,selected,'invalid'))
    assert response['Error']['Message']==message
    response=error('InvalidSubnet',api.modify_cache_subnet_group,CacheSubnetGroupName='cache',CacheSubnetGroupDescription='must not persist',SubnetIds=selected)
    assert response['Error']['Message']==message
    assert api.describe_cache_subnet_groups()['CacheSubnetGroups']==[group]
    request={'token':str(uuid.uuid4()),'owner':group['ARN'].replace(':subnetgroup:',':cluster:'),'subnets':selected,'groups':[]}
    response=ipc(endpoint,'AcquireCacheNetwork',request,account=group['ARN'].split(':')[4])
    assert response.status_code==400 and response.json()['__type']=='InvalidSubnet',response.text
    assert count(database,'ec2_cache_networks')==0


def test_subnet_lookup_rechecks_replacement_and_preserves_tags(services,tmp_path):
    _,endpoint,_=services('ec2');ec2=client(endpoint,'ec2')
    _,api,database=owner(services);_,ids,_=network(ec2);group=subnet_group(api,ids[:2])
    with intercepted(services,tmp_path,'DescribeSubnets') as (accepted,release),ThreadPoolExecutor() as pool:
        future=pool.submit(api.modify_cache_subnet_group,CacheSubnetGroupName='cache',SubnetIds=ids)
        assert accepted.wait(5)
        api.add_tags_to_resource(ResourceName=group['ARN'],Tags=[{'Key':'during','Value':'lookup'}])
        release.set();future.result(timeout=10)
    assert api.list_tags_for_resource(ResourceName=group['ARN'])['TagList']==[{'Key':'during','Value':'lookup'}]
    with intercepted(services,tmp_path,'DescribeSubnets') as (accepted,release),ThreadPoolExecutor() as pool:
        future=pool.submit(api.modify_cache_subnet_group,CacheSubnetGroupName='cache',SubnetIds=ids[:2])
        assert accepted.wait(5)
        api.delete_cache_subnet_group(CacheSubnetGroupName='cache')
        publish(tmp_path,services.endpoints);subnet_group(api,ids)
        release.set();error('InvalidParameterValue',lambda:future.result(timeout=10))
    assert len(api.describe_cache_subnet_groups()['CacheSubnetGroups'][0]['Subnets'])==3


def test_standalone_native_cache_owns_network_and_cleans_up_after_outage(services):
    target,endpoint,ec2db=services('ec2');ec2=client(endpoint,'ec2')
    source,api,database=owner(services);_,ids,sg=network(ec2);subnet_group(api,ids[:2])
    cache=create(api,CacheSubnetGroupName='cache',SecurityGroupIds=[sg]);node=cache['CacheNodes'][0]['Endpoint']
    assert redis(node,'SET','saved','durable')==b'OK'
    error('DependencyViolation',ec2.delete_subnet,SubnetId=ids[0]);error('DependencyViolation',ec2.delete_security_group,GroupId=sg)
    target.kill();target.wait(timeout=15)
    assert redis(node,'GET','saved')==b'durable'
    error('InternalError',lambda:create(api,'outage',CacheSubnetGroupName='cache',SecurityGroupIds=[sg]))
    source.kill();source.wait(timeout=15);owner(services)
    assert redis(node,'GET','saved')==b'durable'
    api.delete_cache_cluster(CacheClusterId='cache')
    assert not api.describe_cache_clusters()['CacheClusters']
    services('ec2');until(lambda:count(database,'elasticache_networks')==0)
    assert count(ec2db,'ec2_cache_networks','released=0')==0
    ec2.delete_security_group(GroupId=sg);ec2.delete_subnet(SubnetId=ids[0])


def test_replica_scaling_failover_and_restart_share_one_network_reservation(services):
    target,endpoint,ec2db=services('ec2');ec2=client(endpoint,'ec2')
    source,api,database=owner(services);_,ids,sg=network(ec2);subnet_group(api,ids[:2])
    replicated(api,NumCacheClusters=2,CacheSubnetGroupName='cache',SecurityGroupIds=[sg])
    group=ready(api);writer=group['NodeGroups'][0]['PrimaryEndpoint'];previous=primary(group)
    write_and_replicate(writer,'before',replicas=1)
    assert count(ec2db,'ec2_cache_networks','released=0')==1
    target.kill();target.wait(timeout=15)
    api.increase_replica_count(ReplicationGroupId='replicated',NewReplicaCount=3,ApplyImmediately=True)
    ready(api);write_and_replicate(writer,'expanded',replicas=3)
    api.test_failover(ReplicationGroupId='replicated',NodeGroupId='0001')
    group=ready(api,previous=previous)
    api.decrease_replica_count(ReplicationGroupId='replicated',NewReplicaCount=1,ApplyImmediately=True)
    ready(api);write_and_replicate(writer,'scaled',replicas=1)
    source.kill();source.wait(timeout=15);owner(services);services('ec2')
    ready(api);assert redis(writer,'GET','durable')==b'scaled'
    error('DependencyViolation',ec2.delete_security_group,GroupId=sg)
    assert count(ec2db,'ec2_cache_networks','released=0')==1
    api.delete_replication_group(ReplicationGroupId='replicated')
    until(lambda:count(database,'elasticache_networks')==0)
    ec2.delete_security_group(GroupId=sg);ec2.delete_subnet(SubnetId=ids[0])


@pytest.mark.parametrize('kind',['cluster','replicationgroup'])
@pytest.mark.parametrize('fault',['lost','wrong','commit','crash'])
def test_failed_creation_does_not_leak_network_references(services,tmp_path,kind,fault):
    _,endpoint,ec2db=services('ec2');ec2=client(endpoint,'ec2')
    source,api,database=owner(services);_,ids,sg=network(ec2);subnet_group(api,ids[:2])
    call=(lambda:create(api,CacheSubnetGroupName='cache',SecurityGroupIds=[sg])) if kind=='cluster' else (lambda:replicated(api,CacheSubnetGroupName='cache',SecurityGroupIds=[sg]))
    if fault=='commit':
        with sqlite3.connect(database) as db:db.execute(f"CREATE TRIGGER fail_creation BEFORE INSERT ON elasticache_resources WHEN NEW.kind='{kind}' BEGIN SELECT RAISE(FAIL,'injected'); END")
        error('InternalError',call)
        with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_creation')
    else:
        with intercepted(services,tmp_path,'AcquireCacheNetwork','delay' if fault=='crash' else fault) as (accepted,release),ThreadPoolExecutor() as pool:
            future=pool.submit(call);assert accepted.wait(5)
            if fault=='crash':source.kill();source.wait(timeout=15);release.set()
            with pytest.raises(Exception):future.result(timeout=10)
        if fault=='crash':owner(services)
    until(lambda:count(database,'elasticache_networks')==0)
    assert count(ec2db,'ec2_cache_networks','released=0')==0
    assert not api.describe_cache_clusters()['CacheClusters'] and not api.describe_replication_groups()['ReplicationGroups']
    ec2.delete_security_group(GroupId=sg)


def test_creation_rechecks_subnet_group_after_reservation(services,tmp_path):
    _,endpoint,ec2db=services('ec2');ec2=client(endpoint,'ec2')
    _,api,database=owner(services);_,ids,sg=network(ec2);subnet_group(api,ids[:2])
    with intercepted(services,tmp_path,'AcquireCacheNetwork') as (accepted,release),ThreadPoolExecutor() as pool:
        future=pool.submit(create,api,CacheSubnetGroupName='cache',SecurityGroupIds=[sg]);assert accepted.wait(5)
        publish(tmp_path,services.endpoints)
        api.modify_cache_subnet_group(CacheSubnetGroupName='cache',SubnetIds=ids)
        release.set();error('InvalidParameterValue',lambda:future.result(timeout=10))
    until(lambda:count(database,'elasticache_networks')==0)
    assert not api.describe_cache_clusters()['CacheClusters']
    assert count(ec2db,'ec2_cache_networks','released=0')==0


@pytest.mark.parametrize('fault',['destination','source','wrong-ack'])
def test_network_cleanup_retries_failed_writes_and_acknowledgements(services,tmp_path,fault):
    _,endpoint,ec2db=services('ec2');ec2=client(endpoint,'ec2')
    source,api,database=owner(services);_,ids,sg=network(ec2);subnet_group(api,ids[:2]);create(api,CacheSubnetGroupName='cache',SecurityGroupIds=[sg])
    if fault=='wrong-ack':
        with intercepted(services,tmp_path,'ReleaseCacheNetwork','wrong'):
            api.delete_cache_cluster(CacheClusterId='cache');assert count(database,'elasticache_networks')==1
    else:
        path=ec2db if fault=='destination' else database
        statement='BEFORE UPDATE OF released ON ec2_cache_networks' if fault=='destination' else 'BEFORE DELETE ON elasticache_networks'
        with sqlite3.connect(path) as db:db.execute(f"CREATE TRIGGER fail_release {statement} BEGIN SELECT RAISE(FAIL,'injected'); END")
        api.delete_cache_cluster(CacheClusterId='cache');assert count(database,'elasticache_networks')==1
        if fault=='destination':error('DependencyViolation',ec2.delete_security_group,GroupId=sg)
        with sqlite3.connect(path) as db:db.execute('DROP TRIGGER fail_release')
    source.kill();source.wait(timeout=15);owner(services)
    until(lambda:count(database,'elasticache_networks')==0)
    ec2.delete_security_group(GroupId=sg)


def test_receipt_scope_replay_and_release_before_acquisition(services):
    process,endpoint,database=services('ec2');ec2=client(endpoint,'ec2',account='123456789012')
    _,ids,sg=network(ec2)
    request={'token':str(uuid.uuid4()),'owner':'arn:aws:elasticache:us-east-1:123456789012:cluster:cache','subnets':ids[:2],'groups':[sg]}
    original=ipc(endpoint,'AcquireCacheNetwork',request);assert original.status_code==200,original.text
    assert ipc(endpoint,'AcquireCacheNetwork',dict(request,groups=[])).status_code==400
    assert ipc(endpoint,'AcquireCacheNetwork',request,account='111111111111').status_code==400
    process.kill();process.wait(timeout=15);services('ec2')
    assert ipc(endpoint,'AcquireCacheNetwork',request).json()==original.json()
    assert ipc(endpoint,'ReleaseCacheNetwork',{'token':request['token']}).json()['released']
    assert ipc(endpoint,'AcquireCacheNetwork',request).status_code==400
    request['token']=str(uuid.uuid4());assert ipc(endpoint,'ReleaseCacheNetwork',{'token':request['token']}).status_code==200
    assert ipc(endpoint,'AcquireCacheNetwork',request).status_code==400
    assert count(database,'ec2_cache_networks','released=0')==0


def test_snapshot_restore_and_failed_final_snapshot_keep_network_ownership(services):
    from test_elasticache_snapshots import snapshot
    from test_elasticache_final_snapshot import gone
    _,endpoint,ec2db=services('ec2');ec2=client(endpoint,'ec2')
    _,api,database=owner(services);_,ids,sg=network(ec2);subnet_group(api,ids[:2])
    cache=create(api,CacheSubnetGroupName='cache',SecurityGroupIds=[sg]);node=cache['CacheNodes'][0]['Endpoint']
    assert redis(node,'SET','saved','snapshot')==b'OK'
    api.create_snapshot(SnapshotName='backup',CacheClusterId='cache');snapshot(api,'backup')
    replicated(api,NumCacheClusters=2,SnapshotName='backup',CacheSubnetGroupName='cache',SecurityGroupIds=[sg])
    writer=ready(api)['NodeGroups'][0]['PrimaryEndpoint'];assert redis(writer,'GET','saved')==b'snapshot'
    api.delete_cache_cluster(CacheClusterId='cache')
    error('DependencyViolation',ec2.delete_subnet,SubnetId=ids[0])
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER fail_final BEFORE UPDATE ON elasticache_resources WHEN NEW.kind='snapshot' AND json_extract(NEW.document,'$.SnapshotStatus')='available' BEGIN SELECT RAISE(FAIL,'injected'); END")
    error('InternalError',api.delete_replication_group,ReplicationGroupId='replicated',FinalSnapshotIdentifier='final')
    error('DependencyViolation',ec2.delete_security_group,GroupId=sg)
    assert count(ec2db,'ec2_cache_networks','released=0')==1
    with sqlite3.connect(database) as db:db.execute('DROP TRIGGER fail_final')
    gone(api,'replicationgroup');snapshot(api,'final')
    until(lambda:count(database,'elasticache_networks')==0)
    ec2.delete_security_group(GroupId=sg)


def test_security_groups_and_failed_admission_leave_no_partial_references(services):
    _,endpoint,ec2db=services('ec2');ec2=client(endpoint,'ec2')
    _,api,database=owner(services);_,ids,sg=network(ec2);subnet_group(api,ids[:2])
    _,_,other=network(ec2,'10.94')
    for groups in [[other],[sg,sg],['sg-00000000000000000']]:
        error('InvalidParameterValue',lambda:create(api,CacheSubnetGroupName='cache',SecurityGroupIds=groups))
    with sqlite3.connect(ec2db) as db:db.execute("CREATE TRIGGER fail_admission BEFORE INSERT ON ec2_cache_networks WHEN NEW.released=0 BEGIN SELECT RAISE(FAIL,'injected'); END")
    error('InternalError',lambda:create(api,CacheSubnetGroupName='cache',SecurityGroupIds=[sg]))
    with sqlite3.connect(ec2db) as db:db.execute('DROP TRIGGER fail_admission')
    until(lambda:count(database,'elasticache_networks')==0)
    assert not api.describe_cache_clusters()['CacheClusters']
    assert count(ec2db,'ec2_cache_networks','released=0')==0


def test_remote_binding_survives_adding_ec2_and_does_not_protect_local_collisions(services,emulator,tmp_path):
    binary=os.environ.get('AWS_MOCK_CACHE_EC2_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_CACHE_EC2_BINARY')
    _,endpoint,ec2db=services('ec2');ec2=client(endpoint,'ec2')
    process,endpoint,database=emulator('--redis-server',str(runtime()),'--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_ELASTICACHE_BINARY']);api=client(endpoint,'elasticache')
    _,ids,sg=network(ec2);subnet_group(api,ids[:2])
    process.terminate();process.wait(timeout=15)
    _,endpoint,_=emulator(executable=binary);api=client(endpoint,'elasticache')
    cache=create(api,CacheSubnetGroupName='cache',SecurityGroupIds=[sg]);assert redis(cache['CacheNodes'][0]['Endpoint'],'PING')==b'PONG'
    # A newly created group follows the retained local catalog, not a fallback lookup.
    error('InvalidParameterValue',lambda:subnet_group(api,ids[:2],'local-missing'))
    with sqlite3.connect(ec2db) as db:
        columns=[r[1] for r in db.execute('PRAGMA table_info(ec2_resources)')]
        row=db.execute('SELECT * FROM ec2_resources WHERE id=?',[sg]).fetchone()
    with sqlite3.connect(database) as db:db.execute(f"INSERT INTO ec2_resources({','.join(columns)}) VALUES({','.join('?' for _ in columns)})",row)
    client(endpoint,'ec2').delete_security_group(GroupId=sg)
    error('DependencyViolation',ec2.delete_security_group,GroupId=sg)
    api.delete_cache_cluster(CacheClusterId='cache')


def test_legacy_local_binding_survives_removing_ec2(services,emulator,tmp_path):
    binary=os.environ.get('AWS_MOCK_CACHE_EC2_BINARY')
    if not binary:pytest.skip('Set AWS_MOCK_CACHE_EC2_BINARY')
    process,endpoint,database=emulator('--redis-server',str(runtime()),executable=binary)
    api=client(endpoint,'elasticache');_,ids,sg=network(client(endpoint,'ec2'));subnet_group(api,ids[:2])
    with sqlite3.connect(database) as db:db.execute("UPDATE elasticache_resources SET document=json_remove(document,'$.Local') WHERE kind='subnetgroup'")
    services('ec2');process.terminate();process.wait(timeout=15)
    process,endpoint,_=emulator('--redis-server',str(runtime()),'--service-endpoints',str(tmp_path/'endpoints.json'),executable=os.environ['AWS_MOCK_ELASTICACHE_BINARY']);api=client(endpoint,'elasticache')
    cache=create(api,CacheSubnetGroupName='cache',SecurityGroupIds=[sg]);assert redis(cache['CacheNodes'][0]['Endpoint'],'SET','local','preserved')==b'OK'
    assert count(database,'elasticache_networks')==0
    api.delete_cache_cluster(CacheClusterId='cache')
