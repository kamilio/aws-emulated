import os
import time

from test_elasticache import runtime, create as cluster, redis
from test_elasticache_replication import create, ready, primary, write_and_replicate
from test_elasticache_automatic import window, backups, edit
from test_elasticache_final_snapshot import documents, gone
from test_elasticache_snapshots import snapshot
from test_elasticache_rbac import users, login
from test_elasticache_tls import command
from test_ec2_acls import failure
from test_sns import client


def select(api,name,**extra):
    ready(api)
    return api.modify_replication_group(ReplicationGroupId='replicated',ApplyImmediately=True,SnapshottingClusterId=name,**extra)['ReplicationGroup']


def test_replica_daily_source_with_tls_rbac_and_primary_manual_final_backups(emulator):
    binary=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process,endpoint,database=emulator('--redis-server',str(runtime()),executable=binary)
    api=client(endpoint,'elasticache');users(api)
    create(api,NumCacheClusters=2,TransitEncryptionEnabled=True,UserGroupIds=['applications'])
    group=ready(api);members=group['NodeGroups'][0]['NodeGroupMembers']
    replica=next(m['CacheClusterId'] for m in members if m['CurrentRole']=='replica')
    zone=next(m['PreferredAvailabilityZone'] for m in members if m['CurrentRole']=='primary')
    ca=database.with_suffix('.elasticache')/'tls'/'ca.crt'
    with login(group['NodeGroups'][0]['PrimaryEndpoint'],ca) as connection:
        assert command(connection,'SET','app:key','replica-backup')==b'+OK'
        assert command(connection,'WAIT','1','5000')==b':1'
    assert select(api,replica.upper(),SnapshotRetentionLimit=1,SnapshotWindow=window())['SnapshottingClusterId']==replica
    saved=backups(api,1)[0]
    assert saved['NodeSnapshots'][0]['CacheClusterId']==replica
    configured=api.describe_snapshots(SnapshotName=saved['SnapshotName'],ShowNodeGroupConfig=True)['Snapshots'][0]
    assert configured['NodeSnapshots'][0]['NodeGroupConfiguration']['PrimaryAvailabilityZone']==zone
    process.kill();process.wait(timeout=15);emulator(executable=binary)
    assert ready(api)['SnapshottingClusterId']==replica
    target=cluster(api,'restored',SnapshotName=saved['SnapshotName'])
    assert redis(target['CacheNodes'][0]['Endpoint'],'GET','app:key')==b'replica-backup'
    api.delete_cache_cluster(CacheClusterId='restored')
    api.create_snapshot(SnapshotName='manual',ReplicationGroupId='replicated')
    assert snapshot(api,'manual')['NodeSnapshots'][0]['CacheClusterId']==primary(ready(api))
    api.delete_replication_group(ReplicationGroupId='replicated',FinalSnapshotIdentifier='final');gone(api,'group');backups(api,0)
    assert snapshot(api,'final')['NodeSnapshots'][0]['CacheClusterId']==primary(group)
    for name in ['manual','final']:api.delete_snapshot(SnapshotName=name)
    api.delete_user_group(UserGroupId='applications');api.delete_user(UserId='app');api.delete_user(UserId='disabled')


def test_selected_member_persists_through_failover_and_falls_back_after_removal(emulator):
    binary=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process,endpoint,database=emulator('--redis-server',str(runtime()),executable=binary)
    api=client(endpoint,'elasticache');create(api,NumCacheClusters=2)
    group=ready(api);old=primary(group)
    select(api,old)
    api.test_failover(ReplicationGroupId='replicated',NodeGroupId='0001');group=ready(api,previous=old)
    current=primary(group);assert group['SnapshottingClusterId']==old
    write_and_replicate(group['NodeGroups'][0]['PrimaryEndpoint'],'after-failover',replicas=1)
    select(api,old,SnapshotRetentionLimit=1,SnapshotWindow=window());saved=backups(api,1)[0]
    assert saved['NodeSnapshots'][0]['CacheClusterId']==old
    process.kill();process.wait(timeout=15);process,_,_=emulator(executable=binary)
    assert ready(api)['SnapshottingClusterId']==old
    api.increase_replica_count(ReplicationGroupId='replicated',NewReplicaCount=2,ApplyImmediately=True);group=ready(api)
    assert group['SnapshottingClusterId']==old
    api.decrease_replica_count(ReplicationGroupId='replicated',ReplicasToRemove=[old],ApplyImmediately=True)
    group=ready(api);assert group['SnapshottingClusterId']==current
    assert old not in group['MemberClusters']
    process.kill();process.wait(timeout=15)
    edit(database,'replicationgroup','replicated',lambda d:d['Local'].pop('LastAutomaticWindow'))
    emulator(executable=binary);ready(api)
    assert next(s for s in backups(api,2) if s['SnapshotName']!=saved['SnapshotName'])['NodeSnapshots'][0]['CacheClusterId']==current
    api.delete_replication_group(ReplicationGroupId='replicated');gone(api,'group');backups(api,0)


def test_selection_rejects_foreign_missing_and_empty_members_atomically(emulator):
    _,endpoint,_=emulator('--redis-server',str(runtime()),executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api=client(endpoint,'elasticache');create(api,NumCacheClusters=2);group=ready(api)
    cluster(api,'unrelated')
    for name,code in [('unrelated','InvalidParameterValue'),('missing','CacheClusterNotFound'),('','InvalidParameterValue')]:
        failure(code,select,api=api,name=name,SnapshotRetentionLimit=2)
        observed=ready(api)
        assert observed['SnapshotRetentionLimit']==0
        assert observed['SnapshottingClusterId']==group['SnapshottingClusterId']
        assert all(c['SnapshotRetentionLimit']==0 for c in api.describe_cache_clusters()['CacheClusters'])
    api.delete_cache_cluster(CacheClusterId='unrelated');api.delete_replication_group(ReplicationGroupId='replicated')


def test_pending_replica_capture_blocks_removal_and_stays_bound_on_source_change(emulator):
    binary=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process,endpoint,database=emulator('--redis-server',str(runtime()),executable=binary)
    api=client(endpoint,'elasticache');create(api,NumCacheClusters=3);group=ready(api)
    writer=group['NodeGroups'][0]['PrimaryEndpoint'];write_and_replicate(writer,'original-source')
    replica=next(m for m in group['NodeGroups'][0]['NodeGroupMembers'] if m['CurrentRole']=='replica')
    old=replica['CacheClusterId']
    assert redis(replica['ReadEndpoint'],'ACL','SETUSER','default','-save')==b'OK'
    select(api,old,SnapshotRetentionLimit=1,SnapshotWindow=window())
    deadline=time.monotonic()+20
    while not documents(database,'snapshot'):
        assert time.monotonic()<deadline;time.sleep(.1)
    saved=documents(database,'snapshot')[0];assert saved['SnapshotStatus']=='creating'
    failure('InvalidCacheClusterState',api.decrease_replica_count,ReplicationGroupId='replicated',ReplicasToRemove=[old],ApplyImmediately=True)
    assert set(ready(api)['MemberClusters'])==set(group['MemberClusters'])
    select(api,primary(group))
    process.kill();process.wait(timeout=15);emulator(executable=binary);ready(api)
    saved=backups(api,1)[0];assert saved['NodeSnapshots'][0]['CacheClusterId']==old
    target=cluster(api,'restored',SnapshotName=saved['SnapshotName'])
    assert redis(target['CacheNodes'][0]['Endpoint'],'GET','durable')==b'original-source'
    api.delete_cache_cluster(CacheClusterId='restored')
    api.delete_replication_group(ReplicationGroupId='replicated');gone(api,'group');backups(api,0)
