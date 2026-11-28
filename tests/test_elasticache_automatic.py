import datetime as dt
import json
import os
import sqlite3
import time

import pytest
from test_elasticache import runtime, create as cluster, redis
from test_elasticache_replication import create, ready, primary
from test_elasticache_snapshots import snapshot
from test_elasticache_final_snapshot import make, remove, gone, documents
from test_ec2_acls import failure
from test_sns import client


def window(active=True):
    now=dt.datetime.now(dt.timezone.utc)
    start=now-dt.timedelta(minutes=30) if active else now+dt.timedelta(hours=2)
    return start.strftime('%H:%M')+'-'+(start+dt.timedelta(hours=1)).strftime('%H:%M')


def modify(api,kind,**extra):
    if kind=='cluster': return api.modify_cache_cluster(CacheClusterId='cache',ApplyImmediately=True,**extra)['CacheCluster']
    ready(api)
    return api.modify_replication_group(ReplicationGroupId='replicated',ApplyImmediately=True,**extra)['ReplicationGroup']


def backups(api,count):
    deadline=time.monotonic()+30
    while True:
        result=api.describe_snapshots(SnapshotSource='automated')['Snapshots']
        if len(result)==count and all(s['SnapshotStatus']=='available' for s in result):return result
        assert time.monotonic()<deadline,result
        time.sleep(.1)


def edit(database,kind,name,change):
    with sqlite3.connect(database) as db:
        doc=json.loads(db.execute('SELECT document FROM elasticache_resources WHERE kind=? AND name=?',[kind,name]).fetchone()[0])
        change(doc)
        db.execute('UPDATE elasticache_resources SET document=? WHERE kind=? AND name=?',[json.dumps(doc),kind,name])


def age(doc,days):
    doc['NodeSnapshots'][0]['SnapshotCreateTime']=(dt.datetime.now(dt.timezone.utc)-dt.timedelta(days=days)).isoformat()


@pytest.mark.parametrize('kind',['cluster','group'])
def test_automatic_data_copy_restart_disable_expiry_and_final_backup(emulator,kind):
    binary=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process,endpoint,database=emulator('--redis-server',str(runtime()),executable=binary)
    api=client(endpoint,'elasticache');node=make(api,kind)
    assert redis(node,'SET','key','daily-data')==b'OK'
    if kind=='group':
        old=primary(ready(api));api.test_failover(ReplicationGroupId='replicated',NodeGroupId='0001');node=ready(api,previous=old)['NodeGroups'][0]['PrimaryEndpoint']
        assert redis(node,'SET','key','daily-data')==b'OK'
    source=api.describe_cache_clusters()['CacheClusters'][0] if kind=='cluster' else ready(api)
    api.add_tags_to_resource(ResourceName=source['ARN'],Tags=[{'Key':'backup','Value':'automatic'}])
    doc=modify(api,kind,SnapshotRetentionLimit=2,SnapshotWindow=window())
    assert doc['SnapshotRetentionLimit']==2
    for member in api.describe_cache_clusters()['CacheClusters']:assert member['SnapshotRetentionLimit']==2
    saved=backups(api,1)[0]
    assert saved['SnapshotRetentionLimit']==2
    if kind=='group':assert saved['NodeSnapshots'][0]['CacheClusterId']==primary(ready(api))
    assert api.list_tags_for_resource(ResourceName=saved['ARN'])['TagList']==[{'Key':'backup','Value':'automatic'}]
    api.copy_snapshot(SourceSnapshotName=saved['SnapshotName'],TargetSnapshotName='kept');snapshot(api,'kept')
    restored=cluster(api,'restored',SnapshotName=saved['SnapshotName'])
    assert redis(restored['CacheNodes'][0]['Endpoint'],'GET','key')==b'daily-data'
    api.delete_cache_cluster(CacheClusterId='restored')
    process.kill();process.wait(timeout=15);process,_,_=emulator(executable=binary)
    assert backups(api,1)[0]['SnapshotName']==saved['SnapshotName']
    assert modify(api,kind,SnapshotRetentionLimit=0)['SnapshotRetentionLimit']==0
    process.kill();process.wait(timeout=15)
    edit(database,'snapshot',saved['SnapshotName'],lambda d:age(d,3))
    edit(database,'snapshot','kept',lambda d:age(d,40))
    process,_,_=emulator(executable=binary);backups(api,0)
    assert snapshot(api,'kept')['SnapshotSource']=='manual'
    # Expiry did not delete the independent manual copy or schedule a new backup.
    modify(api,kind,SnapshotRetentionLimit=1)
    process.kill();process.wait(timeout=15)
    key='cache' if kind=='cluster' else 'replicated'
    resource='cluster' if kind=='cluster' else 'replicationgroup'
    edit(database,resource,key,lambda d:d['Local'].pop('LastAutomaticWindow'))
    process,_,_=emulator(executable=binary);backups(api,1)
    remove(api,kind,FinalSnapshotIdentifier='final');gone(api,kind);backups(api,0)
    assert {s['SnapshotName'] for s in api.describe_snapshots()['Snapshots']}=={'final','kept'}
    for name in ['final','kept']:api.delete_snapshot(SnapshotName=name)


@pytest.mark.parametrize('kind',['cluster','group'])
def test_automatic_window_validation_and_update_are_atomic(emulator,kind):
    _,endpoint,_=emulator('--redis-server',str(runtime()),executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api=client(endpoint,'elasticache');make(api,kind)
    for days in [-1,36]:
        failure('InvalidParameterValue',modify,api=api,kind=kind,SnapshotRetentionLimit=days,SnapshotWindow=window())
    for value in ['24:00-01:00','01:00-01:59','00:00-00:00','23:30-00:00']:
        failure('InvalidParameterValue',modify,api=api,kind=kind,SnapshotRetentionLimit=1,SnapshotWindow=value)
    assert all(d['SnapshotRetentionLimit']==0 for d in api.describe_cache_clusters()['CacheClusters'])
    outside=window(False)
    modify(api,kind,SnapshotRetentionLimit=35,SnapshotWindow=outside)
    time.sleep(1)
    assert not api.describe_snapshots()['Snapshots']
    modify(api,kind,SnapshotWindow=window());backups(api,1)
    remove(api,kind);gone(api,kind);backups(api,0)


@pytest.mark.parametrize('kind',['cluster','group'])
def test_accepted_automatic_capture_recovers_without_duplicate_after_restart(emulator,kind):
    binary=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process,endpoint,database=emulator('--redis-server',str(runtime()),executable=binary)
    api=client(endpoint,'elasticache');node=make(api,kind)
    assert redis(node,'SET','key','durable')==b'OK'
    # Reject SAVE while keeping topology probes and application traffic usable.
    assert redis(node,'ACL','SETUSER','default','-save')==b'OK'
    modify(api,kind,SnapshotRetentionLimit=1,SnapshotWindow=window())
    deadline=time.monotonic()+20
    while not documents(database,'snapshot'):
        assert time.monotonic()<deadline;time.sleep(.1)
    saved=documents(database,'snapshot')[0]
    assert saved['SnapshotStatus']=='creating'
    process.kill();process.wait(timeout=15)
    # Startup rebuilds the cache's configured ACL and retries the accepted SAVE.
    emulator(executable=binary)
    result=backups(api,1)[0];assert result['SnapshotName']==saved['SnapshotName']
    restored=cluster(api,'restored',SnapshotName=result['SnapshotName'])
    assert redis(restored['CacheNodes'][0]['Endpoint'],'GET','key')==b'durable'
    api.delete_cache_cluster(CacheClusterId='restored');remove(api,kind);gone(api,kind);backups(api,0)


def test_expiry_waits_for_pending_copy_and_restore_then_releases_archives(emulator):
    binary=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process,endpoint,database=emulator('--redis-server',str(runtime()),executable=binary)
    api=client(endpoint,'elasticache');node=make(api,'cluster')
    redis(node,'SET','key','protected')
    modify(api,'cluster',SnapshotRetentionLimit=1,SnapshotWindow=window());saved=backups(api,1)[0]
    api.copy_snapshot(SourceSnapshotName=saved['SnapshotName'],TargetSnapshotName='kept');snapshot(api,'kept')
    cluster(api,'restore-pending',SnapshotName=saved['SnapshotName'])
    modify(api,'cluster',SnapshotRetentionLimit=0)
    process.kill();process.wait(timeout=15)
    original=next(s for s in documents(database,'snapshot') if s['SnapshotName']==saved['SnapshotName'])
    copy=next(s for s in documents(database,'snapshot') if s['SnapshotName']=='kept')
    edit(database,'snapshot',saved['SnapshotName'],lambda d:age(d,2))
    edit(database,'snapshot','kept',lambda d:d.update(SnapshotStatus='creating'))
    (database.with_suffix('.elasticache')/copy['Local']['Id']/'snapshot.rdb').unlink()
    def pending(d):
        d['CacheClusterStatus']='failed';d['Local']['Initialized']=False
        d['Local']['RestoreSnapshotId']=original['Local']['Id']
    edit(database,'cluster','restore-pending',pending)
    emulator(executable=binary);snapshot(api,'kept')
    assert backups(api,1)[0]['SnapshotName']==saved['SnapshotName']
    api.delete_cache_cluster(CacheClusterId='restore-pending');backups(api,0)
    target=cluster(api,'restored',SnapshotName='kept')
    assert redis(target['CacheNodes'][0]['Endpoint'],'GET','key')==b'protected'
    api.delete_cache_cluster(CacheClusterId='restored');remove(api,'cluster');api.delete_snapshot(SnapshotName='kept')


def test_tls_rbac_automatic_capture_survives_scaling_and_retention_reduction(emulator):
    from test_elasticache_rbac import users, login
    from test_elasticache_tls import command
    binary=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process,endpoint,database=emulator('--redis-server',str(runtime()),executable=binary)
    api=client(endpoint,'elasticache');users(api)
    create(api,NumCacheClusters=2,TransitEncryptionEnabled=True,UserGroupIds=['applications'])
    ca=database.with_suffix('.elasticache')/'tls'/'ca.crt'
    with login(ready(api)['NodeGroups'][0]['PrimaryEndpoint'],ca) as connection:
        assert command(connection,'SET','app:key','private-backup')==b'+OK'
    modify(api,'group',SnapshotRetentionLimit=2,SnapshotWindow=window());saved=backups(api,1)[0]
    api.increase_replica_count(ReplicationGroupId='replicated',NewReplicaCount=2,ApplyImmediately=True);ready(api)
    assert len(api.describe_cache_clusters()['CacheClusters'])==3
    assert all(c['SnapshotRetentionLimit']==2 for c in api.describe_cache_clusters()['CacheClusters'])
    target=cluster(api,'restored',SnapshotName=saved['SnapshotName'])
    assert redis(target['CacheNodes'][0]['Endpoint'],'GET','app:key')==b'private-backup'
    api.delete_cache_cluster(CacheClusterId='restored')
    process.kill();process.wait(timeout=15)
    edit(database,'snapshot',saved['SnapshotName'],lambda d:age(d,1.5))
    emulator(executable=binary);ready(api);assert len(backups(api,1))==1
    modify(api,'group',SnapshotRetentionLimit=1);backups(api,0)
    remove(api,'group');gone(api,'group')
    api.delete_user_group(UserGroupId='applications');api.delete_user(UserId='app');api.delete_user(UserId='disabled')
