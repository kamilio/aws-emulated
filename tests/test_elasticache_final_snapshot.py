import json
import os
import shutil
import signal
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_elasticache import runtime, create as cluster, redis
from test_elasticache_replication import create, ready, primary
from test_elasticache_rbac import users, login
from test_elasticache_tls import connect, command
from test_elasticache_snapshots import snapshot
from test_ec2_acls import failure
from test_sns import client


def make(api,kind):
    if kind=='cluster': return cluster(api)['CacheNodes'][0]['Endpoint']
    create(api,NumCacheClusters=2)
    return ready(api)['NodeGroups'][0]['PrimaryEndpoint']


def remove(api,kind,**extra):
    if kind=='cluster': return api.delete_cache_cluster(CacheClusterId='cache',**extra)['CacheCluster']
    return api.delete_replication_group(ReplicationGroupId='replicated',**extra)['ReplicationGroup']


def status(api,kind):
    if kind=='cluster': return api.describe_cache_clusters(CacheClusterId='cache')['CacheClusters'][0]['CacheClusterStatus']
    return api.describe_replication_groups(ReplicationGroupId='replicated')['ReplicationGroups'][0]['Status']


def gone(api,kind):
    deadline=time.monotonic()+30
    while True:
        try: status(api,kind)
        except ClientError as e:
            assert e.response['Error']['Code'] in ['CacheClusterNotFound','ReplicationGroupNotFoundFault']
            return
        assert time.monotonic()<deadline
        time.sleep(.1)


def documents(database,kind='cluster'):
    with sqlite3.connect(database) as db:
        return [json.loads(r[0]) for r in db.execute('SELECT document FROM elasticache_resources WHERE kind=?',[kind])]


def restored(api,name='final',value=b'preserved'):
    doc=cluster(api,'restored',SnapshotName=name)
    assert redis(doc['CacheNodes'][0]['Endpoint'],'GET','key')==value
    api.delete_cache_cluster(CacheClusterId='restored')


def test_standalone_final_snapshot_survives_deletion_and_restart(emulator):
    binary=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process,endpoint,database=emulator('--redis-server',str(runtime()),executable=binary)
    api=client(endpoint,'elasticache');node=make(api,'cluster')
    assert redis(node,'SET','key','preserved')==b'OK'
    result=remove(api,'cluster',FinalSnapshotIdentifier='FINAL')
    assert result['CacheClusterStatus']=='deleting'
    gone(api,'cluster');doc=snapshot(api,'final')
    assert doc['SnapshotSource']=='manual' and doc['CacheClusterId']=='cache'
    process.kill();process.wait(timeout=15);emulator(executable=binary)
    restored(api);api.delete_snapshot(SnapshotName='final')
    assert list(database.with_suffix('.elasticache').iterdir())==[]


def test_rbac_final_group_snapshot_uses_current_primary_after_failover(emulator):
    _,endpoint,database=emulator('--redis-server',str(runtime()),executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api=client(endpoint,'elasticache');users(api)
    create(api,NumCacheClusters=2,TransitEncryptionEnabled=True,UserGroupIds=['applications'])
    group=ready(api);before=primary(group)
    api.test_failover(ReplicationGroupId='replicated',NodeGroupId='0001');group=ready(api,previous=before)
    ca=database.with_suffix('.elasticache')/'tls'/'ca.crt'
    with login(group['NodeGroups'][0]['PrimaryEndpoint'],ca) as connection:
        assert command(connection,'SET','app:key','fresh-primary-data')==b'+OK'
    remove(api,'group',FinalSnapshotIdentifier='final');gone(api,'group')
    doc=snapshot(api,'final')
    assert doc['NodeSnapshots'][0]['CacheClusterId']==primary(group)
    target=cluster(api,'restored',SnapshotName='final')
    assert redis(target['CacheNodes'][0]['Endpoint'],'GET','app:key')==b'fresh-primary-data'
    api.delete_cache_cluster(CacheClusterId='restored');api.delete_snapshot(SnapshotName='final')
    api.delete_user_group(UserGroupId='applications');api.delete_user(UserId='app');api.delete_user(UserId='disabled')


@pytest.mark.parametrize('kind',['cluster','group'])
def test_invalid_final_backup_keeps_live_source_unchanged(emulator,kind):
    _,endpoint,_=emulator('--redis-server',str(runtime()),executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api=client(endpoint,'elasticache');node=make(api,kind)
    assert redis(node,'SET','key','preserved')==b'OK'
    source={'CacheClusterId':'cache'} if kind=='cluster' else {'ReplicationGroupId':'replicated'}
    api.create_snapshot(SnapshotName='occupied',**source);snapshot(api,'occupied')
    for name in ['', 'bad_name', 'x'*256]:
        failure('InvalidParameterValue',remove,api=api,kind=kind,FinalSnapshotIdentifier=name)
    failure('SnapshotAlreadyExistsFault',remove,api=api,kind=kind,FinalSnapshotIdentifier='occupied')
    assert status(api,kind)=='available'
    assert redis(node,'GET','key')==b'preserved'
    assert len(api.describe_snapshots()['Snapshots'])==1
    remove(api,kind);gone(api,kind);api.delete_snapshot(SnapshotName='occupied')


@pytest.mark.parametrize('kind',['cluster','group'])
def test_interrupted_final_backup_resumes_before_deleting_any_node(emulator,kind):
    binary=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process,endpoint,database=emulator('--redis-server',str(runtime()),executable=binary)
    api=client(endpoint,'elasticache');node=make(api,kind)
    assert redis(node,'SET','key','preserved')==b'OK'
    docs=documents(database)
    if kind=='group':
        name=primary(ready(api));source=next(d for d in docs if d['CacheClusterId']==name)
    else:source=docs[0]
    root=database.with_suffix('.elasticache')
    pid=int((root/source['Local']['Id']/'redis.pid').read_text())
    os.kill(pid,signal.SIGSTOP)
    try:
        remove(api,kind,FinalSnapshotIdentifier='final')
        assert status(api,kind)=='deleting'
        if kind=='group':
            assert api.describe_replication_groups()['ReplicationGroups'][0]['NodeGroups'][0]['Status']=='deleting'
        assert api.describe_snapshots(SnapshotName='final')['Snapshots'][0]['SnapshotStatus']=='creating'
        assert all((root/d['Local']['Id']/'appendonlydir/appendonly.aof.manifest').exists() for d in docs)
        failure('InvalidParameterValue',remove,api=api,kind=kind,FinalSnapshotIdentifier='replacement')
        # Omitting the field in a retry must not discard the accepted backup.
        remove(api,kind)
        assert status(api,kind)=='deleting'
        process.kill();process.wait(timeout=15)
    finally:
        try:os.kill(pid,signal.SIGCONT)
        except ProcessLookupError:pass
    emulator(executable=binary);gone(api,kind);snapshot(api,'final')
    assert all(not (root/d['Local']['Id']).exists() for d in docs)
    restored(api);api.delete_snapshot(SnapshotName='final')


def stage_published_delete(database,kind,saved):
    # Persisted checkpoint after publishing the archive, before removing nodes.
    with sqlite3.connect(database) as db:
        rows=db.execute("SELECT kind,name,document FROM elasticache_resources WHERE kind IN ('cluster','replicationgroup')").fetchall()
        for resource,name,raw in rows:
            doc=json.loads(raw)
            if resource=='cluster':doc['CacheClusterStatus']='deleting'
            else:doc['Status']='deleting'
            if resource==('cluster' if kind=='cluster' else 'replicationgroup'):
                doc['Local']['FinalSnapshot']={'Name':'final','Id':saved['Local']['Id']}
            db.execute('UPDATE elasticache_resources SET document=? WHERE kind=? AND name=?',[json.dumps(doc),resource,name])


@pytest.mark.parametrize('kind',['cluster','group'])
def test_published_final_archive_is_immutable_and_must_match_before_cleanup(emulator,kind):
    binary=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process,endpoint,database=emulator('--redis-server',str(runtime()),executable=binary)
    api=client(endpoint,'elasticache');node=make(api,kind)
    assert redis(node,'SET','key','checkpoint')==b'OK'
    source={'CacheClusterId':'cache'} if kind=='cluster' else {'ReplicationGroupId':'replicated'}
    api.create_snapshot(SnapshotName='final',**source);snapshot(api,'final')
    saved=documents(database,'snapshot')[0];assert len(saved['Local']['ArchiveSHA256'])==64
    assert redis(node,'SET','key','later-write')==b'OK'
    docs=documents(database)
    process.kill();process.wait(timeout=15)
    stage_published_delete(database,kind,saved)
    root=database.with_suffix('.elasticache');archive=root/saved['Local']['Id']/'snapshot.rdb'
    held=archive.with_suffix('.held');shutil.copyfile(archive,held)
    archive.write_bytes(b'REDIS')  # Correct header alone must not authorize data deletion.
    emulator(executable=binary)
    assert status(api,kind)=='deleting'
    failure('InvalidSnapshotState',api.delete_snapshot,SnapshotName='final')
    assert all((root/d['Local']['Id']/'appendonlydir/appendonly.aof.manifest').exists() for d in docs)
    held.replace(archive)
    gone(api,kind)
    restored(api,value=b'checkpoint')  # Recovery must not recapture the later write.
    api.delete_snapshot(SnapshotName='final')


def test_group_cleanup_resumes_after_primary_already_removed(emulator):
    binary=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process,endpoint,database=emulator('--redis-server',str(runtime()),executable=binary)
    api=client(endpoint,'elasticache');node=make(api,'group')
    assert redis(node,'SET','key','preserved')==b'OK'
    api.create_snapshot(SnapshotName='final',ReplicationGroupId='replicated');snapshot(api,'final')
    saved=documents(database,'snapshot')[0]
    source=next(d for d in documents(database) if d['CacheClusterId']==primary(ready(api)))
    process.kill();process.wait(timeout=15)
    stage_published_delete(database,'group',saved)
    # The first node was removed successfully before a crash during cleanup.
    deadline=time.monotonic()+10
    pid=int((database.with_suffix('.elasticache')/source['Local']['Id']/'redis.pid').read_text())
    while True:
        try:os.kill(pid,0)
        except ProcessLookupError:break
        assert time.monotonic()<deadline;time.sleep(.05)
    shutil.rmtree(database.with_suffix('.elasticache')/source['Local']['Id'])
    with sqlite3.connect(database) as db:
        db.execute("DELETE FROM elasticache_resources WHERE kind='cluster' AND name=?",[source['CacheClusterId']])
    emulator(executable=binary);gone(api,'group')
    restored(api);api.delete_snapshot(SnapshotName='final')
