import json
import os
import signal
import sqlite3
import time

import pytest
import requests
from test_elasticache import runtime, create as cluster, redis
from test_elasticache_replication import create, ready, primary
from test_elasticache_rbac import users, login, PASSWORD
from test_elasticache_tls import connect, command, TOKEN
from test_ec2_acls import failure
from test_sns import client


def snapshot(api, name):
    deadline = time.monotonic()+30
    while True:
        doc = api.describe_snapshots(SnapshotName=name)['Snapshots'][0]
        if doc['SnapshotStatus'] == 'available': return doc
        assert time.monotonic() < deadline, doc
        time.sleep(.1)


def test_native_snapshot_copy_restore_types_expiration_databases_and_restart(emulator):
    binary = os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process, endpoint, database = emulator('--redis-server', str(runtime()), executable=binary)
    api = client(endpoint, 'elasticache'); users(api)
    create(api, NumCacheClusters=2, TransitEncryptionEnabled=True, UserGroupIds=['applications'])
    group = ready(api); ca = database.with_suffix('.elasticache')/'tls'/'ca.crt'
    payload = bytes(range(256))*2048
    with login(group['NodeGroups'][0]['PrimaryEndpoint'], ca) as connection:
        for args in [('SET','app:key','before'), ('SET','app:binary',payload), ('HSET','app:hash','field','hash-value'),
                     ('LPUSH','app:list','list-value'),('ZADD','app:sorted','5','member'),('XADD','app:stream','*','field','stream-value'),
                     ('XGROUP','CREATE','app:stream','workers','0'),('EVAL',"return #redis.call('XREADGROUP','GROUP','workers','worker-1','COUNT',1,'STREAMS','app:stream','>')",'0'),('SET','app:expired','value','PX','1200'),('SELECT','2'),('SET','app:other-db','second-database'),('SELECT','0')]:
            assert not command(connection,*args).startswith(b'-')
        assert command(connection,'WAIT','1','5000') == b':1'
        assert int(command(connection,'PTTL','app:expired')[1:]) > 0
        captured = api.create_snapshot(SnapshotName='Backup',ReplicationGroupId='replicated',Tags=[{'Key':'kind','Value':'test'}])['Snapshot']
        assert captured['SnapshotName'] == 'backup'
        original = snapshot(api, 'backup')
        assert len(original['NodeSnapshots']) == 1
        assert 'SnapshotCreateTime' in original['NodeSnapshots'][0]
        assert 'NodeGroupConfiguration' not in original['NodeSnapshots'][0]
        assert api.describe_snapshots(SnapshotName='backup',ShowNodeGroupConfig=True)['Snapshots'][0]['NodeSnapshots'][0]['NodeGroupConfiguration']['ReplicaCount'] == 1
        assert command(connection,'SET','app:key','after') == b'+OK'
    api.copy_snapshot(SourceSnapshotName='BACKUP',TargetSnapshotName='copied')
    copied = snapshot(api,'copied')
    assert copied['NodeSnapshots'][0]['SnapshotCreateTime'] == original['NodeSnapshots'][0]['SnapshotCreateTime']
    assert api.list_tags_for_resource(ResourceName=copied['ARN'])['TagList'] == []
    api.delete_snapshot(SnapshotName='backup')
    api.delete_replication_group(ReplicationGroupId='replicated')
    process.kill();process.wait(timeout=15);process,_,_=emulator(executable=binary)
    snapshot(api,'copied'); time.sleep(1.3)
    create(api, name='restored', NumCacheClusters=2, TransitEncryptionEnabled=True, AuthToken=TOKEN, SnapshotName='copied')
    group = ready(api,'restored')
    api.delete_snapshot(SnapshotName='copied')
    # Scaling must not attempt to re-seed from a now-deleted source snapshot.
    api.increase_replica_count(ReplicationGroupId='restored',NewReplicaCount=2,ApplyImmediately=True)
    group = ready(api,'restored')
    def check():
        for member in group['NodeGroups'][0]['NodeGroupMembers']:
            with connect(member['ReadEndpoint'],ca) as connection:
                assert command(connection,'AUTH',PASSWORD).startswith(b'-WRONGPASS')
                assert command(connection,'AUTH',TOKEN) == b'+OK'
                for args, value in [(('GET','app:key'),b'before'),(('GET','app:binary'),payload),
                                    (('HGET','app:hash','field'),b'hash-value'),(('LINDEX','app:list','0'),b'list-value'),
                                    (('ZSCORE','app:sorted','member'),b'5'),(('XLEN','app:stream'),b':1'),(('EVAL',"return redis.call('XPENDING',KEYS[1],'workers')[1]",'1','app:stream'),b':1'),(('GET','app:expired'),None)]:
                    assert command(connection,*args) == value
                assert command(connection,'SELECT','2') == b'+OK'
                assert command(connection,'GET','app:other-db') == b'second-database'
    check()
    with connect(group['NodeGroups'][0]['PrimaryEndpoint'],ca) as connection:
        assert command(connection,'AUTH',TOKEN) == b'+OK'
        assert command(connection,'SET','durable-after-restore','new') == b'+OK'
        assert command(connection,'WAIT','2','5000') == b':2'
    process.kill();process.wait(timeout=15);emulator(executable=binary);group=ready(api,'restored');check()
    with connect(group['NodeGroups'][0]['PrimaryEndpoint'],ca) as connection:
        assert command(connection,'AUTH',TOKEN) == b'+OK'
        assert command(connection,'GET','durable-after-restore') == b'new'
    api.delete_replication_group(ReplicationGroupId='restored')
    api.delete_user_group(UserGroupId='applications');api.delete_user(UserId='app');api.delete_user(UserId='disabled')
    assert {p.name for p in database.with_suffix('.elasticache').iterdir()} == {'tls'}


def test_standalone_snapshot_validation_tags_scope_and_pagination(emulator):
    _, endpoint, database = emulator('--redis-server',str(runtime()),executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api = client(endpoint,'elasticache')
    cache = cluster(api); node = cache['CacheNodes'][0]['Endpoint']
    assert redis(node,'SET','key','value') == b'OK'
    for args in [{},{'CacheClusterId':'cache','ReplicationGroupId':'missing'}]:
        failure('InvalidParameterCombination',api.create_snapshot,SnapshotName='invalid',**args)
    failure('CacheClusterNotFound',api.create_snapshot,SnapshotName='invalid',CacheClusterId='missing')
    failure('InvalidParameterValue',api.create_snapshot,SnapshotName='bad_name',CacheClusterId='cache')
    failure('NotImplemented',api.create_snapshot,SnapshotName='encrypted',CacheClusterId='cache',KmsKeyId='unsupported')
    api.create_snapshot(SnapshotName='base',CacheClusterId='cache')
    doc = snapshot(api,'base')
    api.add_tags_to_resource(ResourceName=doc['ARN'],Tags=[{'Key':'owner','Value':'local'}])
    api.copy_snapshot(SourceSnapshotName='base',TargetSnapshotName='replacement-tags',Tags=[{'Key':'new','Value':'tag'}])
    copy = snapshot(api,'replacement-tags')
    assert api.list_tags_for_resource(ResourceName=copy['ARN'])['TagList'] == [{'Key':'new','Value':'tag'}]
    failure('SnapshotAlreadyExistsFault',api.create_snapshot,SnapshotName='base',CacheClusterId='cache')
    failure('SnapshotNotFoundFault',api.describe_snapshots,SnapshotName='missing')
    assert client(endpoint,'elasticache',region='eu-west-1').describe_snapshots()['Snapshots'] == []
    services = requests.get(endpoint + '/health', timeout=5).json()['services']
    missing_s3 = 'InvalidParameterValue' if 's3' in services else 'NotImplemented'
    failure(missing_s3, cluster, api=api, name='from-s3', SnapshotArns=['arn:aws:s3:::bucket/export-0001.rdb'])
    failure(missing_s3, api.copy_snapshot,SourceSnapshotName='base',TargetSnapshotName='export',TargetBucket='bucket')
    for i in range(20): api.copy_snapshot(SourceSnapshotName='base',TargetSnapshotName=f'copy-{i:02}')
    page = api.describe_snapshots(MaxRecords=20,SnapshotSource='manual')
    assert len(page['Snapshots']) == 20 and page['Marker']
    tail = api.describe_snapshots(MaxRecords=20,SnapshotSource='manual',Marker=page['Marker'])
    assert len(tail['Snapshots']) == 2
    failure('InvalidParameterValue',api.describe_snapshots,MaxRecords=51)
    failure('InvalidParameterValue',api.describe_snapshots,SnapshotSource='automated',Marker=page['Marker'])
    assert api.describe_snapshots(SnapshotSource='automated')['Snapshots'] == []
    for name in ['9--boundary-', 'x'*255]:
        api.copy_snapshot(SourceSnapshotName='base',TargetSnapshotName=name)
        assert snapshot(api,name)['SnapshotName'] == name
    failure('InvalidParameterValue',api.copy_snapshot,SourceSnapshotName='base',TargetSnapshotName='x'*256)
    api.delete_cache_cluster(CacheClusterId='cache')
    restored = cluster(api,'restored',SnapshotName='base')
    assert redis(restored['CacheNodes'][0]['Endpoint'],'GET','key') == b'value'
    api.delete_cache_cluster(CacheClusterId='restored')
    for doc in api.describe_snapshots()['Snapshots']: api.delete_snapshot(SnapshotName=doc['SnapshotName'])
    assert list(database.with_suffix('.elasticache').iterdir()) == []


def test_pending_capture_preserves_source_and_recovers_after_restart(emulator):
    binary = os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process,endpoint,database=emulator('--redis-server',str(runtime()),executable=binary)
    api=client(endpoint,'elasticache');cache=cluster(api)
    assert redis(cache['CacheNodes'][0]['Endpoint'],'SET','key','preserved') == b'OK'
    with sqlite3.connect(database) as db:
        doc=json.loads(db.execute("SELECT document FROM elasticache_resources WHERE kind='cluster'").fetchone()[0])
    pid=int((database.with_suffix('.elasticache')/doc['Local']['Id']/'redis.pid').read_text())
    os.kill(pid,signal.SIGSTOP)
    try:
        assert api.create_snapshot(SnapshotName='pending',CacheClusterId='cache')['Snapshot']['SnapshotStatus'] == 'creating'
        failure('InvalidCacheClusterState',api.delete_cache_cluster,CacheClusterId='cache')
        failure('InvalidSnapshotState',api.copy_snapshot,SourceSnapshotName='pending',TargetSnapshotName='copy')
        process.kill();process.wait(timeout=15)
    finally:
        try: os.kill(pid,signal.SIGCONT)
        except ProcessLookupError: pass
    emulator(executable=binary);snapshot(api,'pending')
    api.delete_cache_cluster(CacheClusterId='cache')
    restored=cluster(api,'restored',SnapshotName='pending')
    assert redis(restored['CacheNodes'][0]['Endpoint'],'GET','key') == b'preserved'
    api.delete_cache_cluster(CacheClusterId='restored');api.delete_snapshot(SnapshotName='pending')


def test_missing_archive_fails_closed_and_published_seed_is_not_replayed(emulator):
    binary=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process,endpoint,database=emulator('--redis-server',str(runtime()),executable=binary)
    api=client(endpoint,'elasticache');source=cluster(api,'source')
    assert redis(source['CacheNodes'][0]['Endpoint'],'SET','key','before')==b'OK'
    api.create_snapshot(SnapshotName='seed',CacheClusterId='source');snapshot(api,'seed')
    with sqlite3.connect(database) as db:
        saved=json.loads(db.execute("SELECT document FROM elasticache_resources WHERE kind='snapshot'").fetchone()[0])
    archive=database.with_suffix('.elasticache')/saved['Local']['Id']/'snapshot.rdb'
    archive.rename(archive.with_suffix('.held'))
    failure('CacheRuntimeError',cluster,api=api,name='broken',SnapshotName='seed')
    assert api.describe_cache_clusters(CacheClusterId='broken')['CacheClusters'][0]['CacheClusterStatus']=='failed'
    failure('InvalidSnapshotState',api.delete_snapshot,SnapshotName='seed')
    api.delete_cache_cluster(CacheClusterId='broken')
    archive.with_suffix('.held').rename(archive)
    restored=cluster(api,'restored',SnapshotName='seed');node=restored['CacheNodes'][0]['Endpoint']
    assert redis(node,'SET','key','after-seeding')==b'OK'
    process.kill();process.wait(timeout=15)
    # Crash after native startup/write but before its available checkpoint.
    with sqlite3.connect(database) as db:
        doc=json.loads(db.execute("SELECT document FROM elasticache_resources WHERE kind='cluster' AND name='restored'").fetchone()[0])
        doc['Local'].update(Initialized=False,RestoreSnapshotId=saved['Local']['Id'])
        doc['CacheClusterStatus']='creating'
        db.execute("UPDATE elasticache_resources SET document=? WHERE kind='cluster' AND name='restored'",[json.dumps(doc)])
    emulator(executable=binary)
    assert redis(node,'GET','key')==b'after-seeding'
    api.delete_snapshot(SnapshotName='seed')
    api.delete_cache_cluster(CacheClusterId='source');api.delete_cache_cluster(CacheClusterId='restored')


def test_pending_replica_capture_blocks_group_deletion_and_scale_in(emulator):
    _,endpoint,database=emulator('--redis-server',str(runtime()),executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api=client(endpoint,'elasticache')
    create(api,NumCacheClusters=2,AutomaticFailoverEnabled=False,MultiAZEnabled=False)
    group=ready(api)
    with sqlite3.connect(database) as db:
        docs=[json.loads(row[0]) for row in db.execute("SELECT document FROM elasticache_resources WHERE kind='cluster'")]
    replica=next(d for d in docs if d['CacheClusterId']!=primary(group))
    root=database.with_suffix('.elasticache')
    root.chmod(0o500)  # Redis runs normally, but a new archive cannot be published.
    try:
        assert api.create_snapshot(SnapshotName='pending',CacheClusterId=replica['CacheClusterId'])['Snapshot']['SnapshotStatus']=='creating'
        failure('InvalidCacheClusterState',api.delete_replication_group,ReplicationGroupId='replicated')
        failure('InvalidCacheClusterState',api.decrease_replica_count,ReplicationGroupId='replicated',NewReplicaCount=0,ApplyImmediately=True)
        assert len(api.describe_replication_groups()['ReplicationGroups'][0]['MemberClusters'])==2
        assert api.describe_snapshots(ReplicationGroupId='replicated')['Snapshots'][0]['SnapshotName']=='pending'
        failure('InvalidParameterCombination',api.describe_snapshots,ReplicationGroupId='replicated',CacheClusterId=replica['CacheClusterId'])
        failure('InvalidSnapshotState',api.delete_snapshot,SnapshotName='pending')
    finally:
        root.chmod(0o700)
    snapshot(api,'pending');api.delete_snapshot(SnapshotName='pending')
    api.delete_replication_group(ReplicationGroupId='replicated')
