"""Online migration uses local native replication, including stream pending entries."""
import json
import os
import socket
import sqlite3
import subprocess
import time

import pytest
from botocore.exceptions import ClientError
from test_elasticache import runtime,redis
from test_elasticache_replication import create,ready,describe
from test_sns import client


def until(read,check,timeout=25):
    deadline=time.monotonic()+timeout
    while True:
        value=read()
        if check(value):return value
        assert time.monotonic()<deadline,value
        time.sleep(.05)


def setup(emulator,engine='redis'):
    args=['--redis-server',str(runtime())]
    if engine=='valkey':
        executable=os.environ.get('AWS_MOCK_VALKEY_SERVER')
        if not executable:pytest.skip('Set AWS_MOCK_VALKEY_SERVER to installed native Valkey')
        args+=['--cache-runtime',executable]
    process,address,database=emulator(*args);api=client(address,'elasticache')
    source=api.create_cache_cluster(CacheClusterId='source',Engine=engine,CacheNodeType='cache.t3.micro',NumCacheNodes=1)['CacheCluster']['CacheNodes'][0]['Endpoint']
    api.create_replication_group(ReplicationGroupId='target',ReplicationGroupDescription='Migration target',Engine=engine,CacheNodeType='cache.t3.micro',NumCacheClusters=2,AutomaticFailoverEnabled=False,MultiAZEnabled=False,AtRestEncryptionEnabled=False,TransitEncryptionEnabled=False,SnapshotRetentionLimit=0)
    target=ready(api,'target')['NodeGroups'][0]['PrimaryEndpoint']
    return process,api,database,source,target


def migration(api,source,action='start_migration',**kwargs):
    return getattr(api,action)(ReplicationGroupId='target',CustomerNodeEndpointList=[source],**kwargs)['ReplicationGroup']


def cli(endpoint,commands):
    p=subprocess.run([str(runtime().with_name('redis-cli')),'--raw','-h',endpoint['Address'],'-p',str(endpoint['Port'])],input=commands.encode(),capture_output=True,timeout=10)
    assert p.returncode==0,p.stderr
    return p.stdout


@pytest.mark.parametrize('engine',['redis','valkey'])
def test_migration_native_data_streams_restart_offsets_and_cutover(emulator,engine):
    process,api,database,source,target=setup(emulator,engine)
    redis(source,'SET','durable','before');redis(source,'HSET','hash','field','value');redis(source,'RPUSH','list','one','two')
    redis(source,'SET','expires','ttl','PX','60000')
    stream=redis(source,'XADD','events','*','value','before');redis(source,'XGROUP','CREATE','events','workers','0');redis(source,'XREADGROUP','GROUP','workers','consumer','STREAMS','events','>')
    assert migration(api,source,'test_migration')['Status']=='available'
    assert redis(target,'GET','durable')==b''
    assert migration(api,source)['Status']=='migrating'
    until(lambda:redis(target,'GET','durable'),lambda v:v==b'before')
    assert redis(target,'HGET','hash','field')==b'value' and redis(target,'LRANGE','list','0','-1')==b'one\ntwo'
    assert 0<int(redis(target,'PTTL','expires'))<=60000
    assert stream in redis(target,'XPENDING','events','workers')
    assert b'READONLY' in redis(target,'SET','forbidden','no')
    for action in ['test_migration','start_migration']:
        with pytest.raises(ClientError,match='ReplicationGroupAlreadyUnderMigrationFault'):migration(api,source,action)
    with pytest.raises(ClientError,match='InvalidReplicationGroupState'):api.delete_cache_cluster(CacheClusterId='source')
    with pytest.raises(ClientError,match='InvalidReplicationGroupState'):api.modify_replication_group(ReplicationGroupId='target',ReplicationGroupDescription='blocked')
    redis(source,'SET','durable','during');second=redis(source,'XADD','events','*','value','during')
    until(lambda:redis(target,'XRANGE','events','-','+'),lambda v:second in v)
    process.kill();process.wait(timeout=10);emulator()
    until(lambda:redis(target,'GET','durable'),lambda v:v==b'during')
    assert describe(api,'target')['Status']=='migrating'
    # Completing waits for all writes preceding its source-offset observation.
    redis(source,'SET','barrier','last-before-cutover')
    api.complete_migration(ReplicationGroupId='target');ready(api,'target')
    assert redis(target,'GET','barrier')==b'last-before-cutover'
    assert b'role:master' in redis(target,'INFO','replication')
    assert stream in redis(target,'XPENDING','events','workers')
    assert second in redis(target,'XRANGE','events','-','+')
    redis(target,'SET','target-only','retained');redis(source,'SET','source-only','independent')
    assert redis(target,'GET','source-only')==b'' and redis(source,'GET','target-only')==b''
    assert redis(target,'XACK','events','workers',stream)==b'1'
    assert stream in redis(source,'XPENDING','events','workers')
    with sqlite3.connect(database) as db:
        doc=json.loads(db.execute("SELECT document FROM elasticache_resources WHERE kind='replicationgroup' AND name='target'").fetchone()[0]);assert 'Migration' not in doc['Local']
    api.delete_cache_cluster(CacheClusterId='source');api.delete_replication_group(ReplicationGroupId='target',RetainPrimaryCluster=False)


def test_nonempty_targets_invalid_sources_and_failed_intent_do_not_replace_data(emulator):
    _,api,database,source,target=setup(emulator)
    redis(source,'SET','incoming','source')
    redis(target,'SET','existing','target')
    with pytest.raises(ClientError,match='InvalidCacheClusterState'):migration(api,source)
    assert redis(target,'GET','existing')==b'target' and b'role:master' in redis(target,'INFO','replication')
    redis(target,'DEL','existing')
    assert cli(target,'SELECT 1\nSET protected target\n')==b'OK\nOK\n'
    with pytest.raises(ClientError,match='InvalidCacheClusterState'):migration(api,source)
    assert cli(target,'SELECT 1\nGET protected\nDEL protected\n')==b'OK\ntarget\n1\n'
    with socket.socket() as unowned:
        unowned.bind(('127.0.0.1',0));unowned.listen();unowned.settimeout(.1)
        with pytest.raises(ClientError,match='NotImplemented'):migration(api,{'Address':'127.0.0.1','Port':unowned.getsockname()[1]},'test_migration')
        with pytest.raises(TimeoutError):unowned.accept()
    with pytest.raises(ClientError,match='InvalidParameterValue'):migration(api,target)
    with pytest.raises(ClientError,match='ReplicationGroupNotUnderMigrationFault'):api.complete_migration(ReplicationGroupId='target')
    with pytest.raises(ClientError,match='NotImplemented'):migration(api,source,AutoCutover=True)
    with sqlite3.connect(database) as db:db.execute("CREATE TRIGGER refuse_migration BEFORE UPDATE ON elasticache_resources WHEN NEW.kind='replicationgroup' AND json_extract(NEW.document,'$.Local.Migration') IS NOT NULL BEGIN SELECT RAISE(ABORT,'migration checkpoint failure'); END")
    with pytest.raises(ClientError):migration(api,source)
    assert redis(target,'GET','incoming')==b''
    assert redis(target,'SET','after-failure','writable')==b'OK'
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER refuse_migration')
        doc=json.loads(db.execute("SELECT document FROM elasticache_resources WHERE kind='replicationgroup' AND name='target'").fetchone()[0]);assert 'Migration' not in doc['Local']
    api.delete_cache_cluster(CacheClusterId='source');api.delete_replication_group(ReplicationGroupId='target',RetainPrimaryCluster=False)


def test_force_detaches_when_source_identity_no_longer_matches(emulator):
    _,api,database,source,target=setup(emulator)
    redis(source,'SET','copied','value');migration(api,source)
    until(lambda:redis(target,'GET','copied'),lambda v:v==b'value')
    with sqlite3.connect(database) as db:db.execute("UPDATE elasticache_resources SET document=json_set(document,'$.Local.Migration.SourceIdentity','replacement-node') WHERE kind='replicationgroup' AND name='target'")
    with pytest.raises(ClientError,match='CacheRuntimeError'):api.complete_migration(ReplicationGroupId='target')
    api.complete_migration(ReplicationGroupId='target',Force=True);ready(api,'target')
    assert redis(target,'GET','copied')==b'value' and redis(target,'SET','local','write')==b'OK'
    redis(source,'SET','later','source')
    assert redis(target,'GET','later')==b''
    api.delete_cache_cluster(CacheClusterId='source');api.delete_replication_group(ReplicationGroupId='target',RetainPrimaryCluster=False)


def test_migration_source_group_cannot_become_another_target(emulator):
    _,api,_,source,target=setup(emulator)
    create(api,name='middle',NumCacheClusters=1,AutomaticFailoverEnabled=False,MultiAZEnabled=False)
    middle=ready(api,'middle')['NodeGroups'][0]['PrimaryEndpoint']
    migration(api,middle)
    until(lambda:redis(target,'INFO','replication'),lambda v:b'master_link_status:up' in v)
    with pytest.raises(ClientError,match='InvalidReplicationGroupState'):
        api.start_migration(ReplicationGroupId='middle',CustomerNodeEndpointList=[source])
    with pytest.raises(ClientError,match='InvalidReplicationGroupState'):
        api.delete_replication_group(ReplicationGroupId='middle',RetainPrimaryCluster=False)
    api.complete_migration(ReplicationGroupId='target',Force=True);ready(api,'target')
    api.delete_replication_group(ReplicationGroupId='middle',RetainPrimaryCluster=False)
    api.delete_replication_group(ReplicationGroupId='target',RetainPrimaryCluster=False)
    api.delete_cache_cluster(CacheClusterId='source')
