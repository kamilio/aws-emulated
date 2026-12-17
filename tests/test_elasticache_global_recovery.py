"""Global parameters stay consistent and initialized replicas survive regional process loss."""
import json
import os
import signal
import sqlite3
from pathlib import Path

import pytest
from botocore.exceptions import ClientError
from test_sns import client
from test_elasticache import runtime
from test_elasticache_global import connection, wait
from test_elasticache_replication import create, ready


@pytest.fixture
def pair(emulator):
    configured=os.environ.get('AWS_MOCK_VALKEY_SERVER')
    if not configured:pytest.skip('Set AWS_MOCK_VALKEY_SERVER to an installed native Valkey runtime')
    process,endpoint,database=emulator('--redis-server',str(runtime()),'--cache-runtime',str(Path(configured).resolve()))
    east=client(endpoint,'elasticache');west=client(endpoint,'elasticache',region='us-west-2')
    return process,east,west,database


def create_primary(api,name='east',**kwargs):
    return create(api,name,CacheNodeType='cache.m5.large',NumCacheClusters=1,AutomaticFailoverEnabled=False,MultiAZEnabled=False,**kwargs)


def parameter_name(api,group):
    cluster=api.describe_replication_groups(ReplicationGroupId=group)['ReplicationGroups'][0]['MemberClusters'][0]
    return api.describe_cache_clusters(CacheClusterId=cluster)['CacheClusters'][0]['CacheParameterGroup']['CacheParameterGroupName']


def test_global_parameter_copy_reset_isolation_and_reuse(pair):
    _,east,west,_=pair
    east.create_cache_parameter_group(CacheParameterGroupName='source',CacheParameterGroupFamily='redis7',Description='User-owned template')
    east.modify_cache_parameter_group(CacheParameterGroupName='source',ParameterNameValues=[{'ParameterName':'timeout','ParameterValue':'45'}])
    create_primary(east,CacheParameterGroupName='source');create_primary(east,'unrelated',CacheParameterGroupName='source')
    a=connection(ready(east,'east'));other=connection(ready(east,'unrelated'))
    identifier=east.create_global_replication_group(GlobalReplicationGroupIdSuffix='parameters',PrimaryReplicationGroupId='east')['GlobalReplicationGroup']['GlobalReplicationGroupId']
    west.create_replication_group(ReplicationGroupId='west',ReplicationGroupDescription='Inherited custom parameters',GlobalReplicationGroupId=identifier)
    b=connection(ready(west,'west'))
    assert b.config_get('timeout')['timeout']=='45'
    managed=parameter_name(west,'west')
    assert managed!='source'
    west.modify_cache_parameter_group(CacheParameterGroupName=managed,ParameterNameValues=[{'ParameterName':'timeout','ParameterValue':'90'}])
    assert wait(lambda:a.config_get('timeout')['timeout']=='90' and b.config_get('timeout')['timeout']=='90')
    assert other.config_get('timeout')['timeout']=='45'
    east.reset_cache_parameter_group(CacheParameterGroupName=parameter_name(east,'east'),ResetAllParameters=True)
    assert wait(lambda:a.config_get('timeout')['timeout']=='0' and b.config_get('timeout')['timeout']=='0')
    assert other.config_get('timeout')['timeout']=='45'
    with pytest.raises(ClientError,match='custom Valkey parameter template'):
        east.modify_global_replication_group(GlobalReplicationGroupId=identifier,Engine='valkey',ApplyImmediately=True)
    east.create_cache_parameter_group(CacheParameterGroupName='target',CacheParameterGroupFamily='valkey8',Description='Migration template')
    east.modify_global_replication_group(GlobalReplicationGroupId=identifier,Engine='valkey',CacheParameterGroupName='target',ApplyImmediately=True)
    assert ready(east,'east')['Engine']==ready(west,'west')['Engine']=='valkey'
    west.disassociate_global_replication_group(GlobalReplicationGroupId=identifier,ReplicationGroupId='west',ReplicationGroupRegion='us-west-2')
    west.modify_cache_parameter_group(CacheParameterGroupName=managed,ParameterNameValues=[{'ParameterName':'timeout','ParameterValue':'12'}])
    west.create_replication_group(ReplicationGroupId='new-west',ReplicationGroupDescription='Replacement secondary',GlobalReplicationGroupId=identifier)
    replacement=connection(ready(west,'new-west'))
    assert replacement.config_get('timeout')['timeout']=='0'
    assert wait(lambda:b.config_get('timeout')['timeout']=='12')
    assert parameter_name(west,'new-west')!=managed
    west.disassociate_global_replication_group(GlobalReplicationGroupId=identifier,ReplicationGroupId='new-west',ReplicationGroupRegion='us-west-2')
    old_primary_parameters=parameter_name(east,'east')
    east.delete_global_replication_group(GlobalReplicationGroupId=identifier,RetainPrimaryReplicationGroup=True)
    recreated=east.create_global_replication_group(GlobalReplicationGroupIdSuffix='parameters',PrimaryReplicationGroupId='east')['GlobalReplicationGroup']
    assert recreated['GlobalReplicationGroupId']==identifier
    assert parameter_name(east,'east')!=old_primary_parameters
    assert other.config_get('timeout')['timeout']=='45'


def test_disaster_takeover_rejoins_former_primary_and_preserves_pending_streams(pair,emulator):
    process,east,west,database=pair
    create_primary(east);a=connection(ready(east,'east'))
    identifier=east.create_global_replication_group(GlobalReplicationGroupIdSuffix='disaster',PrimaryReplicationGroupId='east')['GlobalReplicationGroup']['GlobalReplicationGroupId']
    west.create_replication_group(ReplicationGroupId='west',ReplicationGroupDescription='Disaster standby',GlobalReplicationGroupId=identifier)
    b=connection(ready(west,'west'))
    a.xgroup_create('jobs','workers','0',mkstream=True)
    entry=a.xadd('jobs',{'payload':b'\x00pending\xff'})
    a.xreadgroup('workers','worker',{'jobs':'>'})
    assert wait(lambda:b.xpending('jobs','workers')['pending']==1)
    with sqlite3.connect(database) as db:
        doc=json.loads(db.execute("SELECT document FROM elasticache_resources WHERE kind='cluster' AND region='us-east-1' AND name='east-001'").fetchone()[0])
    pid=int((database.with_suffix('.elasticache')/doc['Local']['Id']/'redis.pid').read_text())
    identity=Path(f'/proc/{pid}/stat').read_text().split()[21]
    os.kill(pid,signal.SIGSTOP)
    try:
        west.failover_global_replication_group(GlobalReplicationGroupId=identifier,PrimaryRegion='us-west-2',PrimaryReplicationGroupId='west')
        ready(west,'west');ready(east,'east')
        assert b.xpending('jobs','workers')['pending']==1
        assert b.xack('jobs','workers',entry)==1
        second=b.xadd('jobs',{'payload':'after-disaster'})
        assert wait(lambda:len(a.xrange('jobs'))==2 and a.xpending('jobs','workers')['pending']==0)
        import redis
        with pytest.raises(redis.ReadOnlyError):a.set('former-writer','forbidden')
        a.close();b.close();process.kill();process.wait(timeout=10);emulator()
        a=connection(ready(east,'east'));b=connection(ready(west,'west'))
        assert wait(lambda:a.xrange('jobs')[-1][0]==second)
        assert b.xpending('jobs','workers')['pending']==0
        assert b.set('writer','west')
    finally:
        try:
            if Path(f'/proc/{pid}/stat').read_text().split()[21]==identity:os.kill(pid,signal.SIGCONT)
        except (ProcessLookupError,FileNotFoundError):pass


def test_legacy_global_parameters_are_adopted_on_upgrade(emulator):
    legacy=os.environ.get('AWS_MOCK_LEGACY_BINARY')
    if not legacy:pytest.skip('Set AWS_MOCK_LEGACY_BINARY to the previous global datastore implementation')
    process,endpoint,_=emulator('--redis-server',str(runtime()),executable=legacy)
    east=client(endpoint,'elasticache');west=client(endpoint,'elasticache',region='us-west-2')
    east.create_cache_parameter_group(CacheParameterGroupName='source',CacheParameterGroupFamily='redis7',Description='Existing user template')
    east.modify_cache_parameter_group(CacheParameterGroupName='source',ParameterNameValues=[{'ParameterName':'timeout','ParameterValue':'45'}])
    create_primary(east,CacheParameterGroupName='source');create_primary(east,'unrelated',CacheParameterGroupName='source')
    a=connection(ready(east,'east'));ready(east,'unrelated')
    identifier=east.create_global_replication_group(GlobalReplicationGroupIdSuffix='upgrade',PrimaryReplicationGroupId='east')['GlobalReplicationGroup']['GlobalReplicationGroupId']
    west.create_replication_group(ReplicationGroupId='west',ReplicationGroupDescription='Existing secondary',GlobalReplicationGroupId=identifier)
    b=connection(ready(west,'west'))
    assert parameter_name(east,'east')=='source'
    assert b.config_get('timeout')['timeout']=='0'
    a.xgroup_create('jobs','workers','0',mkstream=True)
    entry=a.xadd('jobs',{'payload':b'\x00upgrade\xff'})
    a.xreadgroup('workers','worker',{'jobs':'>'})
    assert wait(lambda:b.xpending('jobs','workers')['pending']==1)
    a.close();b.close();process.terminate();process.wait(timeout=30)
    process,_,_=emulator()
    a=connection(ready(east,'east'));b=connection(ready(west,'west'))
    other=connection(ready(east,'unrelated'))
    names=(parameter_name(east,'east'),parameter_name(west,'west'))
    assert all(name!='source' and name.startswith('global-') for name in names)
    assert a.config_get('timeout')['timeout']==b.config_get('timeout')['timeout']=='45'
    assert parameter_name(east,'unrelated')=='source'
    assert b.xpending('jobs','workers')['pending']==1
    west.modify_cache_parameter_group(CacheParameterGroupName=names[1],ParameterNameValues=[{'ParameterName':'timeout','ParameterValue':'90'}])
    assert wait(lambda:a.config_get('timeout')['timeout']==b.config_get('timeout')['timeout']=='90')
    assert other.config_get('timeout')['timeout']=='45'
    east.reset_cache_parameter_group(CacheParameterGroupName=names[0],ResetAllParameters=True)
    assert wait(lambda:a.config_get('timeout')['timeout']==b.config_get('timeout')['timeout']=='0')
    counts=tuple(len(api.describe_cache_parameter_groups()['CacheParameterGroups']) for api in (east,west))
    a.close();b.close();other.close();process.terminate();process.wait(timeout=30)
    emulator()
    a=connection(ready(east,'east'));b=connection(ready(west,'west'));ready(east,'unrelated')
    assert (parameter_name(east,'east'),parameter_name(west,'west'))==names
    assert tuple(len(api.describe_cache_parameter_groups()['CacheParameterGroups']) for api in (east,west))==counts
    assert a.xpending('jobs','workers')['pending']==b.xpending('jobs','workers')['pending']==1
    assert a.xack('jobs','workers',entry)==1
    assert wait(lambda:b.xpending('jobs','workers')['pending']==0)
