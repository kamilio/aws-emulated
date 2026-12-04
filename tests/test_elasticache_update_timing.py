import os

import pytest
from test_elasticache import runtime, redis, describe as cache
from test_elasticache_replication import ready, primary
from test_elasticache_final_snapshot import make, remove, gone
from test_elasticache_automatic import window, backups
from test_elasticache_snapshots import snapshot
from test_ec2_acls import failure
from test_sns import client


def change(api,kind,apply,**fields):
    if apply is not None:fields['ApplyImmediately']=apply
    if kind=='cluster':return api.modify_cache_cluster(CacheClusterId='cache',**fields)['CacheCluster']
    ready(api)
    return api.modify_replication_group(ReplicationGroupId='replicated',**fields)['ReplicationGroup']


@pytest.mark.parametrize('apply',[None,False])
@pytest.mark.parametrize('kind',['cluster','group'])
def test_immediate_settings_and_native_parameters_ignore_maintenance_deferral(emulator,kind,apply):
    binary=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process,endpoint,_=emulator('--redis-server',str(runtime()),executable=binary)
    api=client(endpoint,'elasticache');node=make(api,kind)
    assert redis(node,'SET','key','still-running')==b'OK'
    api.create_cache_parameter_group(CacheParameterGroupName='dynamic',CacheParameterGroupFamily='redis7',Description='Immediate parameter changes')
    api.modify_cache_parameter_group(CacheParameterGroupName='dynamic',ParameterNameValues=[{'ParameterName':'timeout','ParameterValue':'30'}])
    fields=dict(CacheParameterGroupName='dynamic',PreferredMaintenanceWindow='sun:05:00-sun:06:00',AutoMinorVersionUpgrade=False,SnapshotRetentionLimit=1,SnapshotWindow=window())
    if kind=='group':fields.update(ReplicationGroupDescription='Immediate settings',SnapshottingClusterId=primary(ready(api)),MultiAZEnabled=False)
    doc=change(api,kind,apply,**fields)
    assert not doc['PendingModifiedValues']
    if kind=='group':
        assert ready(api)['Description']=='Immediate settings'
        assert ready(api)['MultiAZ']=='disabled'
        assert change(api,kind,apply,MultiAZEnabled=True)['MultiAZ']=='enabled'
    for member in api.describe_cache_clusters(ShowCacheNodeInfo=True)['CacheClusters']:
        assert member['CacheParameterGroup']['CacheParameterGroupName']=='dynamic'
        assert member['SnapshotRetentionLimit']==1
        assert member['PreferredMaintenanceWindow']==fields['PreferredMaintenanceWindow']
        assert member['AutoMinorVersionUpgrade'] is False
        assert redis(member['CacheNodes'][0]['Endpoint'],'CONFIG','GET','timeout')==b'timeout\n30'
    assert redis(node,'GET','key')==b'still-running'
    saved=backups(api,1)[0]
    change(api,kind,apply,SnapshotRetentionLimit=0,SnapshotWindow=window(False))
    process.kill();process.wait(timeout=15);emulator(executable=binary)
    if kind=='group':ready(api)
    assert redis(node,'GET','key')==b'still-running'
    assert all(d['SnapshotRetentionLimit']==0 for d in api.describe_cache_clusters()['CacheClusters'])
    assert snapshot(api,saved['SnapshotName'])['SnapshotSource']=='automated'
    remove(api,kind);gone(api,kind);backups(api,0)
    api.delete_cache_parameter_group(CacheParameterGroupName='dynamic')


@pytest.mark.parametrize('kind',['cluster','group'])
def test_unsupported_or_invalid_mixed_updates_do_not_apply_immediate_settings(emulator,kind):
    _,endpoint,_=emulator('--redis-server',str(runtime()),executable=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY'))
    api=client(endpoint,'elasticache');node=make(api,kind)
    assert redis(node,'SET','key','unchanged')==b'OK'
    original=cache(api) if kind=='cluster' else ready(api)
    failure('InvalidParameterValue',change,api=api,kind=kind,apply=False,SnapshotRetentionLimit=1,SnapshotWindow=window(),EngineVersion='8.0')
    failure('InvalidParameterValue',change,api=api,kind=kind,apply=False,SnapshotRetentionLimit=1,SnapshotWindow='bad')
    if kind=='group':
        for pending in [dict(AutomaticFailoverEnabled=False),dict(TransitEncryptionEnabled=True,TransitEncryptionMode='preferred'),dict(AuthToken='not-a-valid-migration',AuthTokenUpdateStrategy='ROTATE'),dict(RemoveUserGroups=True),dict(UserGroupIdsToAdd=['missing'])]:
            failure('NotImplemented',change,api=api,kind=kind,apply=False,SnapshotRetentionLimit=1,ReplicationGroupDescription='must not apply',**pending)
        observed=ready(api)
        assert observed['Description']==original['Description']
        assert observed['AutomaticFailover']==original['AutomaticFailover']
        assert not observed['TransitEncryptionEnabled']
    assert all(d['SnapshotRetentionLimit']==0 for d in api.describe_cache_clusters()['CacheClusters'])
    assert not api.describe_snapshots()['Snapshots']
    assert redis(node,'GET','key')==b'unchanged'
    remove(api,kind)
