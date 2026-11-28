import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_elasticache import runtime, create as cluster, redis
from test_elasticache_replication import ready, primary
from test_elasticache_snapshots import snapshot
from test_elasticache_automatic import window, backups, edit
from test_sns import client


@pytest.mark.parametrize('version',['6.74.0','5.100.0'])
@pytest.mark.parametrize('kind',['cluster','group'])
def test_terraform_automatic_backup_updates_restart_and_destroy(emulator,tmp_path,version,kind):
    binary=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process,endpoint,database=emulator('--redis-server',str(runtime()),executable=binary)
    api=client(endpoint,'elasticache')
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/elasticache-final-snapshot',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if version!='6.74.0':
        path=work/'main.tf';path.write_text(path.read_text().replace('= 6.74.0','= '+version))
        shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
    terraform=str(Path('.tools/terraform').resolve())
    environment={**os.environ,'TMPDIR':str(Path('.work').resolve())}
    variables={'apply_immediately':False,'replicated':kind=='group','snapshot_retention_limit':2,'snapshot_window':window(False)}
    def run(*args):
        (work/'settings.auto.tfvars.json').write_text(json.dumps(variables))
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(['-var=endpoint='+endpoint] if args[0]!='init' else []),*args[1:]],cwd=work,env=environment,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    node=(api.describe_cache_clusters(ShowCacheNodeInfo=True)['CacheClusters'][0]['CacheNodes'][0]['Endpoint'] if kind=='cluster' else ready(api)['NodeGroups'][0]['PrimaryEndpoint'])
    assert redis(node,'SET','key','terraform-daily')==b'OK'
    assert not api.describe_snapshots()['Snapshots']
    variables.update(snapshot_window=window());run('apply','-auto-approve')
    saved=backups(api,1)[0]
    api.copy_snapshot(SourceSnapshotName=saved['SnapshotName'],TargetSnapshotName='kept');snapshot(api,'kept')
    process.kill();process.wait(timeout=15);process,_,_=emulator(executable=binary)
    if kind=='group':ready(api)
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert backups(api,1)[0]['SnapshotName']==saved['SnapshotName']
    variables.update(snapshot_retention_limit=1,snapshot_window=window(False));run('apply','-auto-approve')
    assert all(d['SnapshotRetentionLimit']==1 for d in api.describe_cache_clusters()['CacheClusters'])
    if kind=='group':assert ready(api)['SnapshotRetentionLimit']==1
    variables.update(snapshot_retention_limit=0);run('apply','-auto-approve')
    assert all(d['SnapshotRetentionLimit']==0 for d in api.describe_cache_clusters()['CacheClusters'])
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert backups(api,1)[0]['SnapshotName']==saved['SnapshotName']
    if kind=='group':
        old=primary(ready(api))
        api.test_failover(ReplicationGroupId='replicated',NodeGroupId='0001')
        group=ready(api,previous=old)
        current=primary(group)
        assert redis(group['NodeGroups'][0]['PrimaryEndpoint'],'SET','key','after-failover')==b'OK'
        variables.update(snapshot_retention_limit=1,snapshot_window=window());run('apply','-auto-approve')
        selected=current if version=='6.74.0' else 'replicated-001'
        assert ready(api)['SnapshottingClusterId']==selected
        assert 'No changes' in run('plan','-detailed-exitcode')
        process.kill();process.wait(timeout=15)
        # Make the next daily capture due without waiting a full calendar day.
        edit(database,'replicationgroup','replicated',lambda d:d['Local'].pop('LastAutomaticWindow'))
        emulator(executable=binary);ready(api)
        next_backup=next(s for s in backups(api,2) if s['SnapshotName']!=saved['SnapshotName'])
        assert next_backup['NodeSnapshots'][0]['CacheClusterId']==selected
        target=cluster(api,'next-day',SnapshotName=next_backup['SnapshotName'])
        assert redis(target['CacheNodes'][0]['Endpoint'],'GET','key')==b'after-failover'
        api.delete_cache_cluster(CacheClusterId='next-day')
        assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve');backups(api,0)
    assert not api.describe_cache_clusters()['CacheClusters']
    restored=cluster(api,'restored',SnapshotName='kept')
    assert redis(restored['CacheNodes'][0]['Endpoint'],'GET','key')==b'terraform-daily'
    api.delete_cache_cluster(CacheClusterId='restored');api.delete_snapshot(SnapshotName='kept')
    assert not api.describe_snapshots()['Snapshots']
    shutil.rmtree(work/'.terraform')
