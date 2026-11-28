import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_elasticache import runtime, redis
from test_elasticache_replication import ready
from test_elasticache_snapshots import snapshot
from test_sns import client


@pytest.mark.parametrize('version',['6.74.0','5.100.0'])
@pytest.mark.parametrize('kind',['cluster','group'])
def test_terraform_final_backup_destroy_restart_and_restore(emulator,tmp_path,version,kind):
    binary=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process,endpoint,_=emulator('--redis-server',str(runtime()),executable=binary)
    api=client(endpoint,'elasticache')
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/elasticache-final-snapshot',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if version!='6.74.0':
        path=work/'main.tf';path.write_text(path.read_text().replace('= 6.74.0','= '+version))
        shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
    terraform=str(Path('.tools/terraform').resolve())
    # Provider Unix sockets need a short workspace-local temporary path.
    environment={**os.environ,'TMPDIR':str(Path('.work').resolve())}
    variables={'replicated':kind=='group','final_snapshot_identifier':'final'}
    def run(*args):
        (work/'settings.auto.tfvars.json').write_text(json.dumps(variables))
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(['-var=endpoint='+endpoint] if args[0]!='init' else []),*args[1:]],cwd=work,env=environment,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
        return result.stdout+result.stderr
    def nodes():
        if kind=='cluster':
            return [api.describe_cache_clusters(CacheClusterId='cache',ShowCacheNodeInfo=True)['CacheClusters'][0]['CacheNodes'][0]['Endpoint']]
        group=ready(api)
        return [group['NodeGroups'][0]['PrimaryEndpoint'],*[m['ReadEndpoint'] for m in group['NodeGroups'][0]['NodeGroupMembers'] if m['CurrentRole']=='replica']]
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    writer=nodes()[0]
    assert redis(writer,'SET','key','before-destroy')==b'OK'
    run('destroy','-auto-approve')
    assert not api.describe_cache_clusters()['CacheClusters']
    assert not api.describe_replication_groups()['ReplicationGroups']
    snapshot(api,'final')
    process.kill();process.wait(timeout=15);emulator(executable=binary)
    variables.update(snapshot_name='final',final_snapshot_identifier=None)
    run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    for node in nodes(): assert redis(node,'GET','key')==b'before-destroy'
    # The restored cache is independent of its backup and can be deleted normally.
    api.delete_snapshot(SnapshotName='final')
    run('destroy','-auto-approve')
    assert not api.describe_cache_clusters()['CacheClusters']
    assert not api.describe_replication_groups()['ReplicationGroups']
    assert not api.describe_snapshots()['Snapshots']
    shutil.rmtree(work/'.terraform')
