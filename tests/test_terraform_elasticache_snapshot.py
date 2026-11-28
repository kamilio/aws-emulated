import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_elasticache import runtime, create as cluster, redis
from test_elasticache_replication import ready
from test_elasticache_snapshots import snapshot
from test_elasticache_tls import connect, command
from test_sns import client


@pytest.mark.parametrize('version',['6.74.0','5.100.0'])
def test_terraform_restore_import_scale_restart_and_destroy(emulator,tmp_path,version):
    binary=os.environ.get('AWS_MOCK_ELASTICACHE_BINARY')
    process,endpoint,database=emulator('--redis-server',str(runtime()),executable=binary)
    api=client(endpoint,'elasticache');source=cluster(api,'source')
    assert redis(source['CacheNodes'][0]['Endpoint'],'SET','key','checkpoint')==b'OK'
    api.create_snapshot(SnapshotName='restore-me',CacheClusterId='source');snapshot(api,'restore-me')
    api.delete_cache_cluster(CacheClusterId='source')
    work=tmp_path/'terraform'
    shutil.copytree('tests/terraform/elasticache-snapshot',work,ignore=shutil.ignore_patterns('.terraform','terraform.tfstate*'))
    if version!='6.74.0':
        path=work/'main.tf';path.write_text(path.read_text().replace('= 6.74.0','= '+version))
        shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl',work/'.terraform.lock.hcl')
    terraform=str(Path('.tools/terraform').resolve());variables={'snapshot_name':'restore-me'}
    def run(*args,expected=0):
        (work/'settings.auto.tfvars.json').write_text(json.dumps(variables))
        result=subprocess.run([terraform,args[0],'-input=false','-no-color',*(['-var=endpoint='+endpoint] if args[0]!='init' else []),*args[1:]],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==expected,result.stdout+result.stderr
        return result.stdout+result.stderr
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    ca=database.with_suffix('.elasticache')/'tls'/'ca.crt'
    group=ready(api,'restored');writer=group['NodeGroups'][0]['PrimaryEndpoint']
    for member in group['NodeGroups'][0]['NodeGroupMembers']:
        with connect(member['ReadEndpoint'],ca) as connection:
            assert command(connection,'GET','key')==b'checkpoint'
    # Existing snapshots are seeds only, not a dependency for future scaling.
    api.delete_snapshot(SnapshotName='restore-me')
    subprocess.check_call([terraform,'state','rm','aws_elasticache_replication_group.cache'],cwd=work,stdout=subprocess.DEVNULL)
    run('import','aws_elasticache_replication_group.cache','restored')
    # snapshot_name is a creation-only field absent from DescribeReplicationGroups.
    # Remove it after import, as for an imported AWS replication group.
    variables.update(snapshot_name=None,nodes=3)
    if version=='5.100.0':
        # This provider resends its default ROTATE with an empty token on the
        # first apply after import. Preserve AWS validation and retry its state.
        assert 'InvalidParameterValue' in run('apply','-auto-approve',expected=1)
        assert not ready(api,'restored')['AuthTokenEnabled']
        with connect(writer,ca) as connection:
            assert command(connection,'GET','key')==b'checkpoint'
    run('apply','-auto-approve')
    with connect(writer,ca) as connection:
        assert command(connection,'SET','new-key','after-restore')==b'+OK'
        assert command(connection,'WAIT','2','5000')==b':2'
    process.kill();process.wait(timeout=15);emulator(executable=binary)
    group=ready(api,'restored')
    for member in group['NodeGroups'][0]['NodeGroupMembers']:
        with connect(member['ReadEndpoint'],ca) as connection:
            assert command(connection,'GET','key')==b'checkpoint'
            assert command(connection,'GET','new-key')==b'after-restore'
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert not api.describe_replication_groups()['ReplicationGroups']
    assert not api.describe_snapshots()['Snapshots']
