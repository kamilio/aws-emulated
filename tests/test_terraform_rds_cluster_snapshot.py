"""Terraform cluster snapshot/restore uses native PostgreSQL with independent RDS."""
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from test_discovered_logs import services
from test_rds import client
from test_rds_clusters import create, sql
from test_rds_instances import postgres

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


@pytest.mark.parametrize('version', ['6.74.0','5.100.0'])
def test_cluster_snapshot_restore_terraform_lifecycle(services, postgres, tmp_path, version):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    source = create(api)
    sql(postgres, source, state, "CREATE TABLE saved(value text); INSERT INTO saved VALUES('Terraform cluster backup')")
    work = tmp_path/'terraform'; shutil.copytree('tests/terraform/rds-cluster-snapshot', work)
    path = work/'main.tf'; path.write_text(path.read_text().replace('= 6.74.0', '= '+version))
    shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl', work/'.terraform.lock.hcl')
    terraform = str(Path('.tools/terraform').resolve())
    variables = dict(endpoint=endpoint)
    def run(*args):
        (work/'settings.auto.tfvars.json').write_text(json.dumps(variables))
        flags = [] if args[0] == 'state' else ['-input=false', '-no-color']
        result = subprocess.run([terraform,args[0],*flags,*args[1:]], cwd=work, capture_output=True, text=True, timeout=240)
        assert result.returncode == 0, (result.stdout+result.stderr)[-14000:]
        return result.stdout+result.stderr
    run('init','-lockfile=readonly'); run('apply','-auto-approve')
    restored = api.describe_db_clusters(DBClusterIdentifier='terraform-restored')['DBClusters'][0]
    assert sql(postgres, restored, state, 'SELECT value FROM saved', password='restored-terraform-password') == 'Terraform cluster backup'
    assert 'No changes' in run('plan','-detailed-exitcode')
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    run('state','rm','aws_db_cluster_snapshot.backup')
    run('import','aws_db_cluster_snapshot.backup','terraform-backup')
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('state','rm','aws_rds_cluster.restored')
    # AWS cannot read the original snapshot request or caller-managed password after import.
    variables['restoring'] = False
    run('import','aws_rds_cluster.restored','terraform-restored')
    run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    variables['environment'] = 'updated'; run('apply','-auto-approve')
    backup = api.describe_db_cluster_snapshots(DBClusterSnapshotIdentifier='terraform-backup')['DBClusterSnapshots'][0]
    api.add_tags_to_resource(ResourceName=backup['DBClusterSnapshotArn'], Tags=[{'Key':'Environment','Value':'drift'}])
    run('apply','-auto-approve')
    process.kill(); process.wait(timeout=10); services('rds', '--postgres-bin', str(postgres))
    assert 'No changes' in run('plan','-detailed-exitcode')
    assert sql(postgres, restored, state, 'SELECT value FROM saved', password='restored-terraform-password') == 'Terraform cluster backup'
    run('destroy','-auto-approve')
    assert api.describe_db_clusters()['DBClusters'] == []
    assert api.describe_db_cluster_snapshots()['DBClusterSnapshots'] == []
    assert not list(state.with_suffix('.rds').glob('*/backup'))
