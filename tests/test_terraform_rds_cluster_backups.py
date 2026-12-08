"""Terraform retains Aurora backups and restores actual SQL after source destruction."""
import json
from datetime import datetime, timezone
import os
from pathlib import Path
import re
import shutil
import subprocess

import pytest
from test_discovered_logs import services
from test_rds import client
from test_rds_clusters import sql
from test_rds_instances import postgres

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_cluster_retention_and_point_restore_terraform_lifecycle(services, postgres, tmp_path, version):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    work = tmp_path/'terraform'; shutil.copytree('tests/terraform/rds-cluster-backups', work)
    path = work/'main.tf'; original = path.read_text().replace('= 6.74.0', '= '+version); path.write_text(original)
    shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl', work/'.terraform.lock.hcl')
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve()); variables = dict(endpoint=endpoint)
    def run(*args):
        (work/'settings.auto.tfvars.json').write_text(json.dumps(variables))
        flags = [] if args[0] == 'state' else ['-input=false', '-no-color']
        result = subprocess.run([terraform,args[0],*flags,*args[1:]], cwd=work,
            env=dict(os.environ,TMPDIR=str(Path('.work').resolve())), capture_output=True, text=True, timeout=240)
        assert result.returncode == 0, (result.stdout+result.stderr)[-18000:]
        return result.stdout+result.stderr
    def cluster(name): return api.describe_db_clusters(DBClusterIdentifier='backup-'+name)['DBClusters'][0]
    def query(name, statement): return sql(postgres, cluster(name), state, statement, password='terraform-backup-password')
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve')
    resource = cluster('source')['DbClusterResourceId']
    assert cluster('source')['BackupRetentionPeriod'] == 7
    query('source', "CREATE TABLE saved(value text); INSERT INTO saved VALUES('before')")
    # The provider must pass the real historical timestamp through to WAL replay.
    when = datetime.now(timezone.utc).isoformat()
    historical = original.replace('use_latest_restorable_time = true', 'restore_to_time = "'+when+'"')
    path.write_text(historical)
    query('source', "INSERT INTO saved VALUES('later')")
    variables['restore_source_resource_id'] = resource; run('apply', '-auto-approve')
    assert query('restored', 'SELECT value FROM saved') == 'before'
    assert 'No changes' in run('plan', '-detailed-exitcode')
    for name in ['source','restored']:
        address = 'aws_rds_cluster.'+name+'[0]'
        run('state', 'rm', address); run('import', address, 'backup-'+name)
    # AWS cannot return the original creation-only restore request after import.
    path.write_text(re.sub(r'  restore_to_point_in_time \{\n.*?\n  \}\n', '', original, flags=re.S))
    run('apply', '-auto-approve')
    assert query('restored', 'SELECT value FROM saved') == 'before'
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables.update(retention=3, revision='two'); run('apply', '-auto-approve')
    assert cluster('source')['BackupRetentionPeriod'] == cluster('restored')['BackupRetentionPeriod'] == 3
    api.add_tags_to_resource(ResourceName=cluster('source')['DBClusterArn'], Tags=[{'Key':'Revision','Value':'drift'}])
    run('apply', '-auto-approve')
    ports = {name:cluster(name)['Port'] for name in ['source','restored']}
    process.kill(); process.wait(timeout=15); services('rds', '--postgres-bin', str(postgres))
    assert {name:cluster(name)['Port'] for name in ports} == ports
    assert query('source', 'SELECT value FROM saved ORDER BY value') == 'before\nlater'
    assert query('restored', 'SELECT value FROM saved') == 'before'
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert api.describe_db_clusters()['DBClusters'] == []
    backups = api.describe_db_cluster_automated_backups()['DBClusterAutomatedBackups']
    assert len(backups) == 1 and backups[0]['DbClusterResourceId'] == resource and backups[0]['BackupRetentionPeriod'] == 3
    path.write_text(original); variables['source_enabled'] = False
    run('apply', '-auto-approve')
    assert query('restored', 'SELECT value FROM saved ORDER BY value') == 'before\nlater'
    assert 'No changes' in run('plan', '-detailed-exitcode')
    api.delete_db_cluster_automated_backup(DbClusterResourceId=resource)
    assert query('restored', 'SELECT value FROM saved ORDER BY value') == 'before\nlater'
    run('destroy', '-auto-approve')
    assert api.describe_db_clusters()['DBClusters'] == [] and api.describe_db_cluster_automated_backups()['DBClusterAutomatedBackups'] == []
