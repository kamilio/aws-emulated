import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_rds import client
from test_rds_instances import postgres, sql
from test_rds_snapshots import start, archive, restore_sql

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Set AWS_MOCK_TEST_RDS=1 for native PostgreSQL integration')


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_terraform_copies_sql_import_tags_drift_restart_and_destroy(emulator, postgres, tmp_path, version):
    process, endpoint, state = start(emulator, postgres)
    api = client(endpoint); remote = client(endpoint, region='eu-west-1')
    work = tmp_path/'terraform'
    shutil.copytree('tests/terraform/rds-copy', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if version != '6.74.0':
        path = work/'main.tf'; path.write_text(path.read_text().replace('= 6.74.0', '= '+version))
        shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl', work/'.terraform.lock.hcl')
    terraform = str(Path('.tools/terraform').resolve())
    variables = dict(endpoint=endpoint, capture=False)
    env = dict(os.environ, TMPDIR=str(Path('.work').resolve()))
    def run(*args):
        (work/'settings.auto.tfvars.json').write_text(json.dumps(variables))
        flags = [] if args[0] == 'state' else ['-input=false', '-no-color']
        result = subprocess.run([terraform, args[0], *flags, *args[1:]], cwd=work, env=env, text=True, capture_output=True, timeout=300)
        assert result.returncode == 0, result.stdout+result.stderr
        return result.stdout+result.stderr
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve')
    instance = api.describe_db_instances(DBInstanceIdentifier='snapshot-source')['DBInstances'][0]
    sql(postgres, instance, state, "CREATE TABLE saved (value text); INSERT INTO saved VALUES ('Terraform snapshot');", password='terraform-local-password')
    variables['capture'] = True
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    doc = api.describe_db_snapshots(DBSnapshotIdentifier='terraform-backup')['DBSnapshots'][0]
    assert doc['TagList'] == [{'Key':'Environment','Value':'development'},{'Key':'ManagedBy','Value':'Terraform'}]
    sql(postgres, instance, state, "UPDATE saved SET value='after snapshot';", password='terraform-local-password')
    # These creation-only options cannot be recovered by the AWS provider on import.
    variables['imported'] = True
    for kind in ['local','remote']:
        address = f'aws_db_snapshot_copy.{kind}[0]'
        run('state', 'rm', address)
        run('import', address, kind+'-copy')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables['environment'] = 'updated'
    run('apply', '-auto-approve')
    for service,name in [(api,'local-copy'),(remote,'remote-copy')]:
        copied = service.describe_db_snapshots(DBSnapshotIdentifier=name)['DBSnapshots'][0]
        assert copied['SourceRegion'] == 'us-east-1'
        service.add_tags_to_resource(ResourceName=copied['DBSnapshotArn'], Tags=[{'Key':'Environment','Value':'drift'}])
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    process.kill(); process.wait(timeout=15); start(emulator, postgres)
    assert 'No changes' in run('plan', '-detailed-exitcode')
    backups = [archive(state, name) for name in ['local-copy','remote-copy']]
    api.delete_db_instance(DBInstanceIdentifier='snapshot-source', SkipFinalSnapshot=True)
    api.delete_db_snapshot(DBSnapshotIdentifier='terraform-backup')
    for index,backup in enumerate(backups):
        assert restore_sql(postgres, backup, tmp_path/f'restored-{index}', 'SELECT value FROM saved;') == 'Terraform snapshot'
    run('destroy', '-auto-approve')
    assert api.describe_db_snapshots()['DBSnapshots'] == remote.describe_db_snapshots()['DBSnapshots'] == []
    assert api.describe_db_instances()['DBInstances'] == []
    assert not any(backup.parent.exists() for backup in backups)
    shutil.rmtree(work/'.terraform')
