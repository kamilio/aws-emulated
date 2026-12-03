"""Terraform owns Aurora managed credentials across independent RDS, Secrets Manager and KMS."""
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from test_discovered_logs import services, until
from test_rds import client
from test_rds_clusters import sql
from test_rds_instances import postgres
from test_rds_rotation import credentials

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
@pytest.mark.parametrize('independent', [True, False], ids=['independent', 'combined'])
def test_cluster_credentials_terraform_lifecycle(emulator, services, postgres, tmp_path, version, independent):
    if independent:
        services('kms'); services('secretsmanager')
        process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
        secrets_endpoint = services.endpoints['secretsmanager']
    else:
        process, endpoint, state = emulator('--postgres-bin', str(postgres))
        secrets_endpoint = endpoint
    api = client(endpoint); secrets = client(secrets_endpoint, 'secretsmanager')
    work = tmp_path/'terraform'; shutil.copytree('tests/terraform/rds-cluster-credentials', work)
    path = work/'main.tf'; path.write_text(path.read_text().replace('= 6.74.0', '= '+version))
    shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl', work/'.terraform.lock.hcl')
    terraform = str(Path('.tools/terraform').resolve())
    variables = dict(endpoint=endpoint, service_endpoints=services.endpoints if independent else {})
    def run(*args):
        (work/'settings.auto.tfvars.json').write_text(json.dumps(variables))
        flags = [] if args[0] == 'state' else ['-input=false', '-no-color']
        result = subprocess.run([terraform,args[0],*flags,*args[1:]], cwd=work,
            env=dict(os.environ,TMPDIR=str(Path('.work').resolve())), capture_output=True, text=True, timeout=240)
        assert result.returncode == 0, (result.stdout+result.stderr)[-18000:]
        return result.stdout+result.stderr
    def cluster(): return api.describe_db_clusters(DBClusterIdentifier='native-cluster')['DBClusters'][0]
    def query(statement): return sql(postgres, cluster(), state, statement, password=password)
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve')
    original = cluster(); arn = original['MasterUserSecret']['SecretArn']
    first, password = credentials(secrets, arn)
    query("CREATE TABLE saved(value text); INSERT INTO saved VALUES('preserved')")
    assert password not in (work/'terraform.tfstate').read_text()
    assert 'No changes' in run('plan', '-detailed-exitcode')
    for resource, identifier in [('aws_kms_key.database', original['MasterUserSecret']['KmsKeyId']),
        ('aws_rds_cluster.database','native-cluster'), ('aws_rds_cluster_instance.writer','native-writer')]:
        run('state', 'rm', resource); run('import', resource, identifier)
    # AWS cannot return these provider-only inputs; import needs an in-place reconciliation.
    imported = run('plan')
    assert 'Plan: 0 to add, 3 to change, 0 to destroy.' in imported
    assert 'manage_master_user_password' in imported and 'master_user_secret_kms_key_id' in imported
    run('apply', '-auto-approve')
    assert credentials(secrets, arn) == (first, password)
    assert cluster()['MasterUserSecret'] == original['MasterUserSecret']
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables['revision'] = 'two'; run('apply', '-auto-approve')
    assert query('SELECT value FROM saved') == 'preserved'
    api.modify_db_cluster(DBClusterIdentifier='native-cluster', RotateMasterUserPassword=True, ApplyImmediately=True)
    second, password = credentials(secrets, arn)
    assert second != first and cluster()['MasterUserSecret']['SecretArn'] == arn
    assert query('SELECT value FROM saved') == 'preserved'
    assert password not in (work/'terraform.tfstate').read_text()
    assert 'No changes' in run('plan', '-detailed-exitcode')
    api.add_tags_to_resource(ResourceName=original['DBClusterArn'],Tags=[{'Key':'Revision','Value':'drift'}])
    run('apply', '-auto-approve')
    if independent:
        services.stop(); services('kms'); services('secretsmanager'); services('rds', '--postgres-bin', str(postgres))
    else:
        process.kill(); process.wait(timeout=15); emulator()
    assert query('SELECT value FROM saved') == 'preserved'
    assert cluster()['Port'] == original['Port']
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables['manage_password'] = False; run('apply', '-auto-approve')
    password = 'caller-managed-terraform-password'
    assert 'MasterUserSecret' not in cluster()
    assert query('SELECT value FROM saved') == 'preserved'
    until(lambda: not secrets.list_secrets()['SecretList'])
    assert 'No changes' in run('plan', '-detailed-exitcode')
    # Both providers retain the old creation-only key input after disabling management.
    # Change ARN to the same key's ID so re-enablement explicitly sends that key again.
    path.write_text(path.read_text().replace('var.manage_password ? aws_kms_key.database.arn : null',
        'var.manage_password ? aws_kms_key.database.key_id : null'))
    variables['manage_password'] = True; run('apply', '-auto-approve')
    assert cluster()['MasterUserSecret']['KmsKeyId'] == original['MasterUserSecret']['KmsKeyId']
    arn = cluster()['MasterUserSecret']['SecretArn']; _, password = credentials(secrets, arn)
    assert query('SELECT value FROM saved') == 'preserved'
    assert cluster()['DBClusterArn'] == original['DBClusterArn']
    assert 'No changes' in run('plan', '-detailed-exitcode')
    run('destroy', '-auto-approve')
    assert api.describe_db_clusters()['DBClusters'] == [] and api.describe_db_instances()['DBInstances'] == []
    until(lambda: not secrets.list_secrets()['SecretList'])
