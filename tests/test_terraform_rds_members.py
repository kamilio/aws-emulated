"""Terraform owns Aurora member instances and exercises actual SQL through their listeners."""
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest

from test_discovered_logs import services
from test_rds_instances import postgres, sql
from test_sns import client

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_independent_member_terraform_lifecycle(services, postgres, tmp_path, version):
    services('ec2')
    rds_process, rds_endpoint, rds_state = services('rds', '--postgres-bin', str(postgres))
    services('kms')
    secrets_process, secrets_endpoint, _ = services('secretsmanager')
    data_process, endpoint, _ = services('rds-data')
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/rds-members', work)
    path = work / 'main.tf'
    path.write_text(path.read_text().replace('= 6.74.0', '= ' + version))
    shutil.copyfile('tests/terraform/provider-compatibility/' + version + '.lock.hcl', work / '.terraform.lock.hcl')
    terraform = str(Path(shutil.which('terraform') or '.tools/terraform').resolve())
    variables = ['-var=endpoint=' + endpoint, '-var=service_endpoints=' + json.dumps(services.endpoints)]
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *(variables if args[0] != 'init' else []), *args[1:]],
                                cwd=work, capture_output=True, text=True, timeout=240)
        assert result.returncode == 0, (result.stdout + result.stderr)[-18000:]
        return result.stdout
    def outputs():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    run('init', '-lockfile=readonly'); run('apply', '-auto-approve')
    saved = outputs()
    rds = client(rds_endpoint, 'rds')
    member_endpoints = {name: rds.describe_db_instances(DBInstanceIdentifier=name)['DBInstances'][0] for name in saved['member_identifiers']}
    api = client(endpoint, 'rds-data')
    request = dict(resourceArn=saved['database_arn'], secretArn=saved['secret_arn'], database='app')
    def execute(sql): return api.execute_statement(**request, sql=sql)
    execute('CREATE TABLE saved(value text)')
    execute("INSERT INTO saved VALUES ('persisted')")
    for member in member_endpoints.values():
        assert sql(postgres, member, rds_state, 'SELECT value FROM saved', password='terraform-cluster-password') == 'persisted'
    assert 'No changes' in run('plan', '-detailed-exitcode')
    membership = rds.describe_db_clusters(DBClusterIdentifier='native-cluster')['DBClusters'][0]['DBClusterMembers']
    promoted = next(member['DBInstanceIdentifier'] for member in membership if not member['IsClusterWriter'])
    primary = next(rds_state.with_suffix('.rds').glob('*/pgdata/postmaster.pid'))
    previous_pid = primary.read_text().splitlines()[0]
    rds.failover_db_cluster(DBClusterIdentifier='native-cluster', TargetDBInstanceIdentifier=promoted)
    assert primary.read_text().splitlines()[0] != previous_pid
    assert 'No changes' in run('plan', '-detailed-exitcode')
    assert execute('SELECT value FROM saved')['records'] == [[{'stringValue': 'persisted'}]]
    for resource, identifier in [('aws_rds_cluster.database', 'native-cluster'), ('aws_secretsmanager_secret.database', saved['secret_arn']),
                                 ('aws_secretsmanager_secret_version.database', saved['secret_arn'] + '|' + saved['secret_version'])] + [(f'aws_rds_cluster_instance.member[{i}]', name) for i, name in enumerate(saved['member_identifiers'])]:
        subprocess.check_call([terraform, 'state', 'rm', resource], cwd=work, stdout=subprocess.DEVNULL)
        run('import', resource, identifier)
    # RDS password is write-only; importing needs one apply to restore that provider value.
    run('apply', '-auto-approve')
    assert 'No changes' in run('plan', '-detailed-exitcode')
    variables += ['-var=replace_security_group=true', '-var=revision=two', '-var=password=rotated-terraform-data-api', '-var=instance_class=db.r6g.large']
    run('apply', '-auto-approve')
    changed_groups=rds.describe_db_clusters(DBClusterIdentifier='native-cluster')['DBClusters'][0]['VpcSecurityGroups']
    assert changed_groups and changed_groups!=next(iter(member_endpoints.values()))['VpcSecurityGroups']
    assert all(member['VpcSecurityGroups']==changed_groups for member in rds.describe_db_instances()['DBInstances'])
    assert execute('SELECT value FROM saved')['records'] == [[{'stringValue': 'persisted'}]]
    assert 'No changes' in run('plan', '-detailed-exitcode')
    # Out-of-band drift in management is repaired without touching SQL data.
    rds = client(rds_endpoint, 'rds')
    rds.add_tags_to_resource(ResourceName=saved['database_arn'], Tags=[{'Key': 'Revision', 'Value': 'drift'}])
    run('apply', '-auto-approve')
    assert execute('SELECT value FROM saved')['records'] == [[{'stringValue': 'persisted'}]]
    for process in [data_process, secrets_process, rds_process]:
        process.kill(); process.wait(timeout=10)
    services('rds', '--postgres-bin', str(postgres)); services('secretsmanager'); services('rds-data')
    assert execute('SELECT value FROM saved')['records'] == [[{'stringValue': 'persisted'}]]
    assert 'No changes' in run('plan', '-detailed-exitcode')
    membership = rds.describe_db_clusters(DBClusterIdentifier='native-cluster')['DBClusters'][0]['DBClusterMembers']
    assert [member['DBInstanceIdentifier'] for member in membership if member['IsClusterWriter']] == [promoted]
    for name, member in member_endpoints.items():
        restored = rds.describe_db_instances(DBInstanceIdentifier=name)['DBInstances'][0]
        assert restored['Endpoint'] == member['Endpoint'] and restored['DBInstanceClass'] == 'db.r6g.large'
        assert sql(postgres, restored, rds_state, 'SELECT value FROM saved', password='rotated-terraform-data-api') == 'persisted'
    run('destroy', '-auto-approve')
    assert rds.describe_db_clusters()['DBClusters'] == []
    assert rds.describe_db_instances()['DBInstances'] == []
    assert client(secrets_endpoint, 'secretsmanager').list_secrets()['SecretList'] == []
