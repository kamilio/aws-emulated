"""Terraform cluster parameter groups configure real native PostgreSQL settings."""
import json
import os
from pathlib import Path
import shutil
import subprocess

import pytest
from test_discovered_logs import services
from test_rds import client
from test_rds_clusters import sql
from test_rds_instances import postgres

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


@pytest.mark.parametrize('version', ['6.74.0', '5.100.0'])
def test_cluster_parameter_terraform_lifecycle(services, postgres, tmp_path, version):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    work = tmp_path/'terraform'; shutil.copytree('tests/terraform/rds-cluster-parameters', work)
    path = work/'main.tf'; path.write_text(path.read_text().replace('= 6.74.0', '= '+version))
    shutil.copyfile('tests/terraform/provider-compatibility/'+version+'.lock.hcl', work/'.terraform.lock.hcl')
    terraform = str(Path('.tools/terraform').resolve()); variables = dict(endpoint=endpoint)
    def run(*args):
        (work/'settings.auto.tfvars.json').write_text(json.dumps(variables))
        flags = [] if args[0] == 'state' else ['-input=false', '-no-color']
        result = subprocess.run([terraform,args[0],*flags,*args[1:]], cwd=work,
            env=dict(os.environ,TMPDIR=str(Path('.work').resolve())), capture_output=True, text=True, timeout=240)
        assert result.returncode == 0, (result.stdout+result.stderr)[-18000:]
        return result.stdout+result.stderr
    def query(statement):
        return sql(postgres, cluster, state, statement, password='terraform-cluster-password')
    run('init','-lockfile=readonly'); run('apply','-auto-approve')
    cluster = api.describe_db_clusters(DBClusterIdentifier='native-cluster')['DBClusters'][0]
    assert query('SHOW max_connections; SHOW work_mem') == '45\n8MB'
    query("CREATE TABLE saved(value text); INSERT INTO saved VALUES('preserved')")
    assert 'No changes' in run('plan','-detailed-exitcode')
    for resource, identifier in [('aws_rds_cluster_parameter_group.database','native-parameters'),('aws_rds_cluster.database','native-cluster'),('aws_rds_cluster_instance.writer','native-writer')]:
        run('state','rm',resource); run('import',resource,identifier)
    # The imported cluster cannot return its caller-managed password.
    run('apply','-auto-approve'); assert 'No changes' in run('plan','-detailed-exitcode')
    variables.update(revision='two', max_connections='65', work_mem='12288'); run('apply','-auto-approve')
    assert query('SHOW max_connections; SHOW work_mem; SELECT value FROM saved') == '45\n12MB\npreserved'
    assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill(); process.wait(timeout=10); services('rds','--postgres-bin',str(postgres))
    assert query('SHOW max_connections; SHOW work_mem') == '45\n12MB'
    assert 'No changes' in run('plan','-detailed-exitcode')
    api.reboot_db_instance(DBInstanceIdentifier='native-writer')
    assert query('SHOW max_connections; SELECT value FROM saved') == '65\npreserved'
    group = api.describe_db_cluster_parameter_groups(DBClusterParameterGroupName='native-parameters')['DBClusterParameterGroups'][0]
    api.add_tags_to_resource(ResourceName=group['DBClusterParameterGroupArn'],Tags=[{'Key':'Revision','Value':'drift'}])
    api.modify_db_cluster_parameter_group(DBClusterParameterGroupName='native-parameters',Parameters=[{'ParameterName':'work_mem','ParameterValue':'16384','ApplyMethod':'immediate'}])
    run('apply','-auto-approve'); assert query('SHOW work_mem') == '12MB'
    variables['work_mem'] = 'remove'; run('apply','-auto-approve')
    assert query('SHOW work_mem; SELECT value FROM saved') == '4MB\npreserved'
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('destroy','-auto-approve')
    assert api.describe_db_clusters()['DBClusters'] == [] and api.describe_db_instances()['DBInstances'] == []
    assert [g['DBClusterParameterGroupName'] for g in api.describe_db_cluster_parameter_groups()['DBClusterParameterGroups']] == ['default.aurora-postgresql16']
