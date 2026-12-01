import shutil
import subprocess
from pathlib import Path

import pytest
from test_rds import client, parameters


def test_terraform_rds_groups_update_reset_import_restart_destroy(emulator, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    process, endpoint, _ = emulator()
    api = client(endpoint)
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/rds', work)
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, text=True, capture_output=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    run('init', '-lockfile=readonly')
    variables = ['-var=endpoint=' + endpoint]
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    assert parameters(api, 'local-postgres', Source='user')['max_connections']['ParameterValue'] == '100'
    process.kill(); process.wait(timeout=10); emulator()
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    variables += ['-var=environment=staging', '-var=max_connections=120', '-var=log_statement=all']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    assert parameters(api, 'local-postgres', Source='user')['max_connections']['ParameterValue'] == '120'
    assert parameters(api, 'local-postgres', Source='user')['log_statement']['ParameterValue'] == 'all'
    group = api.describe_db_subnet_groups(DBSubnetGroupName='local-database')['DBSubnetGroups'][0]
    assert group['DBSubnetGroupDescription'] == 'Database staging'
    assert {t['Key']: t['Value'] for t in api.list_tags_for_resource(ResourceName=group['DBSubnetGroupArn'])['TagList']} == {'ManagedBy': 'Terraform', 'Environment': 'staging'}
    variables[-1] = '-var=log_statement=remove'
    run('apply', '-auto-approve', *variables)
    assert set(parameters(api, 'local-postgres', Source='user')) == {'max_connections'}
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    for resource, identifier in [('aws_db_subnet_group.database', 'local-database'), ('aws_db_parameter_group.database', 'local-postgres')]:
        subprocess.run([terraform, 'state', 'rm', resource], cwd=work, check=True, capture_output=True)
        result = subprocess.run([terraform, 'import', '-input=false', '-no-color', *variables, resource, identifier], cwd=work, text=True, capture_output=True, timeout=120)
        assert result.returncode == 0, result.stdout + result.stderr
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    run('destroy', '-auto-approve', *variables)
    assert api.describe_db_subnet_groups()['DBSubnetGroups'] == []
    assert [g['DBParameterGroupName'] for g in api.describe_db_parameter_groups()['DBParameterGroups']] == ['default.postgres16', 'default.postgres19']
    assert client(endpoint, 'ec2').describe_subnets(Filters=[{'Name':'default-for-az','Values':['false']}])['Subnets'] == []
