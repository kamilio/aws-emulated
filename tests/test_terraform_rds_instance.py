import os
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_rds import client, error
from test_rds_instances import postgres, sql

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Set AWS_MOCK_TEST_RDS=1 for native PostgreSQL integration')


def test_terraform_postgres_sql_restart_update_destroy(emulator, postgres, tmp_path):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    logging_enabled = 'logs' in requests.get(endpoint + '/health', timeout=5).json()['services']
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/rds-instance', work)
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    run('init', '-lockfile=readonly')
    variables = ['-var=endpoint=' + endpoint]
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    instance = api.describe_db_instances(DBInstanceIdentifier='local-postgres')['DBInstances'][0]
    assert instance['DBSubnetGroup']['DBSubnetGroupName'] == 'local-database'
    assert len(instance['VpcSecurityGroups']) == 1
    ec2=client(endpoint,'ec2')
    error('DependencyViolation', ec2.delete_subnet, SubnetId=instance['DBSubnetGroup']['Subnets'][0]['SubnetIdentifier'])
    error('DependencyViolation', ec2.delete_security_group, GroupId=instance['VpcSecurityGroups'][0]['VpcSecurityGroupId'])
    assert sql(postgres, instance, state, 'SHOW max_connections;', password='terraform-local-password') == '100'
    sql(postgres, instance, state, "CREATE TABLE items (name text); INSERT INTO items VALUES ('Terraform SQL');", password='terraform-local-password')
    error('InvalidDBParameterGroupState', api.delete_db_parameter_group, DBParameterGroupName='local-postgres')
    error('InvalidDBSubnetGroupStateFault', api.delete_db_subnet_group, DBSubnetGroupName='local-database')
    process.kill(); process.wait(timeout=10); emulator()
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    assert sql(postgres, instance, state, 'SELECT name FROM items;', password='terraform-local-password') == 'Terraform SQL'
    variables += ['-var=max_connections=120', '-var=log_statement=all', '-var=database_password=rotated-terraform-password', '-var=database_protected=true']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    assert sql(postgres, instance, state, 'SELECT name FROM items;', password='rotated-terraform-password') == 'Terraform SQL'
    assert sql(postgres, instance, state, 'SHOW max_connections; SHOW log_statement;', password='rotated-terraform-password') == '100\nall'
    if logging_enabled:
        from test_rds_logs import until
        from test_logs import client as logs_client
        logs = logs_client(endpoint)
        group = '/aws/rds/instance/local-postgres/postgresql'
        def captured():
            return [event for page in logs.get_paginator('filter_log_events').paginate(logGroupName=group) for event in page['events']]
        until(lambda: any('SHOW max_connections' in event['message'] for event in captured()))
        log_ids = {event['eventId'] for event in captured()}
    assert api.describe_db_instances(DBInstanceIdentifier='local-postgres')['DBInstances'][0]['DBParameterGroups'][0]['ParameterApplyStatus'] == 'pending-reboot'
    api.reboot_db_instance(DBInstanceIdentifier='local-postgres')
    assert sql(postgres, instance, state, 'SHOW max_connections;', password='rotated-terraform-password') == '120'
    error('InvalidParameterValue', api.delete_db_instance, DBInstanceIdentifier='local-postgres', SkipFinalSnapshot=True)
    variables[-1] = '-var=database_protected=false'
    run('apply', '-auto-approve', *variables)
    variables[variables.index('-var=log_statement=all')] = '-var=log_statement=remove'
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    assert sql(postgres, instance, state, 'SHOW max_connections; SHOW log_statement;', password='rotated-terraform-password') == '120\nnone'
    run('destroy', '-auto-approve', *variables)
    if logging_enabled:
        assert log_ids <= {event['eventId'] for event in captured()}
    assert api.describe_db_instances()['DBInstances'] == []
    assert api.describe_db_subnet_groups()['DBSubnetGroups'] == []
    assert client(endpoint, 'ec2').describe_subnets(Filters=[{'Name':'default-for-az','Values':['false']}])['Subnets'] == []
