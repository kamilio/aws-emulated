import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from test_discovered_logs import services
from test_rds import client
from test_rds_instances import postgres, sql

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Set AWS_MOCK_TEST_RDS=1 for native PostgreSQL integration')


@pytest.mark.parametrize('independent',[False,True],ids=['combined','independent'])
@pytest.mark.parametrize('version', ['6.70.0', '6.74.0'])
@pytest.mark.parametrize('managed', [False, True], ids=['write-only', 'managed'])
def test_published_rds_module_sql_password_import_update_restart_destroy(emulator, services, postgres, tmp_path, managed, version, independent):
    binary = os.environ.get('AWS_MOCK_RDS_MODULE_BINARY')
    if independent:
        names=['ec2','kms','secretsmanager','sts','rds']
        for name in names:
            process,endpoint,state=services(name,*(['--postgres-bin',str(postgres)] if name=='rds' else []))
        def restart():
            services.stop()
            for name in names:services(name,*(['--postgres-bin',str(postgres)] if name=='rds' else []))
        secrets_endpoint=services.endpoints['secretsmanager']
    else:
        process,endpoint,state=emulator('--postgres-bin',str(postgres),executable=binary)
        secrets_endpoint=endpoint
        def restart():emulator.stop();emulator(executable=binary)

    api = client(endpoint)
    terraform = str(Path('.tools/terraform').resolve())
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/rds-module', work, ignore=shutil.ignore_patterns('.terraform', 'terraform.tfstate*'))
    if version != '6.70.0':
        main = work / 'main.tf'
        main.write_text(main.read_text().replace('= 6.70.0', '= ' + version))
        lock = work / '.terraform.lock.hcl'
        original = lock.read_text()
        lock.write_text((Path('tests/terraform/provider-compatibility') / (version + '.lock.hcl')).read_text() + '\n' +
                        original[original.index('provider "registry.terraform.io/hashicorp/random"'):])
    variables = ['-var=endpoint=' + endpoint, '-var=manage_password=' + str(managed).lower()]
    if independent:variables+=['-var=service_endpoints='+json.dumps(services.endpoints)]
    password = 'local-module-password'
    def run(*args):
        result = subprocess.run([terraform, args[0], '-input=false', '-no-color', *args[1:]], cwd=work, text=True, capture_output=True, timeout=240, env=dict(os.environ, TF_VAR_password=password))
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout
    def outputs():
        return {k: v['value'] for k, v in json.loads(subprocess.check_output([terraform, 'output', '-json'], cwd=work)).items()}
    def instance():
        return api.describe_db_instances(DBInstanceIdentifier='module-postgres')['DBInstances'][0]
    run('init', '-lockfile=readonly')
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    first = outputs(); database = instance()
    secrets = client(secrets_endpoint, 'secretsmanager')
    if managed:
        assert first['secret_arn'] == database['MasterUserSecret']['SecretArn']
        password = json.loads(secrets.get_secret_value(SecretId=first['secret_arn'])['SecretString'])['password']
    assert first['database_endpoint'] == database['Endpoint']['Address'] + ':' + str(database['Endpoint']['Port'])
    assert database['DBParameterGroups'][0]['DBParameterGroupName'] == first['parameter_group_id']
    assert database['DBSubnetGroup']['DBSubnetGroupName'] == first['subnet_group_id']
    assert sql(postgres, database, state, 'SHOW statement_timeout;', password=password) == '1s'
    sql(postgres, database, state, "CREATE TABLE items (name text); INSERT INTO items VALUES ('module data');", password=password)
    assert password not in (work / 'terraform.tfstate').read_text()
    old_password = password
    if not managed: password = 'rotated-module-password'
    variables += ['-var=environment=staging', '-var=statement_timeout=2000', '-var=password_version=2']
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    assert outputs()['database_arn'] == first['database_arn']
    assert instance()['Endpoint'] == database['Endpoint']
    assert sql(postgres, database, state, 'SELECT name FROM items; SHOW statement_timeout;', password=password) == 'module data\n2s'
    if not managed:
        assert 'password authentication failed' in sql(postgres, database, state, 'SELECT 1;', password=old_password, success=False)
    else:
        assert outputs()['secret_arn'] == first['secret_arn']
        assert json.loads(secrets.get_secret_value(SecretId=first['secret_arn'])['SecretString'])['password'] == password
        api.modify_db_instance(DBInstanceIdentifier='module-postgres', RotateMasterUserPassword=True, ApplyImmediately=True)
        password = json.loads(secrets.get_secret_value(SecretId=first['secret_arn'])['SecretString'])['password']
        assert password != old_password
        assert 'password authentication failed' in sql(postgres, database, state, 'SELECT 1;', password=old_password, success=False)
        assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    assert password not in (work / 'terraform.tfstate').read_text()
    restart()
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    assert sql(postgres, database, state, 'SELECT name FROM items;', password=password) == 'module data'
    address = 'module.database.module.db_instance.aws_db_instance.this[0]'
    subprocess.run([terraform, 'state', 'rm', address], cwd=work, check=True, capture_output=True)
    run('import', *variables, address, 'module-postgres')
    # Import omits provider-only flags and the write-only password version.
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    assert sql(postgres, database, state, 'SELECT name FROM items;', password=password) == 'module data'
    assert {tag['Key']: tag['Value'] for tag in instance()['TagList']} == {'Environment': 'staging', 'ManagedBy': 'Terraform'}
    assert password not in (work / 'terraform.tfstate').read_text()
    if not managed:
        variables += ['-var=manage_password=true']
        run('apply', '-auto-approve', *variables)
        managed_arn = instance()['MasterUserSecret']['SecretArn']
        # Both tested provider versions keep the old computed block while planning this update.
        # The resource state is current, but root outputs need a refresh-only apply.
        assert not outputs().get('secret_arn')
        output_plan = run('plan', *variables)
        assert 'Changes to Outputs' in output_plan and 'without changing any real infrastructure' in output_plan
        run('apply', '-refresh-only', '-auto-approve', *variables)
        assert outputs()['secret_arn'] == managed_arn
        password = json.loads(secrets.get_secret_value(SecretId=managed_arn)['SecretString'])['password']
        assert instance()['MasterUserSecret']['SecretArn'] == managed_arn
        assert sql(postgres, database, state, 'SELECT name FROM items;', password=password) == 'module data'
        assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    managed_arn = instance()['MasterUserSecret']['SecretArn']
    previous = password
    password = 'final-supplied-module-password'
    variables += ['-var=manage_password=false', '-var=password_version=3']
    run('apply', '-auto-approve', *variables)
    assert 'MasterUserSecret' not in instance()
    assert outputs()['secret_arn'] == managed_arn
    output_plan = run('plan', *variables)
    assert 'Changes to Outputs' in output_plan and 'without changing any real infrastructure' in output_plan
    run('apply', '-refresh-only', '-auto-approve', *variables)
    assert not outputs().get('secret_arn')
    assert not secrets.list_secrets()['SecretList']
    assert outputs()['database_arn'] == first['database_arn']
    assert instance()['Endpoint'] == database['Endpoint']
    assert sql(postgres, database, state, 'SELECT name FROM items;', password=password) == 'module data'
    assert 'password authentication failed' in sql(postgres, database, state, 'SELECT 1;', password=previous, success=False)
    assert password not in (work / 'terraform.tfstate').read_text()
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    restart()
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    assert sql(postgres, database, state, 'SELECT name FROM items;', password=password) == 'module data'
    run('destroy', '-auto-approve', *variables)
    assert not api.describe_db_instances()['DBInstances']
    if managed: assert not secrets.list_secrets()['SecretList']
    assert not api.describe_db_subnet_groups()['DBSubnetGroups']
    assert not list(state.with_suffix('.rds').glob('*/pgdata'))
    if independent:
        import sqlite3
        with sqlite3.connect(state) as db:
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name IN ('secrets','kms_keys','ec2_resources')").fetchone()
