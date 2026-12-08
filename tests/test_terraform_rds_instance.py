import os
import shutil
import subprocess
from pathlib import Path

import pytest
import requests
from test_discovered_logs import services, until
from test_iam_service_linked import delete
from test_rds_discovered_network import count
from test_rds import client, error
from test_rds_instances import postgres, sql

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Set AWS_MOCK_TEST_RDS=1 for native PostgreSQL integration')


@pytest.mark.parametrize('independent,provider_version',[(False,'6.70.0'),(True,'6.74.0'),(True,'5.100.0')])
def test_terraform_postgres_sql_restart_update_destroy(emulator, services, postgres, tmp_path, independent, provider_version):
    terraform = shutil.which('terraform') or str(Path('.tools/terraform').resolve())
    if not Path(terraform).is_file(): pytest.skip('Terraform is required')
    if independent:
        target,ec2_endpoint,_=services('ec2')
        services('sts')
        iam_process,iam_endpoint,_=services('iam')
        process,endpoint,state=services('rds','--postgres-bin',str(postgres))
        def restart():
            iam_process.kill();iam_process.wait(timeout=15);services('iam')
            target.kill();target.wait(timeout=15);services('ec2')
            process.kill();process.wait(timeout=15);services('rds','--postgres-bin',str(postgres))
    else:
        process, endpoint, state = emulator('--postgres-bin', str(postgres))
        ec2_endpoint=endpoint
        def restart():process.kill();process.wait(timeout=15);emulator()
    api = client(endpoint)
    logging_enabled = 'logs' in requests.get(endpoint + '/health', timeout=5).json()['services']
    work = tmp_path / 'terraform'
    shutil.copytree('tests/terraform/rds-instance', work)
    if provider_version!='6.70.0':
        config=work/'main.tf';config.write_text(config.read_text().replace('= 6.70.0','= '+provider_version));(work/'.terraform.lock.hcl').unlink()
    def run(*args):
        result = subprocess.run([terraform, *args, '-input=false', '-no-color'], cwd=work, text=True, capture_output=True, timeout=180)
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout + result.stderr
    run('init', *(['-lockfile=readonly'] if provider_version=='6.70.0' else []))
    variables = ['-var=endpoint=' + endpoint]
    if independent:
        import json
        variables += ['-var=service_endpoints='+json.dumps(services.endpoints)]
    run('apply', '-auto-approve', *variables)
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    instance = api.describe_db_instances(DBInstanceIdentifier='local-postgres')['DBInstances'][0]
    assert instance['DBSubnetGroup']['DBSubnetGroupName'] == 'local-database'
    assert len(instance['VpcSecurityGroups']) == 1
    if independent:
        iam=client(iam_endpoint,'iam')
        role=iam.get_role(RoleName='AWSServiceRoleForRDS')['Role']
        assert subprocess.check_output([terraform,'output','-raw','service_role_arn'],cwd=work,text=True)==role['Arn']
        result=delete(iam,'AWSServiceRoleForRDS')[1]
        assert result['Status']=='FAILED'
        assert result['Reason']['RoleUsageList']==[{'Region':'us-east-1','Resources':[instance['DBInstanceArn']]}]
    ec2=client(ec2_endpoint,'ec2')
    error('DependencyViolation', ec2.delete_subnet, SubnetId=instance['DBSubnetGroup']['Subnets'][0]['SubnetIdentifier'])
    error('DependencyViolation', ec2.delete_security_group, GroupId=instance['VpcSecurityGroups'][0]['VpcSecurityGroupId'])
    assert sql(postgres, instance, state, 'SHOW max_connections;', password='terraform-local-password') == '100'
    sql(postgres, instance, state, "CREATE TABLE items (name text); INSERT INTO items VALUES ('Terraform SQL');", password='terraform-local-password')
    error('InvalidDBParameterGroupState', api.delete_db_parameter_group, DBParameterGroupName='local-postgres')
    error('InvalidDBSubnetGroupStateFault', api.delete_db_subnet_group, DBSubnetGroupName='local-database')
    for address,identifier in [('aws_db_subnet_group.database','local-database'),('aws_db_parameter_group.database','local-postgres')]:
        subprocess.run([terraform,'state','rm',address],cwd=work,check=True,capture_output=True)
        result=subprocess.run([terraform,'import','-input=false','-no-color',*variables,address,identifier],cwd=work,text=True,capture_output=True,timeout=180)
        assert result.returncode==0,result.stdout+result.stderr
    assert 'No changes' in run('plan','-detailed-exitcode',*variables)
    if independent:
        import sqlite3
        with sqlite3.connect(state) as db:
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name IN ('ec2_resources','iam_resources')").fetchone()

    restart()
    if independent:assert iam.get_role(RoleName='AWSServiceRoleForRDS')['Role']['RoleId']==role['RoleId']
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    assert sql(postgres, instance, state, 'SELECT name FROM items;', password='terraform-local-password') == 'Terraform SQL'
    variables += ['-var=replace_security_group=true', '-var=max_connections=120', '-var=log_statement=all', '-var=database_password=rotated-terraform-password', '-var=database_protected=true']
    run('apply', '-auto-approve', *variables)
    updated=api.describe_db_instances(DBInstanceIdentifier='local-postgres')['DBInstances'][0]
    assert updated['VpcSecurityGroups']!=instance['VpcSecurityGroups']
    assert updated['Endpoint']==instance['Endpoint'] and updated['DbiResourceId']==instance['DbiResourceId']
    assert 'No changes' in run('plan', '-detailed-exitcode', *variables)
    assert sql(postgres, instance, state, 'SELECT name FROM items;', password='rotated-terraform-password') == 'Terraform SQL'
    assert sql(postgres, instance, state, 'SHOW max_connections; SHOW log_statement;', password='rotated-terraform-password') == '100\nall'
    if logging_enabled:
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
    assert client(ec2_endpoint, 'ec2').describe_subnets(Filters=[{'Name':'default-for-az','Values':['false']}])['Subnets'] == []
    if independent:
        until(lambda:count(state,'rds_roles')==0)
        assert iam.get_role(RoleName='AWSServiceRoleForRDS')['Role']['RoleId']==role['RoleId']
        assert delete(iam,'AWSServiceRoleForRDS')[1]['Status']=='SUCCEEDED'


@pytest.mark.parametrize('provider_version',['6.74.0','5.100.0'])
def test_terraform_postgres17_encrypted_multi_az_managed_database(services, tmp_path, provider_version):
    import json
    from test_rds_rotation import credentials
    terraform = Path(shutil.which('terraform') or '.tools/terraform').resolve()
    postgres = Path(os.environ.get('AWS_MOCK_POSTGRES17_BIN','.tools/postgres17/bin')).resolve()
    cryptfs = os.environ.get('AWS_MOCK_CACHE_CRYPTFS')
    if not terraform.is_file() or not (postgres/'postgres').is_file() or not cryptfs:
        pytest.skip('Requires Terraform, PostgreSQL 17, gocryptfs and FUSE')
    for service in ['ec2','iam','sts','kms']: services(service)
    _, secret_url, _ = services('secretsmanager'); secrets = client(secret_url,'secretsmanager')
    process, endpoint, state = services('rds','--postgres-bin',str(postgres),'--storage-cryptfs',cryptfs)
    api = client(endpoint)
    work = tmp_path/'terraform'; shutil.copytree('tests/terraform/rds-instance',work)
    config = work/'main.tf'
    config.write_text(config.read_text().replace('= 6.70.0','= '+provider_version)
        .replace('"postgres16"','"postgres17"').replace('engine_version          = "16"','engine_version          = "17"')
        .replace('password                = var.database_password','manage_master_user_password = true')
        .replace('backup_retention_period = 0','backup_retention_period = 7\n  multi_az = var.multi_az\n  storage_encrypted = true\n  storage_type = "gp3"\n  max_allocated_storage = 100')
        +'\nvariable "multi_az" { default = true }\n')
    shutil.copyfile('tests/terraform/provider-compatibility/'+provider_version+'.lock.hcl',work/'.terraform.lock.hcl')
    variables = dict(endpoint=endpoint,service_endpoints=services.endpoints,multi_az=True)
    def run(*args):
        (work/'settings.auto.tfvars.json').write_text(json.dumps(variables))
        flags = [] if args[0]=='state' else ['-input=false','-no-color']
        result = subprocess.run([str(terraform),args[0],*flags,*args[1:]],cwd=work,
            env=dict(os.environ,TMPDIR=str(Path('.work').resolve())),capture_output=True,text=True,timeout=240)
        assert result.returncode==0,(result.stdout+result.stderr)[-16000:]
        return result.stdout+result.stderr
    def instance():return api.describe_db_instances(DBInstanceIdentifier='local-postgres')['DBInstances'][0]
    run('init','-lockfile=readonly');run('apply','-auto-approve')
    target=instance();assert target['MultiAZ'] and target['StorageEncrypted']
    assert target['BackupRetentionPeriod']==7 and target['MaxAllocatedStorage']==100
    _,password=credentials(secrets,target['MasterUserSecret']['SecretArn'])
    sql(postgres,target,state,"CREATE TABLE saved(value text); INSERT INTO saved VALUES('terraform-ha')",password=password)
    api.reboot_db_instance(DBInstanceIdentifier='local-postgres',ForceFailover=True)
    assert instance()['Endpoint']==target['Endpoint']
    assert sql(postgres,target,state,'SELECT value FROM saved',password=password)=='terraform-ha'
    assert 'No changes' in run('plan','-detailed-exitcode')
    run('state','rm','aws_db_instance.database');run('import','aws_db_instance.database','local-postgres')
    # AWS does not return the creation-only password-management flag on import.
    run('apply','-auto-approve')
    assert 'No changes' in run('plan','-detailed-exitcode')
    for enabled in [False,True]:
        variables['multi_az']=enabled;run('apply','-auto-approve')
        assert instance()['MultiAZ']==enabled
        assert 'No changes' in run('plan','-detailed-exitcode')
    process.kill();process.wait(timeout=15);services('rds','--postgres-bin',str(postgres),'--storage-cryptfs',cryptfs)
    assert instance()['Endpoint']==target['Endpoint']
    assert sql(postgres,target,state,'SELECT value FROM saved',password=password)=='terraform-ha'
    run('destroy','-auto-approve')
    assert not api.describe_db_instances()['DBInstances']
    until(lambda:not secrets.list_secrets()['SecretList'])
