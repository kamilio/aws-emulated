import json
import os
import socket
import signal
import subprocess
import time
from pathlib import Path

import pytest
from test_rds import client, error

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Set AWS_MOCK_TEST_RDS=1 for native PostgreSQL integration')


@pytest.fixture
def postgres():
    binaries = Path(os.environ.get('AWS_MOCK_POSTGRES_BIN', '.tools/postgres/bin')).resolve()
    if not (binaries / 'postgres').is_file(): pytest.skip('Install PostgreSQL 16 with scripts/install-postgres.py')
    return binaries


def create(api, name='application', *, database='app', **kwargs):
    return api.create_db_instance(DBInstanceIdentifier=name, DBInstanceClass='db.t3.micro', Engine='postgres',
        EngineVersion='16', MasterUsername='developer', MasterUserPassword="local'pass\\word1", DBName=database, AllocatedStorage=20,
        BackupRetentionPeriod=0, **kwargs)['DBInstance']


def sql(postgres, instance, state, statement, *, password="local'pass\\word1", ssl='verify-full', success=True, database='app'):
    env = dict(os.environ, PGPASSWORD=password, PGSSLMODE=ssl, PGSSLROOTCERT=str(state.with_suffix('.rds') / 'ca.crt'), PGCONNECT_TIMEOUT='2')
    result = subprocess.run([str(postgres / 'psql'), '--no-psqlrc', '--quiet', '--no-align', '--tuples-only', '--set=ON_ERROR_STOP=1',
        '--host=' + instance['Endpoint']['Address'], '--port=' + str(instance['Endpoint']['Port']), '--username=developer', '--dbname='+database],
        input=statement, text=True, capture_output=True, env=env, timeout=10)
    if success: assert result.returncode == 0, result.stderr
    else: assert result.returncode != 0, result.stdout
    return result.stdout.strip() if success else result.stderr


def test_real_postgres_tls_sql_stop_start_crash_recovery_delete(emulator, postgres):
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    instance = create(api, Tags=[{'Key': 'Environment', 'Value': 'local'}])
    assert instance['DBInstanceStatus'] == 'available'
    disabled = 'open-source-rds-extended-support-disabled'
    instance = api.modify_db_instance(DBInstanceIdentifier='application', EngineLifecycleSupport=disabled, ApplyImmediately=True)['DBInstance']
    assert instance['EngineLifecycleSupport'] == disabled
    error('NotImplemented', api.modify_db_instance, DBInstanceIdentifier='application', EngineLifecycleSupport='open-source-rds-extended-support', ApplyImmediately=True)
    assert instance['EngineVersion'].startswith('16.')
    assert api.modify_db_instance(DBInstanceIdentifier='application', EngineVersion='16', AllowMajorVersionUpgrade=False, ApplyImmediately=True)['DBInstance']['EngineVersion'] == instance['EngineVersion']
    error('NotImplemented', api.modify_db_instance, DBInstanceIdentifier='application', EngineVersion='17', AllowMajorVersionUpgrade=True, ApplyImmediately=True)
    assert instance['DBParameterGroups'] == [{'DBParameterGroupName': 'default.postgres16', 'ParameterApplyStatus': 'in-sync'}]
    assert api.describe_db_instances(Filters=[{'Name': 'dbi-resource-id', 'Values': [instance['DbiResourceId']]}])['DBInstances'] == [instance]
    assert api.describe_db_instances(Filters=[{'Name': 'engine', 'Values': ['mysql']}])['DBInstances'] == []
    assert instance['TagList'] == [{'Key': 'Environment', 'Value': 'local'}]
    assert 'Local' not in json.dumps(instance, default=str) and 'pass' not in json.dumps(instance, default=str)
    assert api.describe_db_instances(DBInstanceIdentifier=instance['DBInstanceArn'])['DBInstances'] == [instance]
    assert sql(postgres, instance, state, "SELECT current_user, current_database(), (SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid());") == 'developer|app|t'
    sql(postgres, instance, state, "CREATE TABLE items(id integer PRIMARY KEY, name text); INSERT INTO items VALUES(1,'durable');")
    assert sql(postgres, instance, state, 'SELECT name FROM items;') == 'durable'
    assert 'password authentication failed' in sql(postgres, instance, state, 'SELECT 1;', password='wrong-password', success=False)
    assert 'no pg_hba.conf entry' in sql(postgres, instance, state, 'SELECT 1;', ssl='disable', success=False)
    assert 'permission denied' in sql(postgres, instance, state, "SELECT pg_read_file('/etc/passwd');", success=False)
    assert 'superuser' in sql(postgres, instance, state, 'ALTER ROLE developer SUPERUSER;', success=False).lower()
    directories = list(state.with_suffix('.rds').glob('*/pgdata'))
    assert len(directories) == 1
    assert not list(state.with_suffix('.rds').glob('*/bootstrap.sql'))
    ca = (state.with_suffix('.rds') / 'ca.crt').read_bytes()
    pgpid = int((directories[0] / 'postmaster.pid').read_text().splitlines()[0])
    stopped = api.stop_db_instance(DBInstanceIdentifier='application')['DBInstance']
    assert stopped['DBInstanceStatus'] == 'stopped'
    assert stopped['Endpoint'] == instance['Endpoint']
    with pytest.raises(ConnectionRefusedError): socket.create_connection((instance['Endpoint']['Address'], instance['Endpoint']['Port']), timeout=1)
    assert not Path(f'/proc/{pgpid}').exists()
    # Older RDS state stores certificate/key pairs without committed identities.
    (state.with_suffix('.rds') / 'ca.identity.pem').unlink()
    (directories[0].parent / 'server.identity.pem').unlink()
    process.kill(); process.wait(timeout=10); process, _, _ = emulator()
    assert api.describe_db_instances(DBInstanceIdentifier='application')['DBInstances'][0]['DBInstanceStatus'] == 'stopped'
    with socket.socket() as occupied:
        occupied.bind((instance['Endpoint']['Address'], instance['Endpoint']['Port']))
        occupied.listen()
        error('InternalError', api.start_db_instance, DBInstanceIdentifier='application')
        assert api.describe_db_instances(DBInstanceIdentifier='application')['DBInstances'][0]['DBInstanceStatus'] == 'stopped'
    instance = api.start_db_instance(DBInstanceIdentifier='application')['DBInstance']
    assert sql(postgres, instance, state, 'SELECT name FROM items;') == 'durable'
    pgpid = int((directories[0] / 'postmaster.pid').read_text().splitlines()[0])
    process.kill(); process.wait(timeout=10)
    deadline = time.monotonic() + 10
    while Path(f'/proc/{pgpid}').exists() and time.monotonic() < deadline: time.sleep(.05)
    assert not Path(f'/proc/{pgpid}').exists(), 'Orphan PostgreSQL postmaster after emulator crash'
    process, _, _ = emulator()
    recovered = api.describe_db_instances(DBInstanceIdentifier='application')['DBInstances'][0]
    assert recovered['Endpoint'] == instance['Endpoint']
    assert recovered['DBInstanceStatus'] == 'available'
    assert recovered['EngineLifecycleSupport'] == disabled
    assert (state.with_suffix('.rds') / 'ca.crt').read_bytes() == ca
    assert sql(postgres, recovered, state, 'SELECT name FROM items;') == 'durable'
    api.reboot_db_instance(DBInstanceIdentifier='application')
    assert sql(postgres, recovered, state, 'SELECT name FROM items;') == 'durable'
    error('InvalidParameterCombination', api.delete_db_instance, DBInstanceIdentifier='application', SkipFinalSnapshot=False)
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    assert api.describe_db_instances()['DBInstances'] == []
    assert not directories[0].exists()
    assert (state.with_suffix('.rds') / 'ca.crt').read_bytes() == ca
    error('DBInstanceNotFound', api.describe_db_instances, DBInstanceIdentifier='application')


def test_instance_validation_and_resource_isolation(emulator, postgres):
    _, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    error('NotImplemented', api.create_db_instance, DBInstanceIdentifier='unsupported', DBInstanceClass='db.t3.micro', Engine='mariadb', MasterUsername='developer', MasterUserPassword='password123')
    assert api.describe_db_instances()['DBInstances'] == []
    instance = create(api, DeletionProtection=True)
    error('InvalidParameterValue', api.delete_db_instance, DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    for other in [client(endpoint, account='123456789012'), client(endpoint, region='eu-west-1')]:
        error('DBInstanceNotFound', other.describe_db_instances, DBInstanceIdentifier='application')
        assert other.describe_db_instances()['DBInstances'] == []
    error('DBInstanceAlreadyExists', api.create_db_instance, DBInstanceIdentifier='application', DBInstanceClass='db.t3.micro', Engine='postgres', MasterUsername='developer', MasterUserPassword='password123')
    assert sql(postgres, instance, state, 'SELECT 123;') == '123'
    api.modify_db_instance(DBInstanceIdentifier='application', ApplyImmediately=True, MasterUserPassword='rotated-password', DeletionProtection=False)
    assert 'password authentication failed' in sql(postgres, instance, state, 'SELECT 1;', success=False)
    assert sql(postgres, instance, state, 'SELECT 456;', password='rotated-password') == '456'
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)


def test_storage_growth_settings_preserve_data_and_validate_combined_changes(emulator, postgres):
    process, endpoint, state = emulator('--postgres-bin', str(postgres)); api = client(endpoint)
    for maximum in [-1, 19, 21]:
        error('InvalidParameterValue', create, api=api, MaxAllocatedStorage=maximum)
    assert not api.describe_db_instances()['DBInstances']
    instance = create(api, MaxAllocatedStorage=100, StorageType='gp3')
    assert instance['AllocatedStorage'] == 20 and instance['MaxAllocatedStorage'] == 100
    sql(postgres, instance, state, "CREATE TABLE saved(value text); INSERT INTO saved VALUES('storage-settings')")
    for values in [dict(MaxAllocatedStorage=21), dict(AllocatedStorage=101),
                   dict(AllocatedStorage=30, MaxAllocatedStorage=32), dict(AllocatedStorage=19, MaxAllocatedStorage=100)]:
        error('InvalidParameterValue', api.modify_db_instance, DBInstanceIdentifier='application', ApplyImmediately=True, **values)
        current = api.describe_db_instances()['DBInstances'][0]
        assert current['AllocatedStorage'] == 20 and current['MaxAllocatedStorage'] == 100
    current = api.modify_db_instance(DBInstanceIdentifier='application', AllocatedStorage=30, MaxAllocatedStorage=33,
                                    ApplyImmediately=True)['DBInstance']
    assert current['AllocatedStorage'] == 30 and current['MaxAllocatedStorage'] == 33
    # AWS applies the autoscaling setting immediately even without ApplyImmediately.
    current = api.modify_db_instance(DBInstanceIdentifier='application', MaxAllocatedStorage=30, ApplyImmediately=False)['DBInstance']
    assert current['MaxAllocatedStorage'] == 30
    current = api.modify_db_instance(DBInstanceIdentifier='application', MaxAllocatedStorage=100)['DBInstance']
    assert current['MaxAllocatedStorage'] == 100 and current['Endpoint'] == instance['Endpoint']
    process.kill(); process.wait(timeout=15); emulator()
    current = api.describe_db_instances()['DBInstances'][0]
    assert current['AllocatedStorage'] == 30 and current['MaxAllocatedStorage'] == 100
    assert sql(postgres, current, state, 'SELECT value FROM saved') == 'storage-settings'
    current = api.modify_db_instance(DBInstanceIdentifier='application', MaxAllocatedStorage=0, ApplyImmediately=True)['DBInstance']
    assert current['MaxAllocatedStorage'] == 0
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)


def test_postmaster_crash_recovers_existing_sql_data(emulator, postgres):
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    instance = create(api)
    sql(postgres, instance, state, "CREATE TABLE saved (value text); INSERT INTO saved VALUES ('crash-safe');")
    data = next(state.with_suffix('.rds').glob('*/pgdata'))
    pid = int((data / 'postmaster.pid').read_text().splitlines()[0])
    os.kill(pid, signal.SIGKILL)
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if api.describe_db_instances(DBInstanceIdentifier='application')['DBInstances'][0]['DBInstanceStatus'] == 'failed': break
        time.sleep(.05)
    else: raise AssertionError('Dead PostgreSQL was still reported as available')
    process.terminate(); process.wait(timeout=20)
    process, _, _ = emulator()
    restored = api.describe_db_instances(DBInstanceIdentifier='application')['DBInstances'][0]
    assert restored['DBInstanceStatus'] == 'available'
    assert restored['Endpoint'] == instance['Endpoint']
    assert sql(postgres, restored, state, 'SELECT value FROM saved;') == 'crash-safe'
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)


def test_rds_and_ec2_remain_independent_when_reopening_shared_state(emulator, postgres, monkeypatch):
    binaries = Path('.work/rds-feature-binaries').resolve()
    if not all((binaries / name).is_file() for name in ['full', 'rds', 'ec2']):
        pytest.skip('Build full, cli,rds and cli,ec2 binaries into .work/rds-feature-binaries')
    monkeypatch.setenv('AWS_MOCK_POSTGRES_BIN', str(postgres))
    process, endpoint, state = emulator(executable=binaries / 'full')
    api, ec2 = client(endpoint), client(endpoint, 'ec2')
    vpc = ec2.create_vpc(CidrBlock='10.96.0.0/16')['Vpc']['VpcId']
    subnets = [ec2.create_subnet(VpcId=vpc, CidrBlock=f'10.96.{i}.0/24', AvailabilityZone=f'us-east-1{zone}')['Subnet']['SubnetId'] for i, zone in enumerate(['a', 'b'])]
    group = ec2.create_security_group(GroupName='database', Description='Database', VpcId=vpc)['GroupId']
    api.create_db_subnet_group(DBSubnetGroupName='database', DBSubnetGroupDescription='Database', SubnetIds=subnets)
    instance = create(api, DBSubnetGroupName='database', VpcSecurityGroupIds=[group])
    sql(postgres, instance, state, 'CREATE TABLE saved (n integer); INSERT INTO saved VALUES (42);')
    process.terminate(); process.wait(timeout=20)
    process, _, _ = emulator(executable=binaries / 'ec2')
    error('DependencyViolation', ec2.delete_subnet, SubnetId=subnets[0])
    error('DependencyViolation', ec2.delete_security_group, GroupId=group)
    process.terminate(); process.wait(timeout=20)
    process, _, _ = emulator(executable=binaries / 'rds')
    assert sql(postgres, instance, state, 'SELECT n FROM saved;') == '42'
    assert api.describe_db_instances(DBInstanceIdentifier='application')['DBInstances'][0]['Endpoint'] == instance['Endpoint']
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    api.delete_db_subnet_group(DBSubnetGroupName='database')
    process.terminate(); process.wait(timeout=20)
    emulator(executable=binaries / 'ec2')
    ec2.delete_security_group(GroupId=group)
    for subnet in subnets: ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_vpc(VpcId=vpc)


def test_native_parameter_values_and_bootstrap_password_logging(emulator, postgres):
    from test_rds import create_parameters
    _, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    create_parameters(api, 'tuned')
    api.modify_db_parameter_group(DBParameterGroupName='tuned', Parameters=[
        {'ParameterName': 'max_connections', 'ParameterValue': '42', 'ApplyMethod': 'pending-reboot'},
        {'ParameterName': 'shared_buffers', 'ParameterValue': '4096', 'ApplyMethod': 'pending-reboot'},
        {'ParameterName': 'statement_timeout', 'ParameterValue': '250', 'ApplyMethod': 'immediate'},
        {'ParameterName': 'log_statement', 'ParameterValue': 'all', 'ApplyMethod': 'immediate'},
        {'ParameterName': 'rds.force_ssl', 'ParameterValue': '0', 'ApplyMethod': 'immediate'},
    ])
    instance = create(api, DBParameterGroupName='tuned')
    assert sql(postgres, instance, state, 'SHOW max_connections; SHOW shared_buffers; SHOW statement_timeout;') == '42\n32MB\n250ms'
    assert sql(postgres, instance, state, 'SELECT 123;', ssl='disable') == '123'
    assert 'statement timeout' in sql(postgres, instance, state, 'SELECT pg_sleep(2);', success=False)
    error('InvalidDBParameterGroupState', api.delete_db_parameter_group, DBParameterGroupName='tuned')
    api.modify_db_instance(DBInstanceIdentifier='application', ApplyImmediately=True, MasterUserPassword='rotated-logged-password')
    assert sql(postgres, instance, state, 'SELECT 456;', password='rotated-logged-password') == '456'
    logs = next(state.with_suffix('.rds').glob('*/postgres.log')).read_text()
    assert 'SELECT 456;' in logs
    assert 'pass' not in logs.lower(), logs
    assert b'rotated-logged-password' not in state.read_bytes()
    assert not list(state.with_suffix('.rds').glob('*/bootstrap.sql'))
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    api.delete_db_parameter_group(DBParameterGroupName='tuned')
