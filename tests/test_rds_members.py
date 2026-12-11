"""Native Aurora member listeners share cluster SQL and survive control-plane failures."""
import json
import os
import socket
import sqlite3
import subprocess

import pytest

from test_discovered_logs import services, until
from test_rds import client, error
from test_rds_instances import postgres, sql
from test_rds_clusters import create as create_cluster
from test_rds_discovered_network import network, subnet_group, count

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


def create(api, name='writer', cluster='application', **kwargs):
    return api.create_db_instance(DBInstanceIdentifier=name, DBClusterIdentifier=cluster,
        DBInstanceClass=kwargs.pop('DBInstanceClass', 'db.t3.medium'), Engine='aurora-postgresql', **kwargs)['DBInstance']


def members(api):
    return api.describe_db_clusters(DBClusterIdentifier='application')['DBClusters'][0]['DBClusterMembers']


def test_member_sql_lifecycle_and_cluster_ownership(services, postgres):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    cluster = create_cluster(api)
    writer = create(api, Tags=[{'Key': 'role', 'Value': 'writer'}])
    sql(postgres, writer, state, 'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    reader = create(api, 'reader', PromotionTier=3)
    assert writer['Endpoint']['Port'] == reader['Endpoint']['Port'] == cluster['Port'] == 5432
    assert len({writer['Endpoint']['Address'], reader['Endpoint']['Address'], cluster['Endpoint'], cluster['ReaderEndpoint']}) == 4
    assert writer['DBClusterIdentifier'] == reader['DBClusterIdentifier'] == 'application'
    assert writer['PromotionTier'] == 1 and reader['PromotionTier'] == 3
    assert writer['TagList'] == [{'Key': 'role', 'Value': 'writer'}]
    assert members(api) == [dict(DBInstanceIdentifier='writer', IsClusterWriter=True, PromotionTier=1, DBClusterParameterGroupStatus='in-sync'),
                           dict(DBInstanceIdentifier='reader', IsClusterWriter=False, PromotionTier=3, DBClusterParameterGroupStatus='in-sync')]
    assert len(list(state.with_suffix('.rds').glob('*/pgdata'))) == 1
    assert sql(postgres, writer, state, 'SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid()') == 't'
    assert sql(postgres, reader, state, 'SELECT value FROM saved') == '42'
    pid = next(state.with_suffix('.rds').glob('*/pgdata/postmaster.pid'))
    backend = pid.read_text().splitlines()[0]
    api.reboot_db_instance(DBInstanceIdentifier='reader')
    assert pid.read_text().splitlines()[0] == backend
    assert sql(postgres, reader, state, 'SELECT value FROM saved') == '42'
    api.reboot_db_instance(DBInstanceIdentifier='writer')
    assert pid.read_text().splitlines()[0] != backend
    assert sql(postgres, reader, state, 'SELECT value FROM saved') == '42'
    error('InvalidDBInstanceState', api.stop_db_instance, DBInstanceIdentifier='reader')
    error('InvalidDBInstanceState', api.start_db_instance, DBInstanceIdentifier='reader')
    error('InvalidParameterCombination', api.create_db_snapshot, DBInstanceIdentifier='reader', DBSnapshotIdentifier='wrong-backup')
    error('InvalidDBClusterStateFault', api.delete_db_cluster, DBClusterIdentifier='application', SkipFinalSnapshot=True)
    api.stop_db_cluster(DBClusterIdentifier='application')
    assert all(doc['DBInstanceStatus'] == 'stopped' for doc in api.describe_db_instances()['DBInstances'])
    for member in [writer, reader]:
        with pytest.raises(ConnectionRefusedError): socket.create_connection((member['Endpoint']['Address'], member['Endpoint']['Port']), timeout=1)
    process.kill(); process.wait(timeout=10)
    process, _, _ = services('rds', '--postgres-bin', str(postgres))
    assert all(doc['DBInstanceStatus'] == 'stopped' for doc in api.describe_db_instances()['DBInstances'])
    api.start_db_cluster(DBClusterIdentifier='application')
    assert sql(postgres, reader, state, 'SELECT value FROM saved') == '42'
    process.kill(); process.wait(timeout=10)
    services('rds', '--postgres-bin', str(postgres))
    assert sql(postgres, writer, state, 'SELECT value FROM saved') == '42'
    assert sql(postgres, reader, state, 'SELECT value FROM saved') == '42'
    # Members own no storage; ordinary AWS/Terraform deletion omits SkipFinalSnapshot.
    error('NotImplemented', api.delete_db_instance, DBInstanceIdentifier='writer', FinalDBSnapshotIdentifier='member-final')
    assert sql(postgres, writer, state, 'SELECT value FROM saved') == '42'
    api.delete_db_instance(DBInstanceIdentifier='writer')
    assert members(api)[0]['DBInstanceIdentifier'] == 'reader' and members(api)[0]['IsClusterWriter'] is True
    assert sql(postgres, reader, state, 'SELECT value FROM saved') == '42'
    api.delete_db_instance(DBInstanceIdentifier='reader', SkipFinalSnapshot=False)
    assert members(api) == []
    assert len(list(state.with_suffix('.rds').glob('*/pgdata'))) == 1
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    assert not list(state.with_suffix('.rds').glob('*/pgdata'))


@pytest.mark.parametrize('region', ['us-east-1', 'cn-north-1', 'us-gov-west-1'])
def test_member_scoped_validation_and_atomic_configuration(services, postgres, region):
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint, region=region)
    cluster = create_cluster(api)
    member = create(api)
    assert len(api.describe_db_instances(Filters=[{'Name': 'db-cluster-id', 'Values': [cluster['DBClusterArn']]}])['DBInstances']) == 1
    error('DBInstanceAlreadyExists', create, api=api)
    for name in ['1invalid', 'bad--name', 'bad/name', 'a' * 64]:
        error('InvalidParameterValue', create, api=api, name=name)
    error('InvalidParameterCombination', create, api=api, name='password', MasterUserPassword='wrong-password')
    error('InvalidParameterValue', create, api=api, name='tier', PromotionTier=16)
    for foreign in [client(endpoint, region='eu-west-1'), client(endpoint, region=region, account='111122223333')]:
        assert foreign.describe_db_instances()['DBInstances'] == []
        error('DBClusterNotFoundFault', create, api=foreign)
    error('InvalidParameterValue', api.modify_db_instance, DBInstanceIdentifier='writer', DBInstanceClass='db.r6g.large', PromotionTier=16, ApplyImmediately=True)
    assert api.describe_db_instances()['DBInstances'][0]['DBInstanceClass'] == 'db.t3.medium'
    changed = api.modify_db_instance(DBInstanceIdentifier='writer', DBInstanceClass='db.r6g.large', PromotionTier=0, AutoMinorVersionUpgrade=False, ApplyImmediately=True)['DBInstance']
    assert changed['Endpoint'] == member['Endpoint'] and changed['PromotionTier'] == 0 and changed['AutoMinorVersionUpgrade'] is False
    assert members(api)[0]['PromotionTier'] == 0
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_member_update BEFORE UPDATE ON rds_resources WHEN NEW.kind='cluster' BEGIN SELECT RAISE(FAIL,'cluster membership'); END")
    error('InternalError', api.modify_db_instance, DBInstanceIdentifier='writer', PromotionTier=5, ApplyImmediately=True)
    assert api.describe_db_instances()['DBInstances'][0]['PromotionTier'] == 0
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_member_update')
    api.delete_db_instance(DBInstanceIdentifier='writer', SkipFinalSnapshot=True)
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_member_admission_checkpoint_and_occupied_listener_recovery(services, postgres):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    create_cluster(api)
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_member BEFORE INSERT ON rds_resources WHEN NEW.kind='db' BEGIN SELECT RAISE(FAIL,'member admission'); END")
    error('InternalError', create, api=api)
    assert api.describe_db_instances()['DBInstances'] == [] and members(api) == []
    with sqlite3.connect(state) as db:
        db.execute('DROP TRIGGER fail_member')
        db.execute("CREATE TRIGGER fail_ready BEFORE UPDATE ON rds_resources WHEN NEW.kind='db' AND json_extract(NEW.document,'$.DBInstanceStatus')='available' BEGIN SELECT RAISE(FAIL,'ready checkpoint'); END")
    error('InternalError', create, api=api)
    member = api.describe_db_instances()['DBInstances'][0]
    sql(postgres, member, state, 'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_ready')
    until(lambda: api.describe_db_instances()['DBInstances'][0]['DBInstanceStatus'] == 'available')
    other = create(api, 'reader')
    api.stop_db_cluster(DBClusterIdentifier='application')
    process.kill(); process.wait(timeout=10)
    with socket.socket() as blocker:
        blocker.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        blocker.bind((member['Endpoint']['Address'], member['Endpoint']['Port'])); blocker.listen()
        services('rds', '--postgres-bin', str(postgres))
        error('InternalError', api.start_db_cluster, DBClusterIdentifier='application')
        failed = api.describe_db_instances(DBInstanceIdentifier='writer')['DBInstances'][0]
        assert failed['DBInstanceStatus'] == 'failed' and failed['Endpoint'] == member['Endpoint']
        assert sql(postgres, other, state, 'SELECT value FROM saved') == '42'
    until(lambda: api.describe_db_instances(DBInstanceIdentifier='writer')['DBInstances'][0]['DBInstanceStatus'] == 'available')
    assert sql(postgres, member, state, 'SELECT value FROM saved') == '42'
    for name in ['writer', 'reader']: api.delete_db_instance(DBInstanceIdentifier=name, SkipFinalSnapshot=True)
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_members_share_parent_dependency_receipts_during_outages(services, postgres):
    network_process, endpoint, network_state = services('ec2'); ec2 = client(endpoint, 'ec2')
    role_process, _, role_state = services('iam')
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    _, subnets, group = network(ec2); subnet_group(api, subnets)
    cluster = create_cluster(api, DBSubnetGroupName='database', VpcSecurityGroupIds=[group])
    for process in [network_process, role_process]: process.kill(); process.wait(timeout=10)
    member = create(api, DBSubnetGroupName='database')
    assert member['VpcSecurityGroups'] == cluster['VpcSecurityGroups']
    assert sql(postgres, member, state, 'SELECT 42') == '42'
    services('ec2'); services('iam')
    assert count(network_state, 'ec2_rds_networks', 'released=0') == 1
    assert count(role_state, 'iam_rds_roles', 'released=0') == 1
    error('DependencyViolation', ec2.delete_security_group, GroupId=group)
    api.delete_db_instance(DBInstanceIdentifier='writer', SkipFinalSnapshot=True)
    error('DependencyViolation', ec2.delete_security_group, GroupId=group)
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    until(lambda: count(role_state, 'iam_rds_roles', 'released=0') == 0)
    until(lambda: count(network_state, 'ec2_rds_networks', 'released=0') == 0)


def test_member_data_api_password_rotation_and_default_logs(services, postgres):
    from test_discovered_logs import events
    _, endpoint, _ = services('logs'); logs = client(endpoint, 'logs')
    source, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    cluster = create_cluster(api, EnableHttpEndpoint=True)
    member = create(api)
    services('kms')
    _, endpoint, _ = services('secretsmanager'); secrets = client(endpoint, 'secretsmanager')
    secret = secrets.create_secret(Name='member', SecretString=json.dumps({'username':'developer', 'password':"local'pass\\word1"}))['ARN']
    data_source, endpoint, _ = services('rds-data'); data = client(endpoint, 'rds-data')
    request = dict(resourceArn=member['DBInstanceArn'], secretArn=secret, database='app')
    data.execute_statement(**request, sql='CREATE TABLE saved(value integer)')
    transaction = data.begin_transaction(**request)['transactionId']
    data.execute_statement(**request, transactionId=transaction, sql='INSERT INTO saved VALUES(42)')
    assert sql(postgres, member, state, 'SELECT count(*) FROM saved') == '0'
    data.commit_transaction(resourceArn=member['DBInstanceArn'], secretArn=secret, transactionId=transaction)
    assert data.execute_statement(**dict(request, resourceArn=cluster['DBClusterArn']), sql='SELECT value FROM saved')['records'] == [[{'longValue':42}]]
    reader = create(api, 'reader')
    reader_request = dict(request, resourceArn=reader['DBInstanceArn'])
    assert data.execute_statement(**reader_request, sql='SELECT pg_is_in_recovery()')['records'] == [[{'booleanValue': True}]]
    error('DatabaseErrorException', data.execute_statement, **reader_request, sql='INSERT INTO saved VALUES(0)')
    api.failover_db_cluster(DBClusterIdentifier='application', TargetDBInstanceIdentifier='reader')
    assert data.execute_statement(**reader_request, sql='SELECT pg_is_in_recovery()')['records'] == [[{'booleanValue': False}]]
    assert data.execute_statement(**request, sql='SELECT pg_is_in_recovery()')['records'] == [[{'booleanValue': True}]]
    sql(postgres, member, state, "DO $$ BEGIN RAISE WARNING 'member-native-output'; END $$")
    until(lambda: any('member-native-output' in e['message'] for e in events(logs, '/aws/rds/cluster/application/postgresql')))
    api.modify_db_cluster(DBClusterIdentifier='application', MasterUserPassword='rotated-member-password', ApplyImmediately=True)
    secrets.put_secret_value(SecretId=secret, SecretString=json.dumps({'username':'developer', 'password':'rotated-member-password'}))
    source.kill(); source.wait(timeout=10); services('rds', '--postgres-bin', str(postgres))
    data_source.kill(); data_source.wait(timeout=10); services('rds-data')
    assert data.execute_statement(**request, sql='SELECT value FROM saved')['records'] == [[{'longValue':42}]]
    assert sql(postgres, member, state, 'SELECT value FROM saved', password='rotated-member-password') == '42'
    api.delete_db_instance(DBInstanceIdentifier='writer', SkipFinalSnapshot=True)
    error('HttpEndpointNotEnabledException', data.execute_statement, **request, sql='SELECT 1')
    api.delete_db_instance(DBInstanceIdentifier='reader', SkipFinalSnapshot=True)
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_member_deletion_closes_connections_and_recovers_failed_membership_checkpoint(services, postgres):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    create_cluster(api)
    writer = create(api); reader = create(api, 'reader')
    sql(postgres, writer, state, 'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    env = dict(os.environ, PGPASSWORD="local'pass\\word1", PGSSLMODE='verify-full', PGSSLROOTCERT=str(state.with_suffix('.rds')/'ca.crt'), PGAPPNAME='owned-member-connection')
    connection = subprocess.Popen([str(postgres/'psql'), '--no-psqlrc', '--host='+reader['Endpoint']['Address'], '--port='+str(reader['Endpoint']['Port']), '--username=developer', '--dbname=app', '--command=SELECT pg_sleep(60)'], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, env=env)
    try:
        until(lambda: sql(postgres, reader, state, "SELECT count(*) FROM pg_stat_activity WHERE application_name='owned-member-connection'") == '1')
        with sqlite3.connect(state) as db:
            db.execute("CREATE TRIGGER fail_member_delete BEFORE UPDATE ON rds_resources WHEN NEW.kind='cluster' BEGIN SELECT RAISE(FAIL,'member removal'); END")
        error('InternalError', api.delete_db_instance, DBInstanceIdentifier='reader', SkipFinalSnapshot=True)
        assert connection.wait(timeout=5) != 0
        assert api.describe_db_instances(DBInstanceIdentifier='reader')['DBInstances'][0]['DBInstanceStatus'] == 'deleting'
        assert len(members(api)) == 2
        assert sql(postgres, writer, state, 'SELECT value FROM saved') == '42'
        process.kill(); process.wait(timeout=10)
        with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_member_delete')
        services('rds', '--postgres-bin', str(postgres))
        error('DBInstanceNotFound', api.describe_db_instances, DBInstanceIdentifier='reader')
        assert len(members(api)) == 1
        assert sql(postgres, writer, state, 'SELECT value FROM saved') == '42'
        api.delete_db_instance(DBInstanceIdentifier='writer', SkipFinalSnapshot=True)
        api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    finally:
        if connection.poll() is None: connection.kill(); connection.wait(timeout=5)
        connection.stderr.close()


@pytest.mark.parametrize('action,status', [('stop_db_cluster', 'stopped'), ('reboot_db_cluster', 'rebooting')])
def test_members_recover_interrupted_cluster_transition(services, postgres, action, status):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    create_cluster(api)
    writer = create(api); reader = create(api, 'reader')
    sql(postgres, writer, state, 'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    with sqlite3.connect(state) as db:
        db.execute(f"CREATE TRIGGER fail_member_transition BEFORE UPDATE ON rds_resources WHEN NEW.kind='db' AND NEW.name='writer' AND json_extract(NEW.document,'$.DBInstanceStatus')='{status}' BEGIN SELECT RAISE(FAIL,'member transition'); END")
    error('InternalError', getattr(api, action), DBClusterIdentifier='application')
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_member_transition')
    services('rds', '--postgres-bin', str(postgres))
    if action == 'stop_db_cluster':
        assert all(doc['DBInstanceStatus'] == 'stopped' for doc in api.describe_db_instances()['DBInstances'])
        for member in [writer, reader]:
            with pytest.raises(ConnectionRefusedError): socket.create_connection((member['Endpoint']['Address'], member['Endpoint']['Port']), timeout=1)
        api.start_db_cluster(DBClusterIdentifier='application')
    for member in [writer, reader]:
        restored = api.describe_db_instances(DBInstanceIdentifier=member['DBInstanceIdentifier'])['DBInstances'][0]
        assert restored['DBInstanceStatus'] == 'available' and restored['Endpoint'] == member['Endpoint']
        assert sql(postgres, restored, state, 'SELECT value FROM saved') == '42'
        api.delete_db_instance(DBInstanceIdentifier=member['DBInstanceIdentifier'])
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_members_recover_parent_postmaster_crash(services, postgres):
    import signal
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    create_cluster(api)
    writer = create(api); reader = create(api, 'reader')
    sql(postgres, writer, state, 'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    pid = next(state.with_suffix('.rds').glob('*/pgdata/postmaster.pid'))
    os.kill(int(pid.read_text().splitlines()[0]), signal.SIGKILL)
    until(lambda: any(m['DBInstanceIdentifier']=='reader' and m['IsClusterWriter']
                      for m in api.describe_db_clusters()['DBClusters'][0]['DBClusterMembers']))
    assert sql(postgres, reader, state, 'SELECT pg_is_in_recovery()') == 'f'
    assert sql(postgres, writer, state, 'SELECT pg_is_in_recovery()') == 't'
    for member in [writer, reader]:
        assert sql(postgres, member, state, 'SELECT value FROM saved') == '42'
        api.delete_db_instance(DBInstanceIdentifier=member['DBInstanceIdentifier'])
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_late_iam_adoption_and_concurrent_members_keep_parent_ownership(services, postgres):
    from concurrent.futures import ThreadPoolExecutor
    from test_iam_service_linked import delete
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    cluster = create_cluster(api)
    with ThreadPoolExecutor(max_workers=4) as pool:
        docs = list(pool.map(lambda i: create(api, f'member-{i}'), range(8)))
    assert len(members(api)) == 8 and sum(m['IsClusterWriter'] for m in members(api)) == 1
    _, endpoint, role_state = services('iam'); iam = client(endpoint, 'iam')
    until(lambda: count(role_state, 'iam_rds_roles', 'released=0') == 1)
    assert delete(iam, 'AWSServiceRoleForRDS')[1]['Reason']['RoleUsageList'] == [{'Region': 'us-east-1', 'Resources': [cluster['DBClusterArn']]}]
    sql(postgres, docs[0], state, 'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    def change(member):
        api.modify_db_instance(DBInstanceIdentifier=member['DBInstanceIdentifier'], PromotionTier=4, ApplyImmediately=True)
    with ThreadPoolExecutor(max_workers=4) as pool: list(pool.map(change, docs))
    assert len(members(api)) == 8 and all(m['PromotionTier'] == 4 for m in members(api))
    def remove(member): api.delete_db_instance(DBInstanceIdentifier=member['DBInstanceIdentifier'])
    with ThreadPoolExecutor(max_workers=4) as pool: list(pool.map(remove, docs[:-1]))
    assert len(members(api)) == 1 and members(api)[0]['IsClusterWriter'] is True
    assert sql(postgres, docs[-1], state, 'SELECT value FROM saved') == '42'
    remove(docs[-1])
    assert count(role_state, 'iam_rds_roles', 'released=0') == 1
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    until(lambda: count(role_state, 'iam_rds_roles', 'released=0') == 0)


def test_members_preserve_local_dependencies_after_module_removal(emulator, postgres):
    from test_iam_service_linked import delete
    full = os.environ.get('AWS_MOCK_RDS_CLUSTER_COMBINED_BINARY')
    if not full: pytest.skip('Set AWS_MOCK_RDS_CLUSTER_COMBINED_BINARY to cli,rds,ec2,iam')
    process, endpoint, state = emulator('--postgres-bin', str(postgres), executable=full)
    api = client(endpoint); ec2 = client(endpoint, 'ec2'); iam = client(endpoint, 'iam')
    _, subnets, group = network(ec2); subnet_group(api, subnets)
    cluster = create_cluster(api, DBSubnetGroupName='database', VpcSecurityGroupIds=[group])
    writer = create(api); reader = create(api, 'reader')
    sql(postgres, writer, state, 'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    assert delete(iam, 'AWSServiceRoleForRDS')[1]['Reason']['RoleUsageList'] == [{'Region': 'us-east-1', 'Resources': [cluster['DBClusterArn']]}]
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator('--endpoint-file', str(state.parent/'ec2.json'), executable=os.environ['AWS_MOCK_EC2_BINARY'])
    error('DependencyViolation', ec2.delete_security_group, GroupId=group)
    process.kill(); process.wait(timeout=10)
    process, _, _ = emulator('--endpoint-file', str(state.parent/'iam.json'), executable=os.environ['AWS_MOCK_IAM_BINARY'])
    assert delete(iam, 'AWSServiceRoleForRDS')[1]['Status'] == 'FAILED'
    process.kill(); process.wait(timeout=10)
    emulator('--postgres-bin', str(postgres), executable=full)
    assert len(list(state.with_suffix('.rds').glob('*/pgdata'))) == 1
    for member in [writer, reader]:
        assert sql(postgres, member, state, 'SELECT value FROM saved') == '42'
        api.delete_db_instance(DBInstanceIdentifier=member['DBInstanceIdentifier'])
    assert delete(iam, 'AWSServiceRoleForRDS')[1]['Status'] == 'FAILED'
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    assert delete(iam, 'AWSServiceRoleForRDS')[1]['Status'] == 'SUCCEEDED'
    ec2.delete_security_group(GroupId=group); ec2.delete_subnet(SubnetId=subnets[0])
