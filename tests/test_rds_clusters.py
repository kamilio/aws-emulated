"""Native Aurora PostgreSQL cluster control, SQL and independently owned dependencies."""
import json
import os
from pathlib import Path
import signal
import shlex
import socket
import sqlite3
import time

import pytest

from test_discovered_logs import services, events, until
from test_rds import client, error
from test_rds_instances import postgres, sql as instance_sql
from test_rds_discovered_network import network, subnet_group, count

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


def create(api, name='application', **kwargs):
    return api.create_db_cluster(DBClusterIdentifier=name, Engine='aurora-postgresql', EngineVersion='16',
        MasterUsername='developer', MasterUserPassword="local'pass\\word1", DatabaseName='app', BackupRetentionPeriod=0, **kwargs)['DBCluster']


def sql(postgres, cluster, state, statement, **kwargs):
    return instance_sql(postgres, {'Endpoint': {'Address': cluster['Endpoint'], 'Port': cluster['Port']}}, state, statement, **kwargs)


@pytest.mark.parametrize('port', [5432, 15432])
def test_cluster_endpoints_share_configured_port_without_collisions(services, postgres, port):
    from test_rds_members import create as member
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    clusters = [create(api, name, **({} if port == 5432 else {'Port': port})) for name in ['first', 'second']]
    addresses = set()
    for cluster in clusters:
        name = cluster['DBClusterIdentifier']
        writer = member(api, name + '-writer', cluster=name)
        sql(postgres, cluster, state, "CREATE TABLE isolated(value text); INSERT INTO isolated VALUES ('" + name + "')")
        reader = member(api, name + '-reader', cluster=name)
        custom = api.create_db_cluster_endpoint(DBClusterIdentifier=name,
            DBClusterEndpointIdentifier=name + '-reads', EndpointType='READER')['Endpoint']
        hosts = [cluster['Endpoint'], cluster['ReaderEndpoint'], writer['Endpoint']['Address'], reader['Endpoint']['Address'], custom]
        assert cluster['Port'] == writer['Endpoint']['Port'] == reader['Endpoint']['Port'] == port
        assert not addresses.intersection(hosts) and len(set(hosts)) == len(hosts)
        addresses.update(hosts)
        for host in hosts:
            until(lambda: sql(postgres, dict(cluster, Endpoint=host), state, 'SELECT value FROM isolated') == name)
        api.failover_db_cluster(DBClusterIdentifier=name, TargetDBInstanceIdentifier=name + '-reader')
        assert sql(postgres, cluster, state, 'SELECT value FROM isolated') == name
    process.terminate(); process.wait(timeout=20)
    services('rds', '--postgres-bin', str(postgres))
    for cluster in clusters:
        name = cluster['DBClusterIdentifier']
        restored = api.describe_db_clusters(DBClusterIdentifier=name)['DBClusters'][0]
        assert [restored[k] for k in ['Endpoint', 'ReaderEndpoint', 'Port']] == [cluster[k] for k in ['Endpoint', 'ReaderEndpoint', 'Port']]
        assert sql(postgres, restored, state, 'SELECT value FROM isolated') == name
        api.delete_db_cluster_endpoint(DBClusterEndpointIdentifier=name + '-reads')
        for suffix in ['-reader', '-writer']:
            api.delete_db_instance(DBInstanceIdentifier=name + suffix)
        api.delete_db_cluster(DBClusterIdentifier=name, SkipFinalSnapshot=True)
    for host in addresses:
        with pytest.raises(OSError): socket.create_connection((host, port), timeout=1)


def test_legacy_cluster_and_new_members_keep_saved_endpoints(services, postgres):
    from test_rds_members import create as member
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    cluster = create(api)
    sql(postgres, cluster, state, 'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    api.stop_db_cluster(DBClusterIdentifier='application')
    process.terminate(); process.wait(timeout=20)
    # Older state used the native writer port directly, without a public relay.
    with sqlite3.connect(state) as db:
        document = json.loads(db.execute("SELECT document FROM rds_resources WHERE kind='cluster'").fetchone()[0])
        document['Port'] = document['Local'].pop('NativePort')
        document['Endpoint'] = '127.0.0.1'
        document['ReaderEndpoint'] = '127.0.0.2'
        db.execute("UPDATE rds_resources SET document=? WHERE kind='cluster'", [json.dumps(document)])
    services('rds', '--postgres-bin', str(postgres))
    restored = api.start_db_cluster(DBClusterIdentifier='application')['DBCluster']
    assert restored['Endpoint'] == document['Endpoint'] and restored['Port'] == document['Port']
    assert sql(postgres, restored, state, 'SELECT value FROM saved') == '42'
    writer = member(api)
    reader = member(api, 'reader')
    assert instance_sql(postgres, writer, state, 'SELECT value FROM saved') == '42'
    assert instance_sql(postgres, reader, state, 'SELECT value, pg_is_in_recovery() FROM saved') == '42|t'
    for name in ['reader', 'writer']: api.delete_db_instance(DBInstanceIdentifier=name)
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_cluster_native_lifecycle_tags_http_endpoint_and_restart(services, postgres):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    cluster = create(api, Tags=[{'Key': 'Environment', 'Value': 'dev'}])
    assert cluster['Status'] == 'available' and cluster['Engine'] == 'aurora-postgresql'
    assert cluster['TagList'] == [{'Key': 'Environment', 'Value': 'dev'}]
    assert cluster['DBClusterMembers'] == []
    assert 'Local' not in cluster and 'MasterUserPassword' not in cluster
    assert api.describe_db_instances()['DBInstances'] == []
    assert api.describe_global_clusters()['GlobalClusters'] == []
    missing = error('GlobalClusterNotFoundFault', api.describe_global_clusters, GlobalClusterIdentifier='missing', Marker='bad')
    assert missing['ResponseMetadata']['HTTPStatusCode'] == 404
    error('InvalidParameterValue', api.describe_global_clusters, GlobalClusterIdentifier='missing', MaxRecords=19)
    error('InvalidParameterValue', api.describe_global_clusters, Marker='bad')
    assert api.describe_global_clusters(MaxRecords=20)['GlobalClusters'] == []
    assert sql(postgres, cluster, state, "SELECT current_user, current_database(), (SELECT ssl FROM pg_stat_ssl WHERE pid=pg_backend_pid())") == 'developer|app|t'
    sql(postgres, cluster, state, "CREATE TABLE saved(value text); INSERT INTO saved VALUES ('persistent-cluster');")
    assert api.enable_http_endpoint(ResourceArn=cluster['DBClusterArn'])['HttpEndpointEnabled'] is True
    assert api.disable_http_endpoint(ResourceArn=cluster['DBClusterArn'])['HttpEndpointEnabled'] is False
    assert api.modify_db_cluster(DBClusterIdentifier='application', EnableHttpEndpoint=True, ApplyImmediately=True)['DBCluster']['HttpEndpointEnabled'] is True
    api.add_tags_to_resource(ResourceName=cluster['DBClusterArn'], Tags=[{'Key': 'Environment', 'Value': 'updated'}])
    assert api.list_tags_for_resource(ResourceName=cluster['DBClusterArn'])['TagList'] == [{'Key': 'Environment', 'Value': 'updated'}]
    assert api.describe_db_clusters(DBClusterIdentifier=cluster['DBClusterArn'])['DBClusters'][0]['TagList'] == [{'Key': 'Environment', 'Value': 'updated'}]
    assert api.stop_db_cluster(DBClusterIdentifier='application')['DBCluster']['Status'] == 'stopped'
    with pytest.raises(ConnectionRefusedError): socket.create_connection((cluster['Endpoint'], cluster['Port']), timeout=1)
    process.kill(); process.wait(timeout=10)
    process, _, _ = services('rds', '--postgres-bin', str(postgres))
    assert api.describe_db_clusters()['DBClusters'][0]['Status'] == 'stopped'
    api.start_db_cluster(DBClusterIdentifier='application')
    assert sql(postgres, cluster, state, 'SELECT value FROM saved') == 'persistent-cluster'
    api.reboot_db_cluster(DBClusterIdentifier='application')
    assert sql(postgres, cluster, state, 'SELECT value FROM saved') == 'persistent-cluster'
    process.kill(); process.wait(timeout=10)
    services('rds', '--postgres-bin', str(postgres))
    restored = api.describe_db_clusters()['DBClusters'][0]
    assert restored['DbClusterResourceId'] == cluster['DbClusterResourceId'] and restored['Port'] == cluster['Port']
    assert restored['HttpEndpointEnabled'] is True
    assert sql(postgres, restored, state, 'SELECT value FROM saved') == 'persistent-cluster'
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    assert api.describe_db_clusters()['DBClusters'] == []
    assert not list(state.with_suffix('.rds').glob('*/pgdata'))


def test_cluster_discovery_filters(emulator, postgres):
    _, endpoint, _ = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    cluster = create(api)
    try:
        by_id = dict(Name='db-cluster-id', Values=['other', cluster['DBClusterArn']])
        assert api.describe_db_clusters(Filters=[by_id])['DBClusters'][0]['DBClusterIdentifier'] == 'application'
        for name in ['clone-group-id', 'domain']:
            assert api.describe_db_clusters(Filters=[by_id, dict(Name=name, Values=['absent'])])['DBClusters'] == []
        error('InvalidParameterValue', api.describe_db_clusters, Filters=[dict(Name='unknown', Values=['x'])])
    finally:
        api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


@pytest.mark.parametrize('region', ['us-east-1', 'cn-north-1', 'us-gov-west-1'])
def test_cluster_scope_validation_password_and_protection(services, postgres, region):
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint, region=region)
    cluster = create(api, DeletionProtection=True)
    for scoped in [client(endpoint, account='111122223333', region=region), client(endpoint, region='eu-west-1')]:
        assert scoped.describe_db_clusters()['DBClusters'] == []
        error('DBClusterNotFoundFault', scoped.describe_db_clusters, DBClusterIdentifier='application')
    error('DBClusterAlreadyExistsFault', lambda: create(api))
    error('InvalidParameterCombination', api.delete_db_cluster, DBClusterIdentifier='application', SkipFinalSnapshot=True)
    error('NotImplemented', api.modify_db_cluster, DBClusterIdentifier='application', MasterUserPassword='new-password-123', EngineVersion='17')
    assert sql(postgres, cluster, state, 'SELECT 42') == '42'
    api.modify_db_cluster(DBClusterIdentifier='application', MasterUserPassword='rotated-password', ApplyImmediately=True, DeletionProtection=False)
    assert 'password authentication failed' in sql(postgres, cluster, state, 'SELECT 1', success=False)
    assert sql(postgres, cluster, state, 'SELECT 7', password='rotated-password') == '7'
    assert not list(state.with_suffix('.rds').glob('*/password.sql'))
    assert api.describe_db_clusters(Filters=[{'Name': 'db-cluster-resource-id', 'Values': [cluster['DbClusterResourceId']]}])['DBClusters'][0]['DBClusterIdentifier'] == 'application'
    assert api.describe_db_clusters(Filters=[{'Name': 'engine', 'Values': ['aurora-mysql']}])['DBClusters'] == []
    error('InvalidParameterCombination', api.delete_db_cluster, DBClusterIdentifier='application', SkipFinalSnapshot=True, FinalDBSnapshotIdentifier='final')
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_cluster_data_api_transactions_and_default_logs(services, postgres):
    _, log_endpoint, _ = services('logs')
    logs = client(log_endpoint, 'logs')
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres))
    api = client(endpoint)
    cluster = create(api, EnableHttpEndpoint=True)
    services('kms')
    _, secret_endpoint, _ = services('secretsmanager')
    secret = client(secret_endpoint, 'secretsmanager').create_secret(Name='cluster', SecretString=json.dumps({'username': 'developer', 'password': "local'pass\\word1"}))['ARN']
    source, data_endpoint, _ = services('rds-data')
    data = client(data_endpoint, 'rds-data')
    request = dict(resourceArn=cluster['DBClusterArn'], secretArn=secret, database='app')
    data.execute_statement(**request, sql='CREATE TABLE saved(value integer)')
    transaction = data.begin_transaction(**request)['transactionId']
    data.execute_statement(**request, transactionId=transaction, sql='INSERT INTO saved VALUES (42)')
    assert sql(postgres, cluster, state, 'SELECT count(*) FROM saved') == '0'
    data.commit_transaction(resourceArn=cluster['DBClusterArn'], secretArn=secret, transactionId=transaction)
    assert sql(postgres, cluster, state, 'SELECT value FROM saved') == '42'
    data.execute_statement(**request, sql="DO $$ BEGIN RAISE WARNING 'native-cluster-data-api'; END $$")
    group = '/aws/rds/cluster/application/postgresql'
    until(lambda: any('native-cluster-data-api' in event['message'] for event in events(logs, group)))
    source.kill(); source.wait(timeout=10); services('rds-data')
    assert data.execute_statement(**request, sql='SELECT value FROM saved')['records'] == [[{'longValue': 42}]]
    api.disable_http_endpoint(ResourceArn=cluster['DBClusterArn'])
    error('HttpEndpointNotEnabledException', data.execute_statement, **request, sql='SELECT value FROM saved')
    api.enable_http_endpoint(ResourceArn=cluster['DBClusterArn'])
    assert data.execute_statement(**request, sql='SELECT value FROM saved')['records'] == [[{'longValue': 42}]]
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    until(lambda: any('database system is shut down' in event['message'] for event in events(logs, group)))
    error('HttpEndpointNotEnabledException', data.execute_statement, **request, sql='SELECT 1')


def test_cluster_network_and_role_are_owned_independently(services, postgres):
    _, endpoint, network_state = services('ec2'); ec2 = client(endpoint, 'ec2')
    _, endpoint, role_state = services('iam'); iam = client(endpoint, 'iam')
    source, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    vpc, subnets, group = network(ec2)
    subnet_group(api, subnets)
    cluster = create(api, DBSubnetGroupName='database', VpcSecurityGroupIds=[group])
    assert cluster['DBSubnetGroup'] == 'database'
    assert cluster['VpcSecurityGroups'] == [{'VpcSecurityGroupId': group, 'Status': 'active'}]
    assert count(network_state, 'ec2_rds_networks', 'released=0') == 1
    assert count(role_state, 'iam_rds_roles', 'released=0') == 1
    assert iam.get_role(RoleName='AWSServiceRoleForRDS')['Role']['Arn'].endswith('/AWSServiceRoleForRDS')
    for subnet in subnets: error('DependencyViolation', ec2.delete_subnet, SubnetId=subnet)
    error('DependencyViolation', ec2.delete_security_group, GroupId=group)
    error('InvalidDBSubnetGroupStateFault', api.delete_db_subnet_group, DBSubnetGroupName='database')
    source.kill(); source.wait(timeout=10); services('rds', '--postgres-bin', str(postgres))
    assert sql(postgres, cluster, state, 'SELECT 42') == '42'
    assert count(network_state, 'ec2_rds_networks', 'released=0') == 1
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    until(lambda: count(network_state, 'ec2_rds_networks', 'released=0') == 0)
    until(lambda: count(role_state, 'iam_rds_roles', 'released=0') == 0)
    api.delete_db_subnet_group(DBSubnetGroupName='database')
    for subnet in subnets: ec2.delete_subnet(SubnetId=subnet)
    ec2.delete_security_group(GroupId=group); ec2.delete_vpc(VpcId=vpc)


def test_cluster_postgres_crash_and_failed_password_checkpoint(services, postgres):
    process, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    cluster = create(api)
    sql(postgres, cluster, state, "CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)")
    directory = next(state.with_suffix('.rds').glob('*/pgdata'))
    os.kill(int((directory/'postmaster.pid').read_text().splitlines()[0]), signal.SIGKILL)
    until(lambda: api.describe_db_clusters()['DBClusters'][0]['Status'] == 'failed')
    api.start_db_cluster(DBClusterIdentifier='application')
    assert sql(postgres, cluster, state, 'SELECT value FROM saved') == '42'
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER fail_checkpoint BEFORE UPDATE ON rds_resources WHEN NEW.kind='cluster' AND json_extract(OLD.document,'$.Local.PasswordPending')=1 AND json_extract(NEW.document,'$.Local.PasswordPending') IS NULL BEGIN SELECT RAISE(FAIL,'password checkpoint'); END")
    error('InternalError', api.modify_db_cluster, DBClusterIdentifier='application', MasterUserPassword='crash-safe-password', ApplyImmediately=True)
    assert sql(postgres, cluster, state, 'SELECT value FROM saved', password='crash-safe-password') == '42'
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_checkpoint')
    services('rds', '--postgres-bin', str(postgres))
    assert sql(postgres, cluster, state, 'SELECT value FROM saved', password='crash-safe-password') == '42'
    assert not list(state.with_suffix('.rds').glob('*/password.sql'))
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


@pytest.mark.parametrize('fault', ['commit', 'lost', 'wrong', 'crash'])
def test_cluster_failed_creation_releases_network_and_role(services, postgres, tmp_path, fault):
    from concurrent.futures import ThreadPoolExecutor
    from test_rds_discovered_network import intercepted
    _, endpoint, network_state = services('ec2'); ec2 = client(endpoint, 'ec2')
    _, _, role_state = services('iam')
    source, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    _, subnets, group = network(ec2); subnet_group(api, subnets)
    if fault == 'commit':
        with sqlite3.connect(state) as db:
            db.execute("CREATE TRIGGER fail_cluster BEFORE INSERT ON rds_resources WHEN NEW.kind='cluster' BEGIN SELECT RAISE(FAIL,'admission failure'); END")
        error('InternalError', create, api=api, DBSubnetGroupName='database', VpcSecurityGroupIds=[group])
        with sqlite3.connect(state) as db: db.execute('DROP TRIGGER fail_cluster')
    else:
        with intercepted(services, tmp_path, 'AcquireRdsNetwork', 'delay' if fault == 'crash' else fault) as (accepted, release), ThreadPoolExecutor() as pool:
            future = pool.submit(create, api, DBSubnetGroupName='database', VpcSecurityGroupIds=[group])
            assert accepted.wait(5)
            if fault == 'crash': source.kill(); source.wait(timeout=10); release.set()
            with pytest.raises(Exception): future.result(timeout=15)
        if fault == 'crash': services('rds', '--postgres-bin', str(postgres))
    until(lambda: count(state, 'rds_networks') == 0 and count(state, 'rds_roles') == 0)
    assert count(network_state, 'ec2_rds_networks', 'released=0') == 0
    assert count(role_state, 'iam_rds_roles', 'released=0') == 0
    assert api.describe_db_clusters()['DBClusters'] == []
    assert not list(state.with_suffix('.rds').glob('*/bootstrap.sql'))
    assert not list(state.with_suffix('.rds').glob('*/pgdata'))
    ec2.delete_security_group(GroupId=group); ec2.delete_subnet(SubnetId=subnets[0])


def test_cluster_failed_initialization_retries_but_never_replaces_saved_data(services, postgres, tmp_path):
    binaries = tmp_path / 'postgres-bin'; binaries.mkdir()
    for path in postgres.iterdir():
        (binaries / path.name).write_text('#!/bin/sh\nexec ' + shlex.quote(str(path)) + ' "$@"\n')
        (binaries / path.name).chmod(0o755)
    (binaries / 'initdb').unlink()
    (binaries / 'initdb').write_text('#!/bin/sh\nexit 1\n')
    (binaries / 'initdb').chmod(0o755)
    _, endpoint, state = services('rds', '--postgres-bin', str(binaries)); api = client(endpoint)
    error('InternalError', create, api=api)
    failed = api.describe_db_clusters()['DBClusters'][0]
    assert failed['Status'] == 'failed'
    (binaries / 'initdb').write_text('#!/bin/sh\nexec ' + shlex.quote(str(postgres / 'initdb')) + ' "$@"\n')
    started = api.start_db_cluster(DBClusterIdentifier='application')['DBCluster']
    assert started['Port'] == failed['Port']
    sql(postgres, started, state, 'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    api.stop_db_cluster(DBClusterIdentifier='application')
    data = next(state.with_suffix('.rds').glob('*/pgdata'))
    (data / 'PG_VERSION').rename(data / 'PG_VERSION.saved')
    error('InternalError', api.start_db_cluster, DBClusterIdentifier='application')
    assert (data / 'PG_VERSION.saved').exists() and not (data / 'PG_VERSION').exists()
    (data / 'PG_VERSION.saved').rename(data / 'PG_VERSION')
    api.start_db_cluster(DBClusterIdentifier='application')
    assert sql(postgres, started, state, 'SELECT value FROM saved') == '42'
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_cluster_occupied_port_preserves_sql_and_password_admission_is_atomic(services, postgres):
    source, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    cluster = create(api)
    sql(postgres, cluster, state, 'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    with sqlite3.connect(state) as db:
        db.execute("CREATE TRIGGER reject_password BEFORE UPDATE ON rds_resources WHEN NEW.kind='cluster' AND json_extract(NEW.document,'$.Local.PasswordPending')=1 BEGIN SELECT RAISE(FAIL,'password admission'); END")
    error('InternalError', api.modify_db_cluster, DBClusterIdentifier='application', MasterUserPassword='rejected-password', DeletionProtection=True)
    assert api.describe_db_clusters()['DBClusters'][0]['DeletionProtection'] is False
    assert sql(postgres, cluster, state, 'SELECT value FROM saved') == '42'
    assert not list(state.with_suffix('.rds').glob('*/password.sql'))
    with sqlite3.connect(state) as db: db.execute('DROP TRIGGER reject_password')
    api.stop_db_cluster(DBClusterIdentifier='application')
    source.kill(); source.wait(timeout=10)
    with socket.socket() as blocker:
        blocker.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        blocker.bind((cluster['Endpoint'], cluster['Port'])); blocker.listen()
        services('rds', '--postgres-bin', str(postgres))
        error('InternalError', api.start_db_cluster, DBClusterIdentifier='application')
        failed = api.describe_db_clusters()['DBClusters'][0]
        assert failed['Port'] == cluster['Port'] and failed['Status'] == 'failed'
    api.start_db_cluster(DBClusterIdentifier='application')
    assert sql(postgres, cluster, state, 'SELECT value FROM saved') == '42'
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_cluster_deletion_survives_dependency_outages_and_log_schema_upgrade(services, postgres):
    from test_discovered_logs import pending
    from test_rds_instances import create as create_instance, sql as sql_instance
    target, endpoint, _ = services('logs'); logs = client(endpoint, 'logs')
    network_process, endpoint, network_state = services('ec2'); ec2 = client(endpoint, 'ec2')
    role_process, _, role_state = services('iam')
    source, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    # Old instance log checkpoints gain the new discriminator without moving their logs.
    instance = create_instance(api, 'legacy')
    sql_instance(postgres, instance, state, "DO $$ BEGIN RAISE WARNING 'legacy-instance-before'; END $$")
    until(lambda: any('legacy-instance-before' in e['message'] for e in events(logs, '/aws/rds/instance/legacy/postgresql')))
    source.kill(); source.wait(timeout=10)
    with sqlite3.connect(state) as db: db.execute('ALTER TABLE rds_log_sources DROP COLUMN kind')
    source, _, _ = services('rds', '--postgres-bin', str(postgres))
    sql_instance(postgres, instance, state, "DO $$ BEGIN RAISE WARNING 'legacy-instance-after'; END $$")
    until(lambda: any('legacy-instance-after' in e['message'] for e in events(logs, '/aws/rds/instance/legacy/postgresql')))
    _, subnets, group = network(ec2); subnet_group(api, subnets)
    cluster = create(api, DBSubnetGroupName='database', VpcSecurityGroupIds=[group])
    until(lambda: pending(state) == 0)
    for process in [target, network_process, role_process]: process.kill(); process.wait(timeout=10)
    sql(postgres, cluster, state, "DO $$ BEGIN RAISE WARNING 'cluster-outage-final'; END $$")
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    assert api.describe_db_clusters()['DBClusters'] == []
    source.kill(); source.wait(timeout=10)
    services('rds', '--postgres-bin', str(postgres))
    services('ec2'); services('iam'); services('logs')
    until(lambda: count(state, 'rds_networks') == 0)
    until(lambda: count(network_state, 'ec2_rds_networks', 'released=0') == 0)
    until(lambda: count(role_state, 'iam_rds_roles', 'released=0') == 1)  # Legacy instance still owns its role.
    group_name = '/aws/rds/cluster/application/postgresql'
    until(lambda: any('cluster-outage-final' in e['message'] for e in events(logs, group_name)))
    until(lambda: any('database system is shut down' in e['message'] for e in events(logs, group_name)))
    assert not any('cluster-outage-final' in e['message'] for e in events(logs, '/aws/rds/instance/application/postgresql'))
    api.delete_db_instance(DBInstanceIdentifier='legacy', SkipFinalSnapshot=True)
    until(lambda: count(role_state, 'iam_rds_roles', 'released=0') == 0)


def test_cluster_local_dependencies_survive_module_removal(emulator, postgres):
    from test_iam_service_linked import delete
    full = os.environ.get('AWS_MOCK_RDS_CLUSTER_COMBINED_BINARY')
    if not full: pytest.skip('Set AWS_MOCK_RDS_CLUSTER_COMBINED_BINARY to cli,rds,ec2,iam')
    source, endpoint, state = emulator('--postgres-bin', str(postgres), executable=full)
    api = client(endpoint); ec2 = client(endpoint, 'ec2'); iam = client(endpoint, 'iam')
    _, subnets, group = network(ec2); subnet_group(api, subnets)
    cluster = create(api, DBSubnetGroupName='database', VpcSecurityGroupIds=[group])
    sql(postgres, cluster, state, 'CREATE TABLE saved(value integer); INSERT INTO saved VALUES(42)')
    assert delete(iam, 'AWSServiceRoleForRDS')[1]['Reason']['RoleUsageList'] == [{'Region': 'us-east-1', 'Resources': [cluster['DBClusterArn']]}]
    error('DependencyViolation', ec2.delete_subnet, SubnetId=subnets[0])
    source.kill(); source.wait(timeout=10)
    source, _, _ = emulator('--endpoint-file', str(state.parent/'ec2.json'), executable=os.environ['AWS_MOCK_EC2_BINARY'])
    error('DependencyViolation', ec2.delete_security_group, GroupId=group)
    source.kill(); source.wait(timeout=10)
    source, _, _ = emulator('--endpoint-file', str(state.parent/'iam.json'), executable=os.environ['AWS_MOCK_IAM_BINARY'])
    assert delete(iam, 'AWSServiceRoleForRDS')[1]['Status'] == 'FAILED'
    source.kill(); source.wait(timeout=10)
    emulator('--postgres-bin', str(postgres), executable=full)
    assert sql(postgres, cluster, state, 'SELECT value FROM saved') == '42'
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    assert delete(iam, 'AWSServiceRoleForRDS')[1]['Status'] == 'SUCCEEDED'
    ec2.delete_security_group(GroupId=group); ec2.delete_subnet(SubnetId=subnets[0])


@pytest.mark.parametrize('action', ['AcquireRdsServiceRole', 'ReleaseRdsServiceRole'])
def test_cluster_iam_bad_acknowledgement_keeps_cleanup_intent(services, postgres, tmp_path, action):
    from test_rds_discovered_credentials import intercepted
    _, _, role_state = services('iam')
    _, endpoint, state = services('rds', '--postgres-bin', str(postgres)); api = client(endpoint)
    if action.startswith('Release'): create(api)
    with intercepted(services, tmp_path, action, service='iam'):
        if action.startswith('Acquire'):
            error('InternalError', create, api=api)
            assert api.describe_db_clusters()['DBClusters'] == []
        else:
            api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
            until(lambda: count(role_state, 'iam_rds_roles', 'released=1') == 1)
            assert count(state, 'rds_roles') == 1
    until(lambda: count(state, 'rds_roles') == 0)
    assert count(role_state, 'iam_rds_roles', 'released=0') == 0


@pytest.mark.parametrize('removed', ['subnet-group', 'subnet', 'security-group'])
def test_cluster_rechecks_local_network_after_independent_iam_admission(emulator, services, postgres, tmp_path, removed):
    from concurrent.futures import ThreadPoolExecutor
    from test_rds_discovered_credentials import intercepted
    from test_service_discovery import publish
    binary = os.environ.get('AWS_MOCK_RDS_CLUSTER_NETWORK_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_RDS_CLUSTER_NETWORK_BINARY to cli,rds,ec2')
    _, _, role_state = services('iam')
    _, endpoint, state = emulator('--postgres-bin', str(postgres), '--service-endpoints', str(tmp_path/'endpoints.json'), executable=binary)
    api = client(endpoint); ec2 = client(endpoint, 'ec2')
    _, subnets, group = network(ec2); subnet_group(api, subnets)
    with intercepted(services, tmp_path, 'AcquireRdsServiceRole', mode='delay', service='iam') as (accepted, release), ThreadPoolExecutor() as pool:
        future = pool.submit(create, api, DBSubnetGroupName='database', VpcSecurityGroupIds=[group])
        assert accepted.wait(5)
        if removed == 'subnet-group':
            api.delete_db_subnet_group(DBSubnetGroupName='database')
            subnet_group(api, subnets)
            expected = 'InvalidDBSubnetGroupStateFault'
        elif removed == 'subnet':
            ec2.delete_subnet(SubnetId=subnets[0]); expected = 'InvalidSubnet'
        else:
            ec2.delete_security_group(GroupId=group); expected = 'InvalidParameterValue'
        release.set()
        error(expected, lambda: future.result(timeout=15))
    publish(tmp_path, services.endpoints)
    assert api.describe_db_clusters()['DBClusters'] == []
    until(lambda: count(state, 'rds_roles') == 0)
    assert count(role_state, 'iam_rds_roles', 'released=0') == 0
    assert not list(state.with_suffix('.rds').glob('*/bootstrap.sql'))
