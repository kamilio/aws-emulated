"""Durable RDS lifecycle events through the modeled AWS Query API."""
from datetime import datetime, timedelta, timezone
import os
import sqlite3

import pytest

from test_discovered_logs import services
from test_rds import client, error
from test_rds_instances import postgres
from test_rds_mysql import mysql, proxy_subnets


def events(api, **kwargs):
    return api.describe_events(**kwargs)['Events']


def test_categories_and_validation(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    catalog = api.describe_event_categories()['EventCategoriesMapList']
    instance = next(item for item in catalog if item['SourceType'] == 'db-instance')
    assert {'creation', 'deletion', 'failover', 'failure', 'notification'} <= set(instance['EventCategories'])
    assert api.describe_event_categories(SourceType='db-instance')['EventCategoriesMapList'] == [instance]
    assert events(api) == []
    model = api.meta.service_model.operation_model('DescribeEvents')
    for source in model.input_shape.members['SourceType'].enum:
        assert events(api, SourceType=source) == []
    groups, = api.describe_event_categories(SourceType='data-group')['EventCategoriesMapList']
    assert set(groups['EventCategories']) == {'creation', 'deletion', 'failure', 'notification'}
    error('InvalidParameterCombination', api.describe_events, SourceIdentifier='application')
    for fields in [dict(SourceType='invalid'), dict(Duration=-1), dict(Duration=20161), dict(MaxRecords=19),
                   dict(Marker='invalid'), dict(StartTime=datetime.now(timezone.utc)+timedelta(days=1)),
                   dict(Filters=[dict(Name='engine', Values=['postgres'])])]:
        error('InvalidParameterValue', api.describe_events, **fields)
    error('InvalidParameterValue', api.describe_event_categories, SourceType='invalid')


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')
def test_postgres_history_filters_pagination_restart(emulator, postgres):
    process, endpoint, state = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    started = datetime.now(timezone.utc)
    instance = api.create_db_instance(DBInstanceIdentifier='application', DBInstanceClass='db.t3.micro', Engine='postgres',
        MasterUsername='developer', MasterUserPassword='local-password', DBName='app', AllocatedStorage=20,
        BackupRetentionPeriod=0)['DBInstance']
    scope = dict(SourceType='db-instance', SourceIdentifier='application')
    initial = events(api, **scope)
    assert len(initial) == 2
    assert {event['EventCategories'][0] for event in initial} == {'creation'}
    assert all(event['SourceArn'] == instance['DBInstanceArn'] for event in initial)
    assert all(started <= event['Date'] <= datetime.now(timezone.utc) for event in initial)
    for _ in range(4):
        api.describe_db_instances()
    assert events(api, **scope) == initial
    assert events(api, **scope, EventCategories=['creation']) == initial
    assert events(api, **scope, EventCategories=['failure']) == []
    assert events(api, **scope, StartTime=started, EndTime=initial[-1]['Date']) == initial
    assert events(api, **scope, EndTime=started) == []
    assert events(api, SourceType='db-cluster') == []
    assert events(client(endpoint, region='eu-west-1')) == []
    assert events(client(endpoint, account='123456789012')) == []
    for _ in range(6):
        api.stop_db_instance(DBInstanceIdentifier='application')
        api.start_db_instance(DBInstanceIdentifier='application')
    all_events = events(api, **scope)
    assert len(all_events) >= 26
    first = api.describe_events(**scope, MaxRecords=20)
    assert len(first['Events']) == 20
    marker = first['Marker']
    # New events must not move the snapshot held by an existing cursor.
    api.stop_db_instance(DBInstanceIdentifier='application')
    second = api.describe_events(**scope, MaxRecords=20, Marker=marker)
    assert first['Events'] + second['Events'] == all_events
    assert 'Marker' not in second
    assert api.describe_events(**scope, MaxRecords=20, Marker=marker)['Events'] == second['Events']
    error('InvalidParameterValue', api.describe_events, SourceType='db-cluster', Marker=marker)
    stable = events(api, **scope)
    process.terminate()
    process.wait(timeout=30)
    emulator('--postgres-bin', str(postgres))
    assert events(api, **scope) == stable
    assert api.describe_events(**scope, MaxRecords=20, Marker=marker)['Events'] == second['Events']
    api.start_db_instance(DBInstanceIdentifier='application')
    api.create_db_snapshot(DBInstanceIdentifier='application', DBSnapshotIdentifier='saved')
    snapshots = events(api, SourceType='db-snapshot', SourceIdentifier='saved')
    assert snapshots and all(event['SourceArn'].endswith(':snapshot:saved') for event in snapshots)
    assert {'creation'} == {event['EventCategories'][0] for event in snapshots}
    api.delete_db_snapshot(DBSnapshotIdentifier='saved')
    assert events(api, SourceType='db-snapshot', EventCategories=['deletion'])
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    assert events(api, **scope, EventCategories=['deletion'])
    # The history window also applies when old rows survive without new writes.
    with sqlite3.connect(state) as db:
        db.execute('UPDATE rds_events SET time=?', (int((datetime.now(timezone.utc)-timedelta(days=15)).timestamp()*1000),))
    assert events(api, Duration=20160) == []


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')
@pytest.mark.parametrize('deployment', ['combined', 'standalone'])
def test_proxy_and_endpoint_lifecycle_reaches_default_bus(emulator, services, postgres, deployment):
    from test_s3_eventbridge import listen, received
    from test_sns import client as service_client, messages

    if deployment == 'standalone':
        _, events_endpoint, _ = services('events')
        _, sqs_endpoint, _ = services('sqs')
        _, endpoint, _ = services('rds', '--postgres-bin', str(postgres))
    else:
        _, endpoint, _ = emulator('--postgres-bin', str(postgres))
        events_endpoint = sqs_endpoint = endpoint
    api = client(endpoint)
    bus = service_client(events_endpoint, 'events')
    sqs = service_client(sqs_endpoint, 'sqs')
    url = listen(bus, sqs, 'proxy-events', {
        'source': ['aws.rds'], 'detail-type': ['RDS DB Proxy Event'],
        'detail': {'SourceType': ['DB_PROXY']},
    })
    subnets = proxy_subnets(endpoint)
    proxy = api.create_db_proxy(DBProxyName='application-proxy', EngineFamily='POSTGRESQL',
        RoleArn='arn:aws:iam::000000000000:role/local-proxy', VpcSubnetIds=subnets,
        Auth=[dict(AuthScheme='SECRETS', SecretArn='arn:aws:secretsmanager:us-east-1:000000000000:secret:local', IAMAuth='DISABLED')])['DBProxy']
    delivered = [(received(sqs, url), '0203', 'creation')]
    api.modify_db_proxy(DBProxyName='application-proxy', IdleClientTimeout=900)
    delivered.append((received(sqs, url), '0204', 'configuration change'))
    api.create_db_proxy_endpoint(DBProxyName='application-proxy', DBProxyEndpointName='custom', VpcSubnetIds=subnets)
    delivered.append((received(sqs, url), '0206', 'creation'))
    api.modify_db_proxy_endpoint(DBProxyEndpointName='custom', NewDBProxyEndpointName='renamed-custom')
    delivered.append((received(sqs, url), '0207', 'configuration change'))
    for _ in range(3):
        api.describe_db_proxies()
        api.describe_db_proxy_targets(DBProxyName='application-proxy')
        api.describe_db_proxy_endpoints(DBProxyName='application-proxy')
    api.add_tags_to_resource(ResourceName=proxy['DBProxyArn'], Tags=[{'Key': 'owner', 'Value': 'local'}])
    api.modify_db_proxy(DBProxyName='application-proxy', IdleClientTimeout=900)
    api.modify_db_proxy_endpoint(DBProxyEndpointName='renamed-custom', NewDBProxyEndpointName='renamed-custom')
    assert messages(sqs, url, wait=1) == []
    api.delete_db_proxy_endpoint(DBProxyEndpointName='renamed-custom')
    delivered.append((received(sqs, url), '0208', 'deletion'))
    api.delete_db_proxy(DBProxyName='application-proxy')
    delivered.append((received(sqs, url), '0205', 'deletion'))
    for event, code, category in delivered:
        assert event['version'] == '0'
        assert event['id'] and event['time']
        assert event['source'] == 'aws.rds'
        assert event['detail-type'] == 'RDS DB Proxy Event'
        assert event['account'] == '000000000000' and event['region'] == 'us-east-1'
        assert event['resources'] == [proxy['DBProxyArn']]
        detail = event['detail']
        assert detail['EventID'] == 'RDS-EVENT-' + code
        assert detail['SourceType'] == 'DB_PROXY'
        assert detail['SourceIdentifier'] == 'application-proxy'
        assert detail['SourceArn'] == proxy['DBProxyArn']
        assert detail['EventCategories'] == [category]
        assert detail['Date'] and detail['Message']
    assert len({event['id'] for event, _, _ in delivered}) == 6
    assert messages(sqs, url, wait=1) == []


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')
def test_aurora_failover_and_snapshot_events(emulator, postgres):
    from test_rds_members import create as member
    _, endpoint, _ = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    cluster = api.create_db_cluster(DBClusterIdentifier='application', Engine='aurora-postgresql',
        MasterUsername='developer', MasterUserPassword='local-password', DatabaseName='app', BackupRetentionPeriod=0)['DBCluster']
    member(api)
    member(api, 'reader')
    api.failover_db_cluster(DBClusterIdentifier='application', TargetDBInstanceIdentifier='reader')
    scope = dict(SourceType='db-cluster', SourceIdentifier='application')
    failover = events(api, **scope, EventCategories=['failover'])
    assert len(failover) == 2
    assert all(event['SourceArn'] == cluster['DBClusterArn'] for event in failover)
    for _ in range(3):
        api.describe_db_clusters()
    assert events(api, **scope, EventCategories=['failover']) == failover
    api.create_db_cluster_snapshot(DBClusterIdentifier='application', DBClusterSnapshotIdentifier='saved')
    assert events(api, SourceType='db-cluster-snapshot', SourceIdentifier='saved', EventCategories=['backup'])
    api.get_waiter('db_cluster_snapshot_available').wait(DBClusterSnapshotIdentifier='saved', WaiterConfig={'Delay': 1, 'MaxAttempts': 30})
    api.stop_db_cluster(DBClusterIdentifier='application')
    api.start_db_cluster(DBClusterIdentifier='application')
    assert any('stopped' in event['Message'] for event in events(api, **scope))
    api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='saved')
    api.delete_db_instance(DBInstanceIdentifier='writer', SkipFinalSnapshot=True)
    api.delete_db_instance(DBInstanceIdentifier='reader', SkipFinalSnapshot=True)
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    assert any('deleted' in event['Message'] for event in events(api, **scope))


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL') != '1', reason='Requires native MySQL')
def test_mysql_events(emulator, mysql):
    from test_rds_mysql import client as mysql_client, create
    _, endpoint, _ = emulator('--mysql-server', mysql[0], '--mysql-client', mysql[1])
    api = mysql_client(endpoint)
    create(api)
    api.stop_db_instance(DBInstanceIdentifier='application')
    api.start_db_instance(DBInstanceIdentifier='application')
    recorded = events(api, SourceType='db-instance', SourceIdentifier='application')
    assert len(recorded) == 6
    assert any('stopped' in event['Message'] for event in recorded)
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    assert events(api, SourceType='db-instance', EventCategories=['deletion'])


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')
def test_proxy_events_keep_public_name_and_do_not_duplicate_on_restart(emulator, postgres):
    process, endpoint, _ = emulator('--postgres-bin', str(postgres))
    api = client(endpoint)
    proxy = api.create_db_proxy(DBProxyName='application-proxy', EngineFamily='POSTGRESQL',
        RoleArn='arn:aws:iam::000000000000:role/local-proxy', VpcSubnetIds=proxy_subnets(endpoint),
        Auth=[dict(AuthScheme='SECRETS', SecretArn='arn:aws:secretsmanager:us-east-1:000000000000:secret:local', IAMAuth='DISABLED')])['DBProxy']
    scope = dict(SourceType='db-proxy', SourceIdentifier='application-proxy')
    initial = events(api, **scope)
    assert len(initial) == 2
    assert all(event['SourceArn'] == proxy['DBProxyArn'] for event in initial)
    assert all(event['EventCategories'] == ['creation'] for event in initial)
    for _ in range(3):
        api.describe_db_proxies()
        api.describe_db_proxy_targets(DBProxyName='application-proxy')
    assert events(api, **scope) == initial
    process.terminate()
    process.wait(timeout=30)
    emulator('--postgres-bin', str(postgres))
    assert events(api, **scope) == initial
    api.delete_db_proxy(DBProxyName='application-proxy')
    assert events(api, **scope, EventCategories=['deletion'])
