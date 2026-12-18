"""Native RDS lifecycle events reach SQS through the default event bus."""
import json
import os

import pytest

from test_discovered_logs import services, until
from test_rds import error
from test_rds_clusters import create as create_cluster, sql
from test_rds_data_groups import ready
from test_rds_instances import create as create_instance, postgres
from test_rds_members import create as create_member
from test_rds_mysql import create as create_mysql, mysql
from test_s3_eventbridge import listen, received
from test_sns import client, messages

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


account, region = '111122223333', 'us-west-2'


@pytest.fixture(params=['combined', 'standalone'])
def stack(request, emulator, services, postgres):
    if request.param == 'standalone':
        _, events_endpoint, _ = services('events')
        _, sqs_endpoint, _ = services('sqs')
        _, rds_endpoint, state = services('rds', '--postgres-bin', str(postgres))
    else:
        _, rds_endpoint, state = emulator('--postgres-bin', str(postgres))
        events_endpoint = sqs_endpoint = rds_endpoint
    api = client(rds_endpoint, 'rds', account=account, region=region)
    events = client(events_endpoint, 'events', account=account, region=region)
    sqs = client(sqs_endpoint, 'sqs', account=account, region=region)
    return api, events, sqs, state


def test_instance_and_cluster_lifecycle_reaches_default_bus(stack):
    api, events, sqs, _ = stack
    instance_url = listen(events, sqs, 'instance-events', {
        'source': ['aws.rds'], 'detail-type': ['RDS DB Instance Event'],
        'detail': {'SourceType': ['DB_INSTANCE']},
    })
    cluster_url = listen(events, sqs, 'cluster-events', {
        'source': ['aws.rds'], 'detail-type': ['RDS DB Cluster Event'],
        'detail': {'SourceType': ['DB_CLUSTER']},
    })
    instance = create_instance(api)
    cluster = create_cluster(api)
    instance_events = [received(sqs, instance_url)]
    cluster_events = [received(sqs, cluster_url)]
    api.stop_db_instance(DBInstanceIdentifier='application')
    api.stop_db_cluster(DBClusterIdentifier='application')
    instance_events.append(received(sqs, instance_url))
    cluster_events.append(received(sqs, cluster_url))
    api.start_db_instance(DBInstanceIdentifier='application')
    api.start_db_cluster(DBClusterIdentifier='application')
    instance_events.append(received(sqs, instance_url))
    cluster_events.append(received(sqs, cluster_url))
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    instance_events.append(received(sqs, instance_url))
    cluster_events.append(received(sqs, cluster_url))
    for delivered, kind, source_type, arn, event_ids in [
        (instance_events, 'Instance', 'DB_INSTANCE', instance['DBInstanceArn'], ['0005', '0087', '0088', '0003']),
        (cluster_events, 'Cluster', 'DB_CLUSTER', cluster['DBClusterArn'], ['0170', '0150', '0151', '0171']),
    ]:
        for event, event_id, category in zip(delivered, event_ids, ['creation', 'notification', 'notification', 'deletion']):
            assert event['version'] == '0'
            assert event['id'] and event['time']
            assert event['source'] == 'aws.rds'
            assert event['detail-type'] == f'RDS DB {kind} Event'
            assert event['account'] == account and event['region'] == region
            assert event['resources'] == [arn]
            detail = event['detail']
            assert detail['EventID'] == f'RDS-EVENT-{event_id}'
            assert detail['SourceType'] == source_type
            assert detail['SourceIdentifier'] == 'application'
            assert detail['SourceArn'] == arn
            assert detail['EventCategories'] == [category]
            assert detail['Date'] and detail['Message']
    assert len({event['id'] for event in instance_events + cluster_events}) == 8
    assert messages(sqs, instance_url, wait=1) == []
    assert messages(sqs, cluster_url, wait=1) == []


def test_data_group_lifecycle_reaches_default_bus(stack, postgres):
    api, events, sqs, state = stack
    url = listen(events, sqs, 'data-group-events', {
        'source': ['aws.rds'], 'detail-type': ['RDS Data Group Event'],
        'detail': {'SourceType': ['DATA_GROUP']},
    })
    cluster = create_cluster(api, StorageType='aurora-iopt1')
    create_member(api)
    group = api.create_data_group(DBClusterIdentifier='application', DataGroupName='tenant42')['DataGroup']
    identifier, arn = group['DataGroupIdentifier'], group['DataGroupArn']
    ready(api, identifier)
    created = received(sqs, url)
    sql(postgres, cluster, state, 'CREATE DATABASE orders TABLESPACE tenant42')
    error('InvalidDataGroupStateFault', api.delete_data_group, DataGroupIdentifier=identifier)
    failed = received(sqs, url)
    assert failed['detail']['Message'] == 'Data group not empty and cannot be deleted'
    sql(postgres, cluster, state, 'DROP DATABASE orders')
    api.delete_data_group(DataGroupIdentifier=identifier)
    until(lambda: not api.describe_data_groups()['DataGroups'])
    deleted = received(sqs, url)
    for event, event_id, category in [(created, 'RDS-EVENT-0515', 'creation'),
                                      (failed, 'RDS-EVENT-0537', 'failure'),
                                      (deleted, 'RDS-EVENT-0536', 'deletion')]:
        assert event['version'] == '0'
        assert event['id'] and event['time']
        assert event['source'] == 'aws.rds'
        assert event['detail-type'] == 'RDS Data Group Event'
        assert event['account'] == account and event['region'] == region
        assert event['resources'] == [arn]
        detail = event['detail']
        assert detail['EventID'] == event_id
        assert detail['SourceType'] == 'DATA_GROUP'
        assert detail['SourceIdentifier'] == identifier
        assert detail['SourceArn'] == arn
        assert detail['EventCategories'] == [category]
        assert detail['Date'] and detail['Message']
    assert created['id'] != deleted['id']
    assert messages(sqs, url, wait=1) == []
    api.delete_db_instance(DBInstanceIdentifier='writer')
    api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)


def test_slow_event_bus_leaves_unattempted_notifications_pending(services, tmp_path):
    import socket
    import sqlite3
    from test_service_discovery import publish

    _, events_endpoint, _ = services('events')
    _, sqs_endpoint, _ = services('sqs')
    _, rds_endpoint, state = services('rds')
    events, sqs = client(events_endpoint, 'events'), client(sqs_endpoint, 'sqs')
    url = listen(events, sqs, 'remaining', {'source': ['aws.rds']})
    endpoints = {'events': events_endpoint, 'rds': rds_endpoint, 'sqs': sqs_endpoint}
    # Hold the first request past the delivery deadline, then restore the real bus.
    with socket.socket() as slow:
        slow.bind(('127.0.0.1', 0))
        slow.listen()
        slow.settimeout(5)
        publish(tmp_path, dict(endpoints, events=f'http://127.0.0.1:{slow.getsockname()[1]}'))
        with sqlite3.connect(state) as db:
            for name in ['dg-first', 'dg-second']:
                db.execute("""INSERT INTO rds_events(account,region,source,name,arn,time,category,message,pending_event)
                    VALUES('000000000000','us-east-1','data-group',?,?,unixepoch()*1000,'creation','Data group created',515)""",
                    (name, 'arn:aws:rds:us-east-1:000000000000:data-group:' + name))
        connection, _ = slow.accept()
        with connection:
            connection.settimeout(5)
            while connection.recv(4096):
                pass
        publish(tmp_path, endpoints)
    assert received(sqs, url)['detail']['SourceIdentifier'] == 'dg-second'
    assert messages(sqs, url, wait=1) == []


def test_upgrading_history_does_not_republish_old_events(services, tmp_path):
    import sqlite3

    directory = tmp_path / 'rds'
    directory.mkdir()
    state = directory / 'state.sqlite'
    with sqlite3.connect(state) as db:
        db.executescript("""
            CREATE TABLE rds_events(id INTEGER PRIMARY KEY AUTOINCREMENT,account TEXT NOT NULL,
                region TEXT NOT NULL,source TEXT NOT NULL,name TEXT NOT NULL,arn TEXT NOT NULL,
                time INTEGER NOT NULL,category TEXT NOT NULL,message TEXT NOT NULL);
            INSERT INTO rds_events VALUES(1,'000000000000','us-east-1','data-group','dg-old',
                'arn:aws:rds:us-east-1:000000000000:data-group:dg-old',unixepoch()*1000,
                'creation','Data group created');
        """)
    _, events_endpoint, _ = services('events')
    _, sqs_endpoint, _ = services('sqs')
    events, sqs = client(events_endpoint, 'events'), client(sqs_endpoint, 'sqs')
    url = listen(events, sqs, 'old-history', {'source': ['aws.rds']})
    _, endpoint, _ = services('rds')
    history = client(endpoint, 'rds').describe_events(SourceType='data-group')['Events']
    assert [item['SourceIdentifier'] for item in history] == ['dg-old']
    assert messages(sqs, url, wait=2) == []


@pytest.mark.parametrize('zone,code', [(0, '0072'), (1, '0073')])
def test_cluster_failover_identifies_target_and_zone(emulator, postgres, zone, code):
    _, endpoint, _ = emulator('--postgres-bin', str(postgres))
    api, events, sqs = [client(endpoint, service) for service in ('rds', 'events', 'sqs')]
    url = listen(events, sqs, 'promotion', {
        'source': ['aws.rds'], 'detail-type': ['RDS DB Cluster Event'],
        'detail': {'EventCategories': ['failover']},
    })
    cluster = create_cluster(api)
    create_member(api)
    create_member(api, 'reader', AvailabilityZone=cluster['AvailabilityZones'][zone])
    api.failover_db_cluster(DBClusterIdentifier='application', TargetDBInstanceIdentifier='reader')
    delivered = [json.loads(m['Body'])['detail'] for m in messages(sqs, url, count=2, wait=4)]
    assert sorted(d['EventID'] for d in delivered) == ['RDS-EVENT-0071', 'RDS-EVENT-' + code]
    assert all(d['Message'].endswith('DB instance: reader.') for d in delivered)
    assert all(d['SourceArn'] == cluster['DBClusterArn'] for d in delivered)
    assert messages(sqs, url, wait=1) == []


def test_multi_az_failover_and_normal_restart_are_distinct(emulator, postgres):
    _, endpoint, _ = emulator('--postgres-bin', str(postgres))
    api, events, sqs = [client(endpoint, service) for service in ('rds', 'events', 'sqs')]
    url = listen(events, sqs, 'multi-az', {
        'source': ['aws.rds'], 'detail-type': ['RDS DB Instance Event'],
        'detail': {'EventCategories': ['failover', 'availability']},
    })
    create_instance(api, MultiAZ=True)
    api.reboot_db_instance(DBInstanceIdentifier='application', ForceFailover=True)
    delivered = [json.loads(m['Body'])['detail'] for m in messages(sqs, url, count=2, wait=4)]
    assert sorted(d['EventID'] for d in delivered) == ['RDS-EVENT-0013', 'RDS-EVENT-0049']
    api.reboot_db_instance(DBInstanceIdentifier='application')
    restarted = received(sqs, url)['detail']
    assert restarted['EventID'] == 'RDS-EVENT-0006'
    assert restarted['EventCategories'] == ['availability']
    assert messages(sqs, url, wait=1) == []


@pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_MYSQL') != '1', reason='Requires native MySQL')
def test_mysql_event_id_filter_and_source_history(services, mysql):
    _, events_endpoint, _ = services('events')
    _, sqs_endpoint, _ = services('sqs')
    _, endpoint, _ = services('rds', '--mysql-server', mysql[0], '--mysql-client', mysql[1])
    api = client(endpoint, 'rds')
    events, sqs = client(events_endpoint, 'events'), client(sqs_endpoint, 'sqs')
    url = listen(events, sqs, 'mysql-stop', {
        'source': ['aws.rds'], 'detail': {'EventID': ['RDS-EVENT-0087']},
    })
    instance = create_mysql(api)
    api.stop_db_instance(DBInstanceIdentifier='application')
    detail = received(sqs, url)['detail']
    assert detail['SourceArn'] == instance['DBInstanceArn']
    assert detail['Message'] == 'DB instance stopped.'
    history = api.describe_events(SourceType='db-instance', SourceIdentifier='application')['Events']
    assert history[-1]['Message'] == detail['Message']
    api.start_db_instance(DBInstanceIdentifier='application')
    api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)
    assert messages(sqs, url, wait=2) == []


@pytest.mark.parametrize('cluster', [False, True], ids=['db-snapshot', 'cluster-snapshot'])
def test_manual_snapshot_lifecycle_reaches_default_bus(stack, cluster):
    from test_rds_cluster_snapshots import snapshot as cluster_snapshot
    from test_rds_copy import copy as copy_snapshot

    api, events, sqs, _ = stack
    kind = 'DB Cluster Snapshot' if cluster else 'DB Snapshot'
    source_type = 'CLUSTER_SNAPSHOT' if cluster else 'SNAPSHOT'
    url = listen(events, sqs, 'snapshot-events', {
        'source': ['aws.rds'], 'detail-type': [f'RDS {kind} Event'],
        'detail': {'SourceType': [source_type]},
    })
    if cluster:
        create_cluster(api)
        snapshot = cluster_snapshot(api)
        arn = snapshot['DBClusterSnapshotArn']
        expected = [('0074', 'backup', arn), ('0075', 'backup', arn)]
    else:
        create_instance(api)
        snapshot = api.create_db_snapshot(DBSnapshotIdentifier='backup', DBInstanceIdentifier='application')['DBSnapshot']
        arn = snapshot['DBSnapshotArn']
        expected = [('0040', 'backup', arn), ('0042', 'backup', arn)]
        copied = copy_snapshot(api)
        expected += [('0196', 'copied', copied['DBSnapshotArn']), ('0197', 'copied', copied['DBSnapshotArn'])]
        api.delete_db_snapshot(DBSnapshotIdentifier='backup')
        expected.append(('0041', 'backup', arn))
    delivered = [json.loads(message['Body']) for message in messages(sqs, url, count=len(expected), wait=4)]
    assert sorted(event['detail']['EventID'] for event in delivered) == sorted(f'RDS-EVENT-{code}' for code, _, _ in expected)
    for code, identifier, source_arn in expected:
        event = next(event for event in delivered if event['detail']['EventID'] == f'RDS-EVENT-{code}')
        assert event['version'] == '0'
        assert event['id'] and event['time']
        assert event['source'] == 'aws.rds'
        assert event['detail-type'] == f'RDS {kind} Event'
        assert event['account'] == account and event['region'] == region
        assert event['resources'] == [source_arn]
        detail = event['detail']
        assert detail['SourceType'] == source_type
        assert detail['SourceIdentifier'] == identifier
        assert detail['SourceArn'] == source_arn
        category = 'backup' if cluster else 'deletion' if code == '0041' else 'notification' if code in ['0196', '0197'] else 'creation'
        assert detail['EventCategories'] == [category]
        assert detail['Date'] and detail['Message']
    assert len({event['id'] for event in delivered}) == len(expected)
    assert messages(sqs, url, wait=1) == []
    if cluster:
        api.delete_db_cluster_snapshot(DBClusterSnapshotIdentifier='backup')
        api.delete_db_cluster(DBClusterIdentifier='application', SkipFinalSnapshot=True)
    else:
        api.delete_db_snapshot(DBSnapshotIdentifier='copied')
        api.delete_db_instance(DBInstanceIdentifier='application', SkipFinalSnapshot=True)


def test_cross_region_snapshot_copy_and_restore_events(emulator, postgres):
    from test_rds_copy import copy
    from test_rds_restore import restore

    _, endpoint, _ = emulator('--postgres-bin', str(postgres))
    origin = client(endpoint, 'rds')
    api, bus, sqs = [client(endpoint, service, region='eu-west-1') for service in ('rds', 'events', 'sqs')]
    url = listen(bus, sqs, 'copy-events', {'source': ['aws.rds'], 'detail-type': ['RDS DB Snapshot Event']})
    create_instance(origin)
    source = origin.create_db_snapshot(DBInstanceIdentifier='application', DBSnapshotIdentifier='original')['DBSnapshot']
    copied = copy(api, source=source['DBSnapshotArn'])
    restore(api, snapshot='copied')
    delivered = [json.loads(m['Body'])['detail'] for m in messages(sqs, url, count=3, wait=4)]
    assert sorted(d['EventID'] for d in delivered) == ['RDS-EVENT-0043', 'RDS-EVENT-0059', 'RDS-EVENT-0060']
    for detail in delivered:
        assert detail['SourceArn'] == copied['DBSnapshotArn']
        if detail['EventID'] == 'RDS-EVENT-0043':
            assert detail['EventCategories'] == ['restoration']
            assert detail['Message'] == 'Restored from snapshot copied.'
        else:
            assert 'original from region us-east-1' in detail['Message']
    assert messages(sqs, url, wait=1) == []


@pytest.mark.parametrize('kind,failed,canceled', [('snapshot', '0159', '0160'), ('cluster-snapshot', '0162', '0163')])
def test_snapshot_export_terminal_events(emulator, kind, failed, canceled):
    from test_rds_export_tasks import source, start, task

    _, endpoint, state = emulator()
    api, bus, sqs = [client(endpoint, service) for service in ('rds', 'events', 'sqs')]
    arn = source(state, kind)
    url = listen(bus, sqs, 'exports', {'source': ['aws.rds'], 'resources': [arn]})
    start(api, arn)
    api.cancel_export_task(ExportTaskIdentifier='local-export')
    start(api, arn, 'unsupported-transfer')
    until(lambda: task(api, 'unsupported-transfer')['Status'] == 'FAILED')
    delivered = [json.loads(m['Body'])['detail'] for m in messages(sqs, url, count=2, wait=4)]
    assert sorted(d['EventID'] for d in delivered) == ['RDS-EVENT-' + failed, 'RDS-EVENT-' + canceled]
    assert all(d['SourceIdentifier'] == 'export-source' and d['SourceArn'] == arn for d in delivered)
    assert all(d['EventCategories'] == ['notification'] for d in delivered)
    assert messages(sqs, url, wait=1) == []
