"""Native data group lifecycle events reach SQS through the default event bus."""
import os

import pytest

from test_discovered_logs import services, until
from test_rds import error
from test_rds_clusters import create as create_cluster, sql
from test_rds_data_groups import ready
from test_rds_instances import postgres
from test_rds_members import create as create_member
from test_s3_eventbridge import listen, received
from test_sns import client, messages

pytestmark = pytest.mark.skipif(os.environ.get('AWS_MOCK_TEST_RDS') != '1', reason='Requires native PostgreSQL')


@pytest.mark.parametrize('standalone', [False, True], ids=['combined', 'standalone'])
def test_data_group_lifecycle_reaches_default_bus(emulator, services, postgres, standalone):
    if standalone:
        _, events_endpoint, _ = services('events')
        _, sqs_endpoint, _ = services('sqs')
        _, rds_endpoint, state = services('rds', '--postgres-bin', str(postgres))
    else:
        _, rds_endpoint, state = emulator('--postgres-bin', str(postgres))
        events_endpoint = sqs_endpoint = rds_endpoint
    account, region = '111122223333', 'us-west-2'
    api = client(rds_endpoint, 'rds', account=account, region=region)
    events = client(events_endpoint, 'events', account=account, region=region)
    sqs = client(sqs_endpoint, 'sqs', account=account, region=region)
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
