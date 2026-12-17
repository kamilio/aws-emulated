"""X-Ray insight updates survive outages across independent service processes."""
import json
import sqlite3
import time

from test_discovered_logs import services, until
from test_eventbridge import client as events_client, rule
from test_sns import client as service, messages, queue
from test_xray import client, put, segment, window


def pending(database):
    with sqlite3.connect(database) as db:
        return db.execute('SELECT count(*) FROM xray_notifications').fetchone()[0]


def test_notifications_before_discovery_restart_and_eventbridge_outage(services):
    source, endpoint, database = services('xray')
    api = client(endpoint)
    group = api.create_group(
        GroupName='orders', FilterExpression='service("orders")',
        InsightsConfiguration={'InsightsEnabled': True, 'NotificationsEnabled': True},
    )['Group']
    begin = int(time.time()) - 40
    first = segment(fault=True, start_time=begin, end_time=begin + 1)
    second = segment(fault=True, start_time=begin + 5, end_time=begin + 6)
    healthy = segment(start_time=begin + 10, end_time=begin + 11)
    for document in [first, second, healthy]:
        assert put(api, document) == []
    insight = api.get_insight_summaries(**window(), GroupName='orders')['InsightSummaries'][0]
    assert insight['State'] == 'CLOSED'
    until(lambda: pending(database) == 3)
    # Replaying traces must not append notifications to the persisted backlog.
    assert put(api, first, second, healthy) == []
    assert pending(database) == 3
    source.kill(); source.wait(timeout=10)

    with sqlite3.connect(database) as db:
        original = db.execute(
            'SELECT account,region,insight,document FROM xray_notifications ORDER BY id LIMIT 1'
        ).fetchone()

    _, endpoint, sqs_database = services('sqs')
    sqs = service(endpoint, 'sqs')
    url, arn = queue(sqs, 'insights')
    remote, endpoint, events_database = services('events')
    events = events_client(endpoint)
    rule(events, name='insights', pattern={
        'source': ['aws.xray'], 'detail-type': ['AWS X-Ray Insight Update'],
    })
    assert events.put_targets(Rule='insights', Targets=[{'Id': 'queue', 'Arn': arn}])['FailedEntryCount'] == 0
    source, endpoint, restored_database = services('xray')
    assert restored_database == database
    api = client(endpoint)

    received = [json.loads(message['Body']) for message in messages(sqs, url, count=3, wait=10)]
    assert [event['detail']['State'] for event in received] == ['ACTIVE', 'ACTIVE', 'CLOSED']
    assert len({event['id'] for event in received}) == 3
    for event in received:
        assert event['source'] == 'aws.xray'
        assert event['detail-type'] == 'AWS X-Ray Insight Update'
        assert event['account'] == '000000000000' and event['region'] == 'us-east-1'
        assert event['detail']['Category'] == 'FAULT'
        assert event['detail']['InsightId'] == insight['InsightId']
        assert event['detail']['GroupName'] == group['GroupName']
        assert event['detail']['GroupARN'] == group['GroupARN']
    until(lambda: pending(database) == 0)
    assert messages(sqs, url, wait=1) == []

    remote.kill(); remote.wait(timeout=10)
    assert put(api, segment(fault=True, start_time=begin + 20, end_time=begin + 21)) == []
    assert put(api, segment(start_time=begin + 25, end_time=begin + 26)) == []
    until(lambda: pending(database) == 2)
    source.kill(); source.wait(timeout=10)
    # Simulate losing the acknowledgement after EventBridge committed the first update.
    with sqlite3.connect(database) as db:
        db.execute('INSERT INTO xray_notifications(account,region,insight,document) VALUES(?,?,?,?)', original)
    services('events')
    services('xray')
    recovered = [json.loads(message['Body']) for message in messages(sqs, url, count=2, wait=10)]
    assert [event['detail']['State'] for event in recovered] == ['ACTIVE', 'CLOSED']
    new_insight = recovered[0]['detail']['InsightId']
    assert new_insight != insight['InsightId']
    assert recovered[1]['detail']['InsightId'] == new_insight
    assert len({event['id'] for event in received + recovered}) == 5
    until(lambda: pending(database) == 0)
    assert messages(sqs, url, wait=1) == []

    with sqlite3.connect(database) as db:
        assert not db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'eventbridge_%' OR name='messages'").fetchall()
    for remote_database in [events_database, sqs_database]:
        with sqlite3.connect(remote_database) as db:
            assert not db.execute("SELECT name FROM sqlite_master WHERE name LIKE 'xray_%'").fetchall()
