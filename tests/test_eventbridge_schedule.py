import datetime as dt
import json
import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from test_eventbridge import client, event, rule, pending
from test_sns import client as service, queue, messages


def checkpoint(state_file, name='scheduled'):
    with sqlite3.connect(state_file) as db:
        row = db.execute('SELECT due FROM eventbridge_schedules WHERE rule=?', (name,)).fetchone()
    return row[0] if row else None


def test_schedule_configuration_updates_and_scope(emulator):
    process, endpoint, state_file = emulator(); api = client(endpoint)
    before = time.time()
    api.put_rule(Name='scheduled', ScheduleExpression='rate(1 minute)')
    due = checkpoint(state_file)
    assert before + 60 <= due <= time.time() + 60
    api.put_rule(Name='scheduled', ScheduleExpression='rate(1 minute)', Description='updated')
    assert checkpoint(state_file) == due
    assert api.describe_rule(Name='scheduled')['ScheduleExpression'] == 'rate(1 minute)'
    process.kill(); process.wait(timeout=10); emulator()
    assert checkpoint(state_file) == due
    api.put_rule(Name='scheduled', ScheduleExpression='rate(2 hours)')
    assert checkpoint(state_file) > due + 7000
    api.disable_rule(Name='scheduled'); assert checkpoint(state_file) is None
    api.enable_rule(Name='scheduled'); assert checkpoint(state_file) > time.time() + 7190
    rule(api, name='scheduled')
    assert 'ScheduleExpression' not in api.describe_rule(Name='scheduled')
    assert checkpoint(state_file) is None
    api.put_rule(Name='scheduled', ScheduleExpression='cron(0 0 1 JAN ? 2020)')
    assert checkpoint(state_file) is None
    api.delete_rule(Name='scheduled')
    api.create_event_bus(Name='custom')
    with pytest.raises(ClientError, match='ValidationException'):
        api.put_rule(Name='wrong-bus', EventBusName='custom', ScheduleExpression='rate(1 minute)')
    for expression in ['rate(0 minutes)', 'rate(1 minutes)', 'rate(1 second)', 'cron(* * * * * *)', 'cron(0 0 ? * MON#1,TUE#2 *)', 'cron(0 0 1 JAN ? '+','.join(str(y) for y in range(2030,2100))+')']:
        with pytest.raises(ClientError, match='ValidationException'):
            api.put_rule(Name='invalid', ScheduleExpression=expression)
    with pytest.raises(ClientError): api.put_rule(Name='empty')
    with pytest.raises(ClientError):
        api.put_rule(Name='invalid', ScheduleExpression='rate(1 minute)', State='ENABLED_WITH_ALL_CLOUDTRAIL_MANAGEMENT_EVENTS')


def test_real_minute_boundary_fires_only_its_rule(emulator):
    _, endpoint, state_file = emulator(); api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, arn = queue(sqs, 'scheduled'); unrelated, other_arn = queue(sqs, 'unrelated')
    rule_arn = api.put_rule(Name='scheduled', ScheduleExpression='cron(* * * * ? *)')['RuleArn']
    api.put_targets(Rule='scheduled', Targets=[{'Id': 'queue', 'Arn': arn}])
    rule(api, name='unrelated', pattern={'source': ['aws.events']})
    api.put_targets(Rule='unrelated', Targets=[{'Id': 'queue', 'Arn': other_arn}])
    due = checkpoint(state_file)
    assert due % 60 == 0 and 0 < due - time.time() <= 60
    received = []
    deadline = time.monotonic() + 65
    while not received and time.monotonic() < deadline:
        received = messages(sqs, url, wait=10)
    assert len(received) == 1
    body = json.loads(received[0]['Body'])
    assert body['source'] == 'aws.events' and body['detail-type'] == 'Scheduled Event'
    assert body['resources'] == [rule_arn] and body['detail'] == {}
    assert body['account'] == '000000000000' and body['region'] == 'us-east-1'
    assert body['time'] == dt.datetime.fromtimestamp(due, dt.timezone.utc).isoformat().replace('+00:00', 'Z')
    assert checkpoint(state_file) == due + 60
    api.disable_rule(Name='scheduled')
    assert messages(sqs, unrelated, wait=1) == []
    assert messages(sqs, url, wait=1) == []


def test_restart_coalesces_overdue_rate_and_retains_alignment(emulator):
    process, endpoint, state_file = emulator(); api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, arn = queue(sqs, 'overdue')
    api.put_rule(Name='scheduled', ScheduleExpression='rate(1 minute)')
    api.put_targets(Rule='scheduled', Targets=[{'Id': 'queue', 'Arn': arn}])
    process.kill(); process.wait(timeout=10)
    due = time.time() - 195
    with sqlite3.connect(state_file) as db: db.execute('UPDATE eventbridge_schedules SET due=?', (due,))
    process, _, _ = emulator()
    result = messages(sqs, url, wait=5); assert len(result) == 1
    assert abs(checkpoint(state_file) - (due + 240)) < .001
    assert json.loads(result[0]['Body'])['time'] == dt.datetime.fromtimestamp(due, dt.timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z')
    process.kill(); process.wait(timeout=10); emulator()
    assert messages(sqs, url, wait=1) == []


def test_schedule_checkpoint_and_delivery_are_atomic(emulator):
    process, endpoint, state_file = emulator(); api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, arn = queue(sqs, 'atomic-schedule')
    api.put_rule(Name='scheduled', ScheduleExpression='rate(1 minute)')
    api.put_targets(Rule='scheduled', Targets=[{'Id': 'queue', 'Arn': arn}])
    with sqlite3.connect(state_file) as db:
        db.execute('UPDATE eventbridge_schedules SET due=?', (time.time() - 1,))
        db.execute("CREATE TRIGGER fail_schedule BEFORE UPDATE ON eventbridge_schedules BEGIN SELECT RAISE(ABORT,'injected schedule checkpoint failure'); END")
    log = state_file.parent / 'server.log'; deadline = time.monotonic() + 5
    while time.monotonic() < deadline and 'injected schedule checkpoint failure' not in log.read_text(): time.sleep(.05)
    assert 'injected schedule checkpoint failure' in log.read_text()
    assert messages(sqs, url, wait=1) == []
    with sqlite3.connect(state_file) as db:
        assert db.execute('SELECT count(*) FROM eventbridge_deliveries').fetchone()[0] == 0
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(state_file) as db: db.execute('DROP TRIGGER fail_schedule')
    emulator()
    assert len(messages(sqs, url, wait=5)) == 1
    assert messages(sqs, url, wait=1) == []


def test_pattern_and_schedule_independent_and_accepted_firing_survives_disable(emulator):
    _, endpoint, state_file = emulator(); api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, arn = queue(sqs, 'both')
    rule(api, name='scheduled', ScheduleExpression='rate(1 minute)')
    api.put_targets(Rule='scheduled', Targets=[{'Id': 'queue', 'Arn': arn, 'InputPath': '$.source'}])
    event(api)
    assert json.loads(messages(sqs, url, wait=5)[0]['Body']) == 'application'
    with sqlite3.connect(state_file) as db:
        db.execute("CREATE TRIGGER schedule_send BEFORE INSERT ON messages BEGIN SELECT RAISE(ABORT,'transient schedule send'); END")
        db.execute('UPDATE eventbridge_schedules SET due=?', (time.time() - 1,))
    pending(state_file, lambda rows: rows and rows[0][1] > 0)
    api.disable_rule(Name='scheduled')
    api.remove_targets(Rule='scheduled', Ids=['queue']); api.delete_rule(Name='scheduled')
    with sqlite3.connect(state_file) as db: db.execute('DROP TRIGGER schedule_send')
    assert json.loads(messages(sqs, url, wait=5)[0]['Body']) == 'aws.events'
    assert checkpoint(state_file) is None


def test_schedules_continue_in_eventbridge_only_build(emulator):
    binary = os.environ.get('AWS_MOCK_EVENTBRIDGE_ONLY_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_EVENTBRIDGE_ONLY_BINARY')
    process, endpoint, state_file = emulator(); api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, arn = queue(sqs, 'modular-schedule')
    api.put_rule(Name='scheduled', ScheduleExpression='rate(1 minute)')
    api.put_targets(Rule='scheduled', Targets=[{'Id': 'queue', 'Arn': arn}])
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(state_file) as db: db.execute('UPDATE eventbridge_schedules SET due=?', (time.time() - 1,))
    process, _, _ = emulator(executable=binary)
    pending(state_file, lambda rows: rows and rows[0][2] and 'ServiceDisabled' in rows[0][2])
    assert checkpoint(state_file) > time.time()
    api.disable_rule(Name='scheduled')
    process.kill(); process.wait(timeout=10); emulator()
    result = messages(sqs, url, wait=5)
    assert len(result) == 1 and json.loads(result[0]['Body'])['source'] == 'aws.events'
    assert messages(sqs, url, wait=1) == []
