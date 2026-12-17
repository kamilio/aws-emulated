import datetime as dt
import json
import os
import sqlite3
import time

import pytest
from test_eventbridge import client, event, rule, pending
from test_sns import client as service, queue, messages


@pytest.mark.parametrize('account,region', [('test', 'us-east-1'), ('test', 'eu-west-1'), ('123456789012', 'us-east-1'), ('123456789012', 'eu-west-1')])
def test_forward_preserves_envelope_and_routes_in_destination_scope(emulator, account, region):
    _, endpoint, _ = emulator(); source = client(endpoint); destination = client(endpoint, account, region)
    sqs = service(endpoint, 'sqs', account, region)
    bus = destination.create_event_bus(Name='destination')['EventBusArn']
    url, arn = queue(sqs, 'forwarded')
    rule(source); rule(destination, bus='destination', pattern={'source': ['application'], 'account': ['000000000000'], 'region': ['us-east-1']})
    assert destination.put_targets(EventBusName='destination', Rule='orders', Targets=[{'Id': 'queue', 'Arn': arn}])['FailedEntryCount'] == 0
    assert source.put_targets(Rule='orders', Targets=[{'Id': 'bus', 'Arn': bus}])['FailedEntryCount'] == 0
    stamp = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
    eid = event(source, Time=stamp, Resources=['arn:application:order'])
    body = json.loads(messages(sqs, url, wait=5)[0]['Body'])
    assert body == {'version': '0', 'id': eid, 'detail-type': 'OrderCreated', 'source': 'application', 'account': '000000000000', 'region': 'us-east-1', 'time': '2026-01-01T00:00:00Z', 'resources': ['arn:application:order'], 'detail': {'order': 42}}


def test_second_bus_does_not_forward_again_even_after_restart(emulator):
    process, endpoint, state_file = emulator(); api, sqs = client(endpoint), service(endpoint, 'sqs')
    buses = {name: api.create_event_bus(Name=name)['EventBusArn'] for name in ['a', 'b', 'c']}
    queues = {name: queue(sqs, name) for name in buses}
    for name in buses: rule(api, bus=name)
    api.put_targets(EventBusName='a', Rule='orders', Targets=[{'Id': 'queue', 'Arn': queues['a'][1]}, {'Id': 'forward', 'Arn': buses['b']}])
    api.put_targets(EventBusName='b', Rule='orders', Targets=[{'Id': 'queue', 'Arn': queues['b'][1]}, {'Id': 'third', 'Arn': buses['c']}, {'Id': 'cycle', 'Arn': buses['a']}])
    api.put_targets(EventBusName='c', Rule='orders', Targets=[{'Id': 'queue', 'Arn': queues['c'][1]}])
    with sqlite3.connect(state_file) as db: db.execute("CREATE TRIGGER hold_bus_queue BEFORE INSERT ON messages BEGIN SELECT RAISE(ABORT,'hold queue delivery'); END")
    eid = event(api, bus='a')
    pending(state_file, lambda rows: len(rows) == 2 and all(r[1] > 0 for r in rows))
    with sqlite3.connect(state_file) as db:
        targets = [json.loads(row[0])['Arn'] for row in db.execute('SELECT target FROM eventbridge_deliveries')]
        assert sorted(targets) == sorted([queues['a'][1], queues['b'][1]])
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(state_file) as db:
        db.execute('DROP TRIGGER hold_bus_queue')
        db.execute('UPDATE eventbridge_deliveries SET available=0')
    emulator()
    for name in ['a', 'b']:
        result = messages(sqs, queues[name][0], wait=5)
        assert len(result) == 1 and json.loads(result[0]['Body'])['id'] == eid
    assert messages(sqs, queues['c'][0], wait=1) == []
    assert messages(sqs, queues['a'][0], wait=1) == []
    pending(state_file, lambda rows: not rows)


def test_forward_and_acknowledgement_roll_back_together(emulator):
    process, endpoint, state_file = emulator(); api, sqs = client(endpoint), service(endpoint, 'sqs')
    bus = api.create_event_bus(Name='destination')['EventBusArn']
    rule(api); rule(api, bus='destination'); url, arn = queue(sqs, 'atomic-forward')
    api.put_targets(Rule='orders', Targets=[{'Id': 'bus', 'Arn': bus}])
    api.put_targets(Rule='orders', EventBusName='destination', Targets=[{'Id': 'queue', 'Arn': arn}])
    with sqlite3.connect(state_file) as db: db.execute("CREATE TRIGGER fail_forward_ack BEFORE DELETE ON eventbridge_deliveries WHEN json_extract(OLD.target,'$.Id')='bus' BEGIN SELECT RAISE(ABORT,'injected forward acknowledgement failure'); END")
    eid = event(api)
    log = state_file.parent / 'server.log'; deadline = time.monotonic() + 5
    while time.monotonic() < deadline and 'injected forward acknowledgement failure' not in log.read_text(): time.sleep(.05)
    assert 'injected forward acknowledgement failure' in log.read_text()
    assert messages(sqs, url, wait=1) == []
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(state_file) as db:
        assert db.execute('SELECT count(*) FROM eventbridge_deliveries').fetchone()[0] == 1
        db.execute('DROP TRIGGER fail_forward_ack')
    emulator()
    assert json.loads(messages(sqs, url, wait=5)[0]['Body'])['id'] == eid
    assert messages(sqs, url, wait=1) == []


def test_bus_input_validation_transformations_and_role_preservation(emulator):
    _, endpoint, _ = emulator(); api, sqs = client(endpoint), service(endpoint, 'sqs')
    bus = api.create_event_bus(Name='destination')['EventBusArn']
    rule(api); rule(api, bus='destination', pattern={'source': ['transformed']})
    url, arn = queue(sqs, 'transformed')
    api.put_targets(EventBusName='destination', Rule='orders', Targets=[{'Id': 'queue', 'Arn': arn}])
    payload = {'source': 'transformed', 'detail': {'marker': 7}}
    assert api.put_targets(Rule='orders', Targets=[{'Id': 'bus', 'Arn': bus, 'Input': json.dumps(payload)}])['FailedEntryCount'] == 0
    event(api)
    assert json.loads(messages(sqs, url, wait=5)[0]['Body']) == payload
    foreign = client(endpoint, '123456789012').create_event_bus(Name='destination')['EventBusArn']
    role_arn = 'arn:aws:iam::000000000000:role/events'
    assert api.put_targets(Rule='orders', Targets=[{'Id': 'bus', 'Arn': foreign, 'RoleArn': role_arn}])['FailedEntryCount'] == 0
    assert api.put_targets(Rule='orders', Targets=[{'Id': 'bus', 'Arn': foreign}])['FailedEntryCount'] == 0
    assert api.list_targets_by_rule(Rule='orders')['Targets'][0]['RoleArn'] == role_arn
    for transformation in [{'Input': '{}'}, {'InputPath': '$.detail'}, {'InputTransformer': {'InputTemplate': '{}'}}]:
        result = api.put_targets(Rule='orders', Targets=[{'Id': 'invalid', 'Arn': foreign, **transformation}])
        assert result['FailedEntryCount'] == 1
    for bad in ['arn:aws:events:us-east-1:bad:event-bus/default', 'arn:aws-cn:events:cn-north-1:000000000000:event-bus/default', 'arn:aws:events:us-east-1:000000000000:rule/foo']:
        assert api.put_targets(Rule='orders', Targets=[{'Id': 'invalid', 'Arn': bad}])['FailedEntryCount'] == 1
    # Role retention is specific to updating the same cross-account target.
    api.put_targets(Rule='orders', Targets=[{'Id': 'bus', 'Arn': bus}])
    assert 'RoleArn' not in api.list_targets_by_rule(Rule='orders')['Targets'][0]


def test_bus_forwarding_in_eventbridge_only_build(emulator):
    binary = os.environ.get('AWS_MOCK_EVENTBRIDGE_ONLY_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_EVENTBRIDGE_ONLY_BINARY')
    process, endpoint, state_file = emulator(); api, sqs = client(endpoint), service(endpoint, 'sqs')
    url, arn = queue(sqs, 'modular-forward')
    bus = api.create_event_bus(Name='destination')['EventBusArn']
    rule(api); rule(api, bus='destination')
    api.put_targets(Rule='orders', Targets=[{'Id': 'bus', 'Arn': bus}])
    api.put_targets(Rule='orders', EventBusName='destination', Targets=[{'Id': 'queue', 'Arn': arn}])
    process.kill(); process.wait(timeout=10); process, _, _ = emulator(executable=binary)
    eid = event(client(endpoint))
    pending(state_file, lambda rows: len(rows) == 1 and rows[0][2] and 'ServiceDisabled' in rows[0][2])
    process.kill(); process.wait(timeout=10); emulator()
    assert json.loads(messages(service(endpoint, "sqs"), url, wait=5)[0]['Body'])['id'] == eid


def test_absent_bus_discards_and_invalid_transformed_event_dead_letters(emulator):
    _, endpoint, state_file = emulator(); api, sqs = client(endpoint), service(endpoint, 'sqs')
    rule(api); bus = 'arn:aws:events:us-east-1:000000000000:event-bus/later.fifo'
    assert api.put_targets(Rule='orders', Targets=[{'Id': 'bus', 'Arn': bus}])['FailedEntryCount'] == 0
    event(api); pending(state_file, lambda rows: not rows)
    api.create_event_bus(Name='later.fifo'); rule(api, bus='later.fifo')
    url, arn = queue(sqs, 'later-events'); dlq_url, dlq = queue(sqs, 'invalid-forward')
    api.put_targets(Rule='orders', EventBusName='later.fifo', Targets=[{'Id': 'queue', 'Arn': arn}])
    assert messages(sqs, url, wait=1) == []
    api.put_targets(Rule='orders', Targets=[{'Id': 'bus', 'Arn': bus, 'Input': '42', 'DeadLetterConfig': {'Arn': dlq}}])
    eid = event(api)
    result = messages(sqs, dlq_url, wait=5)
    assert len(result) == 1 and json.loads(result[0]['Body'])['id'] == eid
    assert result[0]['MessageAttributes']['ERROR_CODE']['StringValue'] == 'INVALID_PARAMETER'
    assert messages(sqs, url, wait=1) == []


def test_scheduled_events_forward_to_custom_bus(emulator):
    _, endpoint, state_file = emulator(); api, sqs = client(endpoint), service(endpoint, 'sqs')
    bus = api.create_event_bus(Name='scheduled')['EventBusArn']
    scheduled_arn = api.put_rule(Name='scheduled', ScheduleExpression='rate(1 minute)')['RuleArn']
    rule(api, bus='scheduled', pattern={'source': ['aws.events'], 'resources': [scheduled_arn]})
    url, arn = queue(sqs, 'forwarded-schedule')
    api.put_targets(Rule='scheduled', Targets=[{'Id': 'bus', 'Arn': bus}])
    api.put_targets(Rule='orders', EventBusName='scheduled', Targets=[{'Id': 'queue', 'Arn': arn}])
    with sqlite3.connect(state_file) as db: db.execute('UPDATE eventbridge_schedules SET due=?', (time.time() - 1,))
    result = messages(sqs, url, wait=5)
    assert len(result) == 1
    body = json.loads(result[0]['Body'])
    assert body['detail-type'] == 'Scheduled Event' and body['resources'] == [scheduled_arn]
