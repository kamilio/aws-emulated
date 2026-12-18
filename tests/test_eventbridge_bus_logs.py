"""Event bus logs follow eb-event-bus-logs.md and eb-event-logs-schema.md."""
import json
import time

import pytest

from test_eventbridge import client, event, rule
from test_sns import client as service, messages, queue


NO_MATCH_INFO = {'EVENT_INGEST_SUCCESS', 'NO_STANDARD_RULES_MATCHED'}
NO_MATCH_TRACE = NO_MATCH_INFO | {'EVENT_RECEIPT', 'RULE_MATCH_START'}
MATCH_INFO = {'EVENT_INGEST_SUCCESS', 'RULE_MATCH', 'INVOCATION_START', 'INVOCATION_SUCCESS'}
MATCH_TRACE = MATCH_INFO | {'EVENT_RECEIPT', 'RULE_MATCH_START',
                            'INVOCATION_ATTEMPT_START', 'INVOCATION_ATTEMPT_SUCCESS'}


def delivery(logs, bus, group, log_type='TRACE_LOGS', create_group=True):
    if create_group:
        logs.create_log_group(logGroupName=group)
    logs.put_delivery_source(name=group, resourceArn=bus, logType=log_type)
    destination = logs.put_delivery_destination(
        name=group, outputFormat='json', deliveryDestinationConfiguration={
            'destinationResourceArn': bus.replace(':events:', ':logs:').split(':event-bus/')[0]
                                      + ':log-group:' + group})['deliveryDestination']
    return logs.create_delivery(deliverySourceName=group,
                                deliveryDestinationArn=destination['arn'])['delivery']


def records(logs, group, event_id=None):
    rows = [json.loads(record['message'])
            for page in logs.get_paginator('filter_log_events').paginate(logGroupName=group)
            for record in page['events']]
    return [row for row in rows if event_id is None or row['event_id'] == event_id]


def wait_records(logs, group, event_id, expected):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        rows = records(logs, group, event_id)
        if expected <= {row['message_type'] for row in rows}:
            return rows
        time.sleep(.05)
    raise AssertionError(rows)


def test_trace_put_events_without_matching_rule(emulator):
    _, endpoint, _ = emulator()
    api, logs = client(endpoint), service(endpoint, 'logs')
    bus = api.create_event_bus(Name='orders', LogConfig={'Level': 'TRACE'})['EventBusArn']
    delivery(logs, bus, 'unmatched')
    before = int(time.time() * 1000)
    eid = event(api, bus='orders', detail={'private': 'customer-data'})
    rows = wait_records(logs, 'unmatched', eid, NO_MATCH_TRACE)
    after = int(time.time() * 1000)
    assert {row['message_type'] for row in rows} == NO_MATCH_TRACE
    assert len(rows) == len(NO_MATCH_TRACE)
    for row in rows:
        assert row['resource_arn'] == bus
        assert row['request_id']
        assert before <= row['message_timestamp_ms'] <= after
        assert row['log_level'] in {'INFO', 'TRACE'}
        assert 'error' not in row
        assert 'event_detail' not in row.get('details', {})
        assert 'customer-data' not in json.dumps(row)
    ingested = next(row['details'] for row in rows if row['message_type'] == 'EVENT_INGEST_SUCCESS')
    assert ingested['caller_account_id'] == '000000000000'
    assert ingested['source'] == 'application'
    assert ingested['detail_type'] == 'OrderCreated'
    assert ingested['resources'] == []


@pytest.mark.parametrize('detail', ['NONE', 'FULL'])
def test_matched_sqs_delivery_and_detail_opt_in(emulator, detail):
    _, endpoint, _ = emulator()
    api, logs, sqs = client(endpoint), service(endpoint, 'logs'), service(endpoint, 'sqs')
    bus = api.create_event_bus(Name='orders', LogConfig={
        'Level': 'TRACE', 'IncludeDetail': detail})['EventBusArn']
    delivery(logs, bus, 'matched')
    url, target = queue(sqs, 'orders')
    rule_arn = rule(api, bus='orders')
    api.put_targets(EventBusName='orders', Rule='orders', Targets=[{'Id': 'queue', 'Arn': target}])
    eid = event(api, bus='orders', detail={'private': 'customer-data'})
    received = json.loads(messages(sqs, url, wait=5)[0]['Body'])
    assert received['id'] == eid
    rows = wait_records(logs, 'matched', eid, MATCH_TRACE)
    assert {row['message_type'] for row in rows} == MATCH_TRACE
    assert len(rows) == len(MATCH_TRACE)
    matched = next(row['details'] for row in rows if row['message_type'] == 'RULE_MATCH')
    assert matched['rule_arn'] == rule_arn
    assert matched['target_arns'] == [target]
    invocations = [row for row in rows if row['message_type'].startswith('INVOCATION_')]
    assert {row['invocation_id'] for row in invocations} == set(matched['invocation_ids'])
    for row in invocations:
        assert row['details']['rule_arn'] == rule_arn
        assert row['details']['target_arn'] == target
    ingested = next(row['details'] for row in rows if row['message_type'] == 'EVENT_INGEST_SUCCESS')
    started = next(row['details'] for row in rows if row['message_type'] == 'INVOCATION_START')
    if detail == 'FULL':
        assert json.loads(ingested['event_detail']) == received['detail']
        assert json.loads(started['target_input']) == received
    else:
        for row in rows:
            assert not {'event_detail', 'target_input', 'target_properties'} & row.get('details', {}).keys()
            assert 'customer-data' not in json.dumps(row)


@pytest.mark.parametrize('level,expected', [('TRACE', NO_MATCH_TRACE), ('INFO', NO_MATCH_INFO),
                                            ('ERROR', set()), ('OFF', set())])
def test_bus_log_level_gates_successful_events(emulator, level, expected):
    _, endpoint, _ = emulator()
    api, logs = client(endpoint), service(endpoint, 'logs')
    bus = api.create_event_bus(Name='orders', LogConfig={'Level': level})['EventBusArn']
    delivery(logs, bus, 'levels')
    eid = event(api, bus='orders')
    if expected:
        wait_records(logs, 'levels', eid, expected)
    time.sleep(.2)
    assert {row['message_type'] for row in records(logs, 'levels', eid)} == expected
    api.update_event_bus(Name='orders', LogConfig={'Level': 'OFF'})
    off = event(api, bus='orders')
    time.sleep(.2)
    assert records(logs, 'levels', off) == []


def test_delivery_log_types_filter_steps(emulator):
    _, endpoint, _ = emulator()
    api, logs = client(endpoint), service(endpoint, 'logs')
    bus = api.create_event_bus(Name='orders', LogConfig={'Level': 'TRACE'})['EventBusArn']
    for level in ['TRACE', 'INFO', 'ERROR']:
        delivery(logs, bus, level.lower(), level + '_LOGS')
    eid = event(api, bus='orders')
    wait_records(logs, 'trace', eid, NO_MATCH_TRACE)
    wait_records(logs, 'info', eid, NO_MATCH_INFO)
    time.sleep(.2)
    assert {row['message_type'] for row in records(logs, 'trace', eid)} == NO_MATCH_TRACE
    assert {row['message_type'] for row in records(logs, 'info', eid)} == NO_MATCH_INFO
    assert records(logs, 'error', eid) == []


def test_missing_log_group_does_not_block_target_delivery(emulator):
    _, endpoint, _ = emulator()
    api, logs, sqs = client(endpoint), service(endpoint, 'logs'), service(endpoint, 'sqs')
    bus = api.create_event_bus(Name='orders', LogConfig={'Level': 'TRACE'})['EventBusArn']
    delivery(logs, bus, 'missing', create_group=False)
    delivery(logs, bus, 'healthy')
    url, target = queue(sqs, 'orders')
    rule(api, bus='orders')
    api.put_targets(EventBusName='orders', Rule='orders', Targets=[{'Id': 'queue', 'Arn': target}])
    eid = event(api, bus='orders')
    assert json.loads(messages(sqs, url, wait=5)[0]['Body'])['id'] == eid
    wait_records(logs, 'healthy', eid, MATCH_TRACE)
    assert logs.describe_log_groups(logGroupNamePrefix='missing')['logGroups'] == []


def test_bus_account_and_region_scope(emulator):
    _, endpoint, _ = emulator()
    scopes = [('test', 'us-east-1'), ('123456789012', 'us-east-1'), ('test', 'eu-west-1')]
    configured = []
    for account, region in scopes:
        api, logs = client(endpoint, account, region), service(endpoint, 'logs', account, region)
        bus = api.create_event_bus(Name='orders', LogConfig={'Level': 'TRACE'})['EventBusArn']
        api.create_event_bus(Name='other', LogConfig={'Level': 'TRACE'})
        delivery(logs, bus, 'scoped')
        configured.append((api, logs, bus))
    ids = []
    for api, _, _ in configured:
        event(api, bus='other')
        ids.append(event(api, bus='orders'))
    for (_, logs, bus), eid in zip(configured, ids):
        wait_records(logs, 'scoped', eid, NO_MATCH_TRACE)
        rows = records(logs, 'scoped')
        assert {row['event_id'] for row in rows} == {eid}
        assert {row['resource_arn'] for row in rows} == {bus}


def test_error_logs_include_failed_target_delivery(emulator):
    _, endpoint, _ = emulator()
    api, logs = client(endpoint), service(endpoint, 'logs')
    bus = api.create_event_bus(Name='orders', LogConfig={'Level': 'ERROR'})['EventBusArn']
    delivery(logs, bus, 'errors', 'ERROR_LOGS')
    rule(api, bus='orders')
    target = 'arn:aws:sqs:us-east-1:000000000000:missing-queue'
    api.put_targets(EventBusName='orders', Rule='orders', Targets=[{
        'Id': 'queue', 'Arn': target, 'RetryPolicy': {'MaximumRetryAttempts': 0}}])
    eid = event(api, bus='orders')
    rows = wait_records(logs, 'errors', eid, {'INVOCATION_FAILURE'})
    assert all(row['log_level'] == 'ERROR' for row in rows)
    assert not {row['message_type'] for row in rows} & MATCH_TRACE
    failed = next(row for row in rows if row['message_type'] == 'INVOCATION_FAILURE')
    assert failed['resource_arn'] == bus
    assert failed['details']['target_arn'] == target
    assert failed['error']['error_message']
    assert failed['error']['aws_service']


def test_batch_request_correlation_and_ingest_error(emulator):
    _, endpoint, _ = emulator()
    api, logs = client(endpoint), service(endpoint, 'logs')
    bus = api.update_event_bus(LogConfig={'Level': 'INFO'})['Arn']
    delivery(logs, bus, 'batch')
    entry = {'Source': 'app', 'DetailType': 'Submitted', 'Detail': '{}'}
    result = api.put_events(Entries=[entry, dict(entry, Detail='invalid'), entry])
    assert result['FailedEntryCount'] == 1
    ids = {item['EventId'] for item in result['Entries'] if 'EventId' in item}
    rows = wait_records(logs, 'batch', None, NO_MATCH_INFO | {'EVENT_INGEST_FAILURE'})
    assert {r['event_id'] for r in rows if r['message_type'] == 'EVENT_INGEST_SUCCESS'} == ids
    assert len({row['request_id'] for row in rows}) == 1
    error, = [r for r in rows if r['message_type'] == 'EVENT_INGEST_FAILURE']
    assert error['error']['aws_service'] == 'events'
    assert 'event_detail' not in error['details']


def test_retry_retains_invocation_across_restart(emulator):
    import sqlite3
    from test_eventbridge import pending
    process, endpoint, database = emulator()
    api, logs, sqs = client(endpoint), service(endpoint, 'logs'), service(endpoint, 'sqs')
    bus = api.create_event_bus(Name='orders', LogConfig={'Level': 'TRACE', 'IncludeDetail': 'FULL'})['EventBusArn']
    delivery(logs, bus, 'retry')
    url, target = queue(sqs, 'backlog')
    rule(api, bus='orders')
    api.put_targets(EventBusName='orders', Rule='orders', Targets=[
        {'Id': 'q', 'Arn': target, 'Input': '{"delivered":true}'}])
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER delayed BEFORE INSERT ON messages BEGIN SELECT RAISE(ABORT,'temporary'); END")
    eid = event(api, bus='orders')
    pending(database, lambda rows: rows and rows[0][1] > 0)
    process.kill()
    process.wait(timeout=15)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER delayed')
        db.execute('UPDATE eventbridge_deliveries SET available=0')
    emulator()
    assert json.loads(messages(sqs, url, wait=5)[0]['Body']) == {'delivered': True}
    rows = wait_records(logs, 'retry', eid, MATCH_TRACE | {'INVOCATION_ATTEMPT_RETRYABLE_FAILURE'})
    invoked = [r for r in rows if r['message_type'].startswith('INVOCATION_')]
    assert len({r['invocation_id'] for r in invoked}) == 1
    assert len({r['request_id'] for r in rows}) == 1
    success, = [r['details'] for r in invoked if r['message_type'] == 'INVOCATION_ATTEMPT_SUCCESS']
    assert success['attempt_type'] == 'RETRY' and success['attempt_count'] >= 2
    start, = [r['details'] for r in invoked if r['message_type'] == 'INVOCATION_START']
    assert json.loads(start['target_input']) == {'delivered': True}


def test_dead_letter_only_after_failure(emulator):
    _, endpoint, _ = emulator()
    api, logs, sqs = client(endpoint), service(endpoint, 'logs'), service(endpoint, 'sqs')
    bus = api.update_event_bus(LogConfig={'Level': 'ERROR'})['Arn']
    delivery(logs, bus, 'dead-letter')
    url, dlq = queue(sqs, 'dead')
    rule(api)
    api.put_targets(Rule='orders', Targets=[{
        'Id': 'missing', 'Arn': 'arn:aws:sqs:us-east-1:000000000000:missing',
        'DeadLetterConfig': {'Arn': dlq}, 'RetryPolicy': {'MaximumRetryAttempts': 0}}])
    eid = event(api)
    assert json.loads(messages(sqs, url, wait=5)[0]['Body'])['id'] == eid
    expected = {'INVOCATION_ATTEMPT_PERMANENT_FAILURE', 'INVOCATION_FAILURE', 'INVOCATION_DLQ'}
    rows = wait_records(logs, 'dead-letter', eid, expected)
    assert {row['message_type'] for row in rows} == expected
    assert len({r['invocation_id'] for r in rows}) == 1


def test_escaped_detail_over_one_mib_is_removed_whole(emulator):
    _, endpoint, _ = emulator()
    api, logs = client(endpoint), service(endpoint, 'logs')
    bus = api.update_event_bus(LogConfig={'Level': 'INFO', 'IncludeDetail': 'FULL'})['Arn']
    delivery(logs, bus, 'truncated')
    eid = event(api, detail={'value': '"' * 270000})
    rows = wait_records(logs, 'truncated', eid, NO_MATCH_INFO)
    success, = [row for row in rows if row['message_type'] == 'EVENT_INGEST_SUCCESS']
    assert success['dropped_fields'] == ['event_detail']
    assert 'event_detail' not in success['details']


def test_delivery_projection_and_delete(emulator):
    _, endpoint, _ = emulator()
    api, logs = client(endpoint), service(endpoint, 'logs')
    bus = api.update_event_bus(LogConfig={'Level': 'INFO', 'IncludeDetail': 'FULL'})['Arn']
    selected = delivery(logs, bus, 'projection')
    logs.update_delivery_configuration(id=selected['id'], recordFields=['event_id', 'message_type'])
    eid = event(api)
    rows = wait_records(logs, 'projection', eid, NO_MATCH_INFO)
    assert all(set(row) == {'event_id', 'message_type'} for row in rows)
    logs.delete_delivery(id=selected['id'])
    delivery(logs, bus, 'replacement')
    second = event(api)
    wait_records(logs, 'replacement', second, NO_MATCH_INFO)
    assert not records(logs, 'projection', second)


def test_cross_account_bus_logs_reach_only_destination_owner(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint, '111122223333')
    source = service(endpoint, 'logs', '111122223333')
    owner = service(endpoint, 'logs', '444455556666')
    bus = api.create_event_bus(Name='orders', LogConfig={'Level': 'INFO'})['EventBusArn']
    source.put_delivery_source(name='orders', resourceArn=bus, logType='INFO_LOGS')
    for logs, account in [(source, '111122223333'), (owner, '444455556666')]:
        logs.create_log_group(logGroupName='central')
        destination = logs.put_delivery_destination(
            name='central', outputFormat='json', deliveryDestinationConfiguration={
                'destinationResourceArn': f'arn:aws:logs:us-east-1:{account}:log-group:central'
            })['deliveryDestination']
    owner.put_delivery_destination_policy(
        deliveryDestinationName='central',
        deliveryDestinationPolicy=json.dumps({'Version': '2012-10-17', 'Statement': [{
            'Effect': 'Allow', 'Principal': {'AWS': 'arn:aws:iam::111122223333:root'},
            'Action': 'logs:CreateDelivery', 'Resource': destination['arn'],
        }]}))
    source.create_delivery(deliverySourceName='orders', deliveryDestinationArn=destination['arn'])
    eid = event(api, bus='orders')
    rows = wait_records(owner, 'central', eid, NO_MATCH_INFO)
    assert all(row['resource_arn'] == bus for row in rows)
    assert records(source, 'central') == []
