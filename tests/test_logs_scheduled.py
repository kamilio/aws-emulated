"""Scheduled query definitions and history survive restart with scoped cursors."""
import json
import os
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError

from test_logs import client


ROLE = 'arn:aws:iam::123456789012:role/local-scheduled-queries'


def request(name='daily', **fields):
    return dict(name=name, queryLanguage='CWLI', queryString='fields @timestamp, @message | limit 10',
                logGroupIdentifiers=['/scheduled/not-created-yet'], scheduleExpression='cron(0 * * * ? *)',
                executionRoleArn=ROLE, state='DISABLED', **fields)


def update(api, identifier, **fields):
    value = request()
    value.pop('name')
    value.update(fields)
    return api.update_scheduled_query(identifier=identifier, **value)


def start(emulator):
    return emulator(executable=os.environ.get('AWS_MOCK_BINARY'))


def test_scheduled_crud_tags_scope_atomic_update_and_restart(emulator):
    process, endpoint, _ = start(emulator)
    api = client(endpoint)
    before = int(time.time()*1000)
    arn = api.create_scheduled_query(**request(tags={'purpose': 'development'}))['scheduledQueryArn']
    assert ':scheduled-query:' in arn
    original = api.get_scheduled_query(identifier='daily')
    original.pop('ResponseMetadata')
    by_arn = api.get_scheduled_query(identifier=arn)
    by_arn.pop('ResponseMetadata')
    assert original == by_arn
    assert original['scheduleType'] == 'CUSTOMER_MANAGED'
    assert original['timezone'] == 'UTC' and original['startTimeOffset'] == 3600 and original['endTimeOffset'] == 0
    assert before <= original['creationTime'] <= original['lastUpdatedTime'] <= int(time.time()*1000)
    assert 'tags' not in original
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == {'purpose': 'development'}
    api.tag_resource(resourceArn=arn, tags={'owner': 'local'})
    api.untag_resource(resourceArn=arn, tagKeys=['purpose'])
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == {'owner': 'local'}
    with pytest.raises(ClientError, match='ConflictException'):
        api.create_scheduled_query(**request())
    for other in [client(endpoint, account='111122223333'), client(endpoint, region='us-west-2')]:
        assert other.list_scheduled_queries()['scheduledQueries'] == []
        with pytest.raises(ClientError, match='ResourceNotFoundException'):
            other.get_scheduled_query(identifier=arn)
        with pytest.raises(ClientError, match='ResourceNotFoundException'):
            other.delete_scheduled_query(identifier=arn)
    with pytest.raises(ClientError, match='ValidationException'):
        update(api, arn, startTimeOffset=1, endTimeOffset=2)
    unchanged = api.get_scheduled_query(identifier=arn)
    unchanged.pop('ResponseMetadata')
    assert unchanged == original
    changed = update(api, arn, description='Updated query', startTimeOffset=7200, endTimeOffset=60)
    assert changed['description'] == 'Updated query' and changed['creationTime'] == original['creationTime']
    assert changed['scheduledQueryArn'] == arn
    process.kill(); process.wait(timeout=15)
    start(emulator)
    assert api.get_scheduled_query(identifier=arn)['startTimeOffset'] == 7200
    assert api.list_tags_for_resource(resourceArn=arn)['tags'] == {'owner': 'local'}
    api.delete_scheduled_query(identifier='daily')
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.get_scheduled_query(identifier=arn)
    replacement = api.create_scheduled_query(**request())['scheduledQueryArn']
    assert replacement != arn


def test_scheduled_list_filters_keyset_and_bound_tokens(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    for name in ['a', 'b', 'c']:
        value = request(name)
        if name == 'c': value['state'] = 'ENABLED'
        api.create_scheduled_query(**value)
    page = api.list_scheduled_queries(maxResults=1)
    assert [row['name'] for row in page['scheduledQueries']] == ['a']
    assert 'queryString' not in page['scheduledQueries'][0]
    api.delete_scheduled_query(identifier='a')
    rest = api.list_scheduled_queries(maxResults=1000, nextToken=page['nextToken'])
    assert [row['name'] for row in rest['scheduledQueries']] == ['b', 'c']
    assert 'nextToken' not in rest
    assert [row['name'] for row in api.list_scheduled_queries(state='DISABLED')['scheduledQueries']] == ['b']
    assert api.list_scheduled_queries(scheduleType='AWS_MANAGED')['scheduledQueries'] == []
    for method, options in [
        (api.list_scheduled_queries, {'state': 'ENABLED'}),
        (client(endpoint, region='eu-west-1').list_scheduled_queries, {}),
    ]:
        with pytest.raises(ClientError, match='ValidationException'):
            method(nextToken=page['nextToken'], **options)
    for value in [0, 1001]:
        with pytest.raises(ClientError, match='ValidationException'):
            api.list_scheduled_queries(maxResults=value)


def test_scheduled_history_paging_status_filters_restart_and_name_reuse(emulator):
    process, endpoint, state = start(emulator)
    api = client(endpoint)
    arn = api.create_scheduled_query(**request())['scheduledQueryArn']
    # Seed durable completed records independently of the clock/execution worker.
    # Native execution and delivery get their own end-to-end scenarios.
    base = int(time.time()*1000) - 4000
    with sqlite3.connect(state) as db:
        identifier = db.execute('SELECT id FROM logs_scheduled_queries').fetchone()[0]
        for timestamp, status in [(1000, 'Complete'), (2000, 'Failed'), (3000, 'Complete')]:
            document = {'queryId': f'query-{timestamp}', 'triggeredTimestamp': base+timestamp, 'executionStatus': status, 'destinations': []}
            db.execute('INSERT INTO logs_scheduled_query_history(id,scheduled_query_id,triggered,document) VALUES(?,?,?,?)',
                       (f'history-{timestamp}', identifier, base+timestamp, json.dumps(document)))
    process.kill(); process.wait(timeout=15)
    start(emulator)
    options = dict(identifier=arn, startTime=base, endTime=base+4000)
    page = api.get_scheduled_query_history(**options, maxResults=1)
    assert page['name'] == 'daily' and page['scheduledQueryArn'] == arn
    assert [row['queryId'] for row in page['triggerHistory']] == ['query-3000']
    rest = api.get_scheduled_query_history(**options, nextToken=page['nextToken'], maxResults=2)
    assert [row['queryId'] for row in rest['triggerHistory']] == ['query-2000', 'query-1000']
    selected = api.get_scheduled_query_history(**options, executionStatuses=['Complete'])
    assert [row['queryId'] for row in selected['triggerHistory']] == ['query-3000', 'query-1000']
    assert api.get_scheduled_query_history(identifier=arn, startTime=base+2000, endTime=base+2000)['triggerHistory'][0]['queryId'] == 'query-2000'
    with pytest.raises(ClientError, match='ValidationException'):
        api.get_scheduled_query_history(**options, nextToken=page['nextToken'], executionStatuses=['Failed'])
    api.delete_scheduled_query(identifier=arn)
    with sqlite3.connect(state) as db:
        assert db.execute('SELECT count(*) FROM logs_scheduled_query_history').fetchone()[0] == 0
    replacement = api.create_scheduled_query(**request())['scheduledQueryArn']
    with pytest.raises(ClientError, match='ValidationException'):
        api.get_scheduled_query_history(identifier=replacement, startTime=base, endTime=base+4000, nextToken=page['nextToken'])


@pytest.mark.parametrize('field,value', [
    ('state', 'UNKNOWN'), ('queryLanguage', 'UNKNOWN'), ('timezone', 'No/Such_Zone'),
    ('scheduleExpression', 'rate(1 minute)'), ('scheduleExpression', 'not cron'),
    ('executionRoleArn', 'not-a-role'), ('startTimeOffset', -1), ('endTimeOffset', -1),
    ('startTimeOffset', 0), ('logGroupIdentifiers', []), ('logGroupIdentifiers', ['bad:*name']),
])
def test_invalid_scheduled_query_is_not_persisted(emulator, field, value):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    payload = request()
    payload[field] = value
    with pytest.raises(ClientError, match='ValidationException'):
        api.create_scheduled_query(**payload)
    assert api.list_scheduled_queries()['scheduledQueries'] == []


def test_unsupported_scheduled_destinations_and_languages_are_explicit(emulator):
    _, endpoint, _ = start(emulator)
    api = client(endpoint)
    for language in ['SQL', 'PPL']:
        payload = request()
        payload['queryLanguage'] = language
        with pytest.raises(ClientError, match='NotImplemented'):
            api.create_scheduled_query(**payload)
    payload = request(destinationConfiguration={'lookupTableConfiguration': {'tableName': 'results', 'roleArn': ROLE, 'kmsKeyId': 'arn:aws:kms:us-east-1:000000000000:key/example'}})
    with pytest.raises(ClientError, match='NotImplemented'):
        api.create_scheduled_query(**payload)
    assert api.list_scheduled_queries()['scheduledQueries'] == []
