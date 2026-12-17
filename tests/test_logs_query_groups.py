"""Insights source groups are read from the durable query, not today's group list."""
import sqlite3

import pytest
from botocore.exceptions import ClientError

from test_logs import client, setup
from test_logs_insights import put, start, wait


def test_query_source_groups_aliases_empty_sources_deletion_and_restart(emulator, name):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    groups = [name, name+'-empty']
    for group in groups:
        setup(api, group)
    setup(api, name+'-unselected')
    put(api, name, ['selected'])
    arn = api.describe_log_groups(logGroupNamePrefix=name)['logGroups'][0]['arn']
    query = start(api, None, logGroupIdentifiers=[groups[0], arn, groups[1]])
    wait(api, query)
    response = api.list_log_groups_for_query(queryId=query, maxResults=50)
    assert response['logGroupIdentifiers'] == groups
    assert 'nextToken' not in response
    api.delete_log_group(logGroupName=name)
    process.kill(); process.wait(timeout=10); emulator()
    assert api.list_log_groups_for_query(queryId=query)['logGroupIdentifiers'] == groups
    other = start(api, name+'-empty')
    wait(api, other)
    assert api.list_log_groups_for_query(queryId=other)['logGroupIdentifiers'] == [name+'-empty']


def test_query_source_groups_limits_scope_expiration_and_tokens(emulator, name):
    _, endpoint, state = emulator()
    api = client(endpoint)
    groups = [f'{name}-{i:02}' for i in range(50)]
    for group in groups:
        api.create_log_group(logGroupName=group)
    query = start(api, None, logGroupNames=groups)
    wait(api, query)
    assert api.list_log_groups_for_query(queryId=query, maxResults=500)['logGroupIdentifiers'] == groups
    for maximum in [0, 49, 501]:
        with pytest.raises(api.exceptions.InvalidParameterException):
            api.list_log_groups_for_query(queryId=query, maxResults=maximum)
    for token in ['', 'invalid']:
        with pytest.raises(api.exceptions.InvalidParameterException):
            api.list_log_groups_for_query(queryId=query, nextToken=token)
    for identifier in ['', 'x'*257]:
        with pytest.raises(api.exceptions.InvalidParameterException):
            api.list_log_groups_for_query(queryId=identifier)
    for scoped in [api, client(endpoint, account='111111111111'), client(endpoint, region='us-west-2')]:
        with pytest.raises(scoped.exceptions.ResourceNotFoundException):
            scoped.list_log_groups_for_query(queryId='missing' if scoped is api else query)
    with sqlite3.connect(state) as db:
        db.execute('UPDATE logs_queries SET expires=0 WHERE id=?', (query,))
    with pytest.raises(api.exceptions.ResourceNotFoundException):
        api.list_log_groups_for_query(queryId=query)


def test_source_prefix_queries_snapshot_results_and_real_pagination(emulator, name):
    import base64
    import json
    process, endpoint, _ = emulator()
    api = client(endpoint)
    groups = [f'{name}/{i:03}' for i in range(105)]
    for group in groups:
        api.create_log_group(logGroupName=group)
    for group_class in ['INFREQUENT_ACCESS', 'DELIVERY']:
        api.create_log_group(logGroupName=name+'/'+group_class, logGroupClass=group_class)
    for group in [groups[0], groups[-1]]:
        api.create_log_stream(logGroupName=group, logStreamName='app')
        put(api, group, [group])
    setup(api, name+'-outside')
    put(api, name+'-outside', ['excluded'])
    source = f"SOURCE logGroups(namePrefix: ['{name}/', '{name}/00']) | fields @message | sort @message asc"
    query = start(api, None, source)
    result = wait(api, query)
    assert result['statistics']['recordsScanned'] == 2
    assert [next(field['value'] for field in row if field['field']=='@message') for row in result['results']] == [groups[0], groups[-1]]
    first = api.list_log_groups_for_query(queryId=query, maxResults=50)
    assert first['logGroupIdentifiers'] == groups[:50]
    token = first['nextToken']
    api.delete_log_group(logGroupName=groups[60])
    api.create_log_group(logGroupName=name+'/new')
    process.kill(); process.wait(timeout=10); emulator()
    second = api.list_log_groups_for_query(queryId=query, maxResults=50, nextToken=token)
    assert second['logGroupIdentifiers'] == groups[50:100]
    last = api.list_log_groups_for_query(queryId=query, maxResults=500, nextToken=second['nextToken'])
    assert last['logGroupIdentifiers'] == groups[100:] and 'nextToken' not in last
    empty = start(api, None, f'SOURCE logGroups(namePrefix: ["{name}/absent"]) | fields @message')
    assert wait(api, empty)['results'] == []
    assert api.list_log_groups_for_query(queryId=empty)['logGroupIdentifiers'] == []
    with pytest.raises(api.exceptions.InvalidParameterException):
        api.list_log_groups_for_query(queryId=empty, nextToken=token)
    cursor = json.loads(base64.urlsafe_b64decode(token+'='*(-len(token)%4)))
    cursor['expires'] = 0
    expired = base64.urlsafe_b64encode(json.dumps(cursor).encode()).decode().rstrip('=')
    with pytest.raises(api.exceptions.InvalidParameterException):
        api.list_log_groups_for_query(queryId=query, nextToken=expired)
    assert next(item for item in api.describe_queries()['queries'] if item['queryId']==query)['queryString'] == source
    for query_string in [f"SOURCE logGroups(namePrefix: ['{name}'], accountIdentifiers: ['111111111111'])", "SOURCE logGroups(class: ['STANDARD'])"]:
        with pytest.raises(ClientError, match='NotImplemented'):
            start(api, None, query_string)
    with pytest.raises(api.exceptions.InvalidParameterException):
        start(api, groups[0], source)


def test_source_prefix_is_not_validated_as_full_group_name(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    for prefix in ['aws', 'aws/']:
        query = start(api, None, f"SOURCE logGroups(namePrefix: ['{prefix}']) | fields @message")
        assert wait(api, query)['results'] == []
        assert api.list_log_groups_for_query(queryId=query)['logGroupIdentifiers'] == []
