"""Explorer OpsItem summaries through the native SSM SDK."""
from datetime import datetime
import json

import pytest

from test_launch_templates import error
from test_ssm import client
from test_ssm_ops_items import create


def test_ops_summary_content_updates_deletion_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    assert api.get_ops_summary()['Entities'] == []
    item_id = create(api, title='Database unavailable', Priority=2,
                     Category='Availability', Severity='2', OperationalData={
                         'ticket': {'Type': 'SearchableString', 'Value': 'INC-123'},
                     })['OpsItemId']
    query = dict(ResultAttributes=[{'TypeName': 'AWS:OpsItem'}])
    entity, = api.get_ops_summary(**query)['Entities']
    assert entity['Id'] == item_id
    data = entity['Data']['AWS:OpsItem']
    assert isinstance(data['CaptureTime'], str)
    assert datetime.fromisoformat(data['CaptureTime'].replace('Z', '+00:00'))
    row, = data['Content']
    assert all(isinstance(value, str) for value in row.values())
    for key, value in dict(OpsItemId=item_id, Title='Database unavailable',
                           Status='Open', Source='synthetic-test', Priority='2',
                           Category='Availability', Severity='2').items():
        assert row[key] == value
    assert row['AccountId']
    assert json.loads(row['OperationalData']) == {
        'ticket': {'type': 'SearchableString', 'value': 'INC-123'},
    }
    assert datetime.fromisoformat(row['CreatedTime'].replace('Z', '+00:00'))
    api.update_ops_item(OpsItemId=item_id, Title='Database restored',
                        Status='Resolved', Priority=1)
    updated, = api.get_ops_summary(**query)['Entities']
    current, = updated['Data']['AWS:OpsItem']['Content']
    assert current['Title'] == 'Database restored'
    assert current['Status'] == 'Resolved' and current['Priority'] == '1'
    assert current['CreatedTime'] == row['CreatedTime']
    process.terminate()
    process.wait(timeout=15)
    emulator()
    assert api.get_ops_summary(**query)['Entities'] == [updated]
    api.delete_ops_item(OpsItemId=item_id)
    assert api.get_ops_summary(**query)['Entities'] == []


def test_ops_summary_filters_and_scope(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    ids = [create(api, title=f'Incident {n}', Priority=n)['OpsItemId']
           for n in range(1, 4)]
    api.update_ops_item(OpsItemId=ids[1], Status='InProgress')
    api.update_ops_item(OpsItemId=ids[2], Status='Resolved')
    cases = [
        ([dict(Key='AWS:OpsItem.Status', Values=['Open', 'InProgress'])], ids[:2]),
        ([dict(Key='AWS:OpsItem.Status', Type='NotEqual', Values=['Open', 'Resolved'])], ids[1:2]),
        ([dict(Key='AWS:OpsItem.Title', Type='BeginWith', Values=['Incident'])], ids),
        ([dict(Key='AWS:OpsItem.Priority', Type='GreaterThan', Values=['1']),
          dict(Key='AWS:OpsItem.Priority', Type='LessThan', Values=['3'])], ids[1:2]),
        ([dict(Key='AWS:OpsItem.Severity', Type='Exists', Values=[''])], []),
        ([dict(Key='AWS:OpsItem.OpsItemId', Values=[ids[0]])], ids[:1]),
        ([dict(Key='AWS:OpsItem.Status', Values=['Open']),
          dict(Key='AWS:OpsItem.Priority', Values=['3'])], []),
    ]
    for filters, expected in cases:
        assert {row['Id'] for row in api.get_ops_summary(Filters=filters)['Entities']} == set(expected)
    for other in (client(endpoint, region='us-west-2'), client(endpoint, account='111111111111')):
        assert other.get_ops_summary()['Entities'] == []
        other_id = create(other)['OpsItemId']
        assert [row['Id'] for row in other.get_ops_summary()['Entities']] == [other_id]
    assert {row['Id'] for row in api.get_ops_summary()['Entities']} == set(ids)


def test_ops_summary_pagination_and_bound_tokens(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    ids = {create(api, title=f'Incident {n}')['OpsItemId'] for n in range(3)}
    first = api.get_ops_summary(MaxResults=1)
    assert len(first['Entities']) == 1
    token = first['NextToken']
    process.terminate()
    process.wait(timeout=15)
    emulator()
    last = api.get_ops_summary(MaxResults=2, NextToken=token)
    assert len(last['Entities']) == 2 and 'NextToken' not in last
    assert {row['Id'] for row in first['Entities'] + last['Entities']} == ids
    error('InvalidNextToken', api.get_ops_summary, NextToken='invalid')
    error('InvalidNextToken', api.get_ops_summary, NextToken=token,
          Filters=[dict(Key='AWS:OpsItem.Status', Values=['Open'])])
    for other in (client(endpoint, region='us-west-2'), client(endpoint, account='111111111111')):
        error('InvalidNextToken', other.get_ops_summary, NextToken=token)


@pytest.mark.parametrize('filters', [
    [dict(Key='AWS:OpsItem.Unknown', Values=['x'])],
    [dict(Key='AWS:Unknown.Status', Values=['Open'])],
    [dict(Key='AWS:OpsItem.Status', Type='Contains', Values=['Open'])],
])
def test_ops_summary_rejects_invalid_filters_on_empty_data(emulator, filters):
    _, endpoint, _ = emulator()
    error('InvalidFilter', client(endpoint).get_ops_summary, Filters=filters)


def test_ops_summary_rejects_unsupported_results_and_limits(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    error('InvalidTypeNameException', api.get_ops_summary,
          ResultAttributes=[dict(TypeName='AWS:Unsupported')])
    error('ValidationException', api.get_ops_summary, MaxResults=51)


def test_ops_summary_count_nested_groups_and_filters(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    for priority, status in [(1, 'Open'), (1, 'Open'), (2, 'Open'), (2, 'Resolved')]:
        item_id = create(api, Priority=priority)['OpsItemId']
        if status != 'Open':
            api.update_ops_item(OpsItemId=item_id, Status=status)
    count = dict(AggregatorType='count', TypeName='AWS:OpsItem', AttributeName='Status')
    entity, = api.get_ops_summary(Aggregators=[count])['Entities']
    assert sorted(entity['Data']['AWS:OpsItem']['Content'], key=lambda row: row['Status']) == [
        dict(Status='Open', Count='3'), dict(Status='Resolved', Count='1'),
    ]
    nested = dict(count, Aggregators=[dict(
        AggregatorType='count', TypeName='AWS:OpsItem', AttributeName='Priority')])
    entity, = api.get_ops_summary(Aggregators=[nested])['Entities']
    assert sorted(entity['Data']['AWS:OpsItem']['Content'],
                  key=lambda row: (row['Status'], row['Priority'])) == [
        dict(Status='Open', Priority='1', Count='2'),
        dict(Status='Open', Priority='2', Count='1'),
        dict(Status='Resolved', Priority='2', Count='1'),
    ]
    entity, = api.get_ops_summary(Aggregators=[count], Filters=[
        dict(Key='AWS:OpsItem.Priority', Values=['1'])])['Entities']
    assert entity['Data']['AWS:OpsItem']['Content'] == [dict(Status='Open', Count='2')]
    nested['Aggregators'][0]['Filters'] = [dict(Key='Priority', Values=['2'])]
    entity, = api.get_ops_summary(Aggregators=[nested])['Entities']
    assert sorted(entity['Data']['AWS:OpsItem']['Content'], key=lambda row: row['Status']) == [
        dict(Status='Open', Priority='2', Count='1'),
        dict(Status='Resolved', Priority='2', Count='1'),
    ]
    entity, = api.get_ops_summary(Aggregators=[dict(
        AggregatorType='count', TypeName='AWS:OpsItem')])['Entities']
    assert entity['Data']['AWS:OpsItem']['Content'] == [dict(Count='4')]


@pytest.mark.parametrize('aggregator', [
    dict(AggregatorType='count', TypeName='AWS:Unknown', AttributeName='Status'),
    dict(AggregatorType='count', TypeName='AWS:OpsItem', AttributeName='Unknown'),
    dict(AggregatorType='unknown', TypeName='AWS:OpsItem', AttributeName='Status'),
])
def test_ops_summary_rejects_invalid_aggregates_on_empty_data(emulator, aggregator):
    _, endpoint, _ = emulator()
    error('InvalidAggregatorException', client(endpoint).get_ops_summary,
          Aggregators=[aggregator])


@pytest.mark.parametrize('kind', ['range', 'sum'])
def test_ops_summary_unsupported_aggregates_are_explicit(emulator, kind):
    _, endpoint, _ = emulator()
    error('NotImplemented', client(endpoint).get_ops_summary, Aggregators=[dict(
        AggregatorType=kind, TypeName='AWS:OpsItem', AttributeName='Priority')])


def test_ops_summary_group_pages_respect_content_limit(emulator):
    import sqlite3

    _, endpoint, state = emulator()
    api = client(endpoint)
    create(api, title='Incident 10000')
    # Expand one SDK-created row to cross the modeled 10,000-entry Content limit.
    with sqlite3.connect(state) as db:
        db.execute("""
            WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i+1 FROM n WHERE i < 9999),
              seed AS (SELECT * FROM ssm_ops_items LIMIT 1)
            INSERT INTO ssm_ops_items(account,region,id,document)
            SELECT account,region,printf('oi-%08x',i),
              json_set(document,'$.OpsItemId',printf('oi-%08x',i),'$.Title',printf('Incident %05d',i))
            FROM seed CROSS JOIN n
        """)
    query = dict(Aggregators=[dict(AggregatorType='count', TypeName='AWS:OpsItem',
                                   AttributeName='Title')], MaxResults=1)
    first = api.get_ops_summary(**query)
    second = api.get_ops_summary(**query, NextToken=first['NextToken'])
    assert 'NextToken' not in second
    rows = first['Entities'][0]['Data']['AWS:OpsItem']['Content']
    assert len(rows) == 10_000
    assert rows[0] == dict(Title='Incident 00000', Count='1')
    assert second['Entities'][0]['Data']['AWS:OpsItem']['Content'] == [
        dict(Title='Incident 10000', Count='1')]
