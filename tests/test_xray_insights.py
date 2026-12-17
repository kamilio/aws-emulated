import os
import time
import uuid

from test_xray import client, error, put, segment, window, xray


def test_insight_lifecycle_statistics_replay_and_restart(xray, emulator):
    process, api, _ = xray
    group = api.create_group(GroupName='orders', FilterExpression='service("orders")',
                             InsightsConfiguration={'InsightsEnabled': True})['Group']
    assert group['InsightsConfiguration']['InsightsEnabled'] is True
    begin = int(time.time()) - 30
    first = segment(fault=True, start_time=begin, end_time=begin + 1)
    assert put(api, first) == []
    rows = api.get_insight_summaries(**window(), GroupName='orders')['InsightSummaries']
    assert len(rows) == 1
    row = rows[0]
    insight_id = row['InsightId']
    assert str(uuid.UUID(insight_id)) == insight_id
    assert row['GroupARN'] == group['GroupARN'] and row['GroupName'] == 'orders'
    assert row['State'] == 'ACTIVE' and row['Categories'] == ['FAULT']
    assert row['RootCauseServiceId']['Name'] == 'orders'
    assert row['StartTime'].timestamp() == begin
    assert row['Summary'] and row['TopAnomalousServices']
    detail = api.get_insight(InsightId=insight_id)['Insight']
    for field in ['ClientRequestImpactStatistics', 'RootCauseServiceRequestImpactStatistics']:
        assert detail[field] == {'FaultCount': 1, 'OkCount': 0, 'TotalCount': 1}
    events = api.get_insight_events(InsightId=insight_id)['InsightEvents']
    assert len(events) == 1 and events[0]['Summary']
    assert put(api, first) == []
    assert api.get_insight(InsightId=insight_id)['Insight'] == detail
    assert api.get_insight_events(InsightId=insight_id)['InsightEvents'] == events
    second = segment(fault=True, start_time=begin + 5, end_time=begin + 6)
    assert put(api, second) == []
    assert len(api.get_insight_events(InsightId=insight_id)['InsightEvents']) == 2
    healthy = segment(start_time=begin + 10, end_time=begin + 11)
    assert put(api, healthy) == []
    closed = api.get_insight(InsightId=insight_id)['Insight']
    assert closed['State'] == 'CLOSED' and closed['EndTime'].timestamp() >= begin + 10
    for field in ['ClientRequestImpactStatistics', 'RootCauseServiceRequestImpactStatistics']:
        assert closed[field] == {'FaultCount': 2, 'OkCount': 1, 'TotalCount': 3}
    events = api.get_insight_events(InsightId=insight_id)['InsightEvents']
    assert len(events) == 3
    assert put(api, first, second, healthy) == []
    assert api.get_insight(InsightId=insight_id)['Insight'] == closed
    assert api.get_insight_events(InsightId=insight_id)['InsightEvents'] == events
    process.kill(); process.wait(timeout=10); emulator(executable=os.environ.get('AWS_MOCK_XRAY_BINARY'))
    assert api.get_insight(InsightId=insight_id)['Insight'] == closed
    assert api.get_insight_events(InsightId=insight_id)['InsightEvents'] == events
    assert put(api, segment(fault=True, start_time=begin + 15, end_time=begin + 16)) == []
    rows = api.get_insight_summaries(**window(), GroupName='orders')['InsightSummaries']
    assert len(rows) == 2 and {r['State'] for r in rows} == {'ACTIVE', 'CLOSED'}


def test_insights_require_enabled_matching_group_and_completed_trace(xray):
    _, api, _ = xray
    api.create_group(GroupName='disabled')
    api.create_group(GroupName='selected', FilterExpression='service("orders")',
                     InsightsConfiguration={'InsightsEnabled': True})
    assert put(api, segment('excluded', fault=True)) == []
    pending = segment(fault=True, in_progress=True)
    del pending['end_time']
    assert put(api, pending) == []
    assert api.get_insight_summaries(**window(), GroupName='selected')['InsightSummaries'] == []
    pending.update(in_progress=False, end_time=pending['start_time'] + 1)
    assert put(api, pending) == []
    rows = api.get_insight_summaries(**window(), GroupName='selected')['InsightSummaries']
    assert len(rows) == 1 and rows[0]['GroupName'] == 'selected'
    api.update_group(GroupName='disabled', InsightsConfiguration={'InsightsEnabled': True})
    assert put(api, segment('new-service', fault=True)) == []
    rows = api.get_insight_summaries(**window(), GroupName='disabled')['InsightSummaries']
    assert len(rows) == 1 and rows[0]['RootCauseServiceId']['Name'] == 'new-service'
    api.update_group(GroupName='disabled', InsightsConfiguration={'InsightsEnabled': False})
    assert put(api, segment('another-service', fault=True)) == []
    assert api.get_insight_summaries(**window(), GroupName='disabled')['InsightSummaries'] == rows


def test_insight_filters_pagination_scope_and_invalid_requests(xray):
    _, api, _ = xray
    group = api.create_group(GroupName='all', InsightsConfiguration={'InsightsEnabled': True})['Group']
    api.create_group(GroupName='empty', InsightsConfiguration={'InsightsEnabled': True})
    # Only the first group matches these traces.
    api.update_group(GroupName='empty', FilterExpression='service("absent")')
    begin = int(time.time()) - 30
    for index in range(3):
        assert put(api, segment(f'service-{index}', fault=True, start_time=begin + index * 5,
                                end_time=begin + index * 5 + 1)) == []
    assert put(api, segment('service-0', start_time=begin + 20, end_time=begin + 21)) == []
    args = dict(StartTime=begin - 1, EndTime=begin + 30, GroupARN=group['GroupARN'])
    rows = api.get_insight_summaries(**args)['InsightSummaries']
    assert len(rows) == 3
    assert len(api.get_insight_summaries(**args, States=['ACTIVE'])['InsightSummaries']) == 2
    assert len(api.get_insight_summaries(**args, States=['CLOSED'])['InsightSummaries']) == 1
    assert api.get_insight_summaries(**window(), GroupName='empty')['InsightSummaries'] == []
    assert api.get_insight_summaries(GroupName='all', StartTime=begin - 20, EndTime=begin - 10)['InsightSummaries'] == []
    first = api.get_insight_summaries(**args, MaxResults=1)
    collected = list(first['InsightSummaries'])
    page = first
    while 'NextToken' in page:
        page = api.get_insight_summaries(**args, MaxResults=1, NextToken=page['NextToken'])
        assert len(page['InsightSummaries']) == 1
        collected.extend(page['InsightSummaries'])
    assert {r['InsightId'] for r in collected} == {r['InsightId'] for r in rows}
    closed = next(r['InsightId'] for r in rows if r['State'] == 'CLOSED')
    event_page = api.get_insight_events(InsightId=closed, MaxResults=1)
    assert len(event_page['InsightEvents']) == 1
    last = api.get_insight_events(InsightId=closed, MaxResults=1, NextToken=event_page['NextToken'])
    assert len(last['InsightEvents']) == 1 and 'NextToken' not in last
    assert last['InsightEvents'][0] != event_page['InsightEvents'][0]
    for other in [client(api.meta.endpoint_url, region='eu-west-1'), client(api.meta.endpoint_url, account='111111111111')]:
        assert other.get_insight_summaries(**window(), GroupName='Default')['InsightSummaries'] == []
        error('InvalidRequestException', other.get_insight, InsightId=closed)
        error('InvalidRequestException', other.get_insight_events, InsightId=closed)
        error('InvalidRequestException', other.get_insight_impact_graph, InsightId=closed, **window())
        error('InvalidRequestException', other.get_insight_summaries, **args, NextToken=first['NextToken'])
    error('InvalidRequestException', api.get_insight_summaries, **dict(args, EndTime=begin - 2))
    error('InvalidRequestException', api.get_insight_summaries, **args, NextToken='bad')
    error('InvalidRequestException', api.get_insight_summaries, **args, States=['ACTIVE'], NextToken=first['NextToken'])
    error('InvalidRequestException', api.get_insight_summaries, **args, GroupName='empty')
    error('InvalidRequestException', api.get_insight_events, InsightId=closed, NextToken='bad')
    another = next(r['InsightId'] for r in rows if r['State'] == 'ACTIVE')
    error('InvalidRequestException', api.get_insight_events, InsightId=another, NextToken=event_page['NextToken'])
    for insight_id in ['invalid', str(uuid.uuid4())]:
        error('InvalidRequestException', api.get_insight, InsightId=insight_id)
        error('InvalidRequestException', api.get_insight_events, InsightId=insight_id)
        error('InvalidRequestException', api.get_insight_impact_graph, InsightId=insight_id, **window())


def test_insight_impact_graph_edges_time_filter_and_restart(xray, emulator):
    process, api, _ = xray
    api.create_group(GroupName='all', InsightsConfiguration={'InsightsEnabled': True})
    begin = int(time.time()) - 30
    root = segment(fault=True, start_time=begin, end_time=begin + 2,
                   subsegments=[dict(id='a' * 16, name='payments', start_time=begin + .1,
                                     end_time=begin + 1, fault=True)])
    assert put(api, root, segment('unrelated', fault=True, start_time=begin + 5, end_time=begin + 6)) == []
    rows = api.get_insight_summaries(**window(), GroupName='all')['InsightSummaries']
    insight_id = next(r['InsightId'] for r in rows if r['RootCauseServiceId']['Name'] == 'orders')
    args = dict(InsightId=insight_id, StartTime=begin - 1, EndTime=begin + 10)
    graph = api.get_insight_impact_graph(**args)
    assert graph['InsightId'] == insight_id
    assert graph['StartTime'].timestamp() == args['StartTime']
    assert graph['EndTime'].timestamp() == args['EndTime']
    services = {s['Name']: s for s in graph['Services']}
    assert set(services) == {'orders', 'payments'}
    assert {'ReferenceId': services['payments']['ReferenceId']} in services['orders']['Edges']
    assert api.get_insight_impact_graph(**dict(args, StartTime=begin + 20, EndTime=begin + 30))['Services'] == []
    error('InvalidRequestException', api.get_insight_impact_graph, **dict(args, EndTime=begin - 2))
    error('InvalidRequestException', api.get_insight_impact_graph, **args, NextToken='bad')
    process.kill(); process.wait(timeout=10); emulator(executable=os.environ.get('AWS_MOCK_XRAY_BINARY'))
    assert api.get_insight_impact_graph(**args)['Services'] == graph['Services']


def test_insight_impact_graph_pagination_and_token_scope(xray):
    _, api, _ = xray
    api.create_group(GroupName='all', InsightsConfiguration={'InsightsEnabled': True})
    begin = int(time.time()) - 10
    root = segment(fault=True, start_time=begin, end_time=begin + 2,
                   subsegments=[dict(id=f'{index:016x}', name=f'child-{index:03d}',
                                     start_time=begin + .1, end_time=begin + 1)
                                for index in range(101)])
    assert put(api, root) == []
    insight_id = api.get_insight_summaries(**window(), GroupName='all')['InsightSummaries'][0]['InsightId']
    args = dict(InsightId=insight_id, StartTime=begin - 1, EndTime=begin + 5)
    first = api.get_insight_impact_graph(**args)
    assert len(first['Services']) == 100
    second = api.get_insight_impact_graph(**args, NextToken=first['NextToken'])
    assert len(second['Services']) == 2 and 'NextToken' not in second
    services = first['Services'] + second['Services']
    assert len({s['ReferenceId'] for s in services}) == 102
    assert {s['Name'] for s in services} == {'orders'} | {f'child-{index:03d}' for index in range(101)}
    references = {s['ReferenceId'] for s in services}
    assert all(e['ReferenceId'] in references for s in services for e in s.get('Edges', []))
    error('InvalidRequestException', api.get_insight_impact_graph, **dict(args, EndTime=begin + 6), NextToken=first['NextToken'])
    other = client(api.meta.endpoint_url, region='eu-west-1')
    error('InvalidRequestException', other.get_insight_impact_graph, **args, NextToken=first['NextToken'])


def test_default_group_batches_recovery_and_equal_timestamp_replay(xray):
    _, api, _ = xray
    api.update_group(GroupName='Default', InsightsConfiguration={'InsightsEnabled': True})
    begin = int(time.time()) - 20
    failed = segment(fault=True, start_time=begin, end_time=begin + 2)
    healthy = segment(start_time=begin + 1, end_time=begin + 2)
    assert put(api, healthy, failed) == []
    args = dict(GroupName='Default', StartTime=begin - 1, EndTime=begin + 10)
    rows = api.get_insight_summaries(**args)['InsightSummaries']
    assert len(rows) == 1 and rows[0]['State'] == 'CLOSED'
    assert put(api, failed) == []
    assert api.get_insight_summaries(**args)['InsightSummaries'] == rows
    error('InvalidRequestException', api.get_insight_summaries, **window())


def test_failure_recording_insight_rolls_back_trace_and_recovery(xray):
    import sqlite3
    import pytest
    from botocore.exceptions import ClientError

    _, api, database = xray
    api.update_group(GroupName='Default', InsightsConfiguration={'InsightsEnabled': True})
    begin = int(time.time()) - 10
    assert put(api, segment(fault=True, start_time=begin, end_time=begin + 1)) == []
    args = dict(GroupName='Default', **window())
    before = api.get_insight_summaries(**args)['InsightSummaries']
    assert len(before) == 1 and before[0]['State'] == 'ACTIVE'
    recovery = segment(start_time=begin + 2, end_time=begin + 3)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_event BEFORE INSERT ON xray_insight_events "
                   "BEGIN SELECT RAISE(FAIL,'injected write failure'); END")
    with pytest.raises(ClientError):
        put(api, recovery)
    assert api.batch_get_traces(TraceIds=[recovery['trace_id']])['Traces'] == []
    assert api.get_insight_summaries(**args)['InsightSummaries'] == before
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_event')
    assert put(api, recovery) == []
    after = api.get_insight(InsightId=before[0]['InsightId'])['Insight']
    assert after['State'] == 'CLOSED'
    assert after['ClientRequestImpactStatistics']['TotalCount'] == 2
