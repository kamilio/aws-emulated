import os
import time
import sqlite3

from test_xray import xray, client, error, segment, put, rule


def test_sampling_summaries_aggregate_clients_dedupe_scope_restart_and_expiry(xray, emulator):
    process, api, database = xray
    assert api.get_sampling_statistic_summaries()['SamplingStatisticSummaries'] == []
    api.create_sampling_rule(SamplingRule=rule())
    timestamp = int(time.time() / 10) * 10 - 10
    def report(name, client_id, at=timestamp, count=10):
        return dict(RuleName=name, ClientID=f'{client_id:024x}', Timestamp=at, RequestCount=count, SampledCount=3, BorrowCount=1)
    reports = [report('application', 1), report('application', 2), report('Default', 1), report('missing', 1)]
    result = api.get_sampling_targets(SamplingStatisticsDocuments=reports)
    assert result['UnprocessedStatistics'][0]['RuleName'] == 'missing'
    api.get_sampling_targets(SamplingStatisticsDocuments=[reports[0]])
    rows = api.get_sampling_statistic_summaries()['SamplingStatisticSummaries']
    assert [(r['RuleName'], r['RequestCount'], r['SampledCount'], r['BorrowCount']) for r in rows] == [('Default', 10, 3, 1), ('application', 20, 6, 2)]
    assert all(r['Timestamp'].timestamp() == timestamp for r in rows)
    for other in [client(api.meta.endpoint_url, region='eu-west-1'), client(api.meta.endpoint_url, account='111111111111')]:
        assert other.get_sampling_statistic_summaries()['SamplingStatisticSummaries'] == []
    process.kill(); process.wait(timeout=10); emulator(executable=os.environ.get('AWS_MOCK_XRAY_BINARY'))
    assert api.get_sampling_statistic_summaries()['SamplingStatisticSummaries'] == rows
    error('InvalidRequestException', api.get_sampling_targets, SamplingStatisticsDocuments=[report('Default', 2, count=2)])
    api.delete_sampling_rule(RuleName='application')
    assert [r['RuleName'] for r in api.get_sampling_statistic_summaries()['SamplingStatisticSummaries']] == ['Default']
    with sqlite3.connect(database) as db:
        db.execute('UPDATE xray_sampling_statistics SET timestamp=?', (time.time() - 301,))
    assert api.get_sampling_statistic_summaries()['SamplingStatisticSummaries'] == []
    api.get_sampling_targets(SamplingStatisticsDocuments=[report('Default', 1, time.time() - 301)])
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM xray_sampling_statistics').fetchone()[0] == 0
    api.get_sampling_targets(SamplingStatisticsDocuments=[report('Default', 1, time.time() - 299)])
    assert api.get_sampling_statistic_summaries()['SamplingStatisticSummaries'][0]['RequestCount'] == 10


def test_sampling_summary_pagination_and_transaction_atomicity(xray):
    _, api, database = xray
    for n in range(4): api.create_sampling_rule(SamplingRule=rule(f'rule{n}'))
    timestamp = int(time.time() / 10) * 10 - 290
    for n in range(4):
        reports = [dict(RuleName=f'rule{n}', ClientID=f'{i:024x}', Timestamp=timestamp + i * 10, RequestCount=5, SampledCount=1) for i in range(25)]
        api.get_sampling_targets(SamplingStatisticsDocuments=reports)
    api.get_sampling_targets(SamplingStatisticsDocuments=[dict(RuleName='Default', ClientID='f' * 24, Timestamp=timestamp, RequestCount=1, SampledCount=1)])
    first = api.get_sampling_statistic_summaries(); assert len(first['SamplingStatisticSummaries']) == 100
    second = api.get_sampling_statistic_summaries(NextToken=first['NextToken'])
    assert len(second['SamplingStatisticSummaries']) == 1 and 'NextToken' not in second
    other = client(api.meta.endpoint_url, region='eu-west-1')
    error('InvalidRequestException', other.get_sampling_statistic_summaries, NextToken=first['NextToken'])
    error('InvalidRequestException', api.get_sampling_statistic_summaries, NextToken='garbage')
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER refuse_statistics BEFORE INSERT ON xray_sampling_statistics BEGIN SELECT RAISE(FAIL,'injected'); END")
    error('InternalError', api.get_sampling_targets, SamplingStatisticsDocuments=[dict(RuleName='Default', ClientID='e' * 24, Timestamp=time.time(), RequestCount=2, SampledCount=1)])
    with sqlite3.connect(database) as db:
        assert db.execute('SELECT count(*) FROM xray_sampling_statistics').fetchone()[0] == 101


def test_time_series_counts_histograms_selectors_groups_and_versions(xray):
    _, api, _ = xray
    begin = int(time.time() / 60) * 60 - 180
    api.create_group(GroupName='selected', FilterExpression='service("orders")')
    first = segment('orders', start_time=begin + 1, end_time=begin + 3,
                    subsegments=[dict(id='a' * 16, name='payments', start_time=begin + 1.1, end_time=begin + 1.6, fault=True)])
    second = segment('orders', start_time=begin + 12, end_time=begin + 52, error=True)
    api.update_group(GroupName='selected', FilterExpression='service("orders")')
    assert put(api, first, second) == []
    api.update_group(GroupName='selected', FilterExpression='error')
    third = segment('orders', start_time=begin + 61, end_time=begin + 62, throttle=True)
    assert put(api, third) == []
    args = dict(StartTime=begin, EndTime=begin + 120, Period=60)
    rows = api.get_time_series_service_statistics(**args)['TimeSeriesServiceStatistics']
    assert [r['Timestamp'].timestamp() for r in rows] == [begin, begin + 60]
    one = rows[0]['EdgeSummaryStatistics']
    assert one['TotalCount'] == 2 and one['OkCount'] == 1 and one['ErrorStatistics']['OtherCount'] == 1 and one['TotalResponseTime'] == 42
    assert sum(h['Count'] for h in rows[0]['ResponseTimeHistogram']) == 2
    assert rows[0]['ResponseTimeHistogram'][-1] == {'Value': 40, 'Count': 1}
    assert rows[1]['EdgeSummaryStatistics']['ErrorStatistics']['ThrottleCount'] == 1
    selected = api.get_time_series_service_statistics(**args, EntitySelectorExpression='service(id(name:"payments"))')['TimeSeriesServiceStatistics']
    assert len(selected) == 1 and selected[0]['ServiceSummaryStatistics']['FaultStatistics']['TotalCount'] == 1
    edge = api.get_time_series_service_statistics(**args, EntitySelectorExpression='edge("orders", "payments")')['TimeSeriesServiceStatistics']
    assert edge[0]['EdgeSummaryStatistics']['TotalCount'] == 1
    reference = next(v['ReferenceId'] for v in api.get_service_graph(StartTime=begin, EndTime=begin+120)['Services'] if v['Name'] == 'payments')
    assert api.get_time_series_service_statistics(**args, EntitySelectorExpression=f'id({reference})')['TimeSeriesServiceStatistics'] == selected
    grouped = api.get_time_series_service_statistics(**args, GroupName='selected')
    assert grouped['ContainsOldGroupVersions'] is True and len(grouped['TimeSeriesServiceStatistics']) == 1
    empty = api.get_time_series_service_statistics(**args, GroupName='selected', EntitySelectorExpression='service("missing")')
    assert empty['TimeSeriesServiceStatistics'] == [] and empty['ContainsOldGroupVersions'] is False
    for params in [dict(Period=0), dict(EntitySelectorExpression='garbage'), dict(GroupName='missing'), dict(NextToken='bad')]:
        error('InvalidRequestException', api.get_time_series_service_statistics, **dict(args, **params))
    error('NotImplemented', api.get_time_series_service_statistics, **args, ForecastStatistics=True, EntitySelectorExpression=f'id({reference})')


def test_time_series_pagination_and_scope(xray):
    _, api, _ = xray
    begin = int(time.time()) - 200
    docs = [segment(start_time=begin+i, end_time=begin+i+.1) for i in range(105)]
    assert put(api, *docs[:100]) == [] and put(api, *docs[100:]) == []
    args = dict(StartTime=begin, EndTime=begin+110, Period=1)
    first = api.get_time_series_service_statistics(**args)
    assert len(first['TimeSeriesServiceStatistics']) == 100
    second = api.get_time_series_service_statistics(**args, NextToken=first['NextToken'])
    assert len(second['TimeSeriesServiceStatistics']) == 5 and 'NextToken' not in second
    error('InvalidRequestException', api.get_time_series_service_statistics, **dict(args, Period=2), NextToken=first['NextToken'])
    other = client(api.meta.endpoint_url, region='eu-west-1')
    assert other.get_time_series_service_statistics(**args)['TimeSeriesServiceStatistics'] == []
