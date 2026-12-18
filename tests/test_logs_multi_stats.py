"""Multiple Insights aggregations through the native CloudWatch Logs SDK.

https://docs.aws.amazon.com/AmazonCloudWatch/latest/logs/CWL_QuerySyntax-Stats.html
"""
import time

from test_logs import client, setup
from test_logs_insights import execute, put, start, wait


def test_multi_stats_aggregates_grouped_numeric_outputs(emulator, name):
    _, endpoint, _ = emulator(); api = client(endpoint); setup(api, name)
    put(api, name, [{'group': 'a', 'n': 2}, {'group': 'a', 'n': 4},
                    {'group': 'b', 'n': 10}, {'group': 'c', 'n': 20},
                    {'group': 'c', 'n': 30}, {'group': 'c', 'n': 42}])
    assert execute(api, name,
        'stats sum(n) as total, count(*) as requests by group | '
        'stats sum(total) as total, min(total) as low, max(total) as high, '
        'avg(total) as average, sum(requests) as requests, count(*) as groups') == [
            {'total': '108', 'low': '6', 'high': '92', 'average': '36',
             'requests': '6', 'groups': '3'}]


def test_multi_stats_filters_and_preserves_group_keys(emulator, name):
    _, endpoint, _ = emulator(); api = client(endpoint); setup(api, name)
    put(api, name, [{'platform': 'web', 'session': 'a', 'n': 2},
                    {'platform': 'web', 'session': 'a', 'n': 4},
                    {'platform': 'web', 'session': 'b', 'n': 100},
                    {'platform': 'web', 'session': 'c', 'n': 8},
                    {'platform': 'web', 'session': 'c', 'n': 10},
                    {'platform': 'app', 'session': 'a', 'n': 1},
                    {'platform': 'app', 'session': 'a', 'n': 2}])
    query = ('stats sum(n) as total, count(*) as requests by session, platform | '
             'filter requests > 1 | stats sum(total) as total, sum(requests) as requests, '
             'count(*) as sessions by platform')
    assert execute(api, name, query + ' | sort platform') == [
        {'total': '3', 'requests': '2', 'sessions': '1', 'platform': 'app'},
        {'total': '24', 'requests': '4', 'sessions': '2', 'platform': 'web'}]
    assert execute(api, name, query + ' | filter total > 10 | sort total desc | limit 1') == [
        {'total': '24', 'requests': '4', 'sessions': '2', 'platform': 'web'}]


def test_multi_stats_ten_stages_and_eleven_stage_rejection(emulator, name):
    _, endpoint, _ = emulator(); api = client(endpoint); setup(api, name)
    put(api, name, [{'n': 2}, {'n': 5}])
    query = 'stats sum(n) as total' + ' | stats sum(total) as total' * 9
    assert execute(api, name, query) == [{'total': '7'}]
    response = wait(api, start(api, name, query + ' | stats sum(total) as total'), 'Failed')
    assert response['results'] == []
    assert response['statistics']['recordsMatched'] == 0


def test_multi_stats_all_groups_reach_next_stage_before_final_limit(emulator, name):
    _, endpoint, _ = emulator(); api = client(endpoint); setup(api, name)
    put(api, name, [{'group': str(i), 'n': i} for i in range(650)])
    assert execute(api, name,
        'stats sum(n) as total by group | '
        'stats count(*) as groups, sum(total) as total, max(total) as high | limit 1',
        limit=1) == [{'groups': '650', 'total': '210925', 'high': '649'}]


def test_multi_stats_rejects_fields_not_emitted_by_previous_stage(emulator, name):
    _, endpoint, _ = emulator(); api = client(endpoint); setup(api, name)
    put(api, name, [{'group': 'a', 'n': 2}])
    queries = [
        'stats sum(n) as total by group | stats sum(n) as total',
        'stats sum(n) as total by group | stats sum(missing) as total',
        'stats sum(n) as total | stats sum(total) by group',
        'stats sum(n) as total by group | filter n > 0 | stats sum(total)',
        'stats sum(n) as total by group | stats sum(total) as final | filter total > 0',
        'stats sum(n) as total by group | stats sum(total) as final | sort group',
        'stats sum(n) as total by group | stats sum(total) as final | stats sum(total)',
        'stats sum(n) as total by group | stats avg(total) by bin(5m)',
    ]
    for query in queries:
        response = wait(api, start(api, name, query), 'Failed')
        assert response['results'] == [], query
        assert response['statistics']['recordsMatched'] == 0, query


def test_multi_stats_rejects_sort_or_limit_before_last_stats(emulator, name):
    _, endpoint, _ = emulator(); api = client(endpoint); setup(api, name)
    put(api, name, [{'group': 'a', 'n': 2}])
    for query in [
        'sort n | stats sum(n) as total | stats sum(total)',
        'limit 1 | stats sum(n) as total | stats sum(total)',
        'stats sum(n) as total by group | sort total | stats sum(total)',
        'stats sum(n) as total by group | limit 1 | stats sum(total)',
    ]:
        response = wait(api, start(api, name, query), 'Failed')
        assert response['results'] == [], query
        assert response['statistics']['recordsMatched'] == 0, query


def test_multi_stats_bin_first_stage(emulator, name):
    _, endpoint, _ = emulator(); api = client(endpoint); setup(api, name)
    base = int(time.time() // 300) * 300000 - 900000
    put(api, name, [{'n': 2}, {'n': 4}], base + 1000)
    put(api, name, [{'n': 10}], base + 301000)
    assert execute(api, name,
        'stats sum(n) as total by bin(5m) | '
        'stats min(total) as low, max(total) as high, avg(total) as average, count(*) as bins') == [
            {'low': '6', 'high': '10', 'average': '8', 'bins': '2'}]


def test_multi_stats_rebucket_time_aliases_and_propagated_timestamp(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    base = int(time.time() // 600) * 600000 - 1800000
    for minute, n in [(1, 2), (6, 3), (11, 4)]:
        put(api, name, [{'n': n, 'worker': 'task'}], base + minute * 60000)
    for function, totals in [('dateceil', ['2', '7']), ('datefloor', ['5', '4'])]:
        query = ('stats sum(n) as subtotal by bin(5m) as @t, worker as job | '
                 f'stats sum(subtotal) as total by {function}(@t, 10m) as bucket, job | sort bucket')
        result = execute(api, name, query)
        assert [r['total'] for r in result] == totals
        assert [r['job'] for r in result] == ['task', 'task']
        assert len({r['bucket'] for r in result}) == 2
    query = ('stats sum(n) as subtotal by bin(5m) as @timestamp | '
             'stats sum(subtotal) as total by bin(10m) as interval | sort interval')
    assert [r['total'] for r in execute(api, name, query)] == ['5', '4']


def test_multi_stats_missing_values_and_empty_filtered_input(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    put(api, name, [{'job': 'a', 'elapsed': -1.5}, {'job': 'b'}, {'job': 'c', 'elapsed': 0}])
    stage = 'stats sum(elapsed) as duration by job'
    assert execute(api, name, stage + ' | stats count(duration) as measured, count(*) as jobs') == [
        {'measured': '2', 'jobs': '3'}]
    assert execute(api, name, stage + ' | filter duration <= -1.5 | stats count(*) as jobs') == [
        {'jobs': '1'}]
    assert execute(api, name, stage + ' | filter duration > 0 | stats count(*) as jobs') == [
        {'jobs': '0'}]
    assert execute(api, name, stage + ' | filter duration > 0 | stats count(*) as jobs by job') == []
