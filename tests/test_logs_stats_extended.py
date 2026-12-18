"""Extended Insights aggregates through the native CloudWatch Logs SDK."""
import json
import math
import time

import pytest
from test_logs import client, setup
from test_logs_insights import execute, put, start, wait


def test_stats_percentiles_population_moments_and_nested_fields(emulator, name):
    _, endpoint, _ = emulator(); api = client(endpoint); setup(api, name)
    put(api, name, [{'data': {'n': n}} for n in [9, 1, 7, 3]] +
        [{'data': {'n': '5'}}, {}, {'data': {'n': 'bad'}},
         {'data': {'n': None}}, {'data': {'n': True}}])
    result = execute(api, name,
        'stats pct(data.n, 0) as low, pct(data.n, 20) as p20, '
        'pct(data.n, 20.1) as p21, pct(data.n, 50) as median, '
        'pct(data.n, 100) as high, stddev(data.n) as deviation, '
        'variance(data.n) as variance, count(*) as total')[0]
    assert {key: result[key] for key in ['low', 'p20', 'p21', 'median', 'high', 'total']} == {
        'low': '1', 'p20': '1', 'p21': '3', 'median': '5', 'high': '9', 'total': '9'}
    assert float(result['deviation']) == pytest.approx(math.sqrt(8))
    assert float(result['variance']) == pytest.approx(8)
    unaliased = execute(api, name, 'stats pct(data.n, 50), stddev(data.n), variance(data.n)')[0]
    assert unaliased['pct(data.n, 50)'] == '5'
    assert float(unaliased['stddev(data.n)']) == pytest.approx(math.sqrt(8))
    assert float(unaliased['variance(data.n)']) == pytest.approx(8)


def test_stats_numeric_groups_empty_and_singleton(emulator, name):
    _, endpoint, _ = emulator(); api = client(endpoint); setup(api, name)
    put(api, name, [{'group': 'pair', 'n': 2}, {'group': 'pair', 'n': 6},
                    {'group': 'single', 'n': 10}, {'group': 'empty', 'n': 'no'},
                    {'group': 'empty'}])
    result = execute(api, name,
        'stats pct(n, 50) as p, stddev(n) as s, variance(n) as v by group | sort group')
    assert result == [{'p': '', 's': '', 'v': '', 'group': 'empty'},
                      {'p': '2', 's': '2', 'v': '4', 'group': 'pair'},
                      {'p': '10', 's': '0', 'v': '0', 'group': 'single'}]
    assert execute(api, name, 'filter group="absent" | stats pct(n, 50) as p, stddev(n) as s, variance(n) as v') == [
        {'p': '', 's': '', 'v': ''}]
    assert execute(api, name, 'filter group="absent" | stats stddev(n) by group') == []
    assert [row['group'] for row in execute(api, name,
        'stats pct(n, 100) as p by group | sort p desc | limit 2')] == ['single', 'pair']


def test_stats_earliest_and_string_extrema_use_timestamps_and_natural_order(emulator, name):
    _, endpoint, _ = emulator(); api = client(endpoint); setup(api, name)
    base = int(time.time() * 1000) - 10000
    put(api, name, [{'group': 'a', 'data': {'value': '2'}}], base + 100)
    put(api, name, [{'group': 'a', 'data': {'value': '10'}}], base)
    put(api, name, [{'group': 'a'}, {'group': 'b', 'data': {'value': 'z'}},
                    {'group': 'b', 'data': {'value': 'A'}}], base + 200)
    assert execute(api, name,
        'stats earliest(data.value) as first, sortsFirst(data.value) as low, '
        'sortsLast(data.value) as high by group | sort group') == [
            {'first': '10', 'low': '2', 'high': '10', 'group': 'a'},
            {'first': 'z', 'low': 'A', 'high': 'z', 'group': 'b'}]
    assert execute(api, name, 'stats earliest(data.value), sortsFirst(data.value), sortsLast(data.value)') == [
        {'earliest(data.value)': '10', 'sortsFirst(data.value)': 'A', 'sortsLast(data.value)': '10'}]
    for function in ['earliest', 'sortsFirst', 'sortsLast']:
        assert execute(api, name, f'stats {function}(missing) as value') == [{'value': ''}]
    # Aggregate string outputs retain natural ordering when a later sort uses their aliases.
    put(api, name, [{'group': 'c', 'data': {'value': '3'}}], base + 300)
    assert [row['group'] for row in execute(api, name,
        'stats sortsLast(data.value) as value by group | sort value')] == ['b', 'c', 'a']


def test_stats_extended_aggregates_scan_multiple_batches(emulator, name):
    _, endpoint, _ = emulator(); api = client(endpoint); setup(api, name)
    base = int(time.time() * 1000) - 20000
    put(api, name, [{'n': i, 'text': f'{i:04d}'} for i in range(600)], base)
    put(api, name, [{'n': -1, 'text': 'oldest'}], base - 1)
    result = execute(api, name,
        'stats count(*) as total, pct(n, 50) as median, stddev(n) as deviation, '
        'variance(n) as variance, earliest(text) as first, sortsFirst(text) as low, '
        'sortsLast(text) as high | limit 1')[0]
    assert result['total'] == '601'
    assert result['median'] == '299'
    assert result['first'] == 'oldest'
    assert result['low'] == 'oldest' and result['high'] == '0599'
    assert float(result['variance']) == pytest.approx((601 ** 2 - 1) / 12)
    assert float(result['deviation']) == pytest.approx(math.sqrt((601 ** 2 - 1) / 12))


def test_stats_distinct_value_arrays_and_topk(emulator, name):
    _, endpoint, _ = emulator(); api = client(endpoint); setup(api, name)
    put(api, name, [{'group': 'a', 'data': {'value': value}} for value in ['red'] * 300 + ['blue'] * 200 + ['green']] +
        [{'group': 'a'}, {'group': 'b', 'data': {'value': 'quoted"value'}},
         {'group': 'b', 'data': {'value': 'line\nbreak'}}])
    result = execute(api, name,
        'stats values(data.value) as values, collect_values(data.value) as collected by group | sort group')
    assert len(result) == 2
    for row, expected in zip(result, [{'red', 'blue', 'green'}, {'quoted"value', 'line\nbreak'}]):
        assert set(json.loads(row['values'])) == expected
        assert len(json.loads(row['values'])) == len(expected)
        assert set(json.loads(row['collected'])) == expected
        assert len(json.loads(row['collected'])) == len(expected)
    top = execute(api, name, 'stats topk(2, data.value) as popular')
    assert json.loads(top[0]['popular']) == ['red', 'blue']
    assert json.loads(execute(api, name, 'stats topk(1, data.value)')[0]['topk(1, data.value)']) == ['red']


def test_stats_extended_malformed_queries_fail_without_partial_results(emulator, name):
    _, endpoint, _ = emulator(); api = client(endpoint); setup(api, name)
    put(api, name, [{'n': 1}])
    expressions = ['pct(n)', 'pct(n,)', 'pct(n, -1)', 'pct(n, 101)',
                   'pct(n, NaN)', 'pct(n, Infinity)', 'pct(n, "50")', 'pct(n, n)',
                   'pct(n, 50, 60)', 'pct(*, 50)', 'pct(n, 50', 'pct(n, 50))',
                   'stddev()', 'stddev(*)', 'stddev(n, 2)', 'variance(n, 2)',
                   'earliest()', 'earliest(*)', 'sortsFirst()', 'sortsLast(n, n)',
                   'values()', 'collect_values(*)', 'topk(0, n)', 'topk(10001, n)',
                   'topk(1.5, n)', 'topk(2)', 'topk(2, n) by n',
                   'topk(2, n), count(*)', 'pct(n, 50) as same, stddev(n) as same']
    for expression in expressions:
        response = wait(api, start(api, name, 'stats ' + expression), 'Failed')
        assert response['results'] == [], expression
        assert response['statistics']['recordsMatched'] == 0, expression
    assert execute(api, name, 'stats pct(n, 100) as value') == [{'value': '1'}]


def test_documented_natural_sort_and_aggregate_order(emulator, name):
    # https://docs.aws.amazon.com/AmazonCloudWatch/latest/logs/CWL_QuerySyntax-Sort.html
    _, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    expected = ['!:', '#', '*%04', '0#', '5A', '111A', '2345_', '@', '@_', 'A',
                'A9876fghj', 'a12345hfh', 'job2', 'job10', 'job010', '0', '01', '1', '2', '3', '10']
    put(api, name, [{'v': v} for v in reversed(expected)])
    for direction, ordered in [('asc', expected), ('desc', expected[::-1])]:
        for query in ['fields v', 'stats count(*) by v']:
            assert [r['v'] for r in execute(api, name, f'{query} | sort v {direction}')] == ordered
    assert execute(api, name, 'stats sortsFirst(v) as first, sortsLast(v) as last') == [
        {'first': '!:', 'last': '10'}]
