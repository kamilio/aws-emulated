"""Insights field expressions, projection, and expressions across aggregations."""

from test_logs import client, setup
from test_logs_insights import execute, put, start, wait


def test_fields_arithmetic_aliases_and_string_length(emulator, name):
    _, endpoint, _ = emulator(); api = client(endpoint); setup(api, name)
    events = put(api, name, [{'n': 7, 'other': 2}])
    result = execute(api, name,
        'fields n as original, n + other as added, n - other as subtracted, '
        'n * other as multiplied, n / other as divided, n % other as remainder, '
        'strlen(@message) as size')
    assert [{k: v for k, v in row.items() if k != '@ptr'} for row in result] == [{
        'original': '7', 'added': '9', 'subtracted': '5', 'multiplied': '14',
        'divided': '3.5', 'remainder': '1', 'size': str(len(events[0]['message']))}]


def test_fields_precedence_parentheses_and_numeric_functions(emulator, name):
    _, endpoint, _ = emulator(); api = client(endpoint); setup(api, name)
    put(api, name, [{'n': -2.5}])
    result = execute(api, name,
        'fields 2 + 3 * 4 as precedence, (2 + 3) * 4 as parentheses, '
        '20 / 2 / 5 as division, 10 - 3 - 2 as subtraction, '
        'abs(n) as magnitude, ceil(n) as ceiling, floor(n) as floor_value, '
        'abs(floor(n)) + 1 as nested')
    assert [{k: v for k, v in row.items() if k != '@ptr'} for row in result] == [{
        'precedence': '14', 'parentheses': '20', 'division': '2', 'subtraction': '5',
        'magnitude': '2.5', 'ceiling': '-2', 'floor_value': '-3', 'nested': '4'}]


def test_fields_invalid_numeric_values_and_zero_divisors_are_blank(emulator, name):
    _, endpoint, _ = emulator(); api = client(endpoint); setup(api, name)
    put(api, name, [{'n': 'text'}, {}])
    result = execute(api, name,
        'fields n + 1 as added, n * 2 as multiplied, abs(n) as magnitude, '
        '7 / 0 as divided, 7 % 0 as remainder')
    assert [{k: v for k, v in row.items() if k != '@ptr'} for row in result] == [
        {'added': '', 'multiplied': '', 'magnitude': '', 'divided': '', 'remainder': ''}
    ] * 2


def test_display_overrides_fields_and_last_display_wins(emulator, name):
    _, endpoint, _ = emulator(); api = client(endpoint); setup(api, name)
    put(api, name, [{'job': 'a', 'n': 3}])
    result = execute(api, name,
        'fields job, n * 2 as doubled | display job | fields doubled + 1 as final '
        '| display final, doubled')
    assert [{k: v for k, v in row.items() if k != '@ptr'} for row in result] == [
        {'final': '7', 'doubled': '6'}]


def test_computed_fields_feed_stats_and_aggregate_arithmetic(emulator, name):
    _, endpoint, _ = emulator(); api = client(endpoint); setup(api, name)
    put(api, name, [{'job': 'a', 'failed': 1, 'bytes': 1024},
                    {'job': 'a', 'failed': 0, 'bytes': 2048},
                    {'job': 'b', 'failed': 1, 'bytes': 4096}])
    assert execute(api, name,
        'fields bytes / 1024 as kib | stats sum(kib) as size, '
        'sum(failed) * 100 / count(*) as rate by job | sort job') == [
            {'size': '3', 'rate': '50', 'job': 'a'},
            {'size': '4', 'rate': '100', 'job': 'b'}]


def test_fields_between_stats_and_display_after_stats(emulator, name):
    _, endpoint, _ = emulator(); api = client(endpoint); setup(api, name)
    put(api, name, [{'job': 'a', 'n': 2}, {'job': 'a', 'n': 4}, {'job': 'b', 'n': 10}])
    assert execute(api, name,
        'stats sum(n) as total by job | fields total / 2 as half '
        '| stats sum(half) as total, count(*) as jobs '
        '| fields total * 10 as scaled | display jobs | display scaled') == [{'scaled': '80'}]


def test_expressions_reject_invalid_references_and_malformed_syntax(emulator, name):
    _, endpoint, _ = emulator(); api = client(endpoint); setup(api, name)
    put(api, name, [{'job': 'a', 'n': 2}])
    queries = [
        'fields n + as value',
        'fields (n + 1 as value',
        'fields n + 1) as value',
        'fields abs() as value',
        'fields abs(n, 1) as value',
        'fields strlen(n, n) as value',
        'fields unknown(n) as value',
        'fields n ** 2 as value',
        'stats sum(n) * as total',
        'stats sum(n) / (count(*) as total',
        'stats sum(n) as total | fields n + 1 as value',
        'stats sum(n) as total | display n',
        'stats sum(n) as total | fields missing + 1 as value | stats sum(value)',
        'stats sum(n) as total | stats sum(n) * 100 / count(*) as value',
    ]
    for query in queries:
        response = wait(api, start(api, name, query), 'Failed')
        assert response['results'] == [], query
        assert response['statistics']['recordsMatched'] == 0, query


def test_internal_aggregate_slots_are_independent_of_aliases(emulator, name):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    put(api, name, [{'job': 'retry', '_agg1': 2}, {'job': 'run', '_agg1': 4}, {'job': 'idle', '_agg1': 8}])
    query = ('filter job like /retry|run/ | fields _agg1 / 2 as elapsed '
             '| stats count(*) as _agg1, sum(elapsed) * 10 / count(*) as average, '
             'ceil(pct(elapsed, 100) / 3) as rounded')
    assert execute(api, name, query) == [{'_agg1': '2', 'average': '15', 'rounded': '1'}]


def test_documented_log_volume_across_time_bins(emulator, name):
    # https://docs.aws.amazon.com/AmazonCloudWatch/latest/logs/CWL_QuerySyntax-Stats.html
    import time

    _, endpoint, _ = emulator()
    api = client(endpoint)
    setup(api, name)
    base = int(time.time() // 300) * 300000 - 900000
    put(api, name, ['a' * 131072, 'b' * 131072], base)
    put(api, name, ['c' * 524288], base + 300000)
    query = ('FIELDS strlen(@message) AS message_length '
             '| STATS sum(message_length)/1024/1024 as logs_mb BY bin(5m) '
             '| STATS max(logs_mb) AS peak_ingest_mb, min(logs_mb) AS min_ingest_mb, '
             'avg(logs_mb) AS avg_ingest_mb')
    assert execute(api, name, query) == [
        {'peak_ingest_mb': '0.5', 'min_ingest_mb': '0.25', 'avg_ingest_mb': '0.375'}]
