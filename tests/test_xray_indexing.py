import os
import sqlite3

import pytest
from botocore.exceptions import ClientError

from test_xray import client, error, put, segment, summaries, window, xray


def update(api, percentage, name='Default'):
    return api.update_indexing_rule(
        Name=name, Rule={'Probabilistic': {'DesiredSamplingPercentage': percentage}}
    )['IndexingRule']


def test_indexing_rule_lifecycle_scope_and_restart(xray, emulator):
    process, api, _ = xray
    initial = api.get_indexing_rules()
    assert 'NextToken' not in initial
    rule, = initial['IndexingRules']
    assert rule['Name'] == 'Default'
    assert rule['Rule']['Probabilistic'] == {
        'DesiredSamplingPercentage': 1.0, 'ActualSamplingPercentage': 1.0
    }
    changed = update(api, 37.5)
    assert changed['ModifiedAt'] >= rule['ModifiedAt']
    assert changed['Rule']['Probabilistic'] == {
        'DesiredSamplingPercentage': 37.5, 'ActualSamplingPercentage': 37.5
    }
    assert api.get_indexing_rules()['IndexingRules'] == [changed]
    for other in [client(api.meta.endpoint_url, region='eu-west-1'),
                  client(api.meta.endpoint_url, account='111111111111')]:
        assert other.get_indexing_rules()['IndexingRules'][0]['Rule']['Probabilistic']['DesiredSamplingPercentage'] == 1.0
    for percentage in [-0.1, 100.1]:
        error('InvalidRequestException', update, api=api, percentage=percentage)
    error('ResourceNotFoundException', update, api=api, percentage=5, name='missing')
    error('InvalidRequestException', api.get_indexing_rules, NextToken='invalid')
    assert api.get_indexing_rules()['IndexingRules'] == [changed]
    process.kill()
    process.wait(timeout=10)
    emulator(executable=os.environ.get('AWS_MOCK_XRAY_BINARY'))
    assert api.get_indexing_rules()['IndexingRules'] == [changed]


def test_indexing_rules_do_not_sample_direct_xray_ingestion(xray):
    _, api, _ = xray
    before = segment('before')
    assert put(api, before) == []
    update(api, 0)
    after = segment('after')
    assert put(api, after) == []
    ids = {before['trace_id'], after['trace_id']}
    assert {t['Id'] for t in summaries(api, **window())} == ids
    assert {t['Id'] for t in api.batch_get_traces(TraceIds=list(ids))['Traces']} == ids
    assert {s['Name'] for s in api.get_service_graph(**window())['Services']} == {'before', 'after'}
    assert update(api, 100)['Rule']['Probabilistic']['ActualSamplingPercentage'] == 100


def test_indexing_rule_update_failure_preserves_configuration(xray):
    _, api, database = xray
    saved = update(api, 25)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_indexing BEFORE UPDATE ON xray_indexing_rules BEGIN SELECT RAISE(FAIL,'injected failure'); END")
    with pytest.raises(ClientError):
        update(api, 50)
    assert api.get_indexing_rules()['IndexingRules'] == [saved]
