from concurrent.futures import ThreadPoolExecutor

import botocore.model
import pytest
from botocore.exceptions import ClientError

from test_cloudwatch_metrics import client


def get(api):
    result = api.get_otel_enrichment()
    del result['ResponseMetadata']
    return result


@pytest.mark.parametrize('protocol', ['json', 'smithy-rpc-v2-cbor'])
def test_enrichment_replaces_filter_pair_and_survives_restart(emulator, monkeypatch, protocol):
    monkeypatch.setattr(botocore.model, 'PRIORITY_ORDERED_SUPPORTED_PROTOCOLS',
                        [protocol, *botocore.model.PRIORITY_ORDERED_SUPPORTED_PROTOCOLS])
    _, endpoint, _ = emulator()
    api = client(endpoint)
    assert get(api) == {'Status': 'Stopped'}
    with pytest.raises(ClientError, match='ResourceNotFoundException'):
        api.update_otel_enrichment()
    includes = [{'Namespace': 'AWS/EC2'}, {'Namespace': 'AWS/RDS', 'MetricNames': ['CPUUtilization']}]
    excludes = [{'Namespace': 'AWS/EC2', 'MetricNames': ['NetworkIn']}]
    created = api.start_otel_enrichment(IncludeFilters=includes, ExcludeFilters=excludes)
    assert created['CreatedAt'] == created['UpdatedAt']
    assert created['CreatedAt'].tzinfo
    expected = dict(Status='Running', IncludeFilters=includes, ExcludeFilters=excludes,
                    CreatedAt=created['CreatedAt'], UpdatedAt=created['UpdatedAt'])
    assert get(api) == expected
    assert api.start_otel_enrichment(IncludeFilters=[{'Namespace': 'AWS/SQS'}])['IncludeFilters'] == includes
    for other in (client(endpoint, 'eu-west-1'), client(endpoint, account='111111111111')):
        assert get(other) == {'Status': 'Stopped'}
    emulator.stop()
    emulator()
    assert get(api) == expected
    replaced = api.update_otel_enrichment(ExcludeFilters=excludes)
    assert 'IncludeFilters' not in replaced and 'IncludeFilters' not in get(api)
    assert replaced['CreatedAt'] == created['CreatedAt'] and replaced['UpdatedAt'] >= created['UpdatedAt']
    assert 'ExcludeFilters' not in api.update_otel_enrichment()
    assert 'ExcludeFilters' not in get(api)
    api.stop_otel_enrichment()
    stopped = get(api)
    assert stopped['Status'] == 'Stopped' and 'CreatedAt' not in stopped
    assert stopped['UpdatedAt'] >= replaced['UpdatedAt']
    api.stop_otel_enrichment()
    assert get(api) == stopped


def test_enrichment_limits_atomicity_and_concurrent_starts(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    selectors = [{'Namespace': f'AWS/Service{i}'} for i in range(100)]
    with ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(lambda item: api.start_otel_enrichment(IncludeFilters=[item]), selectors[:6]))
    assert all(r['CreatedAt'] == results[0]['CreatedAt'] and r['IncludeFilters'] == results[0]['IncludeFilters']
               for r in results)
    api.update_otel_enrichment(IncludeFilters=selectors[:60], ExcludeFilters=selectors[60:])
    stored = get(api)
    for fields in [
        dict(IncludeFilters=selectors, ExcludeFilters=selectors[:1]),
        dict(IncludeFilters=[{'Namespace': 'AWS/EC2', 'MetricNames': [str(i) for i in range(101)]}]),
        dict(ExcludeFilters=[{'Namespace': ':invalid'}]),
    ]:
        with pytest.raises(ClientError, match='ValidationException'):
            api.update_otel_enrichment(**fields)
        assert get(api) == stored
