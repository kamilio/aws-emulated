import datetime
import xml.etree.ElementTree as ET

import botocore.model
import pytest
import requests
from botocore.exceptions import ClientError
from test_cloudwatch_metrics import client

FIREHOSE = 'arn:aws:firehose:us-east-1:000000000000:deliverystream/metrics'
ROLE = 'arn:aws:iam::000000000000:role/metrics'


def put(api, name='application', **fields):
    return api.put_metric_stream(Name=name, FirehoseArn=FIREHOSE, RoleArn=ROLE,
                                OutputFormat='json', **fields)['Arn']


def code(expected, call, **fields):
    with pytest.raises(ClientError) as error:
        call(**fields)
    assert error.value.response['Error']['Code'] == expected


@pytest.mark.parametrize('protocol', ['json', 'smithy-rpc-v2-cbor'])
def test_stream_lifecycle_updates_tags_and_restart(emulator, monkeypatch, protocol):
    monkeypatch.setattr(botocore.model, 'PRIORITY_ORDERED_SUPPORTED_PROTOCOLS',
                        [protocol, *botocore.model.PRIORITY_ORDERED_SUPPORTED_PROTOCOLS])
    process, endpoint, _ = emulator()
    api = client(endpoint)
    filters = [{'Namespace': 'Application', 'MetricNames': ['Requests', 'Errors']}]
    stats = [{'IncludeMetrics': [{'Namespace': 'Application', 'MetricName': 'Requests'}],
              'AdditionalStatistics': ['p99', 'p95']}]
    arn = put(api, IncludeFilters=filters, StatisticsConfigurations=stats,
              IncludeLinkedAccountsMetrics=True, Tags=[{'Key': 'team', 'Value': 'platform'}])
    assert arn == 'arn:aws:cloudwatch:us-east-1:000000000000:metric-stream/application'
    initial = api.get_metric_stream(Name='application')
    assert isinstance(initial['CreationDate'], datetime.datetime)
    assert isinstance(initial['LastUpdateDate'], datetime.datetime)
    assert initial['State'] == 'running'
    assert initial['IncludeFilters'] == filters
    assert initial['StatisticsConfigurations'] == stats
    assert initial['IncludeLinkedAccountsMetrics'] is True
    api.stop_metric_streams(Names=['application'])
    api.put_metric_stream(Name='application', FirehoseArn=FIREHOSE, RoleArn=ROLE,
                          OutputFormat='opentelemetry1.0', ExcludeFilters=[{'Namespace': 'AWS/S3'}],
                          Tags=[{'Key': 'team', 'Value': 'ignored'}])
    changed = api.get_metric_stream(Name='application')
    assert changed['State'] == 'stopped'
    assert changed['CreationDate'] == initial['CreationDate']
    assert changed['LastUpdateDate'] >= initial['LastUpdateDate']
    assert changed['OutputFormat'] == 'opentelemetry1.0'
    assert not changed.get('IncludeFilters')
    assert not changed.get('StatisticsConfigurations')
    assert changed['IncludeLinkedAccountsMetrics'] is False
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags'] == [{'Key': 'team', 'Value': 'platform'}]
    api.tag_resource(ResourceARN=arn, Tags=[{'Key': 'owner', 'Value': 'operations'}])
    api.untag_resource(ResourceARN=arn, TagKeys=['team', 'absent'])
    process.kill(); process.wait(timeout=10); emulator()
    assert api.get_metric_stream(Name='application')['State'] == 'stopped'
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags'] == [{'Key': 'owner', 'Value': 'operations'}]
    api.start_metric_streams(Names=['application'])
    assert api.get_metric_stream(Name='application')['State'] == 'running'
    api.delete_metric_stream(Name='application')
    api.delete_metric_stream(Name='application')
    code('ResourceNotFoundException', api.get_metric_stream, Name='application')
    assert api.list_metric_streams()['Entries'] == []


def test_stream_pages_resume_after_deletions_and_reject_foreign_tokens(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    for name in ['a', 'b', 'c', 'd']:
        put(api, name)
    first = api.list_metric_streams(MaxResults=2)
    assert [item['Name'] for item in first['Entries']] == ['a', 'b']
    assert set(first['Entries'][0]) == {'Arn', 'Name', 'FirehoseArn', 'State', 'OutputFormat', 'CreationDate', 'LastUpdateDate'}
    token = first['NextToken']
    api.delete_metric_stream(Name='a')
    api.delete_metric_stream(Name='b')
    put(api, 'aa')
    last = api.list_metric_streams(NextToken=token, MaxResults=2)
    assert [item['Name'] for item in last['Entries']] == ['c', 'd']
    assert 'NextToken' not in last
    for other in [client(endpoint, region='eu-west-1'), client(endpoint, account='123456789012')]:
        assert other.list_metric_streams()['Entries'] == []
        code('InvalidNextToken', other.list_metric_streams, NextToken=token)
        code('ResourceNotFoundException', other.get_metric_stream, Name='c')
        code('ResourceNotFoundException', other.list_tags_for_resource,
             ResourceARN='arn:aws:cloudwatch:us-east-1:000000000000:metric-stream/c')
    code('InvalidNextToken', api.list_metric_streams, NextToken='garbage!')


def test_stream_failures_preserve_definition_and_batch_state(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    arn = put(api, Tags=[{'Key': 'original', 'Value': 'kept'}])
    before = api.get_metric_stream(Name='application')
    before.pop('ResponseMetadata')
    for fields, error in [
        ({'IncludeFilters': [{'Namespace': 'a'}], 'ExcludeFilters': [{'Namespace': 'b'}]}, 'InvalidParameterCombination'),
        ({'IncludeFilters': [{'Namespace': ' '}]}, 'MissingParameter'),
        ({'StatisticsConfigurations': [{'IncludeMetrics': [], 'AdditionalStatistics': ['p99']}]}, 'InvalidParameterValue'),
        ({'StatisticsConfigurations': [{'IncludeMetrics': [{'Namespace': 'a', 'MetricName': ' '}], 'AdditionalStatistics': ['p99']}]}, 'MissingParameter'),
    ]:
        code(error, put, api=api, **fields)
        after = api.get_metric_stream(Name='application'); after.pop('ResponseMetadata')
        assert after == before
    code('InvalidParameterValue', api.stop_metric_streams, Names=['application', 'missing'])
    assert api.get_metric_stream(Name='application')['State'] == 'running'
    code('MissingParameter', api.stop_metric_streams, Names=[])
    code('InvalidParameterValue', api.tag_resource, ResourceARN=arn,
         Tags=[{'Key': 'aws:reserved', 'Value': 'no'}])
    assert api.list_tags_for_resource(ResourceARN=arn)['Tags'] == [{'Key': 'original', 'Value': 'kept'}]


def test_stream_query_round_trip_timestamps_filters_and_boolean(emulator):
    _, endpoint, _ = emulator()
    def query(action, **fields):
        response = requests.post(endpoint, data={'Action': action, 'Version': '2010-08-01', **fields}, timeout=5)
        assert response.status_code == 200, response.text
        return ET.fromstring(response.content)
    query('PutMetricStream', Name='query', FirehoseArn=FIREHOSE, RoleArn=ROLE, OutputFormat='json',
          IncludeLinkedAccountsMetrics='true', **{
              'IncludeFilters.member.1.Namespace': 'Application',
              'IncludeFilters.member.1.MetricNames.member.1': 'Requests',
              'StatisticsConfigurations.member.1.IncludeMetrics.member.1.Namespace': 'Application',
              'StatisticsConfigurations.member.1.IncludeMetrics.member.1.MetricName': 'Requests',
              'StatisticsConfigurations.member.1.AdditionalStatistics.member.1': 'p99',
          })
    api = client(endpoint)
    stream = api.get_metric_stream(Name='query')
    assert stream['IncludeLinkedAccountsMetrics'] is True
    assert stream['IncludeFilters'] == [{'Namespace': 'Application', 'MetricNames': ['Requests']}]
    root = query('GetMetricStream', Name='query')
    for field in ['CreationDate', 'LastUpdateDate']:
        value = next(node.text for node in root.iter() if node.tag.endswith('}' + field))
        assert value.endswith('Z')
        datetime.datetime.fromisoformat(value)
    put(api, 'second')
    first = query('ListMetricStreams', MaxResults='1')
    token = next(node.text for node in first.iter() if node.tag.endswith('}NextToken'))
    second = query('ListMetricStreams', MaxResults='1', NextToken=token)
    assert [node.text for node in second.iter() if node.tag.endswith('}Name')] == ['second']
    query('StopMetricStreams', **{'Names.member.1': 'query'})
    assert api.get_metric_stream(Name='query')['State'] == 'stopped'


def test_stream_filter_limit_counts_metric_and_namespace_names(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    filters = [{'Namespace': f'Service{index}', 'MetricNames': [f'Metric{n}' for n in range(99)]}
               for index in range(10)]
    put(api, IncludeFilters=filters)
    for invalid in [filters + [{'Namespace': 'extra'}],
                    [{'Namespace': ':invalid'}], [{'Namespace': 'métrics'}],
                    [{'Namespace': 'Valid', 'MetricNames': ['   ']}],
                    [{'Namespace': 'Valid', 'MetricNames': ['a\nb']}]]:
        code('InvalidParameterValue', put, api=api, ExcludeFilters=invalid)
    assert api.get_metric_stream(Name='application')['IncludeFilters'] == filters
