import datetime as dt
import time
import xml.etree.ElementTree as ET

import boto3
import pytest
import requests
from botocore.config import Config
from botocore.exceptions import ClientError


def client(endpoint, region='us-east-1', account='test'):
    return boto3.client('cloudwatch', endpoint_url=endpoint, region_name=region,
        aws_access_key_id=account, aws_secret_access_key='test', config=Config(retries={'max_attempts': 0}))


def timestamp():
    return dt.datetime.fromtimestamp(int(time.time() // 60) * 60 - 600, dt.timezone.utc)


def query(api, start, **kwargs):
    return api.get_metric_statistics(Namespace='Development', MetricName='Requests',
        StartTime=start, EndTime=start + dt.timedelta(minutes=1), Period=60,
        Statistics=['SampleCount', 'Sum', 'Minimum', 'Maximum', 'Average'], **kwargs)['Datapoints']


def test_weighted_samples_statistic_sets_units_dimensions_and_restart(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint)
    start = timestamp()
    dims = [{'Name': 'Service', 'Value': 'api'}, {'Name': 'Stage', 'Value': 'local'}]
    api.put_metric_data(Namespace='Development', MetricData=[
        {'MetricName': 'Requests', 'Timestamp': start, 'Value': 2, 'Unit': 'Count', 'Dimensions': dims},
        {'MetricName': 'Requests', 'Timestamp': start + dt.timedelta(seconds=10), 'Values': [4, 10], 'Counts': [2, 3], 'Unit': 'Count', 'Dimensions': list(reversed(dims))},
        {'MetricName': 'Requests', 'Timestamp': start + dt.timedelta(seconds=20), 'StatisticValues': {'SampleCount': 2, 'Sum': 12, 'Minimum': 5, 'Maximum': 7}, 'Unit': 'Count', 'Dimensions': dims},
        {'MetricName': 'Requests', 'Timestamp': start, 'Value': 100, 'Unit': 'Milliseconds', 'Dimensions': dims},
        {'MetricName': 'Requests', 'Timestamp': start, 'Value': -5, 'Dimensions': dims[:1]},
    ])
    expected = {'Timestamp': start, 'SampleCount': 8.0, 'Sum': 52.0, 'Minimum': 2.0, 'Maximum': 10.0, 'Average': 6.5, 'Unit': 'Count'}
    assert query(api, start, Dimensions=dims, Unit='Count') == [expected]
    points = query(api, start, Dimensions=dims)
    assert {p['Unit'] for p in points} == {'Count', 'Milliseconds'}
    assert query(api, start) == []
    assert query(api, start, Dimensions=dims[:1])[0]['Sum'] == -5
    metrics = api.list_metrics(Namespace='Development', Dimensions=[{'Name': 'Service'}])['Metrics']
    assert len(metrics) == 2
    assert len(api.list_metrics(Namespace='Development', Dimensions=[{'Name': 'Stage', 'Value': 'local'}])['Metrics']) == 1
    for other in [client(endpoint, 'eu-west-1'), client(endpoint, account='123456789012')]:
        assert other.list_metrics()['Metrics'] == []
        assert query(other, start, Dimensions=dims) == []
    process.kill(); process.wait(timeout=10); emulator()
    assert query(api, start, Dimensions=dims, Unit='Count') == [expected]
    assert api.list_metrics(Namespace='Development')['Metrics'] == metrics


def test_validation_rolls_back_entire_batch_and_unsupported_queries_are_explicit(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    base = {'MetricName': 'Requests', 'Value': 1}
    for invalid in [
        dict(base, Values=[1]), dict(base, Counts=[1]), dict(base, StorageResolution=2),
        dict(base, Value=2 ** 361), dict(base, Dimensions=[{'Name': 'duplicate', 'Value': 'a'}, {'Name': 'duplicate', 'Value': 'b'}]),
        {'MetricName': 'Requests', 'Values': [1, 2], 'Counts': [1]},
        {'MetricName': 'Requests', 'Values': [1], 'Counts': [-1]},
        {'MetricName': 'Requests', 'StatisticValues': {'SampleCount': 1, 'Minimum': 3, 'Maximum': 1, 'Sum': 2}},
        dict(base, Timestamp=dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=3)),
    ]:
        with pytest.raises(ClientError):
            api.put_metric_data(Namespace='Atomic', MetricData=[dict(base, MetricName='First'), invalid])
        assert api.list_metrics(Namespace='Atomic')['Metrics'] == []
    start = timestamp()
    with pytest.raises(ClientError) as error:
        api.get_metric_statistics(Namespace='Development', MetricName='Requests', StartTime=start,
            EndTime=start + dt.timedelta(minutes=1), Period=60, ExtendedStatistics=['p99'])
    assert error.value.response['Error']['Code'] == 'NotImplemented'
    with pytest.raises(ClientError) as error:
        api.get_metric_data(StartTime=start, EndTime=start + dt.timedelta(minutes=1), MetricDataQueries=[{'Id': 'expression', 'Expression': '1+1'}])
    # Returned expressions must be time series; a scalar is not a graphable result.
    assert error.value.response['Error']['Code'] == 'InvalidParameterValue'


def test_metric_data_pagination_uses_stable_samples_and_scoped_tokens(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    start = timestamp()
    api.put_metric_data(Namespace='Development', MetricData=[{'MetricName': name, 'Value': index + offset,
        'Timestamp': start + dt.timedelta(minutes=index), 'Unit': 'Count'} for name, offset in [('Requests', 1), ('Errors', 10)] for index in range(3)])
    queries = [{'Id': name.lower(), 'MetricStat': {'Metric': {'Namespace': 'Development', 'MetricName': name}, 'Period': 60, 'Stat': 'Sum'}} for name in ['Requests', 'Errors']]
    args = dict(StartTime=start, EndTime=start + dt.timedelta(minutes=3), MetricDataQueries=queries, MaxDatapoints=2, ScanBy='TimestampAscending')
    page = api.get_metric_data(**args)
    first_token = page['NextToken']
    results = {name.lower(): [] for name in ['Requests', 'Errors']}
    # Incoming data cannot alter subsequent pages from the same request.
    api.put_metric_data(Namespace='Development', MetricData=[{'MetricName': 'Requests', 'Value': 100, 'Timestamp': start + dt.timedelta(minutes=2), 'Unit': 'Count'}])
    while True:
        for result in page['MetricDataResults']:
            results[result['Id']] += list(zip(result['Timestamps'], result['Values']))
        if 'NextToken' not in page: break
        page = api.get_metric_data(**args, NextToken=page['NextToken'])
    assert results == {name.lower(): [(start + dt.timedelta(minutes=i), float(i + offset)) for i in range(3)] for name, offset in [('Requests', 1), ('Errors', 10)]}
    for alternate in [dict(args, ScanBy='TimestampDescending'), dict(args, EndTime=start + dt.timedelta(minutes=4))]:
        with pytest.raises(ClientError): api.get_metric_data(**alternate, NextToken=first_token)
    with pytest.raises(ClientError): client(endpoint, account='123456789012').get_metric_data(**args, NextToken=first_token)
    descending = api.get_metric_data(**dict(args, ScanBy='TimestampDescending', MaxDatapoints=100))['MetricDataResults'][0]
    assert descending['Values'] == [103.0, 2.0, 1.0]


def test_metric_catalog_pagination_and_filter_scoping(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    api.put_metric_data(Namespace='Catalog', MetricData=[{'MetricName': f'metric-{i:03}', 'Value': i} for i in range(501)])
    page = api.list_metrics(Namespace='Catalog')
    assert len(page['Metrics']) == 500
    api.put_metric_data(Namespace='Catalog', MetricData=[{'MetricName': 'later', 'Value': 1}])
    final = api.list_metrics(Namespace='Catalog', NextToken=page['NextToken'])
    assert [m['MetricName'] for m in final['Metrics']] == ['metric-500']
    assert 'NextToken' not in final
    with pytest.raises(ClientError): api.list_metrics(Namespace='Other', NextToken=page['NextToken'])


def test_query_protocol_ingestion_statistics_and_data_timestamps(emulator):
    _, endpoint, _ = emulator()
    start = timestamp()
    namespace = {'cw': 'http://monitoring.amazonaws.com/doc/2010-08-01/'}
    def call(action, **fields):
        response = requests.post(endpoint, data={'Action': action, 'Version': '2010-08-01', **fields}, timeout=5)
        assert response.status_code == 200, response.text
        return ET.fromstring(response.text)
    call('PutMetricData', Namespace='Development', **{
        'MetricData.member.1.MetricName': 'Requests', 'MetricData.member.1.Timestamp': start.isoformat(),
        'MetricData.member.1.Values.member.1': '2.5', 'MetricData.member.1.Counts.member.1': '4',
        'MetricData.member.1.Unit': 'Count', 'MetricData.member.1.Dimensions.member.1.Name': 'Process',
        'MetricData.member.1.Dimensions.member.1.Value': '123',
    })
    api = client(endpoint)
    points = query(api, start, Dimensions=[{'Name': 'Process', 'Value': '123'}])
    assert points[0]['Sum'] == 10
    result = call('GetMetricStatistics', Namespace='Development', MetricName='Requests', StartTime=start.isoformat(), EndTime=(start + dt.timedelta(minutes=1)).isoformat(), Period='60', **{
        'Statistics.member.1': 'Sum', 'Dimensions.member.1.Name': 'Process', 'Dimensions.member.1.Value': '123'})
    assert result.findtext('.//cw:Datapoints/cw:member/cw:Sum', namespaces=namespace) == '10.0'
    assert result.findtext('.//cw:Timestamp', namespaces=namespace).endswith('Z')
    result = call('GetMetricData', StartTime=start.isoformat(), EndTime=(start + dt.timedelta(minutes=1)).isoformat(), **{
        'MetricDataQueries.member.1.Id': 'requests', 'MetricDataQueries.member.1.MetricStat.Metric.Namespace': 'Development',
        'MetricDataQueries.member.1.MetricStat.Metric.MetricName': 'Requests', 'MetricDataQueries.member.1.MetricStat.Period': '60',
        'MetricDataQueries.member.1.MetricStat.Stat': 'Sum', 'MetricDataQueries.member.1.MetricStat.Metric.Dimensions.member.1.Name': 'Process',
        'MetricDataQueries.member.1.MetricStat.Metric.Dimensions.member.1.Value': '123',
    })
    assert result.findtext('.//cw:Timestamps/cw:member', namespaces=namespace).endswith('Z')


def test_high_resolution_buckets_exclusive_end_and_standard_resolution_filter(emulator):
    _, endpoint, _ = emulator()
    api = client(endpoint)
    start = timestamp()
    api.put_metric_data(Namespace='Development', MetricData=[
        {'MetricName': 'Requests', 'Value': 2, 'Timestamp': start + dt.timedelta(seconds=1), 'StorageResolution': 1},
        {'MetricName': 'Requests', 'Value': 3, 'Timestamp': start + dt.timedelta(seconds=4), 'StorageResolution': 1},
        {'MetricName': 'Requests', 'Value': 100, 'Timestamp': start + dt.timedelta(seconds=5), 'StorageResolution': 1},
        {'MetricName': 'Requests', 'Value': 1000, 'Timestamp': start + dt.timedelta(seconds=2)},
    ])
    points = api.get_metric_statistics(Namespace='Development', MetricName='Requests', StartTime=start,
        EndTime=start + dt.timedelta(seconds=5), Period=5, Statistics=['Sum'])['Datapoints']
    assert points == [{'Timestamp': start, 'Unit': 'None', 'Sum': 5.0}]
    assert query(api, start)[0]['Sum'] == 1105


def test_gzip_query_body_and_invalid_or_oversized_compression(emulator):
    import gzip
    from urllib.parse import urlencode
    _, endpoint, _ = emulator()
    api = client(endpoint)
    form = urlencode({'Action': 'PutMetricData', 'Version': '2010-08-01', 'Namespace': 'Compressed',
        'MetricData.member.1.MetricName': 'Requests', 'MetricData.member.1.Value': '7'})
    response = requests.post(endpoint, data=gzip.compress(form.encode()),
        headers={'Content-Encoding': 'gzip', 'Content-Type': 'application/x-www-form-urlencoded'}, timeout=5)
    assert response.status_code == 200, response.text
    assert len(api.list_metrics(Namespace='Compressed')['Metrics']) == 1
    headers = {'Content-Encoding': 'gzip', 'X-Amz-Target': 'GraniteServiceVersion20100801.PutMetricData'}
    for body in [b'invalid-gzip', gzip.compress(b' ' * (1024 * 1024 + 1))]:
        response = requests.post(endpoint, data=body, headers=headers, timeout=5)
        assert response.status_code == 400, response.text


def test_cloudwatch_only_build_and_shared_database_preserve_other_modules(emulator, monkeypatch):
    import os
    import sqlite3
    binary = os.environ.get('AWS_MOCK_CLOUDWATCH_ONLY_BINARY')
    if not binary: pytest.skip('Set AWS_MOCK_CLOUDWATCH_ONLY_BINARY to a cli,cloudwatch build')
    import botocore.model
    monkeypatch.setattr(botocore.model, 'PRIORITY_ORDERED_SUPPORTED_PROTOCOLS', ['smithy-rpc-v2-cbor', *botocore.model.PRIORITY_ORDERED_SUPPORTED_PROTOCOLS])
    process, endpoint, state = emulator(executable=binary)
    assert requests.get(endpoint + '/health', timeout=5).json()['services'] == {'cloudwatch': 'running'}
    with sqlite3.connect(state) as db:
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    # cli enables discovery; service-owned receipt, mute and tracking state belongs to CloudWatch.
    assert tables == {
        'cloudwatch_alarm_actions', 'cloudwatch_alarm_history', 'cloudwatch_alarm_suppression',
        'cloudwatch_alarms', 'cloudwatch_anomaly_detectors', 'cloudwatch_dashboards', 'cloudwatch_deleted_scaling_policies',
        'cloudwatch_contributor_rules', 'cloudwatch_contributor_events', 'cloudwatch_enrichment',
        'cloudwatch_log_samples', 'cloudwatch_metric_receipts', 'cloudwatch_metric_streams',
        'cloudwatch_metrics', 'cloudwatch_mute_rules', 'cloudwatch_muted_alarms', 'cloudwatch_query_definitions', 'cloudwatch_resource_metrics',
        'cloudwatch_remote_tracking_alarms', 'cloudwatch_samples', 'cloudwatch_scaling_firings',
        'cloudwatch_stream_records', 'cloudwatch_tracking_updates', 'discovered_credentials',
        'sqlite_sequence',
    }
    api = client(endpoint)
    start = timestamp()
    api.put_metric_data(Namespace='Development', MetricData=[{'MetricName': 'Requests', 'Value': 42, 'Timestamp': start}])
    saved = api.put_metric_data_query_definition(Path='modularity/requests', Expression='SELECT SUM(Requests) FROM Development', Type='SQL')
    definition = {key: value for key, value in saved.items() if key != 'ResponseMetadata'}
    headers = {'Authorization': 'AWS4-HMAC-SHA256 Credential=test/20261201/us-east-1/monitoring/aws4_request',
               'X-Amz-Target': 'AmazonSSM.GetParameter'}
    response = requests.get(endpoint, params={'Action': 'ListMetrics'}, headers=headers, timeout=5)
    assert response.status_code == 200, response.text
    assert ET.fromstring(response.content).tag.endswith('ListMetricsResponse')
    response = requests.get(endpoint, headers=headers, timeout=5)
    assert response.status_code == 404
    assert ET.fromstring(response.content).tag == 'UnknownOperationException'
    process.terminate(); process.wait(timeout=15)
    process, _, _ = emulator()
    s3 = boto3.client('s3', endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='test', aws_secret_access_key='test')
    s3.create_bucket(Bucket='preserved-cloudwatch-modularity')
    assert query(api, start)[0]['Sum'] == 42
    fetched = api.get_metric_data_query_definition(Id=definition['Id'])
    assert {key: value for key, value in fetched.items() if key != 'ResponseMetadata'} == definition
    process.terminate(); process.wait(timeout=15)
    process, _, _ = emulator(executable=binary)
    assert query(api, start)[0]['Sum'] == 42
    fetched = api.get_metric_data_query_definition(Id=definition['Id'])
    assert {key: value for key, value in fetched.items() if key != 'ResponseMetadata'} == definition
    process.terminate(); process.wait(timeout=15)
    emulator()
    assert s3.list_buckets()['Buckets'][0]['Name'] == 'preserved-cloudwatch-modularity'
    assert api.get_metric_data_query_definition(Id=definition['Id'])['Expression'] == definition['Expression']
    s3.delete_bucket(Bucket='preserved-cloudwatch-modularity')


@pytest.mark.parametrize('method', ['GET', 'POST'])
def test_query_operation_alias_and_action_precedence(emulator, method):
    _, endpoint, _ = emulator()
    client(endpoint).put_metric_data(Namespace='QueryAlias', MetricData=[{'MetricName': 'Requests', 'Value': 7}])
    headers = {'Authorization': 'AWS4-HMAC-SHA256 Credential=test/20261201/us-east-1/monitoring/aws4_request',
               'Content-Type': 'application/x-www-form-urlencoded'}
    for selection in [{'Operation': 'ListMetrics'}, {'Action': 'ListMetrics', 'Operation': 'PutDashboard'}]:
        parameters = {'Version': '2010-08-01', 'Namespace': 'QueryAlias', **selection}
        response = requests.request(method, endpoint, headers=headers,
                                    **({'params': parameters} if method == 'GET' else {'data': parameters}), timeout=5)
        assert response.status_code == 200, response.text
        result = ET.fromstring(response.content)
        assert result.tag.endswith('ListMetricsResponse')
        assert [node.text for node in result.iter() if node.tag.endswith('}MetricName')] == ['Requests']


@pytest.mark.parametrize('presigned', [False, True])
def test_query_get_signing_scope_overrides_json_targets_and_preserves_xml_errors(emulator, presigned):
    from botocore.auth import SigV4Auth, SigV4QueryAuth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials
    from urllib.parse import urlencode

    _, endpoint, _ = emulator()
    api = client(endpoint)
    api.put_metric_data(Namespace='QueryGet', MetricData=[{'MetricName': 'Requests', 'Value': 17}])

    def call(parameters, version='2010-08-01', target=None):
        parameters = dict(parameters)
        if version is not None:
            parameters['Version'] = version
        headers = {'X-Amz-Target': target} if target else {}
        request = AWSRequest(method='GET', url=endpoint + '/?' + urlencode(parameters), headers=headers)
        signer = SigV4QueryAuth if presigned else SigV4Auth
        signer(Credentials('test', 'test'), 'monitoring', 'us-east-1').add_auth(request)
        response = requests.get(request.url, headers=dict(request.headers), timeout=5)
        assert response.headers['Content-Type'].startswith('text/xml'), response.text
        return response.status_code, ET.fromstring(response.content)

    for target in [None, 'AmazonSSM.GetParameter', 'AmazonSQS.CreateQueue', 'Firehose_20150804.CreateDeliveryStream']:
        status, root = call({'Operation': 'ListMetrics', 'Namespace': 'QueryGet', 'QueueName': 'must-not-exist'}, target=target)
        assert status == 200
        assert root.tag.endswith('ListMetricsResponse')
        assert [node.text for node in root.iter() if node.tag.endswith('}MetricName')] == ['Requests']
    sqs = boto3.client('sqs', endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='test', aws_secret_access_key='test')
    assert sqs.list_queues().get('QueueUrls', []) == []
    for action, version, expected in [
        ('ListMetrics', None, 200), ('ListMetrics', '2009-05-15', 200),
        ('ListMetrics', '', 404), ('ListMetrics', '2000-01-01', 404),
        ('ListMetricStreams', None, 404), ('ListMetricStreams', '2009-05-15', 404),
        ('DefinitelyUnknownAction', '2010-08-01', 404), ('', '2010-08-01', 404),
        ('PutDashboard', '2010-08-01', 400),
    ]:
        status, root = call({'Action': action}, version=version)
        assert status == expected
        if expected == 404:
            assert root.tag.endswith('ErrorResponse')
            assert [node.text for node in root.iter() if node.tag.endswith('}Code')] == ['InvalidAction']
    status, root = call({})
    assert status == 404
    assert root.tag == 'UnknownOperationException'
    status, root = call({'Action': 'GetMetricStatistics', 'StartTime': 'invalid'})
    assert status == 400
    assert root.tag.endswith('ErrorResponse')
    # Implemented operations preserve XML validation errors for missing inputs.
    status, root = call({'Action': 'GetMetricWidgetImage'})
    assert status == 400
    assert [node.text for node in root.iter() if node.tag.endswith('}Code')] == ['InvalidParameterValue']
    assert [node.text for node in root.iter() if node.tag.endswith('}Message')] == ['MetricWidget is required']
