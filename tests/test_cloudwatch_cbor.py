import datetime as dt

import botocore.model
import pytest
from botocore.exceptions import ClientError
from test_cloudwatch_metrics import client, timestamp


def test_sdk_cbor_metric_timestamps_dashboards_and_modeled_errors(emulator, monkeypatch):
    monkeypatch.setattr(botocore.model, 'PRIORITY_ORDERED_SUPPORTED_PROTOCOLS', ['smithy-rpc-v2-cbor', 'json', 'query'])
    _, endpoint, _ = emulator()
    api = client(endpoint)
    assert api.meta.service_model.resolved_protocol == 'smithy-rpc-v2-cbor'
    start = timestamp()
    api.put_metric_data(Namespace='CBOR', MetricData=[{'MetricName': 'Requests', 'Value': 2.5, 'Timestamp': start + dt.timedelta(milliseconds=123), 'StorageResolution': 1}])
    args = dict(Namespace='CBOR', MetricName='Requests', StartTime=start, EndTime=start + dt.timedelta(minutes=1), Period=60, Statistics=['Sum'])
    points = api.get_metric_statistics(**args)['Datapoints']
    assert points == [{'Timestamp': start, 'Sum': 2.5, 'Unit': 'None'}]
    data = api.get_metric_data(StartTime=start, EndTime=start + dt.timedelta(minutes=1), MetricDataQueries=[{
        'Id': 'requests', 'MetricStat': {'Metric': {'Namespace': 'CBOR', 'MetricName': 'Requests'}, 'Period': 60, 'Stat': 'Sum'}}])['MetricDataResults']
    assert data[0]['Timestamps'] == [start]
    assert data[0]['Values'] == [2.5]
    assert api.list_metrics(Namespace='CBOR')['Metrics'][0]['MetricName'] == 'Requests'
    api.put_dashboard(DashboardName='cbor', DashboardBody='{"widgets":[]}')
    assert api.get_dashboard(DashboardName='cbor')['DashboardBody'] == '{"widgets":[]}'
    assert api.list_dashboards()['DashboardEntries'][0]['LastModified'].tzinfo is not None
    with pytest.raises(ClientError) as error: api.put_dashboard(DashboardName='cbor', DashboardBody='[]')
    assert error.value.response['Error']['Code'] == 'InvalidParameterInput'
    assert error.value.response['dashboardValidationMessages'][0]['DataPath'] == '/'
    with pytest.raises(ClientError) as error: api.get_dashboard(DashboardName='missing')
    assert error.value.response['Error']['Code'] == 'ResourceNotFound'
    assert error.value.response['ResponseMetadata']['HTTPStatusCode'] == 404
    with pytest.raises(ClientError) as error: api.get_metric_statistics(**dict(args, Period=3))
    assert error.value.response['Error']['Code'] == 'InvalidParameterValue'
    api.delete_dashboards(DashboardNames=['cbor'])
    api.put_metric_data(Namespace='CBOR-Compressed', MetricData=[{'MetricName': f'compressed-metric-{i:03}', 'Value': i} for i in range(501)])
    assert len(api.list_metrics(Namespace='CBOR-Compressed')['Metrics']) == 500



def test_cbor_protocol_does_not_steal_signed_s3_paths(emulator):
    import boto3
    _, endpoint, _ = emulator()
    s3 = boto3.client('s3', endpoint_url=endpoint, region_name='us-east-1', aws_access_key_id='test', aws_secret_access_key='test')
    s3.create_bucket(Bucket='service')
    key = 'GraniteServiceVersion20100801/operation/PutDashboard'
    s3.put_object(Bucket='service', Key=key, Body=b'S3 object at a similar URL')
    assert s3.get_object(Bucket='service', Key=key)['Body'].read() == b'S3 object at a similar URL'
    s3.delete_object(Bucket='service', Key=key)
    s3.delete_bucket(Bucket='service')


@pytest.mark.parametrize('compressed', [False, True])
def test_cbor_request_decode_failures_return_modeled_cbor_errors(emulator, monkeypatch, compressed):
    monkeypatch.setattr(botocore.model, 'PRIORITY_ORDERED_SUPPORTED_PROTOCOLS', ['smithy-rpc-v2-cbor', 'json', 'query'])
    _, endpoint, _ = emulator()
    api = client(endpoint)
    def corrupt(params, **kwargs):
        params['body'] = b'\xff'
        if compressed: params['headers']['Content-Encoding'] = 'gzip'
    api.meta.events.register('before-call.cloudwatch.ListDashboards', corrupt)
    with pytest.raises(ClientError) as error: api.list_dashboards()
    assert error.value.response['Error']['Code'] == 'InvalidParameterValue'
    assert error.value.response['ResponseMetadata']['HTTPStatusCode'] == 400
