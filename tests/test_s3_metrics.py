"""Bucket metrics configurations must produce filtered observations from real requests."""
import datetime
import json
import sqlite3

import pytest
from botocore.exceptions import ClientError
from test_sns import client
from test_ecs_local_balancers import until


def stats(cloud, bucket, identifier, name):
    now = datetime.datetime.now(datetime.timezone.utc)
    rows = cloud.get_metric_statistics(Namespace='AWS/S3', MetricName=name,
        Dimensions=[{'Name': 'BucketName', 'Value': bucket}, {'Name': 'FilterId', 'Value': identifier}],
        StartTime=now-datetime.timedelta(minutes=5), EndTime=now+datetime.timedelta(minutes=1), Period=60,
        Statistics=['Sum', 'SampleCount'])['Datapoints']
    return {key: sum(row[key] for row in rows) for key in ['Sum', 'SampleCount']}


def pending(database):
    with sqlite3.connect(database) as db:
        return db.execute('SELECT count(*) FROM service_metric_pending').fetchone()[0]


def put(api, bucket, identifier, filter=None):
    configuration = {'Id': identifier}
    if filter is not None:
        configuration['Filter'] = filter
    api.put_bucket_metrics_configuration(Bucket=bucket, Id=identifier, MetricsConfiguration=configuration)
    return configuration


def test_filtered_request_metrics_measure_operations_bytes_errors_and_restart(emulator):
    process, endpoint, database = emulator()
    api, cloud = client(endpoint, 's3'), client(endpoint, 'cloudwatch')
    bucket = 'request-metrics'
    api.create_bucket(Bucket=bucket)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER unexpected_metrics BEFORE INSERT ON service_metric_pending BEGIN SELECT RAISE(ABORT,'metrics must be off by default'); END")
    api.put_object(Bucket=bucket, Key='default', Body=b'unobserved')
    assert api.get_object(Bucket=bucket, Key='default')['Body'].read() == b'unobserved'
    api.delete_object(Bucket=bucket, Key='default')
    assert pending(database) == 0
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER unexpected_metrics')
    prefix = put(api, bucket, 'prefix', {'Prefix': 'tracked/'})
    put(api, bucket, 'tag', {'Tag': {'Key': 'role', 'Value': 'collect'}})
    put(api, bucket, 'both', {'And': {'Prefix': 'tracked/', 'Tags': [{'Key': 'role', 'Value': 'collect'}]}})
    put(api, bucket, 'all')
    put(api, bucket, 'empty-prefix', {'Prefix': ''})
    api.put_object(Bucket=bucket, Key='tracked/a', Body=b'abcdef', Tagging='role=collect')
    api.put_object(Bucket=bucket, Key='ignored/b', Body=b'xyz', Tagging='role=collect')
    api.put_object(Bucket=bucket, Key='tracked/c', Body=b'bad', Tagging='role=drop')
    assert api.get_object(Bucket=bucket, Key='tracked/a', Range='bytes=1-3')['Body'].read() == b'bcd'
    assert api.head_object(Bucket=bucket, Key='tracked/a')['ContentLength'] == 6
    api.delete_object(Bucket=bucket, Key='tracked/a')
    with pytest.raises(ClientError) as missing:
        api.get_object(Bucket=bucket, Key='tracked/missing')
    error_bytes = int(missing.value.response['ResponseMetadata']['HTTPHeaders']['content-length'])
    assert api.get_object(Bucket=bucket, Key='tracked/c')['Body'].read() == b'bad'
    assert api.get_object(Bucket=bucket, Key='ignored/b')['Body'].read() == b'xyz'
    until(lambda: stats(cloud, bucket, 'prefix', 'AllRequests')['Sum'] == 7)
    assert stats(cloud, bucket, 'prefix', 'PutRequests')['Sum'] == 2
    assert stats(cloud, bucket, 'prefix', 'GetRequests')['Sum'] == 3
    assert stats(cloud, bucket, 'prefix', 'HeadRequests')['Sum'] == 1
    assert stats(cloud, bucket, 'prefix', 'DeleteRequests')['Sum'] == 1
    assert stats(cloud, bucket, 'prefix', 'BytesUploaded')['Sum'] == 9
    assert stats(cloud, bucket, 'prefix', 'BytesDownloaded')['Sum'] == 6 + error_bytes
    assert stats(cloud, bucket, 'prefix', '4xxErrors') == {'Sum': 1, 'SampleCount': 7}
    assert stats(cloud, bucket, 'prefix', '5xxErrors') == {'Sum': 0, 'SampleCount': 7}
    assert stats(cloud, bucket, 'tag', 'AllRequests')['Sum'] == 6
    assert stats(cloud, bucket, 'tag', 'BytesUploaded')['Sum'] == 9
    assert stats(cloud, bucket, 'tag', 'BytesDownloaded')['Sum'] == 6
    assert stats(cloud, bucket, 'both', 'AllRequests')['Sum'] == 4
    assert stats(cloud, bucket, 'both', 'BytesUploaded')['Sum'] == 6
    assert stats(cloud, bucket, 'both', 'BytesDownloaded')['Sum'] == 3
    with pytest.raises(ClientError) as unsupported:
        api.get_object_torrent(Bucket=bucket, Key='tracked/c')
    assert unsupported.value.response['ResponseMetadata']['HTTPStatusCode'] == 501
    until(lambda: stats(cloud, bucket, 'prefix', '5xxErrors')['Sum'] == 1)
    api.list_objects_v2(Bucket=bucket)
    until(lambda: stats(cloud, bucket, 'all', 'ListRequests')['Sum'] == 1)
    assert stats(cloud, bucket, 'empty-prefix', 'ListRequests')['Sum'] == 1
    process.terminate(); process.wait(timeout=10)
    emulator()
    assert api.get_bucket_metrics_configuration(Bucket=bucket, Id='prefix')['MetricsConfiguration'] == prefix
    api.put_object(Bucket=bucket, Key='tracked/restarted', Body=b'x')
    until(lambda: stats(cloud, bucket, 'prefix', 'AllRequests')['Sum'] == 9)
    api.delete_bucket_metrics_configuration(Bucket=bucket, Id='prefix')
    api.put_object(Bucket=bucket, Key='tracked/disabled', Body=b'x')
    until(lambda: pending(database) == 0)
    assert stats(cloud, bucket, 'prefix', 'AllRequests')['Sum'] == 9


def test_metrics_configurations_validate_replace_list_pages_and_scope_tokens(emulator):
    process, endpoint, _ = emulator()
    api = client(endpoint, 's3')
    bucket = 'configuration-metrics'
    api.create_bucket(Bucket=bucket)
    for index in range(101):
        put(api, bucket, f'cfg-{index:03}', {'Prefix': f'prefix-{index}/'})
    page = api.list_bucket_metrics_configurations(Bucket=bucket)
    assert page['IsTruncated'] is True and len(page['MetricsConfigurationList']) == 100
    token = page['NextContinuationToken']
    next_page = api.list_bucket_metrics_configurations(Bucket=bucket, ContinuationToken=token)
    assert next_page['IsTruncated'] is False
    assert next_page['ContinuationToken'] == token
    assert next_page['MetricsConfigurationList'] == [{'Id': 'cfg-100', 'Filter': {'Prefix': 'prefix-100/'}}]
    configured = put(api, bucket, 'cfg-000', {'Tag': {'Key': 'empty', 'Value': ''}})
    assert api.get_bucket_metrics_configuration(Bucket=bucket, Id='cfg-000')['MetricsConfiguration'] == configured
    for configuration in [
        {'Id': 'different'},
        {'Id': 'cfg-000', 'Filter': {}},
        {'Id': 'cfg-000', 'Filter': {'Prefix': 'x', 'Tag': {'Key': 'k', 'Value': 'v'}}},
        {'Id': 'cfg-000', 'Filter': {'And': {'Prefix': 'x'}}},
        {'Id': 'cfg-000', 'Filter': {'And': {'Tags': [{'Key': 'k', 'Value': 'a'}, {'Key': 'k', 'Value': 'b'}]}}},
        {'Id': 'cfg-000', 'Filter': {'AccessPointArn': 'arn:aws:s3:us-east-1:000000000000:accesspoint/local'}}]:
        with pytest.raises(ClientError):
            api.put_bucket_metrics_configuration(Bucket=bucket, Id='cfg-000', MetricsConfiguration=configuration)
        assert api.get_bucket_metrics_configuration(Bucket=bucket, Id='cfg-000')['MetricsConfiguration'] == configured
    api.create_bucket(Bucket='other-metrics')
    with pytest.raises(ClientError):
        api.list_bucket_metrics_configurations(Bucket='other-metrics', ContinuationToken=token)
    with pytest.raises(ClientError):
        api.list_bucket_metrics_configurations(Bucket=bucket, ContinuationToken='invalid')
    process.terminate(); process.wait(timeout=10)
    emulator()
    assert api.list_bucket_metrics_configurations(Bucket=bucket, ContinuationToken=token)['MetricsConfigurationList'] == next_page['MetricsConfigurationList']
    api.delete_bucket_metrics_configuration(Bucket=bucket, Id='cfg-000')
    api.delete_bucket_metrics_configuration(Bucket=bucket, Id='cfg-000')
    with pytest.raises(ClientError, match='NoSuchConfiguration'):
        api.get_bucket_metrics_configuration(Bucket=bucket, Id='cfg-000')
    api.delete_bucket(Bucket=bucket)
    api.create_bucket(Bucket=bucket)
    assert api.list_bucket_metrics_configurations(Bucket=bucket)['IsTruncated'] is False
    with pytest.raises(ClientError):
        api.list_bucket_metrics_configurations(Bucket=bucket, ContinuationToken=token)


def test_metrics_limits_chunking_and_delivery_failure_recovery(emulator):
    process, endpoint, database = emulator()
    api, cloud = client(endpoint, 's3'), client(endpoint, 'cloudwatch')
    bucket = 'many-metrics'
    api.create_bucket(Bucket=bucket)
    # Exercise the published upper boundary without 1,000 redundant configuration writes.
    with sqlite3.connect(database) as db:
        configuration = json.loads(db.execute('SELECT configuration FROM s3_buckets WHERE name=?', (bucket,)).fetchone()[0])
        configuration['metrics'] = {f'cfg-{i:04}': {'Id': f'cfg-{i:04}', 'Filter': {'Prefix': 'tracked/'}} for i in range(1000)}
        db.execute('UPDATE s3_buckets SET configuration=? WHERE name=?', (json.dumps(configuration), bucket))
        db.execute("CREATE TRIGGER metrics_unavailable BEFORE INSERT ON cloudwatch_samples BEGIN SELECT RAISE(ABORT,'fixture metrics unavailable'); END")
    with pytest.raises(ClientError, match='TooManyConfigurations'):
        put(api, bucket, 'overflow', {'Prefix': 'tracked/'})
    put(api, bucket, 'cfg-0000', {'Prefix': 'tracked/'})
    api.put_object(Bucket=bucket, Key='tracked/persisted', Body=b'12345')
    with sqlite3.connect(database) as db:
        batches = [json.loads(row[0]) for row in db.execute('SELECT document FROM service_metric_pending')]
        assert len(batches) == 5
        assert all(len(batch['MetricData']) == 1000 for batch in batches)
    process.terminate(); process.wait(timeout=10)
    emulator()
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER metrics_unavailable')
    until(lambda: stats(cloud, bucket, 'cfg-0999', 'PutRequests')['Sum'] == 1)
    until(lambda: pending(database) == 0)
    assert stats(cloud, bucket, 'cfg-0000', 'BytesUploaded')['Sum'] == 5
    assert api.get_object(Bucket=bucket, Key='tracked/persisted')['Body'].read() == b'12345'


def test_copy_source_counts_and_logs_export_produce_real_s3_metrics(emulator):
    import gzip
    import time
    _, endpoint, _ = emulator()
    api, cloud, logs = client(endpoint, 's3'), client(endpoint, 'cloudwatch'), client(endpoint, 'logs')
    source, destination = 'source-metrics', 'export-metrics'
    for bucket in [source, destination]:
        api.create_bucket(Bucket=bucket)
    put(api, source, 'copy', {'Prefix': 'source/'})
    put(api, destination, 'copy', {'Prefix': 'copied/'})
    api.put_object(Bucket=source, Key='source/item', Body=b'copied data')
    api.copy_object(Bucket=destination, Key='copied/item', CopySource={'Bucket': source, 'Key': 'source/item'})
    until(lambda: stats(cloud, source, 'copy', 'GetRequests')['Sum'] == 1)
    assert stats(cloud, destination, 'copy', 'PutRequests')['Sum'] == 1
    assert api.get_object(Bucket=destination, Key='copied/item')['Body'].read() == b'copied data'
    def unrelated_copy_header(params, **kwargs):
        params['headers']['x-amz-copy-source'] = '/missing-bucket/missing-key'
    api.meta.events.register('before-call.s3.PutObjectTagging', unrelated_copy_header)
    try:
        api.put_object_tagging(Bucket=destination, Key='copied/item', Tagging={'TagSet': [{'Key': 'note', 'Value': 'ordinary tagging'}]})
    finally:
        api.meta.events.unregister('before-call.s3.PutObjectTagging', unrelated_copy_header)
    assert stats(cloud, source, 'copy', 'GetRequests')['Sum'] == 1
    put(api, destination, 'exports', {'Prefix': 'exports/'})
    logs.create_log_group(logGroupName='export-observed')
    logs.create_log_stream(logGroupName='export-observed', logStreamName='runtime')
    at = int(time.time() * 1000)
    logs.put_log_events(logGroupName='export-observed', logStreamName='runtime', logEvents=[{'timestamp': at, 'message': 'native export observed'}])
    task_id = logs.create_export_task(logGroupName='export-observed', destination=destination, destinationPrefix='exports', **{'from': at, 'to': at})['taskId']
    until(lambda: logs.describe_export_tasks(taskId=task_id)['exportTasks'][0]['status']['code'] == 'COMPLETED')
    objects = api.list_objects_v2(Bucket=destination, Prefix='exports/')['Contents']
    assert len(objects) == 1
    compressed = api.get_object(Bucket=destination, Key=objects[0]['Key'])['Body'].read()
    assert b'native export observed' in gzip.decompress(compressed)
    until(lambda: stats(cloud, destination, 'exports', 'PutRequests')['Sum'] == 1)
    assert stats(cloud, destination, 'exports', 'BytesUploaded')['Sum'] == len(compressed)
    until(lambda: stats(cloud, destination, 'exports', 'GetRequests')['Sum'] == 1)
    assert stats(cloud, destination, 'exports', 'BytesDownloaded')['Sum'] == len(compressed)
