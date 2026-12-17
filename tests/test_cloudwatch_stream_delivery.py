"""Exercise the complete metric stream → Firehose → S3 data path."""
import datetime as dt
import json
import os
from pathlib import Path
import sqlite3
import time

import pytest
from botocore.exceptions import ClientError
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory
from test_cloudwatch_metrics import client as cloudwatch
from test_cloudwatch_streams import FIREHOSE, ROLE
from test_firehose import create, objects
from test_sns import client


def configure(api, name='metrics', output='json', target=FIREHOSE, **kwargs):
    return api.put_metric_stream(Name=name, FirehoseArn=target, RoleArn=ROLE,
                                OutputFormat=output, **kwargs)['Arn']


def publish(api, name='Latency', values=None, namespace='Application', timestamp=None, **kwargs):
    datum = dict(MetricName=name, Timestamp=timestamp or dt.datetime.now(dt.timezone.utc),
                 Unit='Milliseconds', Dimensions=[{'Name': 'Service', 'Value': 'api'}])
    datum.update(values or {'Values': [10, 20, 100], 'Counts': [2, 1, 1]})
    datum.update(kwargs)
    api.put_metric_data(Namespace=namespace, MetricData=[datum])


def statistics(names, metric='Latency'):
    return [{'IncludeMetrics': [{'Namespace': 'Application', 'MetricName': metric}],
             'AdditionalStatistics': names}]


def pending(database, sql='SELECT payload FROM cloudwatch_stream_records', args=()):
    with sqlite3.connect(database) as db:
        return db.execute(sql, args).fetchall()


def wait_until(call, seconds=15):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        result = call()
        if result:
            return result
        time.sleep(.05)
    raise AssertionError('Timed out waiting for stream delivery')


def records(s3, bucket):
    return [json.loads(line) for obj in s3.list_objects_v2(Bucket=bucket).get('Contents', [])
            for line in s3.get_object(Bucket=bucket, Key=obj['Key'])['Body'].read().splitlines()]


def test_json_filters_statistics_units_and_actual_s3_delivery(emulator):
    _, endpoint, database = emulator()
    api = cloudwatch(endpoint)
    s3, firehose = client(endpoint, 's3'), client(endpoint, 'firehose')
    bucket = 'cloudwatch-json-stream'
    s3.create_bucket(Bucket=bucket)
    stats = ['p0', 'p50', 'p99', 'Average', 'Sum', 'SampleCount', 'Minimum', 'Maximum',
             'TM(10:100)', 'TC(10:100)', 'TS(10:100)', 'PR(10:100)', 'tm75',
             'TM(25%:75%)', 'TC(10%:90%)', 'IQM', 'WM(25%:75%)']
    configure(api, IncludeFilters=[{'Namespace': 'Application', 'MetricNames': ['Latency']}],
              StatisticsConfigurations=statistics(stats))
    at = dt.datetime.now(dt.timezone.utc).replace(second=15, microsecond=0)
    publish(api, timestamp=at)
    for kwargs in [dict(name='Excluded'), dict(namespace='Other')]:
        publish(api, **kwargs)
    publish(cloudwatch(endpoint, account='123456789012'))
    publish(cloudwatch(endpoint, region='eu-west-1'))
    assert len(pending(database)) == 1
    # The destination may be created after ingestion. The durable record must survive.
    create(firehose, bucket, name='metrics')
    objects(s3, bucket)
    record, = records(s3, bucket)
    assert record['metric_stream_name'] == 'metrics'
    assert record['account_id'] == '000000000000' and record['region'] == 'us-east-1'
    assert record['namespace'] == 'Application' and record['metric_name'] == 'Latency'
    assert record['dimensions'] == {'Service': 'api'}
    assert record['unit'] == 'Milliseconds'
    assert record['timestamp'] == int(at.replace(second=0).timestamp()) * 1000
    assert record['value'] == pytest.approx(dict(min=10, max=100, sum=140, count=4,
        p0=10, p50=10, p99=100, Average=35, Sum=140, SampleCount=4, Minimum=10, Maximum=100,
        **{'TM(10:100)': 60, 'TC(10:100)': 2, 'TS(10:100)': 120, 'PR(10:100)': 50,
           'tm75': 40/3, 'TM(25%:75%)': 15, 'TC(10%:90%)': 3.2, 'IQM': 15, 'WM(25%:75%)': 15}))
    publish(api, values={'Value': 7}, timestamp=at, Unit='Count')
    wait_until(lambda: len(records(s3, bucket)) == 2)
    assert {r['unit'] for r in records(s3, bucket)} == {'Milliseconds', 'Count'}
    configure(api, name='exclude', ExcludeFilters=[{'Namespace': 'Application', 'MetricNames': ['Latency']}])
    publish(api, name='OtherMetric')
    wait_until(lambda: len(records(s3, bucket)) == 3)
    last = [r for r in records(s3, bucket) if r['metric_name'] == 'OtherMetric']
    assert len(last) == 1 and last[0]['metric_stream_name'] == 'exclude'
    # A later sample revises just this minute/unit's aggregate.
    publish(api, values={'Value': 3}, timestamp=at, Unit='Count')
    wait_until(lambda: len(records(s3, bucket)) == 4)
    changed = [r for r in records(s3, bucket) if r['unit'] == 'Count' and r['value']['count'] == 2]
    assert len(changed) == 1 and changed[0]['value']['sum'] == 10



def decode_otel(data, version):
    # Descriptor fixtures come from upstream schemas, not from our Rust encoder.
    schema = descriptor_pb2.FileDescriptorSet.FromString(
        (Path(__file__).parent / 'fixtures' / 'otel' / f'{version}.pb').read_bytes())
    pool = descriptor_pool.DescriptorPool()
    for file in schema.file:
        pool.Add(file)
    request = message_factory.GetMessageClass(pool.FindMessageTypeByName(
        'opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest'))
    result = []
    offset = 0
    while offset < len(data):
        length = shift = 0
        while True:
            byte = data[offset]; offset += 1
            length |= (byte & 127) << shift
            if byte < 128:
                break
            shift += 7
            assert shift < 64
        end = offset + length
        assert end <= len(data)
        result.append(request.FromString(data[offset:end]))
        offset = end
    return result


@pytest.mark.parametrize('version', ['0.7.0', '1.0.0'])
def test_official_opentelemetry_decoder_reads_exported_s3_objects(emulator, version):
    _, endpoint, database = emulator()
    api = cloudwatch(endpoint)
    s3, firehose = client(endpoint, 's3'), client(endpoint, 'firehose')
    bucket = 'cloudwatch-otel-stream'
    s3.create_bucket(Bucket=bucket)
    arn = configure(api, output='opentelemetry' + version.removesuffix('.0'),
                    StatisticsConfigurations=statistics(['p0', 'p50', 'p99', 'p100']))
    at = dt.datetime.now(dt.timezone.utc).replace(second=15, microsecond=0)
    publish(api, timestamp=at)
    publish(api, timestamp=at + dt.timedelta(minutes=1), Unit='Bytes/Second')
    create(firehose, bucket, name='metrics')
    objects(s3, bucket)
    def decoded():
        return [r for obj in s3.list_objects_v2(Bucket=bucket).get('Contents', [])
                for r in decode_otel(s3.get_object(Bucket=bucket, Key=obj['Key'])['Body'].read(), version)]
    wait_until(lambda: len(decoded()) == 2)
    requests = decoded()
    units = set()
    for request in requests:
        resource, = request.resource_metrics
        assert {kv.key: kv.value.string_value for kv in resource.resource.attributes} == {
            'cloud.provider': 'aws', 'cloud.account.id': '000000000000',
            'cloud.region': 'us-east-1', 'aws.exporter.arn': arn}
        scope, = (resource.instrumentation_library_metrics if version == '0.7.0' else resource.scope_metrics)
        metric, = scope.metrics
        assert metric.name == 'amazonaws.com/Application/Latency'
        units.add(metric.unit)
        point, = (metric.double_summary if version == '0.7.0' else metric.summary).data_points
        assert point.count == 4 and point.sum == 140
        assert point.time_unix_nano - point.start_time_unix_nano == 60_000_000_000
        expected_time = at.replace(second=0) + dt.timedelta(minutes=metric.unit != 'ms')
        assert point.start_time_unix_nano == int(expected_time.timestamp()) * 1_000_000_000
        assert [(q.quantile, q.value) for q in point.quantile_values] == [(0, 10), (.5, 10), (.99, 100), (1, 100)]
        if version == '0.7.0':
            assert {kv.key: kv.value for kv in point.labels} == {'Namespace': 'Application', 'MetricName': 'Latency', 'Service': 'api'}
        else:
            attrs = {kv.key: kv.value for kv in point.attributes}
            assert attrs['Namespace'].string_value == 'Application'
            assert attrs['MetricName'].string_value == 'Latency'
            assert {kv.key: kv.value.string_value for kv in attrs['Dimensions'].kvlist_value.values} == {'Service': 'api'}
    assert units == {'ms', 'By/s'}
    assert not pending(database)


def test_retry_restart_stop_update_and_delete_do_not_redirect_records(emulator):
    process, endpoint, database = emulator()
    api = cloudwatch(endpoint)
    s3, firehose = client(endpoint, 's3'), client(endpoint, 'firehose')
    configure(api)
    publish(api)
    wait_until(lambda: pending(database, 'SELECT last_error FROM cloudwatch_stream_records WHERE attempts>0'))
    api.stop_metric_streams(Names=['metrics'])
    publish(api)
    assert len(pending(database)) == 1
    configure(api, target=FIREHOSE.replace('/metrics', '/new-target'))
    process.kill(); process.wait(timeout=10); emulator()
    s3.create_bucket(Bucket='cloudwatch-retry')
    create(firehose, 'cloudwatch-retry', name='metrics')
    create(firehose, 'cloudwatch-retry', name='new-target', Prefix='new/')
    time.sleep(1.2)
    assert not s3.list_objects_v2(Bucket='cloudwatch-retry').get('Contents')
    api.start_metric_streams(Names=['metrics'])
    objects(s3, 'cloudwatch-retry')
    obj, = s3.list_objects_v2(Bucket='cloudwatch-retry')['Contents']
    assert not obj['Key'].startswith('new/')
    publish(api, name='AfterUpdate')
    objects(s3, 'cloudwatch-retry', count=2)
    assert any(obj['Key'].startswith('new/') for obj in s3.list_objects_v2(Bucket='cloudwatch-retry')['Contents'])
    configure(api, target=FIREHOSE.replace('/metrics', '/absent'))
    publish(api)
    assert len(pending(database)) == 1
    api.delete_metric_stream(Name='metrics')
    assert not pending(database)


def test_ingestion_and_firehose_acknowledgement_are_atomic(emulator):
    process, endpoint, database = emulator()
    api = cloudwatch(endpoint)
    configure(api)
    with sqlite3.connect(database) as db:
        db.execute("CREATE TRIGGER reject_stream_record BEFORE INSERT ON cloudwatch_stream_records BEGIN SELECT RAISE(ABORT,'injected outbox failure'); END")
    with pytest.raises(ClientError):
        publish(api)
    assert not api.list_metrics()['Metrics']
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_stream_record')
        db.execute("CREATE TRIGGER reject_stream_ack BEFORE DELETE ON cloudwatch_stream_records BEGIN SELECT RAISE(ABORT,'injected acknowledgement failure'); END")
    s3, firehose = client(endpoint, 's3'), client(endpoint, 'firehose')
    s3.create_bucket(Bucket='cloudwatch-atomic')
    create(firehose, 'cloudwatch-atomic', name='metrics')
    publish(api)
    wait_until(lambda: pending(database, 'SELECT last_error FROM cloudwatch_stream_records WHERE attempts>0'))
    assert pending(database, 'SELECT count(*) FROM firehose_records') == [(0,)]
    assert not s3.list_objects_v2(Bucket='cloudwatch-atomic').get('Contents')
    process.kill(); process.wait(timeout=10)
    with sqlite3.connect(database) as db:
        db.execute('DROP TRIGGER reject_stream_ack')
    emulator()
    objects(s3, 'cloudwatch-atomic')
    record, = records(s3, 'cloudwatch-atomic')
    assert record['value']['count'] == 4
    assert not pending(database)


def test_undefined_statistics_and_validation_preserve_stream(emulator):
    _, endpoint, database = emulator()
    api = cloudwatch(endpoint)
    configure(api, StatisticsConfigurations=statistics(['p99', 'TM(10:100)', 'Average']))
    publish(api, values={'StatisticValues': {'SampleCount': 4, 'Sum': 140, 'Minimum': 10, 'Maximum': 100}})
    record = json.loads(pending(database)[0][0])
    assert 'p99' not in record['value'] and 'TM(10:100)' not in record['value']
    assert record['value']['Average'] == 35
    publish(api, values={'Values': [-1, 1]}, name='Negative')
    configure(api, name='negative', StatisticsConfigurations=statistics(['p99', 'TM(0:100)'], metric='Negative'))
    publish(api, values={'Values': [-1, 1]}, name='Negative')
    record = json.loads(pending(database)[-1][0])
    assert 'p99' not in record['value'] and 'TM(0:100)' not in record['value']
    before = api.get_metric_stream(Name='metrics')
    before.pop('ResponseMetadata')
    for stat in ['p101', 'TM(90%:10%)', 'PR(10%:90%)', 'TM(:)', 'wat', 'TM99', 'tm(1:2)']:
        with pytest.raises(ClientError):
            configure(api, StatisticsConfigurations=statistics([stat]))
    with pytest.raises(ClientError):
        configure(api, output='opentelemetry1.0', StatisticsConfigurations=statistics(['Average']))
    after = api.get_metric_stream(Name='metrics'); after.pop('ResponseMetadata')
    assert before == after

    configure(api, name='recoverable', StatisticsConfigurations=statistics(['p50', 'TC(25%:75%)'], metric='Constant'))
    publish(api, name='Constant', values={'StatisticValues': {'SampleCount': 3, 'Sum': 30, 'Minimum': 10, 'Maximum': 10}})
    record = next(json.loads(row[0]) for row in pending(database)
                  if json.loads(row[0])['metric_stream_name'] == 'recoverable')
    assert record['value']['p50'] == 10 and record['value']['TC(25%:75%)'] == 1.5
    # Weighted counts must stay compact rather than materializing billions of samples.
    configure(api, name='weighted', StatisticsConfigurations=statistics(['p50', 'p99'], metric='Weighted'))
    publish(api, name='Weighted', values={'Values': [1, 100], 'Counts': [1_000_000_000, 1_000_000_000]})
    record = next(json.loads(row[0]) for row in pending(database)
                  if json.loads(row[0])['metric_stream_name'] == 'weighted')
    assert record['value']['count'] == 2_000_000_000
    assert record['value']['p50'] == 1 and record['value']['p99'] == 100



def test_logs_metric_filter_samples_are_exported(emulator):
    _, endpoint, _ = emulator()
    api, logs = cloudwatch(endpoint), client(endpoint, 'logs')
    s3, firehose = client(endpoint, 's3'), client(endpoint, 'firehose')
    s3.create_bucket(Bucket='cloudwatch-log-stream')
    create(firehose, 'cloudwatch-log-stream', name='metrics')
    configure(api, IncludeFilters=[{'Namespace': 'Application'}])
    logs.create_log_group(logGroupName='application')
    logs.create_log_stream(logGroupName='application', logStreamName='app')
    logs.put_metric_filter(logGroupName='application', filterName='errors', filterPattern='ERROR',
        metricTransformations=[dict(metricNamespace='Application', metricName='Errors', metricValue='1', unit='Count', defaultValue=0)])
    at = int(time.time() // 60 * 60000)
    logs.put_log_events(logGroupName='application', logStreamName='app',
        logEvents=[{'timestamp': at, 'message': 'INFO healthy'}, {'timestamp': at + 1, 'message': 'ERROR failed'}])
    objects(s3, 'cloudwatch-log-stream')
    record, = records(s3, 'cloudwatch-log-stream')
    assert record['metric_name'] == 'Errors' and record['dimensions'] == {}
    # Recorded AWS defaults contribute per nonmatching event, including mixed batches.
    assert record['value'] == dict(count=2, sum=1, min=0, max=1)
    assert record['timestamp'] == at
    # Later matching events retain the default already exported in a separate batch.
    logs.put_log_events(logGroupName='application', logStreamName='app',
        logEvents=[{'timestamp': at + 60000, 'message': 'INFO default'}])
    wait_until(lambda: len(records(s3, 'cloudwatch-log-stream')) == 2)
    default, = [r for r in records(s3, 'cloudwatch-log-stream') if r['timestamp'] == at + 60000]
    assert default['value'] == dict(count=1, sum=0, min=0, max=0)
    logs.put_log_events(logGroupName='application', logStreamName='app',
        logEvents=[{'timestamp': at + 60001, 'message': 'ERROR first'}, {'timestamp': at + 60002, 'message': 'ERROR second'}])
    wait_until(lambda: len(records(s3, 'cloudwatch-log-stream')) == 3)
    later = [r for r in records(s3, 'cloudwatch-log-stream') if r['timestamp'] == at + 60000]
    assert sorted((r['value'] for r in later), key=lambda value: value['count']) == [
        dict(count=1, sum=0, min=0, max=0), dict(count=3, sum=2, min=0, max=1)]



def test_cloudwatch_standalone_retains_outbox_for_combined_build(emulator):
    binary = os.environ.get('AWS_MOCK_CLOUDWATCH_ONLY_BINARY')
    if not binary:
        pytest.skip('Set AWS_MOCK_CLOUDWATCH_ONLY_BINARY to a CloudWatch-only binary')
    process, endpoint, database = emulator(executable=binary)
    api = cloudwatch(endpoint)
    configure(api)
    publish(api)
    assert len(pending(database)) == 1
    process.kill(); process.wait(timeout=10)
    emulator()
    s3, firehose = client(endpoint, 's3'), client(endpoint, 'firehose')
    s3.create_bucket(Bucket='cloudwatch-standalone')
    create(firehose, 'cloudwatch-standalone', name='metrics')
    objects(s3, 'cloudwatch-standalone')
    record, = records(s3, 'cloudwatch-standalone')
    assert record['value']['count'] == 4
